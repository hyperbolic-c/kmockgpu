package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"os"
)

const profileHashAnnotationKey = "kmockgpu.io/profile-hash"

// ComputeProfileHash returns the canonical "sha256:<hex>" digest for a rendered profile YAML document.
func ComputeProfileHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ProfileEnvelope wraps a parsed MockNodeProfile along with its verified content hash and name.
type ProfileEnvelope struct {
	Name            string
	ProfileHash     string
	ResourceVersion string
	Profile         *v1alpha1.MockNodeProfile
}

// ProfileEnvelopeFromConfigMap validates and extracts a ProfileEnvelope from a controller-managed ConfigMap.
// Always computes the canonical SHA-256 directly from profile.yaml and rejects conflicting annotations (Codex P1-06).
func ProfileEnvelopeFromConfigMap(cm *corev1.ConfigMap, expectedNode string) (*ProfileEnvelope, error) {
	if cm == nil {
		return nil, errors.New("profile ConfigMap is nil")
	}
	if kind := cm.Labels[statusResourceKindKey]; kind != "" && kind != "node-profile" {
		return nil, fmt.Errorf("ConfigMap %s has unexpected resource-kind %q (expected node-profile)", cm.Name, kind)
	}
	// Verify full node name via annotation if present, falling back to bounded label check.
	target := cm.Annotations[statusTargetNodeLabelKey]
	if target == "" {
		target = cm.Labels[statusTargetNodeLabelKey]
	}
	if target != "" && target != expectedNode && target != BoundedLabelValue(expectedNode) {
		return nil, fmt.Errorf("ConfigMap %s targets node %q, not %q", cm.Name, target, expectedNode)
	}
	prof, err := v1alpha1.ParseProfile([]byte(cm.Data["profile.yaml"]))
	if err != nil {
		return nil, err
	}
	if cm.Labels["kmockgpu.io/managed-by"] != "kmockgpu-controller" {
		return nil, fmt.Errorf("ConfigMap %s is not managed by kmockgpu-controller", cm.Name)
	}

	raw := []byte(cm.Data["profile.yaml"])
	computed := ComputeProfileHash(raw)
	if annotated := cm.Annotations[profileHashAnnotationKey]; annotated != "" && annotated != computed {
		return nil, fmt.Errorf("profile ConfigMap %s profile-hash annotation mismatch: annotated=%q computed=%q", cm.Name, annotated, computed)
	}
	name := prof.Metadata.Name
	if src := cm.Annotations["kmockgpu.io/source-profile"]; src != "" {
		name = src
	}
	return &ProfileEnvelope{
		Name:            name,
		ProfileHash:     computed,
		ResourceVersion: cm.ResourceVersion,
		Profile:         prof,
	}, nil
}

// LifecycleOptions configures dynamic Idle / Active / Reloading / Blocked / Error lifecycle management.
type LifecycleOptions struct {
	AllowIdle        bool
	HAMiSupported    bool
	StatusReporter   *StatusReporter
	AgentVersion     string
	UninstallTimeout time.Duration
	StartAdminSock   bool
	DiscoverExternal func(ctx context.Context, kmockOwned map[string]bool) []ownership.ObservedExternalPlugin
	OnAgentStarted   func(na *NodeAgent)
	OnAgentStopped   func()
}

// LifecycleManager orchestrates dynamic NodeAgent activation, idle standby, safe hot reload,
// atomic drain admission gating, retryable retirement cleanup, and per-node status reporting (Phase 4A).
type LifecycleManager struct {
	reconcileMu            sync.Mutex // Serializes all lifecycle transitions (Codex P1-02, P1-08)
	mu                     sync.Mutex // Protects fast state reads (/metrics, BuildStatus, ActiveAgent)
	baseCfg                Config
	opts                   LifecycleOptions
	phase                  AgentPhase
	active                 *NodeAgent
	retiring               *NodeAgent // Preserved across failed Uninstall() for retryable cleanup (Codex P0-10)
	adminSrv               *AdminControlServer
	watchCancel            context.CancelFunc
	watchDone              chan struct{}
	appliedName            string
	appliedHash            string
	desiredHash            string
	pendingTarget          *ProfileEnvelope
	pendingRemoval         bool
	blockedReason          string
	blockingPods           []BlockingPodInfo
	lastError              string
	lastDoctor             inject.DoctorReport
	lastPublishedResources map[string]bool // ONLY resources actually published by THIS agent's active/retiring profile (Codex P0-08)
	lastTransitionAt       time.Time
}

// NewLifecycleManager constructs a LifecycleManager starting in Idle (when AllowIdle=true and baseCfg.Profile==nil).
func NewLifecycleManager(baseCfg Config, opts LifecycleOptions) (*LifecycleManager, error) {
	if baseCfg.NodeName == "" {
		return nil, errors.New("nodeName must not be empty")
	}
	if opts.UninstallTimeout <= 0 {
		opts.UninstallTimeout = 10 * time.Second
	}
	probe := baseCfg.NodeProbe
	if probe == nil {
		probe = inject.OSNodeProbe{}
	}
	doc := inject.RunDoctor(probe)
	lm := &LifecycleManager{
		baseCfg:                baseCfg,
		opts:                   opts,
		phase:                  AgentPhaseIdle,
		lastDoctor:             doc,
		lastPublishedResources: make(map[string]bool),
		lastTransitionAt:       time.Now().UTC(),
	}
	return lm, nil
}

// Phase returns the current AgentPhase.
func (m *LifecycleManager) Phase() AgentPhase {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.phase
}

// ActiveAgent returns the currently active NodeAgent, or nil when Idle / Error without an active instance.
func (m *LifecycleManager) ActiveAgent() *NodeAgent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active
}

// ServeMetrics delegates /metrics to the active NodeAgent's UnifiedExporter, or returns empty 200 when Idle.
func (m *LifecycleManager) ServeMetrics(w http.ResponseWriter, r *http.Request) {
	na := m.ActiveAgent()
	if na == nil {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "# kmockgpu-agent node=%s phase=%s\n", m.baseCfg.NodeName, m.Phase())
		return
	}
	na.Exporter().ServeHTTP(w, r)
}

// RefreshCapabilities re-probes local runtime capabilities and external plugins while Idle (Codex P1-07).
func (m *LifecycleManager) RefreshCapabilities(ctx context.Context) {
	m.mu.Lock()
	probe := m.baseCfg.NodeProbe
	if probe == nil {
		probe = inject.OSNodeProbe{}
	}
	ownedCopy := copyStringBoolMap(m.lastPublishedResources)
	discover := m.opts.DiscoverExternal
	m.mu.Unlock()

	doc := inject.RunDoctor(probe)
	var ext []ownership.ObservedExternalPlugin
	if discover != nil {
		ext = discover(ctx, ownedCopy)
	}

	m.mu.Lock()
	m.lastDoctor = doc
	if discover != nil {
		m.baseCfg.ObservedExternal = ext
	}
	m.mu.Unlock()
}

// ReconcileProfile transitions the node agent toward target (nil means no profile assigned -> Idle).
// Enforces pre-teardown validation (P1-03), atomic drain admission gating (P0-03), retryable retiring cleanup (P0-10),
// and fail-closed crash-recovery checkpoint guard (P1-05).
func (m *LifecycleManager) ReconcileProfile(ctx context.Context, target *ProfileEnvelope) error {
	m.reconcileMu.Lock()
	defer m.reconcileMu.Unlock()

	now := time.Now().UTC()
	desiredHash := ""
	if target != nil && target.Profile != nil {
		if target.ProfileHash == "" {
			if raw, err := yaml.Marshal(target.Profile); err == nil {
				target.ProfileHash = ComputeProfileHash(raw)
			}
		}
		desiredHash = target.ProfileHash
	}

	// Step 0 (Codex P0-10): If a previous retirement Uninstall() failed, retry cleanup BEFORE allowing any new activation or Idle!
	if err := m.retryRetiringCleanup(ctx, now); err != nil {
		return err
	}

	m.mu.Lock()
	curActive := m.active
	curPhase := m.phase
	curAppliedHash := m.appliedHash
	curDesiredHash := m.desiredHash
	curLastErr := m.lastError
	m.mu.Unlock()

	// Fast path 1: target == nil and already cleanly Idle.
	if target == nil && curActive == nil {
		// Codex P1-05: If starting cold into Idle, inspect persisted ledger.wal for any un-released active allocations!
		if m.baseCfg.StateRoot != "" {
			if persisted := persistedActiveWALBlockers(filepath.Join(m.baseCfg.StateRoot, "ledger.wal")); len(persisted) > 0 {
				msg := fmt.Sprintf("refusing Idle standby: persisted WAL contains %d active allocation(s) requiring recovery or Pod drain", len(persisted))
				m.setTransitionState(AgentPhaseBlocked, "", "", msg, persisted, msg, now, false)
				m.reportStatusOutsideLock(ctx, curPhase != AgentPhaseBlocked || curLastErr != msg)
				return nil
			}
		}
		if curPhase != AgentPhaseIdle || curDesiredHash != "" || curLastErr != "" {
			m.mu.Lock()
			m.phase = AgentPhaseIdle
			m.appliedName = ""
			m.appliedHash = ""
			m.desiredHash = ""
			m.pendingTarget = nil
			m.pendingRemoval = false
			m.blockedReason = ""
			m.blockingPods = nil
			m.lastError = ""
			m.lastTransitionAt = now
			m.mu.Unlock()
			m.reportStatusOutsideLock(ctx, true)
		}
		return nil
	}

	// Fast path 2: target matches currently active profile -> clear any Blocked or stale Error state!
	if target != nil && curActive != nil && desiredHash == curAppliedHash {
		if curPhase == AgentPhaseBlocked || curLastErr != "" {
			m.mu.Lock()
			m.phase = AgentPhaseActive
			m.desiredHash = m.appliedHash
			m.pendingTarget = nil
			m.pendingRemoval = false
			m.blockedReason = ""
			m.blockingPods = nil
			m.lastError = ""
			m.lastTransitionAt = now
			m.mu.Unlock()
			m.reportStatusOutsideLock(ctx, true)
		}
		return nil
	}

	// Step 1 (Codex P1-03, P0-08, P1-01): Side-effect-free pre-validation of target BEFORE draining/tearing down a working active agent!
	var discoveredExternal []ownership.ObservedExternalPlugin
	if target != nil {
		if target.Profile == nil {
			err := errors.New("profile envelope has nil Profile")
			m.recordValidationError(ctx, desiredHash, err, now)
			return err
		}
		if err := m.preValidateTarget(ctx, target.Profile, &discoveredExternal); err != nil {
			m.recordValidationError(ctx, desiredHash, err, now)
			return err
		}
	}

	// Step 2 (Codex P0-03): If an active agent exists, atomically close its allocation admission gate and verify zero blockers!
	if curActive != nil {
		blocking, ok := curActive.BeginDrainForReload()
		if !ok {
			reason := fmt.Sprintf("cannot reload profile on node %s while %d active GPU Pod allocation(s) exist", m.baseCfg.NodeName, len(blocking))
			if target == nil {
				reason = fmt.Sprintf("cannot return node %s to Idle while %d active GPU Pod allocation(s) exist", m.baseCfg.NodeName, len(blocking))
			}
			m.mu.Lock()
			changed := m.phase != AgentPhaseBlocked || m.desiredHash != desiredHash || m.blockedReason != reason || len(m.blockingPods) != len(blocking)
			m.phase = AgentPhaseBlocked
			m.desiredHash = desiredHash
			m.pendingTarget = target
			m.pendingRemoval = (target == nil)
			m.blockingPods = blocking
			m.blockedReason = reason
			m.lastError = ""
			if changed {
				m.lastTransitionAt = now
			}
			m.mu.Unlock()
			// Codex P1-08: Only force status write on real transitions; let heartbeat throttling handle unchanged Blocked polls!
			m.reportStatusOutsideLock(ctx, changed)
			return nil
		}

		// Admission gate closed cleanly with zero active/in-flight allocations -> move to Reloading and retire old agent!
		m.mu.Lock()
		m.phase = AgentPhaseReloading
		m.desiredHash = desiredHash
		m.blockedReason = ""
		m.blockingPods = nil
		m.lastTransitionAt = now
		m.mu.Unlock()
		m.reportStatusOutsideLock(ctx, true)

		if err := m.retireActiveAgent(ctx); err != nil {
			m.mu.Lock()
			m.phase = AgentPhaseError
			m.lastError = fmt.Sprintf("revoke previous profile failed (cleanup pending): %v", err)
			m.lastTransitionAt = now
			m.mu.Unlock()
			m.reportStatusOutsideLock(ctx, true)
			return err
		}
	}

	// Target == nil -> clean Idle standby.
	if target == nil {
		m.mu.Lock()
		m.phase = AgentPhaseIdle
		m.appliedName = ""
		m.appliedHash = ""
		m.desiredHash = ""
		m.pendingTarget = nil
		m.pendingRemoval = false
		m.blockedReason = ""
		m.blockingPods = nil
		m.lastError = ""
		m.lastPublishedResources = make(map[string]bool)
		m.lastTransitionAt = now
		m.mu.Unlock()
		m.reportStatusOutsideLock(ctx, true)
		return nil
	}

	// Step 3: Build & start the new NodeAgent.
	m.mu.Lock()
	cfg := m.baseCfg
	if m.opts.DiscoverExternal != nil {
		cfg.ObservedExternal = discoveredExternal
		m.baseCfg.ObservedExternal = discoveredExternal
	}
	m.mu.Unlock()
	cfg.Profile = target.Profile

	na, err := NewNodeAgent(cfg)
	if err != nil {
		m.mu.Lock()
		m.phase = AgentPhaseError
		m.appliedName = ""
		m.appliedHash = ""
		m.desiredHash = desiredHash
		m.pendingTarget = target
		m.pendingRemoval = false
		m.lastError = err.Error()
		m.lastTransitionAt = now
		m.mu.Unlock()
		m.reportStatusOutsideLock(ctx, true)
		return err
	}
	if err := na.Start(ctx); err != nil {
		uninstCtx, cancel := context.WithTimeout(context.Background(), m.opts.UninstallTimeout)
		_, uerr := na.Uninstall(uninstCtx)
		cancel()
		m.mu.Lock()
		if uerr != nil {
			// Retain failed-start agent for retryable cleanup (Codex P0-10)!
			m.retiring = na
		}
		m.phase = AgentPhaseError
		m.appliedName = ""
		m.appliedHash = ""
		m.desiredHash = desiredHash
		m.pendingTarget = target
		m.pendingRemoval = false
		m.lastError = err.Error()
		m.lastTransitionAt = now
		m.mu.Unlock()
		m.reportStatusOutsideLock(ctx, true)
		return err
	}

	var adminSrv *AdminControlServer
	if m.opts.StartAdminSock {
		var aerr error
		adminSrv, aerr = na.StartAdminControl()
		if aerr != nil {
			uninstCtx, cancel := context.WithTimeout(context.Background(), m.opts.UninstallTimeout)
			_, uerr := na.Uninstall(uninstCtx)
			cancel()
			m.mu.Lock()
			if uerr != nil {
				m.retiring = na
			}
			m.phase = AgentPhaseError
			m.appliedName = ""
			m.appliedHash = ""
			m.desiredHash = desiredHash
			m.lastError = fmt.Sprintf("start admin control socket: %v", aerr)
			m.lastTransitionAt = now
			m.mu.Unlock()
			m.reportStatusOutsideLock(ctx, true)
			return aerr
		}
	}

	watchCtx, watchCancel := context.WithCancel(context.Background())
	watchDone := make(chan struct{})
	if cfg.KubeletSockPath != "" {
		go func() {
			defer close(watchDone)
			na.DevicePluginManager().WatchKubeletRestart(watchCtx, 500*time.Millisecond)
		}()
	} else {
		close(watchDone)
	}

	// Track ONLY resources actually published by THIS newly active agent (Codex P0-08).
	publishedRes := make(map[string]bool)
	for _, g := range target.Profile.Spec.AcceleratorGroups {
		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher == ownership.PublisherKmockGPU {
				publishedRes[r.ResourceName] = true
			}
		}
	}

	m.mu.Lock()
	m.active = na
	m.adminSrv = adminSrv
	m.watchCancel = watchCancel
	m.watchDone = watchDone
	m.lastDoctor = na.DoctorReport()
	m.lastPublishedResources = publishedRes
	m.phase = AgentPhaseActive
	m.appliedName = target.Name
	if m.appliedName == "" {
		m.appliedName = target.Profile.Metadata.Name
	}
	m.appliedHash = desiredHash
	m.desiredHash = desiredHash
	m.pendingTarget = nil
	m.pendingRemoval = false
	m.blockedReason = ""
	m.blockingPods = nil
	m.lastError = ""
	m.lastTransitionAt = now
	onStarted := m.opts.OnAgentStarted
	m.mu.Unlock()

	if onStarted != nil {
		onStarted(na)
	}
	m.reportStatusOutsideLock(ctx, true)
	return nil
}

// OnPodReleased checks whether a Blocked profile transition can now proceed automatically.
// Serialized with ReconcileProfile via reconcileMu so stale pending targets can never overwrite newer updates (Codex P1-02).
func (m *LifecycleManager) OnPodReleased(ctx context.Context) error {
	m.mu.Lock()
	if m.phase != AgentPhaseBlocked {
		m.mu.Unlock()
		return nil
	}
	var next *ProfileEnvelope
	if !m.pendingRemoval {
		next = m.pendingTarget
	}
	m.mu.Unlock()
	return m.ReconcileProfile(ctx, next)
}

// SyncProfileFromKube reads kmockgpu-node-profile-<nodeName> from Kubernetes and reconciles lifecycle state.
func (m *LifecycleManager) SyncProfileFromKube(ctx context.Context, cs kubernetes.Interface, namespace string) error {
	if cs == nil {
		return nil
	}
	cmName := fmt.Sprintf("kmockgpu-node-profile-%s", m.baseCfg.NodeName)
	cm, err := cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !m.opts.AllowIdle && m.ActiveAgent() == nil {
			return fmt.Errorf("profile ConfigMap %s/%s not found (allow-idle=false)", namespace, cmName)
		}
		return m.ReconcileProfile(ctx, nil)
	}
	if err != nil {
		return fmt.Errorf("get profile ConfigMap %s/%s: %w", namespace, cmName, err)
	}
	env, err := ProfileEnvelopeFromConfigMap(cm, m.baseCfg.NodeName)
	if err != nil {
		m.reconcileMu.Lock()
		m.recordValidationError(ctx, "", err, time.Now().UTC())
		m.reconcileMu.Unlock()
		return err
	}
	return m.ReconcileProfile(ctx, env)
}

// BuildStatus constructs a point-in-time NodeStatusDoc reflecting live capabilities, devices, allocations, and phase.
func (m *LifecycleManager) BuildStatus(now time.Time) NodeStatusDoc {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buildStatusLocked(now)
}

// ReportStatus writes the current status document through the configured StatusReporter (respecting throttling).
func (m *LifecycleManager) ReportStatus(ctx context.Context, force bool) error {
	m.mu.Lock()
	doc := m.buildStatusLocked(time.Now().UTC())
	rep := m.opts.StatusReporter
	m.mu.Unlock()
	if rep == nil {
		return nil
	}
	return rep.Report(ctx, doc, force)
}

// Shutdown gracefully uninstalls any active or retiring NodeAgent and removes this node's status ConfigMap (E17).
func (m *LifecycleManager) Shutdown(ctx context.Context) error {
	m.reconcileMu.Lock()
	defer m.reconcileMu.Unlock()

	var errs []error
	if err := m.retryRetiringCleanup(ctx, time.Now().UTC()); err != nil {
		errs = append(errs, err)
	}
	if m.ActiveAgent() != nil {
		if err := m.retireActiveAgent(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if m.opts.StatusReporter != nil {
		if err := m.opts.StatusReporter.Delete(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *LifecycleManager) preValidateTarget(ctx context.Context, prof *v1alpha1.MockNodeProfile, outExt *[]ownership.ObservedExternalPlugin) error {
	if err := prof.Validate(); err != nil {
		return fmt.Errorf("profile validation failed: %w", err)
	}
	// Codex P1-01: Reject HAMi profiles when agent lacks HAMi Pod mutation capability.
	if m.baseCfg.RequireClusterClients && !m.opts.HAMiSupported {
		for _, g := range prof.Spec.AcceleratorGroups {
			if g.HAMi != nil && g.HAMi.Enabled {
				return fmt.Errorf("group %q enables HAMi, but agent started without HAMi Pod patch support (enable rbac.l1bHAMiEnabled=true)", g.Name)
			}
		}
	}
	probe := m.baseCfg.NodeProbe
	if probe == nil {
		probe = inject.OSNodeProbe{}
	}
	doc := inject.RunDoctor(probe)
	if err := inject.ValidateProfileAgainstCapabilities(prof, doc); err != nil {
		return fmt.Errorf("capability check failed: %w", err)
	}

	// Codex P0-08: Exclude ONLY resources demonstrably published by THIS agent's previously active profile!
	m.mu.Lock()
	prevOwned := copyStringBoolMap(m.lastPublishedResources)
	staticExt := m.baseCfg.ObservedExternal
	discover := m.opts.DiscoverExternal
	m.mu.Unlock()

	ext := staticExt
	if discover != nil {
		ext = discover(ctx, prevOwned)
	}
	if outExt != nil {
		*outExt = ext
	}
	if err := ownership.ValidateNodeOwnership(prof.OwnershipConfigs(m.baseCfg.NodeName), ext, nil); err != nil {
		return fmt.Errorf("ownership conflict detected: %w", err)
	}
	return nil
}

func (m *LifecycleManager) recordValidationError(ctx context.Context, desiredHash string, err error, now time.Time) {
	m.mu.Lock()
	msg := err.Error()
	changed := m.lastError != msg || m.desiredHash != desiredHash
	m.desiredHash = desiredHash
	m.lastError = msg
	m.pendingTarget = nil
	m.pendingRemoval = false
	// Preserve working Active agent if one is running; only transition to Error if no active agent exists (Codex P1-03)!
	if m.active == nil {
		if m.phase != AgentPhaseError {
			changed = true
		}
		m.phase = AgentPhaseError
	}
	if changed {
		m.lastTransitionAt = now
	}
	m.mu.Unlock()
	m.reportStatusOutsideLock(ctx, changed)
}

func (m *LifecycleManager) setTransitionState(phase AgentPhase, appliedName, appliedHash, blockedReason string, blocking []BlockingPodInfo, lastErr string, now time.Time, clearActive bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.phase = phase
	m.appliedName = appliedName
	m.appliedHash = appliedHash
	m.blockedReason = blockedReason
	m.blockingPods = blocking
	m.lastError = lastErr
	m.lastTransitionAt = now
	if clearActive {
		m.active = nil
	}
}

func (m *LifecycleManager) retryRetiringCleanup(ctx context.Context, now time.Time) error {
	m.mu.Lock()
	ret := m.retiring
	m.mu.Unlock()
	if ret == nil {
		return nil
	}
	uninstCtx, cancel := context.WithTimeout(ctx, m.opts.UninstallTimeout)
	defer cancel()
	_, err := ret.Uninstall(uninstCtx)
	if err != nil {
		m.mu.Lock()
		m.phase = AgentPhaseError
		m.lastError = fmt.Sprintf("pending cleanup retry failed: %v", err)
		m.lastTransitionAt = now
		m.mu.Unlock()
		m.reportStatusOutsideLock(ctx, false)
		return err
	}
	m.mu.Lock()
	m.retiring = nil
	m.lastPublishedResources = make(map[string]bool)
	m.mu.Unlock()
	return nil
}

func (m *LifecycleManager) retireActiveAgent(ctx context.Context) error {
	m.mu.Lock()
	cancelWatch := m.watchCancel
	watchDone := m.watchDone
	adminSrv := m.adminSrv
	na := m.active
	m.watchCancel = nil
	m.watchDone = nil
	m.adminSrv = nil
	m.active = nil
	m.retiring = na // Retain handle until Uninstall succeeds (Codex P0-10)!
	onStopped := m.opts.OnAgentStopped
	m.mu.Unlock()

	if cancelWatch != nil {
		cancelWatch()
	}
	if watchDone != nil {
		select {
		case <-watchDone:
		case <-time.After(2 * time.Second):
		}
	}
	if adminSrv != nil {
		adminSrv.Close()
	}
	if onStopped != nil {
		onStopped()
	}
	if na == nil {
		return nil
	}
	uninstCtx, cancel := context.WithTimeout(ctx, m.opts.UninstallTimeout)
	defer cancel()
	_, err := na.Uninstall(uninstCtx)
	if err != nil {
		// Keep m.retiring != nil so subsequent reconciles retry cleanup!
		return err
	}
	m.mu.Lock()
	m.retiring = nil
	m.lastPublishedResources = make(map[string]bool)
	m.mu.Unlock()
	return nil
}

func (m *LifecycleManager) reportStatusOutsideLock(ctx context.Context, force bool) {
	if m.opts.StatusReporter == nil {
		return
	}
	m.mu.Lock()
	doc := m.buildStatusLocked(time.Now().UTC())
	m.mu.Unlock()
	repCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = m.opts.StatusReporter.Report(repCtx, doc, force)
}

func (m *LifecycleManager) buildStatusLocked(now time.Time) NodeStatusDoc {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	draEnabled := m.baseCfg.DRAEnabled != nil && *m.baseCfg.DRAEnabled
	doc := NodeStatusDoc{
		SchemaVersion:      "v1alpha1",
		NodeName:           m.baseCfg.NodeName,
		Phase:              m.phase,
		AgentVersion:       m.opts.AgentVersion,
		AppliedProfileName: m.appliedName,
		AppliedProfileHash: m.appliedHash,
		DesiredProfileHash: m.desiredHash,
		BlockedReason:      m.blockedReason,
		BlockingPods:       append([]BlockingPodInfo(nil), m.blockingPods...),
		LastError:          m.lastError,
		UpdatedAt:          m.lastTransitionAt,
		HeartbeatAt:        now,
		Capabilities:       CapabilitiesFromDoctor(m.lastDoctor, m.opts.HAMiSupported, draEnabled, m.baseCfg.ObservedExternal),
	}
	if m.active == nil {
		return doc
	}

	view := m.active.CurrentView()
	doc.AgentEpoch = view.AgentEpoch
	doc.Revision = view.Revision
	doc.SurfaceBoard = m.active.Reconciler().Board()

	overrideSet := m.active.ActiveOverrideDeviceUIDs(now)

	groupSpecs := m.active.cfg.Profile.Spec.AcceleratorGroups
	doc.Groups = make([]GroupStatusSnapshot, 0, len(groupSpecs))
	for _, g := range groupSpecs {
		inv := view.Groups[g.Name]
		healthy := 0
		for _, d := range inv.Devices {
			if d.Healthy {
				healthy++
			}
		}
		var resNames []string
		engine := ownership.EngineDevicePlugin
		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher != ownership.PublisherDisabled {
				resNames = append(resNames, r.ResourceName)
				if r.AllocationEngine != "" {
					engine = r.AllocationEngine
				}
			}
		}
		sort.Strings(resNames)
		doc.Groups = append(doc.Groups, GroupStatusSnapshot{
			Name:             g.Name,
			Vendor:           g.Vendor,
			Model:            g.Model,
			Fidelity:         g.Fidelity,
			AllocationEngine: engine,
			HAMiEnabled:      g.HAMi != nil && g.HAMi.Enabled,
			DRAEnabled:       dra.GroupUsesDRA(g),
			Count:            len(inv.Devices),
			HealthyCount:     healthy,
			ResourceNames:    resNames,
		})
	}

	uids := make([]string, 0, len(view.DevicesByUID))
	for uid := range view.DevicesByUID {
		uids = append(uids, uid)
	}
	sort.Strings(uids)
	doc.Devices = make([]DeviceStatusSnapshot, 0, len(uids))
	for _, uid := range uids {
		d := view.DevicesByUID[uid]
		avail := uint64(0)
		if d.Healthy && d.AllocatableMemBytes > d.AllocatedMemoryBytes {
			avail = d.AllocatableMemBytes - d.AllocatedMemoryBytes
		}
		doc.Devices = append(doc.Devices, DeviceStatusSnapshot{
			UID:                  d.Identity.UID,
			GroupName:            d.Identity.GroupName,
			Vendor:               d.Identity.Vendor,
			Model:                d.Model,
			SlotKey:              d.Identity.SlotKey,
			LogicalIndex:         d.Identity.LogicalIndex,
			EffectiveBDF:         d.Identity.EffectiveBDF,
			NUMANode:             d.Identity.NUMANode,
			Healthy:              d.Healthy,
			BusPresent:           d.BusPresent,
			DriverInitFailed:     d.DriverInitFailed,
			PhysicalMemoryBytes:  d.PhysicalMemoryBytes,
			AllocatedMemoryBytes: d.AllocatedMemoryBytes,
			AvailableMemoryBytes: avail,
			ComputeBasisPoints:   d.ComputeBasisPoints,
			AllocatedComputeBP:   d.AllocatedComputeBP,
			TemperatureMilliC:    d.TemperatureMilliC,
			PowerUsageMilliWatts: d.PowerUsageMilliWatts,
			ActiveFaults:         append([]string(nil), d.ActiveFaultCodes...),
			HasOverride:          overrideSet[d.Identity.UID],
		})
	}

	setUIDs := make([]string, 0, len(view.AllocationSets))
	for uid := range view.AllocationSets {
		setUIDs = append(setUIDs, uid)
	}
	sort.Strings(setUIDs)
	doc.Allocations = make([]AllocationStatusSnapshot, 0, len(setUIDs))
	for _, suid := range setUIDs {
		s := view.AllocationSets[suid]
		entries := make([]AllocationEntrySnapshot, 0, len(s.Entries))
		var primarySource model.AllocationSource
		for _, e := range s.Entries {
			if primarySource == "" && e.Source != "" {
				primarySource = e.Source
			}
			entries = append(entries, AllocationEntrySnapshot{
				Vendor:             e.Vendor,
				ResourceName:       e.ResourceName,
				DeviceUID:          e.DeviceUID,
				MemoryBytes:        e.MemoryBytes,
				ComputeBasisPoints: e.ComputeBasisPoints,
				Source:             e.Source,
			})
		}
		doc.Allocations = append(doc.Allocations, AllocationStatusSnapshot{
			SetUID:        s.UID,
			PodUID:        s.PodUID,
			Namespace:     s.Namespace,
			PodName:       s.PodName,
			ContainerName: s.ContainerName,
			Source:        primarySource,
			Phase:         s.Phase,
			Entries:       entries,
		})
	}

	return doc
}

// ActiveBlockingPods returns all active (non-released/non-failed) AllocationSets and pending tickets blocking profile changes.
func (a *NodeAgent) ActiveBlockingPods() []BlockingPodInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.activeBlockingPodsLocked()
}

func (a *NodeAgent) activeBlockingPodsLocked() []BlockingPodInfo {
	if len(a.allocSets) == 0 && len(a.pendingTickets) == 0 {
		return nil
	}
	var out []BlockingPodInfo
	for _, s := range a.allocSets {
		if s.Phase == model.AllocationPhaseReleased || s.Phase == model.AllocationPhaseRevoked || s.Phase == model.AllocationPhaseFailed {
			continue
		}
		devs := make([]string, 0, len(s.Entries))
		var src model.AllocationSource
		for _, e := range s.Entries {
			devs = append(devs, e.DeviceUID)
			if src == "" && e.Source != "" {
				src = e.Source
			}
		}
		sort.Strings(devs)
		out = append(out, BlockingPodInfo{
			PodUID:        s.PodUID,
			Namespace:     s.Namespace,
			PodName:       s.PodName,
			ContainerName: s.ContainerName,
			Source:        src,
			Devices:       devs,
		})
	}
	for _, t := range a.pendingTickets {
		out = append(out, BlockingPodInfo{
			PodUID:        t.TicketID,
			Namespace:     "",
			PodName:       "pending-kubelet-allocate",
			ContainerName: t.ResourceName,
			Source:        model.AllocationSourceDevicePlugin,
			Devices:       append([]string(nil), t.DeviceIDs...),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Namespace != out[j].Namespace {
			return out[i].Namespace < out[j].Namespace
		}
		if out[i].PodName != out[j].PodName {
			return out[i].PodName < out[j].PodName
		}
		return out[i].ContainerName < out[j].ContainerName
	})
	return out
}

// ActiveOverrideDeviceUIDs returns the set of DeviceUIDs currently carrying an active non-expired telemetry override.
func (a *NodeAgent) ActiveOverrideDeviceUIDs(now time.Time) map[string]bool {
	out := make(map[string]bool)
	if a.overridesStore == nil {
		return out
	}
	doc, err := a.overridesStore.Load(now)
	if err != nil {
		return out
	}
	for uid := range doc.Devices {
		out[uid] = true
	}
	return out
}

func persistedActiveWALBlockers(walPath string) []BlockingPodInfo {
	if _, err := os.Stat(walPath); err != nil {
		return nil
	}
	w, records, err := ledger.OpenWAL(walPath)
	if err != nil {
		return nil
	}
	_ = w.Close()

	activeByUID := make(map[string]*model.AllocationSet)
	for _, rec := range records {
		switch rec.Type {
		case ledger.WALCommitted:
			if rec.AllocationSet != nil && rec.AllocationSet.UID != "" {
				activeByUID[rec.AllocationSet.UID] = rec.AllocationSet
			}
		case ledger.WALRevoked, ledger.WALReleased, ledger.WALRolledBack:
			if rec.AllocationSet != nil && rec.AllocationSet.UID != "" {
				delete(activeByUID, rec.AllocationSet.UID)
			}
		}
	}
	if len(activeByUID) == 0 {
		return nil
	}
	out := make([]BlockingPodInfo, 0, len(activeByUID))
	for _, s := range activeByUID {
		devs := make([]string, 0, len(s.Entries))
		for _, e := range s.Entries {
			devs = append(devs, e.DeviceUID)
		}
		sort.Strings(devs)
		out = append(out, BlockingPodInfo{
			PodUID:        s.PodUID,
			Namespace:     s.Namespace,
			PodName:       s.PodName,
			ContainerName: s.ContainerName,
			Devices:       devs,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PodUID < out[j].PodUID })
	return out
}

func copyStringBoolMap(in map[string]bool) map[string]bool {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]bool, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
