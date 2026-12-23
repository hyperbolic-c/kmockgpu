package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const profileHashAnnotationKey = "kmockgpu.io/profile-hash"

// ComputeProfileHash returns the canonical "sha256:<hex>" digest for a rendered profile YAML document.
func ComputeProfileHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ProfileEnvelope wraps a parsed MockNodeProfile along with its content hash and name.
type ProfileEnvelope struct {
	Name        string
	ProfileHash string
	Profile     *v1alpha1.MockNodeProfile
}

// ProfileEnvelopeFromConfigMap validates and extracts a ProfileEnvelope from a controller-managed ConfigMap.
func ProfileEnvelopeFromConfigMap(cm *corev1.ConfigMap, expectedNode string) (*ProfileEnvelope, error) {
	prof, err := ValidateControllerProfileReload(cm, expectedNode)
	if err != nil {
		return nil, err
	}
	raw := []byte(cm.Data["profile.yaml"])
	hash := cm.Annotations[profileHashAnnotationKey]
	if hash == "" {
		hash = ComputeProfileHash(raw)
	}
	name := prof.Metadata.Name
	if src := cm.Annotations["kmockgpu.io/source-profile"]; src != "" {
		name = src
	}
	return &ProfileEnvelope{
		Name:        name,
		ProfileHash: hash,
		Profile:     prof,
	}, nil
}

// LifecycleOptions configures dynamic Idle / Active / Reloading / Blocked / Error lifecycle management.
type LifecycleOptions struct {
	AllowIdle        bool
	StatusReporter   *StatusReporter
	AgentVersion     string
	UninstallTimeout time.Duration
	StartAdminSock   bool
	DiscoverExternal func(ctx context.Context, kmockOwned map[string]bool) []ownership.ObservedExternalPlugin
	OnAgentStarted   func(na *NodeAgent)
	OnAgentStopped   func()
}

// LifecycleManager orchestrates dynamic NodeAgent activation, idle standby, safe hot reload,
// active-allocation blocking, and per-node status reporting (Phase 4A).
type LifecycleManager struct {
	mu               sync.Mutex
	baseCfg          Config
	opts             LifecycleOptions
	phase            AgentPhase
	active           *NodeAgent
	adminSrv         *AdminControlServer
	watchCancel      context.CancelFunc
	appliedName      string
	appliedHash      string
	desiredHash      string
	pendingTarget    *ProfileEnvelope
	pendingRemoval   bool
	blockedReason    string
	blockingPods     []BlockingPodInfo
	lastError        string
	lastDoctor       inject.DoctorReport
	lastTransitionAt time.Time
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
		baseCfg:          baseCfg,
		opts:             opts,
		phase:            AgentPhaseIdle,
		lastDoctor:       doc,
		lastTransitionAt: time.Now().UTC(),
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

// ReconcileProfile transitions the node agent toward target (nil means no profile assigned -> Idle).
// If active allocations exist when a profile change or removal is requested, the agent transitions to
// AgentPhaseBlocked without disrupting running GPU Pods until those Pods release their allocations.
func (m *LifecycleManager) ReconcileProfile(ctx context.Context, target *ProfileEnvelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	desiredHash := ""
	if target != nil {
		if target.ProfileHash == "" && target.Profile != nil {
			if raw, err := yaml.Marshal(target.Profile); err == nil {
				target.ProfileHash = ComputeProfileHash(raw)
			}
		}
		desiredHash = target.ProfileHash
	}

	// Fast path: already converged on desired target.
	if target == nil && m.active == nil {
		if m.phase != AgentPhaseIdle || m.desiredHash != "" || m.lastError != "" {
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
			m.reportStatusLocked(ctx, true)
		}
		return nil
	}
	if target != nil && m.active != nil && desiredHash == m.appliedHash {
		// If we were Blocked on a different pending target and user reverted back to appliedHash, clear Blocked!
		if m.phase == AgentPhaseBlocked {
			m.phase = AgentPhaseActive
			m.desiredHash = m.appliedHash
			m.pendingTarget = nil
			m.pendingRemoval = false
			m.blockedReason = ""
			m.blockingPods = nil
			m.lastTransitionAt = now
			m.reportStatusLocked(ctx, true)
		}
		return nil
	}

	// If an active agent exists and target changed (or removal requested), enforce fail-closed active-allocation guard!
	if m.active != nil {
		blocking := m.active.ActiveBlockingPods()
		if len(blocking) > 0 {
			m.phase = AgentPhaseBlocked
			m.desiredHash = desiredHash
			m.pendingTarget = target
			m.pendingRemoval = (target == nil)
			m.blockingPods = blocking
			if target == nil {
				m.blockedReason = fmt.Sprintf("cannot return node %s to Idle while %d active GPU Pod allocation(s) exist", m.baseCfg.NodeName, len(blocking))
			} else {
				m.blockedReason = fmt.Sprintf("cannot reload profile on node %s while %d active GPU Pod allocation(s) exist", m.baseCfg.NodeName, len(blocking))
			}
			m.lastTransitionAt = now
			m.reportStatusLocked(ctx, true)
			return nil
		}

		// Zero active allocations -> gracefully tear down existing agent before activating new target or Idle.
		m.phase = AgentPhaseReloading
		m.desiredHash = desiredHash
		m.blockedReason = ""
		m.blockingPods = nil
		m.lastTransitionAt = now
		m.reportStatusLocked(ctx, true)

		if err := m.stopActiveAgentLocked(ctx); err != nil {
			m.phase = AgentPhaseError
			m.lastError = fmt.Sprintf("revoke previous profile failed: %v", err)
			m.lastTransitionAt = now
			m.reportStatusLocked(ctx, true)
			return err
		}
	}

	// Target == nil -> clean Idle standby.
	if target == nil {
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
		m.reportStatusLocked(ctx, true)
		return nil
	}

	// Activate target profile.
	if target.Profile == nil {
		err := errors.New("profile envelope has nil Profile")
		m.phase = AgentPhaseError
		m.desiredHash = desiredHash
		m.lastError = err.Error()
		m.lastTransitionAt = now
		m.reportStatusLocked(ctx, true)
		return err
	}

	cfg := m.baseCfg
	cfg.Profile = target.Profile
	if m.opts.DiscoverExternal != nil {
		kmockOwned := make(map[string]bool)
		for _, g := range target.Profile.Spec.AcceleratorGroups {
			for _, r := range g.OwnershipPlan.Resources {
				if r.Publisher == ownership.PublisherKmockGPU {
					kmockOwned[r.ResourceName] = true
				}
			}
		}
		cfg.ObservedExternal = m.opts.DiscoverExternal(ctx, kmockOwned)
		m.baseCfg.ObservedExternal = cfg.ObservedExternal
	}
	na, err := NewNodeAgent(cfg)
	if err != nil {
		m.phase = AgentPhaseError
		m.desiredHash = desiredHash
		m.pendingTarget = target
		m.pendingRemoval = false
		m.lastError = err.Error()
		m.lastTransitionAt = now
		m.reportStatusLocked(ctx, true)
		return err
	}
	if err := na.Start(ctx); err != nil {
		uninstCtx, cancel := context.WithTimeout(context.Background(), m.opts.UninstallTimeout)
		_, _ = na.Uninstall(uninstCtx)
		cancel()
		m.phase = AgentPhaseError
		m.desiredHash = desiredHash
		m.pendingTarget = target
		m.pendingRemoval = false
		m.lastError = err.Error()
		m.lastTransitionAt = now
		m.reportStatusLocked(ctx, true)
		return err
	}

	if m.opts.StartAdminSock {
		adminSrv, aerr := na.StartAdminControl()
		if aerr != nil {
			uninstCtx, cancel := context.WithTimeout(context.Background(), m.opts.UninstallTimeout)
			_, _ = na.Uninstall(uninstCtx)
			cancel()
			m.phase = AgentPhaseError
			m.desiredHash = desiredHash
			m.lastError = fmt.Sprintf("start admin control socket: %v", aerr)
			m.lastTransitionAt = now
			m.reportStatusLocked(ctx, true)
			return aerr
		}
		m.adminSrv = adminSrv
	}

	watchCtx, watchCancel := context.WithCancel(context.Background())
	m.watchCancel = watchCancel
	if cfg.KubeletSockPath != "" {
		go na.DevicePluginManager().WatchKubeletRestart(watchCtx, 500*time.Millisecond)
	}

	m.active = na
	m.lastDoctor = na.DoctorReport()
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
	if m.opts.OnAgentStarted != nil {
		m.opts.OnAgentStarted(na)
	}
	m.reportStatusLocked(ctx, true)
	return nil
}

// OnPodReleased checks whether a Blocked profile transition can now proceed automatically.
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
		m.mu.Lock()
		m.lastError = err.Error()
		if m.active == nil {
			m.phase = AgentPhaseError
		}
		m.reportStatusLocked(ctx, true)
		m.mu.Unlock()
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

// Shutdown gracefully uninstalls any active NodeAgent and removes this node's status ConfigMap (E17).
func (m *LifecycleManager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var errs []error
	if m.active != nil {
		if err := m.stopActiveAgentLocked(ctx); err != nil {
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

func (m *LifecycleManager) stopActiveAgentLocked(ctx context.Context) error {
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	if m.adminSrv != nil {
		m.adminSrv.Close()
		m.adminSrv = nil
	}
	na := m.active
	m.active = nil
	if m.opts.OnAgentStopped != nil {
		m.opts.OnAgentStopped()
	}
	if na == nil {
		return nil
	}
	uninstCtx, cancel := context.WithTimeout(ctx, m.opts.UninstallTimeout)
	defer cancel()
	_, err := na.Uninstall(uninstCtx)
	return err
}

func (m *LifecycleManager) reportStatusLocked(ctx context.Context, force bool) {
	if m.opts.StatusReporter == nil {
		return
	}
	doc := m.buildStatusLocked(time.Now().UTC())
	_ = m.opts.StatusReporter.Report(ctx, doc, force)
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
		Capabilities:       CapabilitiesFromDoctor(m.lastDoctor, draEnabled, m.baseCfg.ObservedExternal),
	}
	if m.active == nil {
		return doc
	}

	view := m.active.CurrentView()
	doc.AgentEpoch = view.AgentEpoch
	doc.Revision = view.Revision
	doc.SurfaceBoard = m.active.Reconciler().Board()

	overrideSet := m.active.ActiveOverrideDeviceUIDs(now)

	// Build groups summary in deterministic order.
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

	// Build sorted devices list.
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

	// Build sorted active allocations list.
	setUIDs := make([]string, 0, len(view.AllocationSets))
	for uid := range view.AllocationSets {
		setUIDs = append(setUIDs, uid)
	}
	sort.Strings(setUIDs)
	doc.Allocations = make([]AllocationStatusSnapshot, 0, len(setUIDs))
	for _, suid := range setUIDs {
		s := view.AllocationSets[suid]
		entries := make([]AllocationEntrySnapshot, 0, len(s.Entries))
		for _, e := range s.Entries {
			entries = append(entries, AllocationEntrySnapshot{
				Vendor:             e.Vendor,
				ResourceName:       e.ResourceName,
				DeviceUID:          e.DeviceUID,
				MemoryBytes:        e.MemoryBytes,
				ComputeBasisPoints: e.ComputeBasisPoints,
			})
		}
		doc.Allocations = append(doc.Allocations, AllocationStatusSnapshot{
			SetUID:        s.UID,
			PodUID:        s.PodUID,
			Namespace:     s.Namespace,
			PodName:       s.PodName,
			ContainerName: s.ContainerName,
			Phase:         s.Phase,
			Entries:       entries,
		})
	}

	return doc
}

// ActiveBlockingPods returns all active (non-released/non-failed) AllocationSets blocking profile changes.
func (a *NodeAgent) ActiveBlockingPods() []BlockingPodInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.allocSets) == 0 && len(a.pendingTickets) == 0 {
		return nil
	}
	var out []BlockingPodInfo
	for _, s := range a.allocSets {
		if s.Phase == model.AllocationPhaseReleased || s.Phase == model.AllocationPhaseRevoked || s.Phase == model.AllocationPhaseFailed {
			continue
		}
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
	for _, t := range a.pendingTickets {
		out = append(out, BlockingPodInfo{
			PodUID:        t.TicketID,
			Namespace:     "",
			PodName:       "pending-kubelet-allocate",
			ContainerName: t.ResourceName,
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
