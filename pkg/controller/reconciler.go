package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
)

const (
	ManagedByLabelKey  = "kmockgpu.io/managed-by"
	ManagedByValue     = "kmockgpu-controller"
	NodePoolLabelKey   = "kmockgpu.io/node-pool"
	TargetNodeLabelKey = "kmockgpu.io/target-node"
)

// NodeRecord is a lightweight view of a Kubernetes Node for label matching.
type NodeRecord struct {
	Name   string
	Labels map[string]string
}

// ManagedConfigMapRecord records an observed controller-managed profile ConfigMap along with
// its UID and ResourceVersion for safe deletion preconditions (Codex P0-05).
type ManagedConfigMapRecord struct {
	Name            string
	NodeName        string
	PoolName        string
	PoolUID         string
	UID             string
	ResourceVersion string
}

// PersistedPolicyState durably tracks a MockFaultPolicy's activation, absolute deadline,
// terminal state, active targets, and pending-clear targets across restarts (Codex P0-03, P1-01, P1-02).
type PersistedPolicyState struct {
	PolicyUID           string                        `json:"policyUID"`
	Generation          int64                         `json:"generation"`
	ActivatedAt         time.Time                     `json:"activatedAt"`
	ExpiresAt           *time.Time                    `json:"expiresAt,omitempty"`
	TerminalPhase       string                        `json:"terminalPhase,omitempty"` // "" | "Expired" | "Cleared"
	Targets             []v1alpha1.AppliedFaultRecord `json:"targets,omitempty"`
	PendingClearTargets []v1alpha1.AppliedFaultRecord `json:"pendingClearTargets,omitempty"`
}

// ControllerCheckpoint is persisted via Store so controller restarts never lose fault
// ownership, duration deadlines, or cleanup obligations (Codex P0-03, P1-01).
type ControllerCheckpoint struct {
	Policies map[string]PersistedPolicyState `json:"policies"`
}

// Store abstracts cluster storage for Phase 3 CRDs, Nodes, per-node profile ConfigMaps, and checkpoint state.
type Store interface {
	ListNodes(ctx context.Context) ([]NodeRecord, error)
	ListProfiles(ctx context.Context) ([]*v1alpha1.MockAcceleratorProfile, error)
	ListNodePools(ctx context.Context) ([]*v1alpha1.MockNodePool, error)
	ListFaultPolicies(ctx context.Context) ([]*v1alpha1.MockFaultPolicy, error)

	UpsertNodeProfileConfigMap(ctx context.Context, namespace, nodeName, poolName, poolUID string, prof *v1alpha1.MockNodeProfile) error
	DeleteNodeProfileConfigMap(ctx context.Context, namespace string, rec ManagedConfigMapRecord) error
	ListManagedProfileConfigMaps(ctx context.Context, namespace string) (map[string]ManagedConfigMapRecord, error) // nodeName -> record

	UpdateNodePoolStatus(ctx context.Context, pool *v1alpha1.MockNodePool, status v1alpha1.MockNodePoolStatus) error
	UpdateFaultPolicyStatus(ctx context.Context, pol *v1alpha1.MockFaultPolicy, status v1alpha1.MockFaultPolicyStatus) error

	LoadCheckpoint(ctx context.Context, namespace string) (*ControllerCheckpoint, error)
	SaveCheckpoint(ctx context.Context, namespace string, cp *ControllerCheckpoint) error
}

// PartialListError signals that one or more objects failed decoding during a list call;
// valid objects are still returned, while destructive GC is suppressed (Codex P1-06).
type PartialListError struct {
	Errs []error
}

func (e *PartialListError) Error() string {
	return fmt.Sprintf("partial decode errors (%d): %v", len(e.Errs), errors.Join(e.Errs...))
}

// FaultDispatcher executes fault inject/clear commands on a target node's kmockgpu-agent.
type FaultDispatcher interface {
	InjectFault(ctx context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error)
	ClearFault(ctx context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error)
}

// AdminSocketFaultDispatcher routes fault operations to local/node-mapped admin control sockets.
type AdminSocketFaultDispatcher struct {
	SocketForNode func(nodeName string) string
	Timeout       time.Duration
}

func (d *AdminSocketFaultDispatcher) InjectFault(_ context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	if d.SocketForNode == nil {
		return 0, errors.New("SocketForNode resolver is nil")
	}
	sock := d.SocketForNode(nodeName)
	if sock == "" {
		return 0, fmt.Errorf("no admin control socket mapped for node %q", nodeName)
	}
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	resp, err := agent.SendAdminCommand(sock, agent.AdminRequest{
		Command:   "fault_inject",
		DeviceUID: deviceUID,
		FaultType: ft,
	}, timeout)
	if err != nil {
		return 0, err
	}
	if resp.Event != nil {
		return resp.Event.Sequence, nil
	}
	return 0, nil
}

func (d *AdminSocketFaultDispatcher) ClearFault(_ context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	if d.SocketForNode == nil {
		return 0, errors.New("SocketForNode resolver is nil")
	}
	sock := d.SocketForNode(nodeName)
	if sock == "" {
		return 0, fmt.Errorf("no admin control socket mapped for node %q", nodeName)
	}
	timeout := d.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	resp, err := agent.SendAdminCommand(sock, agent.AdminRequest{
		Command:   "fault_clear",
		DeviceUID: deviceUID,
		FaultType: ft,
	}, timeout)
	if err != nil {
		return 0, err
	}
	if resp.Event != nil {
		return resp.Event.Sequence, nil
	}
	return 0, nil
}

// NodeProfileConfigMapName returns the deterministic ConfigMap name rendered for a node.
func NodeProfileConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-profile-%s", nodeName)
}

type faultTargetKey struct {
	nodeName  string
	deviceUID string
	faultType fault.FaultType
}

type activePolicyState struct {
	policyUID     string
	generation    int64
	activatedAt   time.Time
	expiresAt     *time.Time
	terminalPhase string // "" | "Expired" | "Cleared"
	targets       map[faultTargetKey]v1alpha1.AppliedFaultRecord
	pendingClear  map[faultTargetKey]v1alpha1.AppliedFaultRecord
}

// ReconcileSummary reports what a single ReconcileOnce pass accomplished.
type ReconcileSummary struct {
	PoolsProcessed    int
	ProfilesSynced    int
	ProfilesFailed    int
	ProfilesDeleted   int
	NodeConflicts     int
	PoliciesProcessed int
	FaultsInjected    int
	FaultsCleared     int
	CleanupPending    int
}

// Reconciler reconciles MockAcceleratorProfile, MockNodePool, and MockFaultPolicy CRDs.
type Reconciler struct {
	mu               sync.Mutex
	store            Store
	dispatcher       FaultDispatcher
	namespace        string
	loadedCheckpoint bool
	rendered         map[string]*v1alpha1.MockNodeProfile // nodeName -> latest rendered profile
	policyState      map[string]*activePolicyState        // policyName -> durable policy state
}

// NewReconciler constructs a Phase 3 cluster CRD reconciler.
func NewReconciler(store Store, dispatcher FaultDispatcher, namespace string) *Reconciler {
	if namespace == "" {
		namespace = "kmockgpu-system"
	}
	return &Reconciler{
		store:       store,
		dispatcher:  dispatcher,
		namespace:   namespace,
		rendered:    make(map[string]*v1alpha1.MockNodeProfile),
		policyState: make(map[string]*activePolicyState),
	}
}

// ReconcileOnce executes one deterministic pass over MockNodePools followed by MockFaultPolicies.
func (r *Reconciler) ReconcileOnce(ctx context.Context, now time.Time) (ReconcileSummary, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if now.IsZero() {
		now = time.Now().UTC()
	}

	var summary ReconcileSummary
	var errs []error

	// Hydrate durable controller checkpoint on first run (Codex P0-03, P1-01).
	if !r.loadedCheckpoint {
		cp, cerr := r.store.LoadCheckpoint(ctx, r.namespace)
		if cerr != nil {
			errs = append(errs, fmt.Errorf("load controller checkpoint: %w", cerr))
		} else if cp != nil {
			r.restoreCheckpointLocked(cp)
		}
		r.loadedCheckpoint = true
	}

	nodes, err := r.store.ListNodes(ctx)
	if err != nil {
		return summary, fmt.Errorf("list nodes: %w", err)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })

	incompleteInventory := false
	profiles, err := r.store.ListProfiles(ctx)
	if err != nil {
		var partial *PartialListError
		if errors.As(err, &partial) {
			incompleteInventory = true
			errs = append(errs, err)
		} else {
			return summary, fmt.Errorf("list MockAcceleratorProfiles: %w", err)
		}
	}
	profByName := make(map[string]*v1alpha1.MockAcceleratorProfile, len(profiles))
	for _, p := range profiles {
		profByName[p.Metadata.Name] = p
	}

	pools, err := r.store.ListNodePools(ctx)
	if err != nil {
		var partial *PartialListError
		if errors.As(err, &partial) {
			incompleteInventory = true
			errs = append(errs, err)
		} else {
			return summary, fmt.Errorf("list MockNodePools: %w", err)
		}
	}
	sort.Slice(pools, func(i, j int) bool { return pools[i].Metadata.Name < pools[j].Metadata.Name })

	// Observe currently managed ConfigMaps BEFORE mutation so paused/conflicted/failed nodes
	// preserve their last-known-good ConfigMaps instead of suffering destructive GC (Codex P0-04, P1-08)!
	managedCMs, cmListErr := r.store.ListManagedProfileConfigMaps(ctx, r.namespace)
	if cmListErr != nil {
		incompleteInventory = true
		errs = append(errs, fmt.Errorf("list managed profile configmaps: %w", cmListErr))
	}

	// 1. Validate pools & profiles BEFORE overlap computation so malformed pools cannot disrupt healthy ones (Codex P1-08).
	validActivePools := make(map[string]*v1alpha1.MockAcceleratorProfile)
	preservedNodes := make(map[string]bool) // nodes whose existing ConfigMap MUST NOT be garbage-collected

	for _, pool := range pools {
		if pool.Spec.Paused {
			// P1-08: Paused freezes existing ConfigMaps (never withdraws/deletes them!).
			for nodeName, rec := range managedCMs {
				if rec.PoolName == pool.Metadata.Name {
					preservedNodes[nodeName] = true
				}
			}
			continue
		}
		if err := pool.Validate(); err != nil {
			continue
		}
		prof, ok := profByName[pool.Spec.ProfileRef]
		if !ok || prof.Validate() != nil {
			continue
		}
		validActivePools[pool.Metadata.Name] = prof
	}

	matchesByNode := make(map[string][]string) // nodeName -> []validActivePoolName
	matchesByPool := make(map[string][]string) // poolName -> []nodeName
	for _, pool := range pools {
		if _, eligible := validActivePools[pool.Metadata.Name]; !eligible {
			continue
		}
		for _, node := range nodes {
			if pool.MatchesNode(node.Labels) {
				matchesByNode[node.Name] = append(matchesByNode[node.Name], pool.Metadata.Name)
				matchesByPool[pool.Metadata.Name] = append(matchesByPool[pool.Metadata.Name], node.Name)
			}
		}
	}

	desiredNodes := make(map[string]bool)
	for n := range preservedNodes {
		desiredNodes[n] = true
	}
	newRendered := make(map[string]*v1alpha1.MockNodeProfile)
	// Preserve previously rendered profiles for paused/failed nodes so FaultPolicies don't suddenly lose them.
	for n, p := range r.rendered {
		if preservedNodes[n] {
			newRendered[n] = p
		}
	}

	for _, pool := range pools {
		summary.PoolsProcessed++
		status := v1alpha1.MockNodePoolStatus{
			ObservedGeneration: pool.Generation,
		}

		if pool.Spec.Paused {
			status.SyncedNodes = append([]string(nil), pool.Status.SyncedNodes...)
			status.MatchedNodes = append([]string(nil), pool.Status.MatchedNodes...)
			status.Conditions = mergeConditions(pool.Status.Conditions, v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "Paused",
				Message:            "MockNodePool reconciliation is paused (existing node ConfigMaps preserved)",
				LastTransitionTime: now.UTC(),
			})
			if uerr := r.updatePoolStatusIfChanged(ctx, pool, status); uerr != nil {
				errs = append(errs, uerr)
			}
			continue
		}

		if verr := pool.Validate(); verr != nil {
			status.Conditions = mergeConditions(pool.Status.Conditions, v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "InvalidSpec",
				Message:            verr.Error(),
				LastTransitionTime: now.UTC(),
			})
			if uerr := r.updatePoolStatusIfChanged(ctx, pool, status); uerr != nil {
				errs = append(errs, uerr)
			}
			errs = append(errs, fmt.Errorf("pool %q invalid: %w", pool.Metadata.Name, verr))
			continue
		}

		prof, ok := profByName[pool.Spec.ProfileRef]
		if !ok {
			status.Conditions = mergeConditions(pool.Status.Conditions, v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "ProfileNotFound",
				Message:            fmt.Sprintf("referenced MockAcceleratorProfile %q does not exist", pool.Spec.ProfileRef),
				LastTransitionTime: now.UTC(),
			})
			if uerr := r.updatePoolStatusIfChanged(ctx, pool, status); uerr != nil {
				errs = append(errs, uerr)
			}
			continue
		}
		if verr := prof.Validate(); verr != nil {
			status.Conditions = mergeConditions(pool.Status.Conditions, v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "ProfileInvalid",
				Message:            verr.Error(),
				LastTransitionTime: now.UTC(),
			})
			if uerr := r.updatePoolStatusIfChanged(ctx, pool, status); uerr != nil {
				errs = append(errs, uerr)
			}
			continue
		}

		matched := matchesByPool[pool.Metadata.Name]
		sort.Strings(matched)
		status.MatchedNodes = matched

		var syncFailures []string
		for _, nodeName := range matched {
			owners := matchesByNode[nodeName]
			if len(owners) > 1 {
				// Fail-closed: refuse to overwrite a node claimed by multiple valid active MockNodePools!
				status.ConflictedNodes = append(status.ConflictedNodes, nodeName)
				summary.NodeConflicts++
				// P1-08: Preserve any previously existing ConfigMap on conflicted node instead of GC-deleting it!
				if _, existed := managedCMs[nodeName]; existed {
					desiredNodes[nodeName] = true
				}
				continue
			}

			// P0-04: Mark node as desired BEFORE attempting write so transient write failures
			// NEVER trigger destructive garbage collection of a previously valid ConfigMap!
			desiredNodes[nodeName] = true

			renderedProf, rerr := pool.RenderNodeProfile(nodeName, prof)
			if rerr != nil {
				syncFailures = append(syncFailures, nodeName)
				summary.ProfilesFailed++
				errs = append(errs, fmt.Errorf("render pool %q for node %q: %w", pool.Metadata.Name, nodeName, rerr))
				continue
			}
			if uerr := r.store.UpsertNodeProfileConfigMap(ctx, r.namespace, nodeName, pool.Metadata.Name, pool.Metadata.UID, renderedProf); uerr != nil {
				syncFailures = append(syncFailures, nodeName)
				summary.ProfilesFailed++
				errs = append(errs, fmt.Errorf("upsert profile configmap for node %q: %w", nodeName, uerr))
				if prev, hadPrev := r.rendered[nodeName]; hadPrev {
					newRendered[nodeName] = prev
				}
				continue
			}
			newRendered[nodeName] = renderedProf
			status.SyncedNodes = append(status.SyncedNodes, nodeName)
			summary.ProfilesSynced++
		}

		var cond v1alpha1.Condition
		switch {
		case len(status.ConflictedNodes) > 0:
			cond = v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "NodeOverlapConflict",
				Message:            fmt.Sprintf("overlapping MockNodePool match on nodes %v (fail-closed: skipped)", status.ConflictedNodes),
				LastTransitionTime: now.UTC(),
			}
		case len(syncFailures) > 0:
			cond = v1alpha1.Condition{
				Type:               "Ready",
				Status:             "False",
				Reason:             "SyncError",
				Message:            fmt.Sprintf("failed syncing profile ConfigMap on nodes %v", syncFailures),
				LastTransitionTime: now.UTC(),
			}
		default:
			cond = v1alpha1.Condition{
				Type:               "Ready",
				Status:             "True",
				Reason:             "Reconciled",
				Message:            fmt.Sprintf("synced %d node profile(s)", len(status.SyncedNodes)),
				LastTransitionTime: now.UTC(),
			}
		}
		status.Conditions = mergeConditions(pool.Status.Conditions, cond)
		if uerr := r.updatePoolStatusIfChanged(ctx, pool, status); uerr != nil {
			errs = append(errs, uerr)
		}
	}

	// 2. Garbage-collect orphaned controller-managed node profile ConfigMaps ONLY when inventory is complete (P0-04, P0-05, P1-06).
	if !incompleteInventory && cmListErr == nil {
		staleNodes := make([]string, 0)
		for nodeName := range managedCMs {
			if !desiredNodes[nodeName] {
				staleNodes = append(staleNodes, nodeName)
			}
		}
		sort.Strings(staleNodes)
		for _, nodeName := range staleNodes {
			rec := managedCMs[nodeName]
			if derr := r.store.DeleteNodeProfileConfigMap(ctx, r.namespace, rec); derr != nil {
				errs = append(errs, fmt.Errorf("delete stale profile configmap for node %q: %w", nodeName, derr))
				continue
			}
			summary.ProfilesDeleted++
		}
	}
	r.rendered = newRendered

	// 3. Reconcile MockFaultPolicies with durable checkpointing, shared-target refcounting,
	//    terminal duration expiration, explicit clear action, and retryable cleanup (P0-03, P1-01, P1-02, P1-03).
	policies, err := r.store.ListFaultPolicies(ctx)
	if err != nil {
		var partial *PartialListError
		if errors.As(err, &partial) {
			incompleteInventory = true
			errs = append(errs, err)
		} else {
			errs = append(errs, fmt.Errorf("list MockFaultPolicies: %w", err))
			return summary, errors.Join(errs...)
		}
	}
	sort.Slice(policies, func(i, j int) bool { return policies[i].Metadata.Name < policies[j].Metadata.Name })

	// Precompute desired active ownership map across ALL valid enabled inject policies so shared targets
	// are NEVER prematurely cleared while another active policy still requires them (Codex P1-03)!
	desiredByPolicy := make(map[string]map[faultTargetKey]struct{}, len(policies))
	activeOwnersByTarget := make(map[faultTargetKey]map[string]bool)
	seenPolicies := make(map[string]bool, len(policies))

	for _, pol := range policies {
		seenPolicies[pol.Metadata.Name] = true
		pol.ApplyDefaults()
		if pol.Validate() != nil || !pol.Spec.Enabled || pol.Spec.Action != v1alpha1.FaultPolicyActionInject {
			continue
		}
		st := r.policyState[pol.Metadata.Name]
		if r.isPolicyExpiredOrTerminalLocked(pol, st, now) {
			continue
		}
		targets := r.resolvePolicyTargetsLocked(pol, nodes)
		desiredByPolicy[pol.Metadata.Name] = targets
		ownerID := policyOwnerID(pol)
		for k := range targets {
			if activeOwnersByTarget[k] == nil {
				activeOwnersByTarget[k] = make(map[string]bool)
			}
			activeOwnersByTarget[k][ownerID] = true
		}
	}

	for _, pol := range policies {
		summary.PoliciesProcessed++
		if perr := r.reconcileFaultPolicyLocked(ctx, pol, nodes, desiredByPolicy[pol.Metadata.Name], activeOwnersByTarget, now, &summary); perr != nil {
			errs = append(errs, perr)
		}
	}

	// Clean up faults owned by deleted policies (ONLY if policy list was complete; retain failed clears for retry! P1-02).
	if !incompleteInventory {
		deletedPolicies := make([]string, 0)
		for name := range r.policyState {
			if !seenPolicies[name] {
				deletedPolicies = append(deletedPolicies, name)
			}
		}
		sort.Strings(deletedPolicies)
		for _, name := range deletedPolicies {
			st := r.policyState[name]
			toClear := mergeTargetMaps(st.targets, st.pendingClear)
			failed, cerr := r.clearTargetsIfUnownedLocked(ctx, toClear, "", activeOwnersByTarget, &summary)
			if cerr != nil {
				errs = append(errs, fmt.Errorf("clear deleted policy %q faults: %w", name, cerr))
			}
			if len(failed) > 0 {
				// P1-02: Retain failed cleanup targets so the next pass retries!
				st.targets = make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
				st.pendingClear = failed
				summary.CleanupPending += len(failed)
			} else {
				delete(r.policyState, name)
			}
		}
	}

	// Persist durable checkpoint after reconciliation (P0-03, P1-01).
	if serr := r.store.SaveCheckpoint(ctx, r.namespace, r.buildCheckpointLocked()); serr != nil {
		errs = append(errs, fmt.Errorf("save controller checkpoint: %w", serr))
	}

	return summary, errors.Join(errs...)
}

func (r *Reconciler) reconcileFaultPolicyLocked(
	ctx context.Context,
	pol *v1alpha1.MockFaultPolicy,
	nodes []NodeRecord,
	desired map[faultTargetKey]struct{},
	activeOwnersByTarget map[faultTargetKey]map[string]bool,
	now time.Time,
	summary *ReconcileSummary,
) error {
	pol.ApplyDefaults()
	status := v1alpha1.MockFaultPolicyStatus{
		ObservedGeneration: pol.Generation,
	}

	st := r.policyState[pol.Metadata.Name]
	// Reset terminal state ONLY if policy UID or Generation changed (explicit reactivation! Codex P0-03).
	if st != nil && ((pol.Metadata.UID != "" && st.policyUID != "" && st.policyUID != pol.Metadata.UID) ||
		(pol.Generation > 0 && st.generation > 0 && st.generation != pol.Generation)) {
		// Preserve any previously active targets as pending cleanup if they aren't desired anymore.
		st.policyUID = pol.Metadata.UID
		st.generation = pol.Generation
		st.terminalPhase = ""
		st.activatedAt = time.Time{}
		st.expiresAt = nil
	}

	// Validate spec; on invalid update, STILL clean up any prior targets (Codex P1-03)!
	if verr := pol.Validate(); verr != nil {
		var clearErr error
		if st != nil {
			toClear := mergeTargetMaps(st.targets, st.pendingClear)
			failed, cerr := r.clearTargetsIfUnownedLocked(ctx, toClear, policyOwnerID(pol), activeOwnersByTarget, summary)
			clearErr = cerr
			st.targets = make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
			st.pendingClear = failed
			summary.CleanupPending += len(failed)
		}
		status.Phase = "Invalid"
		status.Conditions = mergeConditions(pol.Status.Conditions, v1alpha1.Condition{
			Type:               "Active",
			Status:             "False",
			Reason:             "InvalidSpec",
			Message:            verr.Error(),
			LastTransitionTime: now.UTC(),
		})
		_ = r.updateFaultPolicyStatusIfChanged(ctx, pol, status)
		return errors.Join(fmt.Errorf("fault policy %q invalid: %w", pol.Metadata.Name, verr), clearErr)
	}

	expired := r.isPolicyExpiredOrTerminalLocked(pol, st, now)

	// Handle Disabled, Expired, or Explicit Clear Action (Codex P0-03, P1-02, P1-03).
	if !pol.Spec.Enabled || expired || pol.Spec.Action == v1alpha1.FaultPolicyActionClear {
		toClear := make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
		if st != nil {
			toClear = mergeTargetMaps(st.targets, st.pendingClear)
		}
		// P1-03: Explicit action=clear resolves and clears its declared targets even if policyState is empty!
		if pol.Spec.Enabled && pol.Spec.Action == v1alpha1.FaultPolicyActionClear {
			for k := range r.resolvePolicyTargetsLocked(pol, nodes) {
				toClear[k] = v1alpha1.AppliedFaultRecord{
					NodeName:  k.nodeName,
					DeviceUID: k.deviceUID,
					FaultType: k.faultType,
				}
			}
		}

		failed, clearErr := r.clearTargetsIfUnownedLocked(ctx, toClear, policyOwnerID(pol), activeOwnersByTarget, summary)
		if st == nil {
			st = &activePolicyState{
				policyUID:    pol.Metadata.UID,
				generation:   pol.Generation,
				targets:      make(map[faultTargetKey]v1alpha1.AppliedFaultRecord),
				pendingClear: make(map[faultTargetKey]v1alpha1.AppliedFaultRecord),
			}
			r.policyState[pol.Metadata.Name] = st
		}
		st.targets = make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
		st.pendingClear = failed
		summary.CleanupPending += len(failed)

		switch {
		case len(failed) > 0:
			status.Phase = "ClearPending"
		case !pol.Spec.Enabled:
			status.Phase = "Disabled"
		case expired:
			status.Phase = "Expired"
			// P0-03: Persist terminal Expired phase for (UID, Generation) so next reconcile NEVER reactivates!
			st.terminalPhase = "Expired"
		default:
			status.Phase = "Cleared"
			st.terminalPhase = "Cleared"
		}

		reason := status.Phase
		msg := fmt.Sprintf("fault policy is %s", status.Phase)
		if len(failed) > 0 {
			reason = "CleanupFailed"
			msg = fmt.Sprintf("failed to clear %d fault target(s); will retry: %v", len(failed), clearErr)
		}
		status.Conditions = mergeConditions(pol.Status.Conditions, v1alpha1.Condition{
			Type:               "Active",
			Status:             "False",
			Reason:             reason,
			Message:            msg,
			LastTransitionTime: now.UTC(),
		})
		uerr := r.updateFaultPolicyStatusIfChanged(ctx, pol, status)
		return errors.Join(clearErr, uerr)
	}

	// Active Inject path.
	if st == nil {
		st = &activePolicyState{
			policyUID:    pol.Metadata.UID,
			generation:   pol.Generation,
			activatedAt:  now.UTC(),
			targets:      make(map[faultTargetKey]v1alpha1.AppliedFaultRecord),
			pendingClear: make(map[faultTargetKey]v1alpha1.AppliedFaultRecord),
		}
		r.policyState[pol.Metadata.Name] = st
	}
	if st.activatedAt.IsZero() {
		st.activatedAt = now.UTC()
	}
	if st.expiresAt == nil {
		if pol.Spec.ExpiresAt != nil {
			t := pol.Spec.ExpiresAt.UTC()
			st.expiresAt = &t
		} else if pol.Spec.Duration != "" {
			if d, err := time.ParseDuration(pol.Spec.Duration); err == nil {
				t := st.activatedAt.Add(d)
				st.expiresAt = &t
			}
		}
	}

	var errs []error
	// Clear targets no longer desired (e.g. selector narrowed) + retry any pending clears!
	stale := make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
	for k, rec := range st.pendingClear {
		if _, keep := desired[k]; !keep {
			stale[k] = rec
		} else {
			delete(st.pendingClear, k)
		}
	}
	for k, rec := range st.targets {
		if _, keep := desired[k]; !keep {
			stale[k] = rec
		}
	}
	if len(stale) > 0 {
		failed, cerr := r.clearTargetsIfUnownedLocked(ctx, stale, policyOwnerID(pol), activeOwnersByTarget, summary)
		if cerr != nil {
			errs = append(errs, cerr)
		}
		for k := range stale {
			delete(st.targets, k)
			delete(st.pendingClear, k)
		}
		for k, rec := range failed {
			st.pendingClear[k] = rec
		}
		summary.CleanupPending += len(failed)
	}

	// Inject new desired targets idempotently.
	orderedKeys := make([]faultTargetKey, 0, len(desired))
	for k := range desired {
		orderedKeys = append(orderedKeys, k)
	}
	sort.Slice(orderedKeys, func(i, j int) bool {
		if orderedKeys[i].nodeName != orderedKeys[j].nodeName {
			return orderedKeys[i].nodeName < orderedKeys[j].nodeName
		}
		return orderedKeys[i].deviceUID < orderedKeys[j].deviceUID
	})

	matchedNodesSet := make(map[string]bool)
	for _, k := range orderedKeys {
		matchedNodesSet[k.nodeName] = true
		if _, already := st.targets[k]; already {
			continue
		}
		if r.dispatcher == nil {
			errs = append(errs, errors.New("fault dispatcher is nil"))
			continue
		}
		seq, ierr := r.dispatcher.InjectFault(ctx, k.nodeName, k.deviceUID, k.faultType)
		if ierr != nil {
			errs = append(errs, fmt.Errorf("inject %s on %s/%s: %w", k.faultType, k.nodeName, k.deviceUID, ierr))
			continue
		}
		st.targets[k] = v1alpha1.AppliedFaultRecord{
			NodeName:  k.nodeName,
			DeviceUID: k.deviceUID,
			FaultType: k.faultType,
			Sequence:  seq,
			AppliedAt: now.UTC(),
		}
		summary.FaultsInjected++
	}

	for n := range matchedNodesSet {
		status.ActiveNodes = append(status.ActiveNodes, n)
	}
	sort.Strings(status.ActiveNodes)
	for _, rec := range st.targets {
		status.AppliedFaults = append(status.AppliedFaults, rec)
	}
	sort.Slice(status.AppliedFaults, func(i, j int) bool {
		if status.AppliedFaults[i].NodeName != status.AppliedFaults[j].NodeName {
			return status.AppliedFaults[i].NodeName < status.AppliedFaults[j].NodeName
		}
		return status.AppliedFaults[i].DeviceUID < status.AppliedFaults[j].DeviceUID
	})

	var cond v1alpha1.Condition
	switch {
	case len(errs) > 0:
		if len(status.AppliedFaults) > 0 {
			status.Phase = "Active"
		} else {
			status.Phase = "Pending"
		}
		cond = v1alpha1.Condition{
			Type:               "Active",
			Status:             "False",
			Reason:             "PartialDispatchError",
			Message:            errors.Join(errs...).Error(),
			LastTransitionTime: now.UTC(),
		}
	case len(status.AppliedFaults) > 0:
		status.Phase = "Active"
		cond = v1alpha1.Condition{
			Type:               "Active",
			Status:             "True",
			Reason:             "Applied",
			Message:            fmt.Sprintf("active faults: %d across %d node(s)", len(status.AppliedFaults), len(status.ActiveNodes)),
			LastTransitionTime: now.UTC(),
		}
	default:
		// P1-07: Pending with 0 applied faults MUST report Active=False, NEVER Active=True!
		status.Phase = "Pending"
		cond = v1alpha1.Condition{
			Type:               "Active",
			Status:             "False",
			Reason:             "Pending",
			Message:            "no target devices matched yet",
			LastTransitionTime: now.UTC(),
		}
	}
	status.Conditions = mergeConditions(pol.Status.Conditions, cond)
	if uerr := r.updateFaultPolicyStatusIfChanged(ctx, pol, status); uerr != nil {
		errs = append(errs, uerr)
	}
	return errors.Join(errs...)
}

func (r *Reconciler) isPolicyExpiredOrTerminalLocked(pol *v1alpha1.MockFaultPolicy, st *activePolicyState, now time.Time) bool {
	if pol.Spec.ExpiresAt != nil && !now.UTC().Before(pol.Spec.ExpiresAt.UTC()) {
		return true
	}
	if st == nil {
		return false
	}
	// If policy UID or Generation changed, prior generation's terminal/expiry state does NOT carry over (explicit reactivation!).
	sameUID := pol.Metadata.UID == "" || st.policyUID == "" || st.policyUID == pol.Metadata.UID
	sameGen := pol.Generation == 0 || st.generation == 0 || st.generation == pol.Generation
	if !sameUID || !sameGen {
		return false
	}
	if st.terminalPhase == "Expired" {
		return true
	}
	if st.expiresAt != nil && !now.UTC().Before(st.expiresAt.UTC()) {
		return true
	}
	if pol.Spec.Duration != "" && !st.activatedAt.IsZero() {
		if d, err := time.ParseDuration(pol.Spec.Duration); err == nil {
			if !now.UTC().Before(st.activatedAt.Add(d)) {
				return true
			}
		}
	}
	return false
}

func (r *Reconciler) resolvePolicyTargetsLocked(pol *v1alpha1.MockFaultPolicy, nodes []NodeRecord) map[faultTargetKey]struct{} {
	desired := make(map[faultTargetKey]struct{})
	for _, node := range nodes {
		if !pol.MatchesNode(node.Name, node.Labels) {
			continue
		}
		prof := r.rendered[node.Name]
		uids := pol.MatchDeviceUIDs(node.Name, prof)
		for _, uid := range uids {
			desired[faultTargetKey{
				nodeName:  node.Name,
				deviceUID: uid,
				faultType: pol.Spec.FaultType,
			}] = struct{}{}
		}
	}
	return desired
}

// clearTargetsIfUnownedLocked clears only targets not actively required by another policy (Codex P1-03),
// returning any targets whose clear RPC failed so they remain queued for retry (Codex P1-02).
func (r *Reconciler) clearTargetsIfUnownedLocked(
	ctx context.Context,
	targets map[faultTargetKey]v1alpha1.AppliedFaultRecord,
	releasingOwner string,
	activeOwnersByTarget map[faultTargetKey]map[string]bool,
	summary *ReconcileSummary,
) (map[faultTargetKey]v1alpha1.AppliedFaultRecord, error) {
	failed := make(map[faultTargetKey]v1alpha1.AppliedFaultRecord)
	if len(targets) == 0 || r.dispatcher == nil {
		return failed, nil
	}
	var errs []error
	for k, rec := range targets {
		// P1-03: Check if any OTHER active policy still requires this exact (node, device, faultType)!
		stillOwnedByOther := false
		for owner := range activeOwnersByTarget[k] {
			if owner != releasingOwner {
				stillOwnedByOther = true
				break
			}
		}
		if stillOwnedByOther {
			continue
		}
		if _, err := r.dispatcher.ClearFault(ctx, k.nodeName, k.deviceUID, k.faultType); err != nil {
			errs = append(errs, fmt.Errorf("clear %s on %s/%s: %w", k.faultType, k.nodeName, k.deviceUID, err))
			failed[k] = rec
			continue
		}
		summary.FaultsCleared++
	}
	return failed, errors.Join(errs...)
}

func (r *Reconciler) updatePoolStatusIfChanged(ctx context.Context, pool *v1alpha1.MockNodePool, status v1alpha1.MockNodePoolStatus) error {
	if reflect.DeepEqual(pool.Status, status) {
		return nil
	}
	return r.store.UpdateNodePoolStatus(ctx, pool, status)
}

func (r *Reconciler) updateFaultPolicyStatusIfChanged(ctx context.Context, pol *v1alpha1.MockFaultPolicy, status v1alpha1.MockFaultPolicyStatus) error {
	if reflect.DeepEqual(pol.Status, status) {
		return nil
	}
	return r.store.UpdateFaultPolicyStatus(ctx, pol, status)
}

func (r *Reconciler) buildCheckpointLocked() *ControllerCheckpoint {
	cp := &ControllerCheckpoint{
		Policies: make(map[string]PersistedPolicyState, len(r.policyState)),
	}
	for name, st := range r.policyState {
		p := PersistedPolicyState{
			PolicyUID:     st.policyUID,
			Generation:    st.generation,
			ActivatedAt:   st.activatedAt,
			ExpiresAt:     st.expiresAt,
			TerminalPhase: st.terminalPhase,
		}
		for _, rec := range st.targets {
			p.Targets = append(p.Targets, rec)
		}
		for _, rec := range st.pendingClear {
			p.PendingClearTargets = append(p.PendingClearTargets, rec)
		}
		cp.Policies[name] = p
	}
	return cp
}

func (r *Reconciler) restoreCheckpointLocked(cp *ControllerCheckpoint) {
	if cp == nil {
		return
	}
	for name, p := range cp.Policies {
		st := &activePolicyState{
			policyUID:     p.PolicyUID,
			generation:    p.Generation,
			activatedAt:   p.ActivatedAt,
			expiresAt:     p.ExpiresAt,
			terminalPhase: p.TerminalPhase,
			targets:       make(map[faultTargetKey]v1alpha1.AppliedFaultRecord, len(p.Targets)),
			pendingClear:  make(map[faultTargetKey]v1alpha1.AppliedFaultRecord, len(p.PendingClearTargets)),
		}
		for _, rec := range p.Targets {
			st.targets[faultTargetKey{nodeName: rec.NodeName, deviceUID: rec.DeviceUID, faultType: rec.FaultType}] = rec
		}
		for _, rec := range p.PendingClearTargets {
			st.pendingClear[faultTargetKey{nodeName: rec.NodeName, deviceUID: rec.DeviceUID, faultType: rec.FaultType}] = rec
		}
		r.policyState[name] = st
	}
}

func mergeConditions(prev []v1alpha1.Condition, next v1alpha1.Condition) []v1alpha1.Condition {
	// P1-07: Preserve LastTransitionTime when Status and Reason are unchanged to avoid spurious status writes!
	for _, old := range prev {
		if old.Type == next.Type && old.Status == next.Status && old.Reason == next.Reason && !old.LastTransitionTime.IsZero() {
			next.LastTransitionTime = old.LastTransitionTime
			break
		}
	}
	return []v1alpha1.Condition{next}
}

func mergeTargetMaps(a, b map[faultTargetKey]v1alpha1.AppliedFaultRecord) map[faultTargetKey]v1alpha1.AppliedFaultRecord {
	out := make(map[faultTargetKey]v1alpha1.AppliedFaultRecord, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func policyOwnerID(pol *v1alpha1.MockFaultPolicy) string {
	if pol.Metadata.UID != "" {
		return pol.Metadata.UID
	}
	return "name:" + pol.Metadata.Name
}

// --- In-Memory Store for Hermetic Tests & Local Dry-Run ---

type MemoryStore struct {
	mu           sync.Mutex
	Nodes        []NodeRecord
	Profiles     map[string]*v1alpha1.MockAcceleratorProfile
	NodePools    map[string]*v1alpha1.MockNodePool
	FaultPols    map[string]*v1alpha1.MockFaultPolicy
	ConfigMaps   map[string]*v1alpha1.MockNodeProfile // nodeName -> rendered profile
	CMRecords    map[string]ManagedConfigMapRecord    // nodeName -> ownership record
	UnmanagedCMs map[string]bool                      // nodeName -> pre-existing unmanaged CM (for P0-05 tests)
	FailUpsert   map[string]error                     // nodeName -> injected transient upsert error (for P0-04 tests)
	Checkpoint   *ControllerCheckpoint
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		Profiles:     make(map[string]*v1alpha1.MockAcceleratorProfile),
		NodePools:    make(map[string]*v1alpha1.MockNodePool),
		FaultPols:    make(map[string]*v1alpha1.MockFaultPolicy),
		ConfigMaps:   make(map[string]*v1alpha1.MockNodeProfile),
		CMRecords:    make(map[string]ManagedConfigMapRecord),
		UnmanagedCMs: make(map[string]bool),
		FailUpsert:   make(map[string]error),
	}
}

func (m *MemoryStore) ListNodes(_ context.Context) ([]NodeRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]NodeRecord, len(m.Nodes))
	copy(out, m.Nodes)
	return out, nil
}

func (m *MemoryStore) ListProfiles(_ context.Context) ([]*v1alpha1.MockAcceleratorProfile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*v1alpha1.MockAcceleratorProfile, 0, len(m.Profiles))
	for _, p := range m.Profiles {
		out = append(out, p)
	}
	return out, nil
}

func (m *MemoryStore) ListNodePools(_ context.Context) ([]*v1alpha1.MockNodePool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*v1alpha1.MockNodePool, 0, len(m.NodePools))
	for _, p := range m.NodePools {
		out = append(out, p)
	}
	return out, nil
}

func (m *MemoryStore) ListFaultPolicies(_ context.Context) ([]*v1alpha1.MockFaultPolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*v1alpha1.MockFaultPolicy, 0, len(m.FaultPols))
	for _, p := range m.FaultPols {
		out = append(out, p)
	}
	return out, nil
}

func (m *MemoryStore) UpsertNodeProfileConfigMap(_ context.Context, _, nodeName, poolName, poolUID string, prof *v1alpha1.MockNodeProfile) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.UnmanagedCMs[nodeName] {
		return fmt.Errorf("refusing to overwrite unmanaged ConfigMap for node %q", nodeName)
	}
	if err := m.FailUpsert[nodeName]; err != nil {
		return err
	}
	m.ConfigMaps[nodeName] = prof
	m.CMRecords[nodeName] = ManagedConfigMapRecord{
		Name:            NodeProfileConfigMapName(nodeName),
		NodeName:        nodeName,
		PoolName:        poolName,
		PoolUID:         poolUID,
		UID:             "cm-uid-" + nodeName,
		ResourceVersion: "1",
	}
	return nil
}

func (m *MemoryStore) DeleteNodeProfileConfigMap(_ context.Context, _ string, rec ManagedConfigMapRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.UnmanagedCMs[rec.NodeName] {
		return fmt.Errorf("refusing to delete unmanaged ConfigMap for node %q", rec.NodeName)
	}
	cur, ok := m.CMRecords[rec.NodeName]
	if !ok {
		return nil
	}
	if rec.UID != "" && cur.UID != rec.UID {
		return fmt.Errorf("precondition failed: UID mismatch for %s", rec.Name)
	}
	delete(m.ConfigMaps, rec.NodeName)
	delete(m.CMRecords, rec.NodeName)
	return nil
}

func (m *MemoryStore) ListManagedProfileConfigMaps(_ context.Context, _ string) (map[string]ManagedConfigMapRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]ManagedConfigMapRecord, len(m.CMRecords))
	for k, v := range m.CMRecords {
		out[k] = v
	}
	return out, nil
}

func (m *MemoryStore) UpdateNodePoolStatus(_ context.Context, pool *v1alpha1.MockNodePool, status v1alpha1.MockNodePoolStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.NodePools[pool.Metadata.Name]; ok {
		p.Status = status
	}
	return nil
}

func (m *MemoryStore) UpdateFaultPolicyStatus(_ context.Context, pol *v1alpha1.MockFaultPolicy, status v1alpha1.MockFaultPolicyStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.FaultPols[pol.Metadata.Name]; ok {
		p.Status = status
	}
	return nil
}

func (m *MemoryStore) LoadCheckpoint(_ context.Context, _ string) (*ControllerCheckpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Checkpoint == nil {
		return nil, nil
	}
	raw, _ := json.Marshal(m.Checkpoint)
	var cp ControllerCheckpoint
	_ = json.Unmarshal(raw, &cp)
	return &cp, nil
}

func (m *MemoryStore) SaveCheckpoint(_ context.Context, _ string, cp *ControllerCheckpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cp == nil {
		m.Checkpoint = nil
		return nil
	}
	raw, _ := json.Marshal(cp)
	var copyCP ControllerCheckpoint
	_ = json.Unmarshal(raw, &copyCP)
	m.Checkpoint = &copyCP
	return nil
}
