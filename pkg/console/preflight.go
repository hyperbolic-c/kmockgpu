package console

import (
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/defaults"
)

const (
	// DefaultStatusStaleThreshold marks an agent Offline if its heartbeat exceeds 3x the 30s heartbeat interval (Codex P1-23).
	DefaultStatusStaleThreshold = 90 * time.Second
	maxFutureHeartbeatSkew      = 60 * time.Second
	// Minimum possible encoded protobuf bytes for one Unhealthy kubelet Device entry (tag+len+health).
	minProtoBytesPerDevice uint64 = 16
)

// PreflightCheck reports the outcome of one validation gate in the 5-step preflight engine.
type PreflightCheck struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

// NodeConflict identifies a node matched by multiple active MockNodePools.
type NodeConflict struct {
	NodeName string   `json:"nodeName"`
	Pools    []string `json:"pools"`
}

// PreflightResult is the structured Dry-Run / pre-mutation validation report returned to UI & API callers.
type PreflightResult struct {
	OK                  bool                    `json:"ok"`
	StatusCode          int                     `json:"statusCode"` // 200 | 409 | 422
	Checks              []PreflightCheck        `json:"checks"`
	WorstCaseProtoBytes int                     `json:"worstCaseProtoBytes"`
	BudgetLimitBytes    int                     `json:"budgetLimitBytes"`
	MatchedNodes        []string                `json:"matchedNodes,omitempty"`
	ConflictedNodes     []NodeConflict          `json:"conflictedNodes,omitempty"`
	BlockingPods        []agent.BlockingPodInfo `json:"blockingPods,omitempty"`
	RequiresDrain       bool                    `json:"requiresDrain"`
}

// PreflightOptions controls preflight evaluation scope.
type PreflightOptions struct {
	Now                     time.Time
	StaleThreshold          time.Duration
	AdditionalAffectedNodes []string // e.g., nodes previously matched by a shrinking/deleted pool (Codex P1-16)
	RemovingPoolName        string   // pool being deleted (omitted from candidate overlap set)
	RemovingNodeName        string   // single node being cleared back to Idle
	CheckCapabilitiesOnAll  bool     // also validate capabilities on AdditionalAffectedNodes (shared Profile PUT)
	RequireOnlineStatus     bool     // fail closed when target node has missing or stale agent status (Codex P1-15)
}

// IsStatusFresh checks whether a NodeStatusDoc carries a fresh, non-future heartbeat (Codex P1-23).
func IsStatusFresh(st agent.NodeStatusDoc, now time.Time, threshold time.Duration) bool {
	if threshold <= 0 {
		threshold = DefaultStatusStaleThreshold
	}
	hb := st.HeartbeatAt
	if hb.IsZero() {
		hb = st.UpdatedAt
	}
	if hb.IsZero() {
		return false
	}
	if hb.After(now.Add(maxFutureHeartbeatSkew)) {
		return false
	}
	return now.Sub(hb) <= threshold
}

// EstimateProfileWorstCaseProtoBytes calculates the exact worst-case ListAndWatch protobuf size using
// overflow-checked fast-reject guards (Codex P0-07) and actual runtime vendor ResourceProvider projections (Codex P1-21, P1-22).
func EstimateProfileWorstCaseProtoBytes(prof *v1alpha1.MockNodeProfile) (int, int, error) {
	if prof == nil {
		return 0, l1.DefaultSafeListAndWatchBudget, fmt.Errorf("profile is nil")
	}

	budgetLimit := l1.DefaultSafeListAndWatchBudget
	// Step 1 (Codex P0-07): Checked integer fast-reject BEFORE allocating any inventory or device ID slices!
	for _, g := range prof.Spec.AcceleratorGroups {
		limit := g.Resources.Registration.MaxListAndWatchBytes
		if limit <= 0 {
			limit = l1.DefaultSafeListAndWatchBudget
		}
		if limit < budgetLimit {
			budgetLimit = limit
		}
		if g.Count < 0 {
			return 0, limit, fmt.Errorf("group %q has negative count %d", g.Name, g.Count)
		}
		memBytes := g.Resources.Allocatable.MemoryBytes
		if memBytes == 0 {
			memBytes = g.Resources.Physical.MemoryBytes
		}
		factor := uint64(g.Resources.Registration.MemoryFactor)
		if factor == 0 {
			factor = 1
		}
		// Guard virtual MiB unit count against overflow & unbounded heap allocation (Ascend/Kunlun HAMi).
		if g.HAMi != nil && g.HAMi.Enabled && (g.Vendor == model.VendorAscend || g.Vendor == model.VendorKunlunXin) {
			memMiB := memBytes / (1024 * 1024)
			perCardUnits := (memMiB + factor - 1) / factor
			hi, totalUnits := bits.Mul64(uint64(g.Count), perCardUnits)
			maxPossibleUnits := uint64(limit) / minProtoBytesPerDevice
			if hi != 0 || totalUnits > maxPossibleUnits {
				estBytes := uint64(limit) + 1
				if hi == 0 {
					hi2, prod := bits.Mul64(totalUnits, minProtoBytesPerDevice)
					if hi2 == 0 {
						estBytes = prod
					}
				}
				return int(estBytes), limit, fmt.Errorf(
					"group %q virtual memory projection (%d units, factor=%d) exceeds ListAndWatch budget %d bytes (increase memoryFactor)",
					g.Name, totalUnits, factor, limit)
			}
		}
		// Guard MetaX sGPU GiB memory units against extreme memoryBytes DoS.
		if g.HAMi != nil && g.HAMi.Enabled && g.Vendor == model.VendorMetaX {
			memGiB := memBytes / (1024 * 1024 * 1024)
			hi, totalGiB := bits.Mul64(uint64(g.Count), memGiB)
			if hi != 0 || totalGiB > uint64(limit)/minProtoBytesPerDevice {
				return limit + 1, limit, fmt.Errorf(
					"group %q MetaX vmemory projection exceeds ListAndWatch budget %d bytes", g.Name, limit)
			}
		}
	}

	// Step 2 (Codex P1-21, P1-22): Project exact runtime ResourceSpecs using real vendor plugins!
	tmpDir, err := os.MkdirTemp("", "kmock-preflight-*")
	if err != nil {
		return 0, budgetLimit, fmt.Errorf("create preflight temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	idStore, err := model.OpenInventoryIDStore(filepath.Join(tmpDir, "ids.json"))
	if err != nil {
		return 0, budgetLimit, err
	}
	reg := defaults.NewDefaultRegistry()
	nodeMeta := model.NodeMeta{NodeName: "preflight-node"}
	groups := make(map[string]model.Inventory, len(prof.Spec.AcceleratorGroups))
	byUID := make(map[string]model.DeviceSpec)
	for _, g := range prof.Spec.AcceleratorGroups {
		vp, ok := reg.Get(g.Vendor)
		if !ok {
			return 0, budgetLimit, fmt.Errorf("vendor plugin %q not registered", g.Vendor)
		}
		inv, err := vp.BuildInventory(nodeMeta, g, idStore)
		if err != nil {
			return 0, budgetLimit, fmt.Errorf("group %q inventory projection: %w", g.Name, err)
		}
		groups[g.Name] = inv
		for _, d := range inv.Devices {
			byUID[d.Identity.UID] = d
		}
	}

	view := model.ImmutableView{
		NodeName:     nodeMeta.NodeName,
		Groups:       groups,
		DevicesByUID: byUID,
	}

	maxBytes := 0
	for _, vp := range reg.All() {
		rp, ok := vp.(model.ResourceProvider)
		if !ok {
			continue
		}
		specs, err := rp.BuildResources(view)
		if err != nil {
			return maxBytes, budgetLimit, err
		}
		for _, rs := range specs {
			ids := make([]string, len(rs.Devices))
			for i, d := range rs.Devices {
				ids[i] = d.KubeletDevID
			}
			sz := l1.WorstCaseProtoSize(ids, rs.IncludeTopology)
			if sz > maxBytes {
				maxBytes = sz
			}
			limit := rs.MaxListAndWatchBytes
			if limit <= 0 {
				limit = budgetLimit
			}
			if err := l1.ValidateBudget(sz, limit); err != nil {
				return maxBytes, limit, fmt.Errorf("resource %q (%d units): %w", rs.ResourceName, len(ids), err)
			}
		}
	}
	return maxBytes, budgetLimit, nil
}

// RunPreflight executes the 5-step preflight validation for a proposed profile + pool mutation against live cluster state.
func RunPreflight(
	proposedProfile *v1alpha1.MockAcceleratorProfile,
	proposedPool *v1alpha1.MockNodePool,
	allPools []*v1alpha1.MockNodePool,
	nodes []KubeNodeInfo,
	statuses map[string]agent.NodeStatusDoc,
	opts PreflightOptions,
) PreflightResult {
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	staleThreshold := opts.StaleThreshold
	if staleThreshold <= 0 {
		staleThreshold = DefaultStatusStaleThreshold
	}

	res := PreflightResult{
		OK:               true,
		StatusCode:       200,
		BudgetLimitBytes: l1.DefaultSafeListAndWatchBudget,
	}

	// Step 1: Schema & OwnershipPlan validation
	if proposedProfile != nil {
		proposedProfile.ApplyDefaults()
		if err := proposedProfile.Validate(); err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "schema",
				Passed:  false,
				Code:    "INVALID_PROFILE",
				Message: err.Error(),
			})
			return res
		}
	}
	if proposedPool != nil {
		if err := proposedPool.Validate(); err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "schema",
				Passed:  false,
				Code:    "INVALID_POOL",
				Message: err.Error(),
			})
			return res
		}
	}
	res.Checks = append(res.Checks, PreflightCheck{
		Name:    "schema",
		Passed:  true,
		Message: "Schema and OwnershipPlan validation passed",
	})

	// Step 2: Checked + runtime-projected worst-case proto.Size() budget check
	if proposedProfile != nil {
		nodeProf := &v1alpha1.MockNodeProfile{
			APIVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindProfile,
			Metadata:   proposedProfile.Metadata,
			Spec:       proposedProfile.Spec,
		}
		maxBytes, limit, err := EstimateProfileWorstCaseProtoBytes(nodeProf)
		res.WorstCaseProtoBytes = maxBytes
		res.BudgetLimitBytes = limit
		if err != nil {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "proto_budget",
				Passed:  false,
				Code:    "BUDGET_EXCEEDED",
				Message: err.Error(),
			})
		} else {
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "proto_budget",
				Passed:  true,
				Message: fmt.Sprintf("Worst-case ListAndWatch size %d bytes <= budget %d bytes", maxBytes, limit),
			})
		}
	}

	// Build candidate active pool set.
	candidatePools := make([]*v1alpha1.MockNodePool, 0, len(allPools)+1)
	replaced := false
	for _, p := range allPools {
		if proposedPool != nil && p.Metadata.Name == proposedPool.Metadata.Name {
			candidatePools = append(candidatePools, proposedPool)
			replaced = true
			continue
		}
		if opts.RemovingPoolName != "" && p.Metadata.Name == opts.RemovingPoolName {
			continue
		}
		candidatePools = append(candidatePools, p)
	}
	if proposedPool != nil && !replaced {
		candidatePools = append(candidatePools, proposedPool)
	}

	// Step 3: NodePool overlap conflict check (scoped strictly to proposedPool or affected nodes; Codex P2-01).
	matchesByNode := make(map[string][]string)
	matchedSet := make(map[string]bool)
	for _, n := range nodes {
		for _, p := range candidatePools {
			if p.Spec.Paused {
				continue
			}
			if p.MatchesNode(n.Labels) {
				matchesByNode[n.Name] = append(matchesByNode[n.Name], p.Metadata.Name)
				if proposedPool != nil && p.Metadata.Name == proposedPool.Metadata.Name {
					matchedSet[n.Name] = true
				}
			}
		}
	}

	affectedSet := make(map[string]bool, len(matchedSet)+len(opts.AdditionalAffectedNodes)+1)
	for n := range matchedSet {
		affectedSet[n] = true
	}
	for _, n := range opts.AdditionalAffectedNodes {
		if n != "" {
			affectedSet[n] = true
		}
	}
	if opts.RemovingNodeName != "" {
		affectedSet[opts.RemovingNodeName] = true
	}

	matchedNodes := make([]string, 0, len(matchedSet))
	for n := range matchedSet {
		matchedNodes = append(matchedNodes, n)
	}
	sort.Strings(matchedNodes)
	res.MatchedNodes = matchedNodes

	affectedNodes := make([]string, 0, len(affectedSet))
	for n := range affectedSet {
		affectedNodes = append(affectedNodes, n)
	}
	sort.Strings(affectedNodes)

	if proposedPool != nil {
		for _, n := range nodes {
			owners := matchesByNode[n.Name]
			if len(owners) > 1 {
				sort.Strings(owners)
				involved := false
				for _, o := range owners {
					if o == proposedPool.Metadata.Name {
						involved = true
						break
					}
				}
				if involved {
					res.ConflictedNodes = append(res.ConflictedNodes, NodeConflict{
						NodeName: n.Name,
						Pools:    owners,
					})
				}
			}
		}
	}
	if len(res.ConflictedNodes) > 0 {
		res.OK = false
		if res.StatusCode == 200 {
			res.StatusCode = 409
		}
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "pool_overlap",
			Passed:  false,
			Code:    "NODE_POOL_CONFLICT",
			Message: fmt.Sprintf("node overlap detected on %d node(s)", len(res.ConflictedNodes)),
		})
	} else {
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "pool_overlap",
			Passed:  true,
			Message: fmt.Sprintf("No pool overlap conflicts (%d target node(s) affected)", len(affectedNodes)),
		})
	}

	// Step 4: Target node capability, freshness & external plugin conflict check (Codex P1-01, P1-15, P1-23).
	capTargets := matchedNodes
	if opts.CheckCapabilitiesOnAll {
		capTargets = affectedNodes
	}
	if proposedProfile != nil && len(capTargets) > 0 {
		var capErrs []string
		needsL2 := false
		needsDRA := false
		needsHAMi := false
		kmockResources := make(map[string]bool)
		for _, g := range proposedProfile.Spec.AcceleratorGroups {
			if g.Fidelity == ownership.FidelityL2 {
				needsL2 = true
			}
			if dra.GroupUsesDRA(g) {
				needsDRA = true
			}
			if g.HAMi != nil && g.HAMi.Enabled {
				needsHAMi = true
			}
			for _, r := range g.OwnershipPlan.Resources {
				if r.Publisher == ownership.PublisherKmockGPU {
					kmockResources[r.ResourceName] = true
				}
			}
		}
		for _, nodeName := range capTargets {
			st, hasStatus := statuses[nodeName]
			if !hasStatus || !IsStatusFresh(st, now, staleThreshold) {
				if opts.RequireOnlineStatus {
					capErrs = append(capErrs, fmt.Sprintf("node %q agent status is missing or stale (fail-closed)", nodeName))
				}
				continue
			}
			if needsL2 && !st.Capabilities.L2Supported {
				reason := st.Capabilities.L2RejectReason
				if reason == "" {
					reason = "NRI socket unavailable on node"
				}
				capErrs = append(capErrs, fmt.Sprintf("node %q does not support L2 fidelity: %s", nodeName, reason))
			}
			if needsDRA && !st.Capabilities.DRAEnabled {
				capErrs = append(capErrs, fmt.Sprintf("node %q agent does not have DRA enabled (--enable-dra=true)", nodeName))
			}
			if needsHAMi && !st.Capabilities.HAMiSupported {
				capErrs = append(capErrs, fmt.Sprintf("node %q agent does not have HAMi Pod coordination enabled (rbac.l1bHAMiEnabled=true)", nodeName))
			}
			for _, extRes := range st.Capabilities.ObservedExternalPlugins {
				if kmockResources[extRes] {
					capErrs = append(capErrs, fmt.Sprintf("node %q already has external plugin publishing %q (E02 conflict)", nodeName, extRes))
				}
			}
		}
		if len(capErrs) > 0 {
			res.OK = false
			res.StatusCode = 422
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "node_capabilities",
				Passed:  false,
				Code:    "CAPABILITY_UNSUPPORTED",
				Message: strings.Join(capErrs, "; "),
			})
		} else {
			res.Checks = append(res.Checks, PreflightCheck{
				Name:    "node_capabilities",
				Passed:  true,
				Message: "All target nodes satisfy fidelity, HAMi, DRA, and external-plugin checks",
			})
		}
	}

	// Step 5: Active GPU Pod allocation guard across ALL affected nodes (old ∪ new; Codex P1-16).
	for _, nodeName := range affectedNodes {
		st, hasStatus := statuses[nodeName]
		if !hasStatus {
			continue
		}
		for _, alloc := range st.Allocations {
			if alloc.Phase == model.AllocationPhaseReleased || alloc.Phase == model.AllocationPhaseRevoked || alloc.Phase == model.AllocationPhaseFailed {
				continue
			}
			devs := make([]string, 0, len(alloc.Entries))
			for _, e := range alloc.Entries {
				devs = append(devs, e.DeviceUID)
			}
			res.BlockingPods = append(res.BlockingPods, agent.BlockingPodInfo{
				PodUID:        alloc.PodUID,
				Namespace:     alloc.Namespace,
				PodName:       alloc.PodName,
				ContainerName: alloc.ContainerName,
				Source:        alloc.Source,
				Devices:       devs,
			})
		}
		for _, bp := range st.BlockingPods {
			dup := false
			for _, existing := range res.BlockingPods {
				if existing.PodUID == bp.PodUID && existing.ContainerName == bp.ContainerName {
					dup = true
					break
				}
			}
			if !dup {
				res.BlockingPods = append(res.BlockingPods, bp)
			}
		}
	}
	if len(res.BlockingPods) > 0 {
		res.OK = false
		res.RequiresDrain = true
		if res.StatusCode == 200 {
			res.StatusCode = 409
		}
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "active_allocations",
			Passed:  false,
			Code:    "ACTIVE_ALLOCATIONS_BLOCKING",
			Message: fmt.Sprintf("%d active GPU Pod allocation(s) must be drained before mutating node GPU configuration", len(res.BlockingPods)),
		})
	} else {
		res.Checks = append(res.Checks, PreflightCheck{
			Name:    "active_allocations",
			Passed:  true,
			Message: "No active GPU Pod allocations blocking configuration change",
		})
	}

	return res
}
