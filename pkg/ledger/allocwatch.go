package ledger

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// PodUIDResolver resolves authoritative (Namespace, PodName) -> PodUID from the Pod Informer,
// because kubelet PodResources v1 omits PodUID (architecture v2.1 §4.3 / P0-03).
type PodUIDResolver interface {
	ResolvePodUID(namespace, podName string) (podUID string, active bool)
}

// PodCreationResolver optionally supplies the live Pod's CreationTimestamp so stale PodResources
// observations from a deleted same-name Pod are never inherited by a recreated Pod (E08 / P1-14).
type PodCreationResolver interface {
	ResolvePodCreatedAt(podUID string) (time.Time, bool)
}

// DeviceLookup resolves a raw kubelet DeviceID / VendorUUID to its canonical DeviceSpec metadata.
type DeviceLookup interface {
	LookupDevice(id string) (model.DeviceSpec, bool)
}

// MultiSourceAllocWatch reconciles allocations from multiple authoritative sources on a node (P1-14):
//  1. Authoritative kmockgpu Ledger / HAMi TxCoordinator (highest precedence + durable revocation tombstones)
//  2. Native Pod allocation annotations (when observed directly via Pod Informer)
//  3. kubelet PodResources v1 (for native third-party L2 Device Plugins), strictly joined against
//     PodUIDResolver + monotonic ObservedAt + Pod CreationTimestamp (zero same-name inheritance!).
type MultiSourceAllocWatch struct {
	mu           sync.RWMutex
	nodeName     string
	uidResolver  PodUIDResolver
	deviceLookup DeviceLookup

	ledgerSets      map[string]*model.AllocationSet // key: podUID|containerName
	podResourceSets map[string]*model.AllocationSet // key: podUID|containerName
	annotationSets  map[string]*model.AllocationSet // key: podUID|containerName
	revokedKeys     map[string]time.Time            // P1-14: durable tombstones preventing stale source resurrection!
	revokedPods     map[string]time.Time            // P1-14: pod-level tombstones
	lastPodResTime  time.Time                       // P1-14: monotonic watermark preventing out-of-order overwrite!
	revision        uint64
}

// NewMultiSourceAllocWatch creates a multi-source allocation aggregator for nodeName.
func NewMultiSourceAllocWatch(nodeName string, resolver PodUIDResolver, lookup DeviceLookup) *MultiSourceAllocWatch {
	return &MultiSourceAllocWatch{
		nodeName:        nodeName,
		uidResolver:     resolver,
		deviceLookup:    lookup,
		ledgerSets:      make(map[string]*model.AllocationSet),
		podResourceSets: make(map[string]*model.AllocationSet),
		annotationSets:  make(map[string]*model.AllocationSet),
		revokedKeys:     make(map[string]time.Time),
		revokedPods:     make(map[string]time.Time),
	}
}

// UpdateFromLedger records an authoritative AllocationSet from kmockgpu's Ledger/TxCoordinator.
// On Revoked/Released/Failed, records a tombstone AND purges lower-precedence caches so revoked
// authorizations can NEVER resurrect from lagging PodResources or stale annotations (P1-14 / R09)!
func (w *MultiSourceAllocWatch) UpdateFromLedger(set *model.AllocationSet) {
	if set == nil || set.PodUID == "" || set.ContainerName == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	key := allocWatchKey(set.PodUID, set.ContainerName)
	if set.Phase == model.AllocationPhaseReleased || set.Phase == model.AllocationPhaseRevoked || set.Phase == model.AllocationPhaseFailed {
		delete(w.ledgerSets, key)
		delete(w.annotationSets, key)
		delete(w.podResourceSets, key)
		w.revokedKeys[key] = time.Now().UTC()
		return
	}
	delete(w.revokedKeys, key)
	w.ledgerSets[key] = cloneAllocSet(set)
}

type resolvedObs struct {
	podUID        string
	namespace     string
	podName       string
	containerName string
	resourceName  string
	devices       []model.DeviceSpec // Resolved OUTSIDE w.mu to prevent lock-order inversion with NodeAgent.mu (Codex P0-03)
	observedAt    time.Time
}

// IngestPodResources reconciles a full kubelet PodResources v1 snapshot into AllocationSets.
//   - Calls external PodUIDResolver OUTSIDE the write lock (P1-14)
//   - Enforces monotonic ObservedAt ordering (older out-of-order snapshots rejected!)
//   - Rejects observations older than a recreated same-name Pod's CreationTimestamp (E08)
//   - Skips revoked containers/pods (tombstones prevent resurrection!)
//   - Skips secondary memory/core extended resources so physical cards are never double-counted!
func (w *MultiSourceAllocWatch) IngestPodResources(observations []AllocationObservation) (resolved int, skippedUnresolved int) {
	var batchMaxTime time.Time
	for _, obs := range observations {
		if obs.ObservedAt.After(batchMaxTime) {
			batchMaxTime = obs.ObservedAt
		}
	}

	// Resolve PodUIDs outside w.mu.Lock() to prevent lock-inversion with informer callbacks (P1-14).
	resolver := w.uidResolver
	lookup := w.deviceLookup
	var creationRes PodCreationResolver
	if cr, ok := resolver.(PodCreationResolver); ok {
		creationRes = cr
	}

	preResolved := make([]resolvedObs, 0, len(observations))
	for _, obs := range observations {
		if obs.Namespace == "" || obs.PodName == "" || obs.ContainerName == "" || len(obs.DeviceIDs) == 0 {
			continue
		}
		if isSecondaryResource(obs.ResourceName) {
			// Avoid double-counting full physical card capacity from secondary vcore/vmemory resources!
			continue
		}
		if resolver == nil {
			skippedUnresolved++
			continue
		}
		podUID, active := resolver.ResolvePodUID(obs.Namespace, obs.PodName)
		if !active || podUID == "" {
			skippedUnresolved++
			continue
		}
		if creationRes != nil && !obs.ObservedAt.IsZero() {
			if createdAt, ok := creationRes.ResolvePodCreatedAt(podUID); ok && obs.ObservedAt.Before(createdAt) {
				// Stale observation from an earlier deleted Pod with the same name (E08 / P1-14)!
				skippedUnresolved++
				continue
			}
		}
		// Resolve all DeviceSpecs BEFORE acquiring w.mu.Lock() to prevent lock-order inversion with NodeAgent.mu (Codex P0-03)!
		var resolvedDevs []model.DeviceSpec
		if lookup != nil {
			seenDev := make(map[string]bool, len(obs.DeviceIDs))
			for _, rawID := range obs.DeviceIDs {
				dev, ok := lookup.LookupDevice(rawID)
				if !ok || seenDev[dev.Identity.UID] {
					continue
				}
				seenDev[dev.Identity.UID] = true
				resolvedDevs = append(resolvedDevs, dev)
			}
		}
		preResolved = append(preResolved, resolvedObs{
			podUID:        podUID,
			namespace:     obs.Namespace,
			podName:       obs.PodName,
			containerName: obs.ContainerName,
			resourceName:  obs.ResourceName,
			devices:       resolvedDevs,
			observedAt:    obs.ObservedAt,
		})
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// P1-14: Reject out-of-order older PodResources snapshots!
	if !batchMaxTime.IsZero() && !w.lastPodResTime.IsZero() && batchMaxTime.Before(w.lastPodResTime) {
		return 0, len(observations)
	}
	if !batchMaxTime.IsZero() {
		w.lastPodResTime = batchMaxTime
	}

	w.revision++
	next := make(map[string]*model.AllocationSet)

	for _, r := range preResolved {
		key := allocWatchKey(r.podUID, r.containerName)
		if _, deadPod := w.revokedPods[r.podUID]; deadPod {
			skippedUnresolved++
			continue
		}
		if _, deadKey := w.revokedKeys[key]; deadKey {
			skippedUnresolved++
			continue
		}

		set, exists := next[key]
		if !exists {
			set = &model.AllocationSet{
				UID:           model.ComputeAllocationSetUID(r.podUID, r.containerName, 1),
				NodeName:      w.nodeName,
				PodUID:        r.podUID,
				Namespace:     r.namespace,
				PodName:       r.podName,
				ContainerName: r.containerName,
				Generation:    1,
				Phase:         model.AllocationPhaseRunning,
				Revision:      w.revision,
			}
			next[key] = set
		}

		seenDev := make(map[string]bool)
		for _, e := range set.Entries {
			seenDev[e.DeviceUID] = true
		}

		for _, dev := range r.devices {
			if seenDev[dev.Identity.UID] {
				continue
			}
			seenDev[dev.Identity.UID] = true
			set.Entries = append(set.Entries, model.AllocationEntry{
				Vendor:             dev.Identity.Vendor,
				ResourceName:       r.resourceName,
				DeviceUID:          dev.Identity.UID,
				VendorUUID:         dev.Identity.VendorUUID,
				MemoryBytes:        dev.AllocatableMemBytes,
				ComputeBasisPoints: dev.ComputeBasisPoints,
				Source:             model.AllocationSourcePodResources,
			})
		}
		if len(set.Entries) > 0 {
			resolved++
		} else {
			delete(next, key)
			skippedUnresolved++
		}
	}

	w.podResourceSets = next
	return resolved, skippedUnresolved
}

// UpdateFromAnnotation records an allocation observed from a native vendor Pod annotation.
func (w *MultiSourceAllocWatch) UpdateFromAnnotation(podUID, namespace, podName, containerName string, entries []model.AllocationEntry) {
	if podUID == "" || containerName == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	key := allocWatchKey(podUID, containerName)
	if _, deadPod := w.revokedPods[podUID]; deadPod {
		return
	}
	if _, deadKey := w.revokedKeys[key]; deadKey {
		return
	}
	if len(entries) == 0 {
		delete(w.annotationSets, key)
		return
	}
	w.revision++
	w.annotationSets[key] = &model.AllocationSet{
		UID:           model.ComputeAllocationSetUID(podUID, containerName, 1),
		NodeName:      w.nodeName,
		PodUID:        podUID,
		Namespace:     namespace,
		PodName:       podName,
		ContainerName: containerName,
		Generation:    1,
		Entries:       append([]model.AllocationEntry(nil), entries...),
		Phase:         model.AllocationPhaseBound,
		Revision:      w.revision,
	}
}

// ForgetPod records a pod-level tombstone and removes all cached observations across all sources (P1-14).
func (w *MultiSourceAllocWatch) ForgetPod(podUID string) {
	if podUID == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.revokedPods[podUID] = time.Now().UTC()
	prefix := podUID + "|"
	for _, m := range []map[string]*model.AllocationSet{w.ledgerSets, w.podResourceSets, w.annotationSets} {
		for k := range m {
			if strings.HasPrefix(k, prefix) {
				delete(m, k)
				w.revokedKeys[k] = time.Now().UTC()
			}
		}
	}
}

// ResolveContainer returns the authoritative AllocationSet for (podUID, containerName)
// honoring tombstones AND strict precedence: Ledger > Native Annotation > PodResources (P1-14).
func (w *MultiSourceAllocWatch) ResolveContainer(podUID, containerName string) (*model.AllocationSet, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if _, deadPod := w.revokedPods[podUID]; deadPod {
		return nil, false
	}
	key := allocWatchKey(podUID, containerName)
	if _, deadKey := w.revokedKeys[key]; deadKey {
		return nil, false
	}
	if s, ok := w.ledgerSets[key]; ok {
		return cloneAllocSet(s), true
	}
	if s, ok := w.annotationSets[key]; ok {
		return cloneAllocSet(s), true
	}
	if s, ok := w.podResourceSets[key]; ok {
		return cloneAllocSet(s), true
	}
	return nil, false
}

// MergedSnapshot returns all active non-revoked container AllocationSets deduplicated by precedence.
func (w *MultiSourceAllocWatch) MergedSnapshot() []*model.AllocationSet {
	w.mu.RLock()
	defer w.mu.RUnlock()

	merged := make(map[string]*model.AllocationSet)
	for k, s := range w.podResourceSets {
		if _, dead := w.revokedKeys[k]; !dead {
			merged[k] = cloneAllocSet(s)
		}
	}
	for k, s := range w.annotationSets {
		if _, dead := w.revokedKeys[k]; !dead {
			merged[k] = cloneAllocSet(s)
		}
	}
	for k, s := range w.ledgerSets {
		if _, dead := w.revokedKeys[k]; !dead {
			merged[k] = cloneAllocSet(s)
		}
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*model.AllocationSet, 0, len(keys))
	for _, k := range keys {
		out = append(out, merged[k])
	}
	return out
}

func allocWatchKey(podUID, containerName string) string {
	return fmt.Sprintf("%s|%s", podUID, containerName)
}

func cloneAllocSet(s *model.AllocationSet) *model.AllocationSet {
	cp := *s
	cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
	return &cp
}

func isSecondaryResource(res string) bool {
	return strings.HasSuffix(res, "-memory") ||
		strings.HasSuffix(res, "-core") ||
		strings.HasSuffix(res, "gpumem") ||
		strings.HasSuffix(res, "gpucores") ||
		strings.HasSuffix(res, "gpumem-percentage") ||
		strings.HasSuffix(res, "/vcore") ||
		strings.HasSuffix(res, "/vmemory")
}
