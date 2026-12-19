package ledger

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// PodUIDResolver resolves authoritative (Namespace, PodName) -> PodUID from the Pod Informer,
// because kubelet PodResources v1 omits PodUID (architecture v2.1 §4.3 / P0-03).
type PodUIDResolver interface {
	ResolvePodUID(namespace, podName string) (podUID string, active bool)
}

// DeviceLookup resolves a raw kubelet DeviceID / VendorUUID to its canonical DeviceSpec metadata.
type DeviceLookup interface {
	LookupDevice(id string) (model.DeviceSpec, bool)
}

// MultiSourceAllocWatch reconciles allocations from multiple authoritative sources on a node:
//  1. Authoritative kmockgpu Ledger / HAMi TxCoordinator (highest precedence)
//  2. kubelet PodResources v1 (for native third-party L2 Device Plugins like ascend-device-plugin / nvidia-device-plugin),
//     strictly joined against PodUIDResolver so stale/deleted Pods never leak or forge identity!
//  3. Native Pod allocation annotations (when observed directly via Pod Informer)
type MultiSourceAllocWatch struct {
	mu           sync.RWMutex
	nodeName     string
	uidResolver  PodUIDResolver
	deviceLookup DeviceLookup

	ledgerSets      map[string]*model.AllocationSet // key: podUID|containerName
	podResourceSets map[string]*model.AllocationSet // key: podUID|containerName
	annotationSets  map[string]*model.AllocationSet // key: podUID|containerName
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
	}
}

// UpdateFromLedger records an authoritative AllocationSet from kmockgpu's Ledger/TxCoordinator.
func (w *MultiSourceAllocWatch) UpdateFromLedger(set *model.AllocationSet) {
	if set == nil || set.PodUID == "" || set.ContainerName == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	key := allocWatchKey(set.PodUID, set.ContainerName)
	if set.Phase == model.AllocationPhaseReleased || set.Phase == model.AllocationPhaseRevoked || set.Phase == model.AllocationPhaseFailed {
		delete(w.ledgerSets, key)
		return
	}
	cp := cloneAllocSet(set)
	w.ledgerSets[key] = cp
}

// IngestPodResources reconciles a full kubelet PodResources v1 snapshot into AllocationSets.
// Any observation whose (Namespace, PodName) cannot be resolved to an active PodUID via PodUIDResolver
// is strictly skipped (fail-closed: never fabricates PodUID from PodName to prevent E08 same-name inheritance!).
func (w *MultiSourceAllocWatch) IngestPodResources(observations []AllocationObservation) (resolved int, skippedUnresolved int) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.revision++
	next := make(map[string]*model.AllocationSet)

	for _, obs := range observations {
		if obs.Namespace == "" || obs.PodName == "" || obs.ContainerName == "" || len(obs.DeviceIDs) == 0 {
			continue
		}
		if w.uidResolver == nil {
			skippedUnresolved++
			continue
		}
		podUID, active := w.uidResolver.ResolvePodUID(obs.Namespace, obs.PodName)
		if !active || podUID == "" {
			skippedUnresolved++
			continue
		}

		key := allocWatchKey(podUID, obs.ContainerName)
		set, exists := next[key]
		if !exists {
			set = &model.AllocationSet{
				UID:           model.ComputeAllocationSetUID(podUID, obs.ContainerName, 1),
				NodeName:      w.nodeName,
				PodUID:        podUID,
				Namespace:     obs.Namespace,
				PodName:       obs.PodName,
				ContainerName: obs.ContainerName,
				Generation:    1,
				Phase:         model.AllocationPhaseRunning,
				Revision:      w.revision,
			}
			next[key] = set
		}

		for _, rawID := range obs.DeviceIDs {
			entry := model.AllocationEntry{
				ResourceName: obs.ResourceName,
				DeviceUID:    rawID,
				VendorUUID:   rawID,
				Source:       model.AllocationSourcePodResources,
			}
			if w.deviceLookup != nil {
				if dev, ok := w.deviceLookup.LookupDevice(rawID); ok {
					entry.Vendor = dev.Identity.Vendor
					entry.DeviceUID = dev.Identity.UID
					entry.VendorUUID = dev.Identity.VendorUUID
					entry.MemoryBytes = dev.AllocatableMemBytes
					entry.ComputeBasisPoints = dev.ComputeBasisPoints
				}
			}
			if entry.Vendor == "" {
				entry.Vendor = inferVendorFromResource(obs.ResourceName)
			}
			set.Entries = append(set.Entries, entry)
		}
		resolved++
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

// ForgetPod removes all cached observations for podUID across all sources when the Pod terminates.
func (w *MultiSourceAllocWatch) ForgetPod(podUID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	prefix := podUID + "|"
	for _, m := range []map[string]*model.AllocationSet{w.ledgerSets, w.podResourceSets, w.annotationSets} {
		for k := range m {
			if strings.HasPrefix(k, prefix) {
				delete(m, k)
			}
		}
	}
}

// ResolveContainer returns the authoritative AllocationSet for (podUID, containerName)
// honoring strict precedence: Ledger > Native Annotation > PodResources.
func (w *MultiSourceAllocWatch) ResolveContainer(podUID, containerName string) (*model.AllocationSet, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	key := allocWatchKey(podUID, containerName)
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

// MergedSnapshot returns all active container AllocationSets deduplicated by precedence.
func (w *MultiSourceAllocWatch) MergedSnapshot() []*model.AllocationSet {
	w.mu.RLock()
	defer w.mu.RUnlock()

	merged := make(map[string]*model.AllocationSet)
	for k, s := range w.podResourceSets {
		merged[k] = cloneAllocSet(s)
	}
	for k, s := range w.annotationSets {
		merged[k] = cloneAllocSet(s)
	}
	for k, s := range w.ledgerSets {
		merged[k] = cloneAllocSet(s)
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

func inferVendorFromResource(res string) model.VendorID {
	switch {
	case strings.HasPrefix(res, "nvidia.com/"):
		return model.VendorNVIDIA
	case strings.HasPrefix(res, "huawei.com/"):
		return model.VendorAscend
	case strings.HasPrefix(res, "metax-tech.com/"):
		return model.VendorMetaX
	case strings.HasPrefix(res, "kunlunxin.com/"), strings.HasPrefix(res, "baidu.com/"):
		return model.VendorKunlunXin
	default:
		return ""
	}
}
