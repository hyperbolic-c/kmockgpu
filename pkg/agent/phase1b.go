package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
)

// RegisterHAMiCodec attaches a vendor HAMiCodec (e.g., NVIDIA or Ascend v2.11.1) to an accelerator group
// AND, when ClusterStore is configured, wires a unified TxCoordinator (sharing NodeAgent's single ledger.wal!)
// directly into the DevicePlugin Allocate() path for primary AND secondary resources (P0-04, P0-11)!
func (a *NodeAgent) RegisterHAMiCodec(groupName string, codec vendors.HAMiCodec) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.hamiCodecs[groupName] = codec
	if a.cfg.ClusterStore != nil {
		if parser, ok := codec.(ledger.PendingParser); ok {
			coord := ledger.NewTxCoordinator(a.cfg.NodeName, a.cfg.RunRoot+"/allocations", a.cfg.ClusterStore, a.wal, nil, parser)
			a.txCoordsByRes[parser.PrimaryResourceName()] = coord
			for _, sec := range parser.SecondaryResourceNames() {
				a.txCoordsByRes[sec] = coord
			}
		}
	}
}

// FaultLogSink exposes the node's isolated 3-state fault log channel (E18).
func (a *NodeAgent) FaultLogSink() *fault.LogSink { return a.faultLogSink }

// OverridesStore exposes the flock-protected explicit telemetry overrides store (§4.4).
func (a *NodeAgent) OverridesStore() *state.OverridesStore { return a.overridesStore }

// InjectFault executes layered fault convergence (§5.5 / E10 / E12 / E18):
//  1. Atomically updates FaultEngine & immediately blocks new allocations on deviceUID in memory
//  2. Emits sequenced FaultEvent to per-node FaultLogSink (simulated mode = zero host /dev/kmsg writes)
//  3. Publishes updated ImmutableView: L1 DP immediately pushes Unhealthy (<1s), Unified Exporter updates,
//     and HAMi node registration annotations exclude the faulted card
//  4. Existing Pods on the faulted card remain intact in UnavailableAllocatedQuota (never double-deducting healthy cards)
func (a *NodeAgent) InjectFault(ctx context.Context, deviceUID string, ft fault.FaultType) (fault.FaultEvent, error) {
	ev, err := a.faultEngine.Inject(deviceUID, ft)
	if err != nil {
		return fault.FaultEvent{}, err
	}
	if a.faultLogSink != nil {
		if lerr := a.faultLogSink.Emit(ev); lerr != nil {
			return ev, fmt.Errorf("emit fault log: %w", lerr)
		}
	}
	if err := a.Publish(ctx); err != nil {
		return ev, err
	}
	if err := a.SyncHAMiNodeRegistration(ctx); err != nil {
		return ev, err
	}
	return ev, nil
}

// ClearFault removes an active fault, emits a clear FaultEvent, and republishes healthy capacity (E12).
func (a *NodeAgent) ClearFault(ctx context.Context, deviceUID string, ft fault.FaultType) (fault.FaultEvent, error) {
	ev, err := a.faultEngine.Clear(deviceUID, ft)
	if err != nil {
		return fault.FaultEvent{}, err
	}
	if a.faultLogSink != nil {
		if lerr := a.faultLogSink.Emit(ev); lerr != nil {
			return ev, fmt.Errorf("emit clear fault log: %w", lerr)
		}
	}
	if err := a.Publish(ctx); err != nil {
		return ev, err
	}
	if err := a.SyncHAMiNodeRegistration(ctx); err != nil {
		return ev, err
	}
	return ev, nil
}

// SyncHAMiNodeRegistration encodes and patches all registered HAMiCodec node registration & handshake annotations.
func (a *NodeAgent) SyncHAMiNodeRegistration(ctx context.Context) error {
	a.mu.Lock()
	codecs := make([]vendors.HAMiCodec, 0, len(a.hamiCodecs))
	for _, c := range a.hamiCodecs {
		codecs = append(codecs, c)
	}
	view := a.buildImmutableViewLocked()
	a.mu.Unlock()

	if len(codecs) == 0 || a.cfg.MetadataClient == nil {
		return nil
	}

	mergedAnnos := make(map[string]string)
	mergedLabels := make(map[string]string)
	now := time.Now().UTC()
	for _, c := range codecs {
		regPatch, err := c.EncodeNodeRegistration(view)
		if err != nil {
			return err
		}
		for k, v := range regPatch.SetAnnotations {
			mergedAnnos[k] = v
		}
		for k, v := range regPatch.SetLabels {
			mergedLabels[k] = v
		}
		hsPatch, err := c.EncodeHandshake(view, now)
		if err != nil {
			return err
		}
		for k, v := range hsPatch.SetAnnotations {
			mergedAnnos[k] = v
		}
	}

	a.mu.Lock()
	for k := range mergedAnnos {
		a.managedAnnos = appendUnique(a.managedAnnos, k)
	}
	for k := range mergedLabels {
		a.managedLabels = appendUnique(a.managedLabels, k)
	}
	a.mu.Unlock()

	return a.cfg.MetadataClient.PatchManagedMetadata(ctx, view.NodeName, mergedLabels, mergedAnnos)
}

// CommitHAMiAllocationSet idempotently and atomically records a sliced HAMi AllocationSet into
// the NodeAgent's authoritative Ledger, FaultEngine quota tracker, and scoped UDS/snapshot (P0-10).
func (a *NodeAgent) CommitHAMiAllocationSet(ctx context.Context, set *model.AllocationSet) (allocDir string, err error) {
	if set == nil || set.UID == "" {
		return "", fmt.Errorf("allocation set required")
	}

	a.mu.Lock()
	// Idempotency guard (P0-10): if this AllocationSet UID is already committed, return its dir without double-deduction!
	if existing, ok := a.allocSets[set.UID]; ok && existing.Phase == model.AllocationPhaseRunning {
		dir := a.uds.AllocationDir(existing.UID)
		a.mu.Unlock()
		return dir, nil
	}

	// Pre-validate all entries & build atomic FaultEngine batch BEFORE mutating any state!
	resolvedEntries := make([]model.AllocationEntry, 0, len(set.Entries))
	batch := make([]fault.AllocationItem, 0, len(set.Entries))
	for _, e := range set.Entries {
		dev, ok := a.findDeviceLocked(e.DeviceUID)
		if !ok && e.VendorUUID != "" {
			dev, ok = a.findDeviceLocked(e.VendorUUID)
		}
		if !ok {
			a.mu.Unlock()
			return "", fmt.Errorf("device %q/%q not found in node inventory", e.DeviceUID, e.VendorUUID)
		}
		batch = append(batch, fault.AllocationItem{
			DeviceUID: dev.Identity.UID,
			MemBytes:  e.MemoryBytes,
			ComputeBP: e.ComputeBasisPoints,
		})
		e.DeviceUID = dev.Identity.UID
		e.VendorUUID = dev.Identity.VendorUUID
		resolvedEntries = append(resolvedEntries, e)
	}

	if err := a.faultEngine.RecordAllocationBatch(batch); err != nil {
		a.mu.Unlock()
		return "", err
	}

	cp := *set
	cp.Entries = resolvedEntries
	cp.Phase = model.AllocationPhaseRunning

	if _, werr := a.wal.Append(ledger.WALRecord{
		Type:          ledger.WALCommitted,
		TxKey:         cp.TxKey,
		AllocationSet: &cp,
		NodeName:      a.cfg.NodeName,
		PodUID:        cp.PodUID,
	}); werr != nil {
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return "", werr
	}

	if err := a.uds.StartAllocationSurface(&cp); err != nil {
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return "", err
	}

	a.allocSets[cp.UID] = &cp
	a.allocByContainer[containerAllocKey(cp.PodUID, cp.ContainerName)] = cp.UID
	dir := a.uds.AllocationDir(cp.UID)
	a.mu.Unlock()

	if err := a.Publish(ctx); err != nil {
		return "", err
	}
	return dir, nil
}

// ProvisionEmptyView creates a strictly zero-device AllocationSet directory for Pods without GPU requests (E04).
func (a *NodeAgent) ProvisionEmptyView(podUID, containerName string) (string, error) {
	setUID := "empty-" + model.ComputeAllocationSetUID(podUID, containerName, 0)
	emptySet := &model.AllocationSet{
		UID:           setUID,
		NodeName:      a.cfg.NodeName,
		PodUID:        podUID,
		ContainerName: containerName,
		Phase:         model.AllocationPhaseRunning,
		Entries:       []model.AllocationEntry{},
		Revision:      a.CurrentView().Revision,
	}
	if err := a.uds.StartAllocationSurface(emptySet); err != nil {
		return "", err
	}
	return a.uds.AllocationDir(setUID), nil
}

func appendUnique(slice []string, item string) []string {
	for _, s := range slice {
		if s == item {
			return slice
		}
	}
	return append(slice, item)
}
