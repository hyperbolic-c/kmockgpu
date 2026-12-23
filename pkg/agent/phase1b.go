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

// RegisterHAMiCodec attaches a vendor HAMiCodec (e.g., NVIDIA, Ascend, MetaX, KunlunXin v2.11.1) to an accelerator group
// AND, when ClusterStore is configured, wires a unified TxCoordinator (sharing NodeAgent's single ledger.wal!)
// directly into the DevicePlugin Allocate() path with pre-commit device/health/quota validation AND crash recovery (P0-04, P0-07, P0-11)!
func (a *NodeAgent) RegisterHAMiCodec(groupName string, codec vendors.HAMiCodec) {
	a.mu.Lock()
	a.hamiCodecs[groupName] = codec
	var coord *ledger.TxCoordinator
	if a.cfg.ClusterStore != nil {
		if parser, ok := codec.(ledger.PendingParser); ok {
			coord = ledger.NewTxCoordinator(a.cfg.NodeName, a.cfg.RunRoot+"/allocations", a.cfg.ClusterStore, a.wal, a.walReplay, parser)
			// P0-07, P1-13 & P1-19: Validate canonical DeviceUID, exact group/DP ownership (never DRA!),
			// vendor ownership, health & quota BEFORE consuming Pod annotations!
			targetGroup := groupName
			coord.SetPreCommitValidator(func(entries []model.AllocationEntry) ([]model.AllocationEntry, error) {
				return a.validatePendingHAMiEntries(targetGroup, entries)
			})
			// Codex P0-04: Single transaction owner — reserve FaultEngine quota & start Scoped UDS
			// BEFORE Pod annotation consumption or WALCommitted (NO duplicate WALCommitted!).
			coord.SetCommitSurfaceHooks(
				func(ctx context.Context, set *model.AllocationSet) (string, error) {
					return a.reserveAndStartHAMiSurface(ctx, set)
				},
				func(setUID string) {
					a.rollbackHAMiSurface(setUID)
				},
			)
			a.txCoordsByRes[parser.PrimaryResourceName()] = coord
			for _, sec := range parser.SecondaryResourceNames() {
				a.txCoordsByRes[sec] = coord
			}
		}
	}
	a.mu.Unlock()

	if coord != nil {
		// P0-02/P0-07: Run crash recovery on startup/registration and sync any recovered sets!
		if _, _, rerr := coord.RecoverAfterCrash(); rerr == nil {
			for _, s := range coord.ActiveAllocationSets() {
				_, _ = a.reserveAndStartHAMiSurface(context.Background(), s)
			}
		}
	}
}

// reserveAndStartHAMiSurface atomically reserves FaultEngine quota, starts the Scoped UDS surface,
// and updates allocWatch AFTER releasing NodeAgent.mu (preventing P0-03 deadlock & P0-04 split-brain!).
func (a *NodeAgent) reserveAndStartHAMiSurface(_ context.Context, set *model.AllocationSet) (string, error) {
	if set == nil || set.UID == "" {
		return "", fmt.Errorf("allocation set required")
	}
	a.mu.Lock()
	if existing, ok := a.allocSets[set.UID]; ok && (existing.Phase == model.AllocationPhaseRunning || existing.Phase == model.AllocationPhaseBound) {
		dir := a.uds.AllocationDir(existing.UID)
		a.mu.Unlock()
		return dir, nil
	}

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
	aw := a.allocWatch
	a.mu.Unlock()

	// Codex P0-03: Update AllocWatch AFTER releasing a.mu to eliminate lock-order inversion!
	if aw != nil {
		aw.UpdateFromLedger(&cp)
	}
	a.exporter.UpdateView(a.CurrentView())
	return dir, nil
}

// rollbackHAMiSurface compensates FaultEngine quota & UDS surface if Pod annotation patch or WAL commit fails (Codex P0-04).
func (a *NodeAgent) rollbackHAMiSurface(setUID string) {
	a.mu.Lock()
	s, ok := a.allocSets[setUID]
	if !ok {
		a.mu.Unlock()
		return
	}
	cp := *s
	cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
	cp.Phase = model.AllocationPhaseFailed
	for _, e := range cp.Entries {
		_ = a.faultEngine.ReleaseAllocation(e.DeviceUID, e.MemoryBytes, e.ComputeBasisPoints)
	}
	delete(a.allocSets, setUID)
	delete(a.allocByContainer, containerAllocKey(cp.PodUID, cp.ContainerName))
	aw := a.allocWatch
	a.mu.Unlock()

	_ = a.uds.RevokeAllocationSet(setUID)
	if aw != nil {
		aw.UpdateFromLedger(&cp)
	}
	a.exporter.UpdateView(a.CurrentView())
}

// validatePendingHAMiEntries canonicalizes VendorUUID -> DeviceUID, verifies exact group + DP ownership
// (P1-19: blocks HAMi annotations from targeting DRA-owned devices even of the same vendor!),
// and checks FaultEngine health + quota availability BEFORE TxCoordinator touches Pod annotations.
func (a *NodeAgent) validatePendingHAMiEntries(groupName string, entries []model.AllocationEntry) ([]model.AllocationEntry, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.isDRAGroupLocked(groupName) {
		return nil, fmt.Errorf("group %q is governed by DRA: refusing HAMi allocation (E16)", groupName)
	}

	out := make([]model.AllocationEntry, 0, len(entries))
	pendingMem := make(map[string]uint64, len(entries))
	pendingBP := make(map[string]int64, len(entries))

	for _, e := range entries {
		if e.DeviceUID == "" && e.VendorUUID == "" {
			return nil, fmt.Errorf("empty device identifier in pending HAMi entry")
		}
		dev, ok := a.findDeviceLocked(e.DeviceUID)
		if !ok && e.VendorUUID != "" {
			dev, ok = a.findDeviceLocked(e.VendorUUID)
		}
		if !ok {
			return nil, fmt.Errorf("device %q/%q not found in node inventory", e.DeviceUID, e.VendorUUID)
		}
		// P1-19: Strictly bind device to this HAMi group (when registered by group name) AND
		// ALWAYS verify the resolved device is NOT owned by a DRA group!
		if _, isKnownGroup := a.inventories[groupName]; isKnownGroup && dev.Identity.GroupName != groupName {
			return nil, fmt.Errorf("group mismatch: device %q belongs to group %q, not HAMi group %q (E16)", dev.Identity.UID, dev.Identity.GroupName, groupName)
		}
		if a.isDRAGroupLocked(dev.Identity.GroupName) {
			return nil, fmt.Errorf("device %q is owned by DRA group %q: refusing HAMi allocation (E16)", dev.Identity.UID, dev.Identity.GroupName)
		}
		// P1-13: Strictly enforce vendor match so a forged annotation can never cross vendor boundaries!
		if e.Vendor != "" && dev.Identity.Vendor != e.Vendor {
			return nil, fmt.Errorf("vendor mismatch: entry claims %q but device %q belongs to %q", e.Vendor, dev.Identity.UID, dev.Identity.Vendor)
		}
		ds, ok := a.faultEngine.DeviceState(dev.Identity.UID)
		if !ok || !ds.Healthy || !ds.BusPresent {
			return nil, fmt.Errorf("device %q is unhealthy or bus-absent: refusing HAMi annotation consumption", dev.Identity.UID)
		}
		usedMem := ds.AllocatedMemoryBytes + ds.ReservedMemoryBytes + pendingMem[dev.Identity.UID]
		if e.MemoryBytes > ds.SchedulableMemoryBytes || usedMem > ds.SchedulableMemoryBytes-e.MemoryBytes {
			return nil, fmt.Errorf("device %q insufficient schedulable memory for HAMi allocation", dev.Identity.UID)
		}
		usedBP := ds.AllocatedComputeBP + ds.ReservedComputeBP + pendingBP[dev.Identity.UID]
		if e.ComputeBasisPoints > ds.SchedulableComputeBP || usedBP > ds.SchedulableComputeBP-e.ComputeBasisPoints {
			return nil, fmt.Errorf("device %q insufficient schedulable compute for HAMi allocation", dev.Identity.UID)
		}
		pendingMem[dev.Identity.UID] += e.MemoryBytes
		pendingBP[dev.Identity.UID] += e.ComputeBasisPoints

		e.DeviceUID = dev.Identity.UID
		e.VendorUUID = dev.Identity.VendorUUID
		e.Vendor = dev.Identity.Vendor
		out = append(out, e)
	}
	return out, nil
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
	if a.draining {
		a.mu.Unlock()
		return "", ErrAgentDraining
	}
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
		// P0-07: Write durable WALRolledBack record so WAL never retains an uncommitted phantom allocation!
		_, _ = a.wal.Append(ledger.WALRecord{
			Type:          ledger.WALRolledBack,
			TxKey:         cp.TxKey,
			AllocationSet: &cp,
			NodeName:      a.cfg.NodeName,
			PodUID:        cp.PodUID,
		})
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return "", err
	}

	a.allocSets[cp.UID] = &cp
	a.allocByContainer[containerAllocKey(cp.PodUID, cp.ContainerName)] = cp.UID
	aw := a.allocWatch
	dir := a.uds.AllocationDir(cp.UID)
	a.mu.Unlock()

	// Codex P0-03: Notify AllocWatch AFTER releasing a.mu so lock order never inverts!
	if aw != nil {
		aw.UpdateFromLedger(&cp)
	}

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
