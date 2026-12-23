package agent

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// draSurface publishes ResourceSlices and hosts kubelet DRAPluginServer gRPC sockets
// for all accelerator groups configured with allocationEngine=dra (Phase 3 / E16).
type draSurface struct {
	agent      *NodeAgent
	sliceStore dra.SliceStore
	claimStore dra.ClaimStore
	pluginRoot string
	regDir     string
	cdiDir     string
	keyPath    string

	mu           sync.Mutex
	genSeeded    bool
	generation   int64
	plugins      map[string]*dra.PluginServer // driverName -> PluginServer
	cdiMgr       *dra.ClaimCDIManager
	authDevIndex map[dra.DevicePoolKey]model.DeviceSpec // authoritative <driver,pool,devName> index (P0-08)
}

func (s *draSurface) Name() string        { return "dra" }
func (s *draSurface) Stage() SurfaceStage { return StagePublish }

func (s *draSurface) Apply(ctx context.Context, view model.ImmutableView) error {
	s.mu.Lock()
	if s.plugins == nil {
		s.plugins = make(map[string]*dra.PluginServer)
	}
	if s.cdiMgr == nil {
		cdiDir := s.cdiDir
		if cdiDir == "" {
			cdiDir = filepath.Join(s.agent.cfg.RunRoot, "cdi")
		}
		mgr, err := dra.NewClaimCDIManager(cdiDir, s.keyPath, 5*time.Minute)
		if err != nil {
			s.mu.Unlock()
			return fmt.Errorf("init DRA ClaimCDIManager: %w", err)
		}
		s.cdiMgr = mgr
	}

	// P1-17: Initialize generation from existing cluster ResourceSlices on first Apply after restart
	// so Pool.Generation NEVER regresses below a prior generation!
	if !s.genSeeded && s.sliceStore != nil {
		if existing, err := s.sliceStore.ListNodeSlices(ctx, s.agent.cfg.NodeName); err == nil {
			for _, sl := range existing {
				if sl.Spec.Pool.Generation > s.generation {
					s.generation = sl.Spec.Pool.Generation
				}
			}
		}
		s.genSeeded = true
	}

	// P0-08: Refresh authoritative <driver, pool, deviceName> index covering ONLY DRA-owned devices!
	s.authDevIndex = dra.BuildAuthoritativeDeviceIndex(s.agent.cfg.NodeName, s.agent.cfg.Profile.Spec.AcceleratorGroups, view)

	// Start a DRA PluginServer for each active DRA driver (with rollback on partial startup failure! P1-15).
	drivers := make(map[string]bool)
	for _, g := range s.agent.cfg.Profile.Spec.AcceleratorGroups {
		if dra.GroupUsesDRA(g) {
			drivers[dra.GroupDriverName(g)] = true
		}
	}
	driverNames := make([]string, 0, len(drivers))
	for d := range drivers {
		driverNames = append(driverNames, d)
	}
	sort.Strings(driverNames)

	var newlyStarted []*dra.PluginServer
	for _, drv := range driverNames {
		if _, exists := s.plugins[drv]; exists {
			continue
		}
		pluginDir := filepath.Join(s.pluginRoot, drv)
		srv, err := dra.NewPluginServer(dra.PluginConfig{
			NodeName:   s.agent.cfg.NodeName,
			DriverName: drv,
			PluginDir:  pluginDir,
			RegDir:     s.regDir,
			Claims:     s.claimStore,
			Hooks:      s.agent,
			CDIManager: s.cdiMgr,
		})
		if err != nil {
			for _, p := range newlyStarted {
				_ = p.Stop()
				delete(s.plugins, p.DriverName())
			}
			s.mu.Unlock()
			return fmt.Errorf("create DRA plugin server %s: %w", drv, err)
		}
		// Seed monotonic claim generations AND reconstruct active prepared claims from WAL (P0-09, P0-13, P1-12).
		s.seedGenerationsFromWAL(srv, drv)
		if err := s.restorePreparedClaimsFromActiveSets(srv, drv); err != nil {
			for _, p := range newlyStarted {
				_ = p.Stop()
				delete(s.plugins, p.DriverName())
			}
			s.mu.Unlock()
			return fmt.Errorf("restore prepared DRA claims for %s: %w", drv, err)
		}
		if err := srv.Start(); err != nil {
			for _, p := range newlyStarted {
				_ = p.Stop()
				delete(s.plugins, p.DriverName())
			}
			s.mu.Unlock()
			return fmt.Errorf("start DRA plugin server %s: %w", drv, err)
		}
		s.plugins[drv] = srv
		newlyStarted = append(newlyStarted, srv)
	}

	s.generation++
	gen := s.generation
	sliceStore := s.sliceStore
	s.mu.Unlock()

	slices, err := dra.BuildResourceSlices(s.agent.cfg.NodeName, s.agent.cfg.Profile.Spec.AcceleratorGroups, view, gen)
	if err != nil {
		return fmt.Errorf("build DRA ResourceSlices: %w", err)
	}
	if sliceStore != nil {
		if err := sliceStore.SyncNodeSlices(ctx, s.agent.cfg.NodeName, slices); err != nil {
			return fmt.Errorf("sync DRA ResourceSlices: %w", err)
		}
	}
	return nil
}

func (s *draSurface) seedGenerationsFromWAL(srv *dra.PluginServer, driverName string) {
	prefix := "dra-claim|" + driverName + "|"
	for _, rec := range s.agent.walReplay {
		if rec.AllocationSet == nil {
			continue
		}
		if strings.HasPrefix(rec.AllocationSet.PodUID, prefix) {
			claimUID := strings.TrimPrefix(rec.AllocationSet.PodUID, prefix)
			srv.SeedClaimGeneration(claimUID, rec.AllocationSet.Generation)
		}
	}
}

// restorePreparedClaimsFromActiveSets reconstructs PluginServer.prepared entries from WAL-replayed
// active AllocationSets so Agent restart preserves idempotent NodePrepareResources & CDI renewal (Codex P0-09).
func (s *draSurface) restorePreparedClaimsFromActiveSets(srv *dra.PluginServer, driverName string) error {
	prefix := "dra-claim|" + driverName + "|"
	byClaim := make(map[string][]*model.AllocationSet)
	s.agent.mu.Lock()
	for _, set := range s.agent.allocSets {
		if set == nil || !strings.HasPrefix(set.PodUID, prefix) {
			continue
		}
		claimUID := strings.TrimPrefix(set.PodUID, prefix)
		cp := *set
		cp.Entries = append([]model.AllocationEntry(nil), set.Entries...)
		byClaim[claimUID] = append(byClaim[claimUID], &cp)
	}
	s.agent.mu.Unlock()

	if len(byClaim) == 0 {
		return nil
	}
	groupPoolByGroup := make(map[string]string)
	for _, g := range s.agent.cfg.Profile.Spec.AcceleratorGroups {
		if dra.GroupUsesDRA(g) && dra.GroupDriverName(g) == driverName {
			groupPoolByGroup[g.Name] = dra.GroupPoolName(s.agent.cfg.NodeName, g)
		}
	}

	claimUIDs := make([]string, 0, len(byClaim))
	for cid := range byClaim {
		claimUIDs = append(claimUIDs, cid)
	}
	sort.Strings(claimUIDs)
	for _, cid := range claimUIDs {
		sets := byClaim[cid]
		for _, set := range sets {
			_ = s.agent.uds.StartAllocationSurface(set)
		}
		if err := srv.RestorePreparedClaim(
			cid,
			sets,
			func(devUID string) (model.DeviceSpec, bool) {
				s.agent.mu.Lock()
				defer s.agent.mu.Unlock()
				return s.agent.findDeviceLocked(devUID)
			},
			func(setUID string) string {
				return s.agent.uds.AllocationDir(setUID)
			},
			func(dev model.DeviceSpec) string {
				if pool, ok := groupPoolByGroup[dev.Identity.GroupName]; ok {
					return pool
				}
				return s.agent.cfg.NodeName
			},
		); err != nil {
			return err
		}
	}
	return nil
}

func (s *draSurface) Revoke(ctx context.Context) error {
	s.mu.Lock()
	plugins := s.plugins
	s.plugins = make(map[string]*dra.PluginServer)
	cdiMgr := s.cdiMgr
	sliceStore := s.sliceStore
	s.mu.Unlock()

	var errs []error
	for _, p := range plugins {
		if err := p.Stop(); err != nil {
			errs = append(errs, err)
		}
	}
	if cdiMgr != nil {
		if err := cdiMgr.RemoveAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if sliceStore != nil {
		if err := sliceStore.DeleteNodeSlices(ctx, s.agent.cfg.NodeName); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *draSurface) Plugin(driverName string) *dra.PluginServer {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.plugins[driverName]
}

func (s *draSurface) RenewAllClaimCDIs(now time.Time) error {
	s.mu.Lock()
	list := make([]*dra.PluginServer, 0, len(s.plugins))
	for _, p := range s.plugins {
		list = append(list, p)
	}
	s.mu.Unlock()
	var errs []error
	for _, p := range list {
		if err := p.RenewActiveClaimCDISpecs(now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DRAPlugin returns the running DRA PluginServer for driverName (nil if DRA is not active for that driver).
func (a *NodeAgent) DRAPlugin(driverName string) *dra.PluginServer {
	if a.draSurf == nil {
		return nil
	}
	return a.draSurf.Plugin(driverName)
}

// DRASliceStore returns the configured DRA SliceStore (if any).
func (a *NodeAgent) DRASliceStore() dra.SliceStore {
	if a.draSurf == nil {
		return nil
	}
	return a.draSurf.sliceStore
}

// RenewDRAClaimCDISpecs refreshes active DRA claim CDI specs before TTL expiry (Codex P1-12).
func (a *NodeAgent) RenewDRAClaimCDISpecs(now time.Time) error {
	if a.draSurf == nil {
		return nil
	}
	return a.draSurf.RenewAllClaimCDIs(now)
}

// --- dra.NodeHooks implementation on *NodeAgent ---

func (a *NodeAgent) AgentEpoch() uint64 {
	return a.uds.AgentEpoch()
}

func (a *NodeAgent) CurrentRevision() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.revision
}

// LookupDRADevice resolves strictly through the authoritative <driver, pool, deviceName> DRA index,
// syncing live FaultEngine health & bus presence (Codex P0-08: NEVER resolves DP-owned or other-driver devices!).
func (a *NodeAgent) LookupDRADevice(driverName, poolName, deviceName string) (model.DeviceSpec, bool) {
	if a.draSurf == nil {
		return model.DeviceSpec{}, false
	}
	a.draSurf.mu.Lock()
	dev, ok := a.draSurf.authDevIndex[dra.DevicePoolKey{
		Driver:     driverName,
		Pool:       poolName,
		DeviceName: strings.ToLower(deviceName),
	}]
	a.draSurf.mu.Unlock()
	if !ok {
		return model.DeviceSpec{}, false
	}
	if fd, fOk := a.faultEngine.DeviceState(dev.Identity.UID); fOk {
		dev.Healthy = fd.Healthy
		dev.BusPresent = fd.BusPresent
	}
	dev.DriverInitFailed = a.faultEngine.DeviceDriverInitFailed(dev.Identity.UID)
	dev.ActiveFaultCodes = a.faultEngine.ActiveFaultCodes(dev.Identity.UID)
	return dev, true
}

// CommitDRAAllocation atomically reserves FaultEngine quota, persists WALCommitted,
// and starts the per-request Scoped UDS surface.
// P0-12: If StartAllocationSurface fails after WALCommitted, appends a compensating WALRolledBack record
// so restarting the agent NEVER replays a phantom allocation!
func (a *NodeAgent) CommitDRAAllocation(_ context.Context, set model.AllocationSet) (string, error) {
	a.mu.Lock()
	if a.draining {
		a.mu.Unlock()
		return "", ErrAgentDraining
	}
	if existing, ok := a.allocSets[set.UID]; ok {
		dir := a.uds.AllocationDir(existing.UID)
		a.mu.Unlock()
		return dir, nil
	}

	batch := make([]fault.AllocationItem, 0, len(set.Entries))
	for _, e := range set.Entries {
		batch = append(batch, fault.AllocationItem{
			DeviceUID: e.DeviceUID,
			MemBytes:  e.MemoryBytes,
			ComputeBP: e.ComputeBasisPoints,
		})
	}
	if len(batch) > 0 {
		if err := a.faultEngine.RecordAllocationBatch(batch); err != nil {
			a.mu.Unlock()
			return "", err
		}
	}

	cp := set
	cp.Entries = append([]model.AllocationEntry(nil), set.Entries...)
	if _, err := a.wal.Append(ledger.WALRecord{
		Type:          ledger.WALCommitted,
		TxKey:         cp.TxKey,
		AllocationSet: &cp,
		NodeName:      a.cfg.NodeName,
		PodUID:        cp.PodUID,
	}); err != nil {
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return "", fmt.Errorf("persist DRA allocation to WAL: %w", err)
	}

	if err := a.uds.StartAllocationSurface(&cp); err != nil {
		// P0-12: Append compensating WALRolledBack record so crash/restart never replays phantom allocation!
		cpFailed := cp
		cpFailed.Phase = model.AllocationPhaseFailed
		_, walCompErr := a.wal.Append(ledger.WALRecord{
			Type:          ledger.WALRolledBack,
			TxKey:         cp.TxKey,
			AllocationSet: &cpFailed,
			NodeName:      a.cfg.NodeName,
			PodUID:        cp.PodUID,
		})
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		if walCompErr != nil {
			return "", fmt.Errorf("start DRA allocation UDS (%v) AND WAL rollback failed (%v)", err, walCompErr)
		}
		return "", fmt.Errorf("start DRA allocation UDS: %w", err)
	}

	a.allocSets[cp.UID] = &cp
	a.allocByContainer[containerAllocKey(cp.PodUID, cp.ContainerName)] = cp.UID
	allocDir := a.uds.AllocationDir(cp.UID)
	a.mu.Unlock()

	a.exporter.UpdateView(a.CurrentView())
	return allocDir, nil
}

// RevokeDRAAllocationBySetUID revokes one specific AllocationSet (used for partial-prepare rollback; P0-11).
func (a *NodeAgent) RevokeDRAAllocationBySetUID(_ context.Context, setUID string) error {
	a.mu.Lock()
	s, ok := a.allocSets[setUID]
	if !ok {
		a.mu.Unlock()
		return nil
	}
	cp := *s
	cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
	a.mu.Unlock()

	cp.Phase = model.AllocationPhaseRevoked
	if _, err := a.wal.Append(ledger.WALRecord{
		Type:          ledger.WALRevoked,
		TxKey:         cp.TxKey,
		AllocationSet: &cp,
		NodeName:      a.cfg.NodeName,
		PodUID:        cp.PodUID,
	}); err != nil {
		return fmt.Errorf("persist revoke WAL for DRA set %s: %w", setUID, err)
	}
	if err := a.uds.RevokeAllocationSet(cp.UID); err != nil {
		return fmt.Errorf("revoke UDS for DRA set %s: %w", setUID, err)
	}
	a.mu.Lock()
	for _, e := range cp.Entries {
		_ = a.faultEngine.ReleaseAllocation(e.DeviceUID, e.MemoryBytes, e.ComputeBasisPoints)
	}
	delete(a.allocSets, cp.UID)
	delete(a.allocByContainer, containerAllocKey(cp.PodUID, cp.ContainerName))
	a.mu.Unlock()
	a.exporter.UpdateView(a.CurrentView())
	return nil
}

// RevokeDRADriverClaim durably revokes ONLY the allocations owned by (driverName, claimUID),
// leaving other DRA drivers participating in the same ResourceClaim untouched (Codex P0-09)!
func (a *NodeAgent) RevokeDRADriverClaim(_ context.Context, driverName, claimUID string) error {
	return a.ReleasePod(dra.DRADriverClaimPodUID(driverName, claimUID))
}
