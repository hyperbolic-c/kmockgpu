package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/defaults"
)

// ErrAgentDraining is returned when a NodeAgent is atomically draining for profile reload or removal (Codex P0-03).
var ErrAgentDraining = errors.New("kmockgpu-agent is draining for profile reload; allocation rejected")

// NodeMetadataClient abstracts patching & cleaning up ONLY kmockgpu-managed Node labels/annotations (E17).
type NodeMetadataClient interface {
	PatchManagedMetadata(ctx context.Context, nodeName string, labels, annotations map[string]string) error
	RemoveManagedMetadata(ctx context.Context, nodeName string, labelKeys, annotationKeys []string) error
}

// MemoryNodeMetadataClient is an in-memory NodeMetadataClient preserving unmanaged external labels/annotations.
type MemoryNodeMetadataClient struct {
	mu          sync.Mutex
	Labels      map[string]string
	Annotations map[string]string
}

func NewMemoryNodeMetadataClient(initialLabels, initialAnnos map[string]string) *MemoryNodeMetadataClient {
	c := &MemoryNodeMetadataClient{
		Labels:      make(map[string]string),
		Annotations: make(map[string]string),
	}
	for k, v := range initialLabels {
		c.Labels[k] = v
	}
	for k, v := range initialAnnos {
		c.Annotations[k] = v
	}
	return c
}

func (c *MemoryNodeMetadataClient) PatchManagedMetadata(_ context.Context, _ string, labels, annotations map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range labels {
		c.Labels[k] = v
	}
	for k, v := range annotations {
		c.Annotations[k] = v
	}
	return nil
}

func (c *MemoryNodeMetadataClient) RemoveManagedMetadata(_ context.Context, _ string, labelKeys, annotationKeys []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range labelKeys {
		delete(c.Labels, k)
	}
	for _, k := range annotationKeys {
		delete(c.Annotations, k)
	}
	return nil
}

// Config configures one kmockgpu-agent node runtime instance.
type Config struct {
	NodeName              string
	RunRoot               string // e.g., /run/kmockgpu
	StateRoot             string // e.g., /var/lib/kmockgpu/state
	DevicePluginDir       string // e.g., /var/lib/kubelet/device-plugins
	KubeletSockPath       string // e.g., /var/lib/kubelet/device-plugins/kubelet.sock
	NFDFeatureDir         string // optional NFD feature.d directory cleaned on uninstall
	CDISpecDir            string // optional CDI spec directory cleaned on uninstall
	Profile               *v1alpha1.MockNodeProfile
	ObservedExternal      []ownership.ObservedExternalPlugin
	Registrar             l1.KubeletRegistrar
	RequireClusterClients bool // When true (cluster mode), nil Registrar/MetadataClient fail closed (P0-01, P0-03)
	ClusterStore          ledger.ClusterStore
	MetadataClient        NodeMetadataClient
	NodeProbe             inject.NodeProbe
	VendorRegistry        *vendors.Registry
	SimLogDir             string // optional simulated fault log directory (defaults to <RunRoot>/logs)
	HostKmsgPath          string // optional host kmsg path (ONLY used if kernelLog.mode=host && hostWriteAuthorized=true)
	MokkaDriverRoot       string // optional NVIDIA L2 staged Mokka driver root (defaults to <StateRoot>/mokka/driver)
	MokkaSharingRoute     mokka.SharingRoute
	HardwareRoot          string // optional unified multi-vendor L2 hardware root (defaults to <StateRoot>/hw)
	ShimRoot              string // optional directory holding staged vendor C shims (libdcmi.so, etc.)
	ManagementWhitelist   []security.ManagementWhitelistRule
	SnapshotTTL           time.Duration
	TicketTTL             time.Duration
	DRAPluginRoot         string         // optional kubelet DRA plugin socket root (defaults to <RunRoot>/dra-plugins)
	DRARegDir             string         // optional kubelet plugin registration socket dir (defaults to <RunRoot>/dra-reg)
	DRASliceStore         dra.SliceStore // optional Kubernetes ResourceSlice publisher for DRA groups (Phase 3)
	DRAClaimStore         dra.ClaimStore // optional Kubernetes ResourceClaim lookup for DRA NodePrepareResources
	DRAEnabled            *bool          // optional explicit DRA runtime enablement gate (Codex P2-03)
}

// NodeAgent integrates Profile validation, Doctor capability checks, OwnershipPlan validation,
// Inventory + persistent UIDs, WAL Ledger, Fault Engine, Scoped UDS, Lifecycle-Aware DP,
// Unified L1 Exporter, Unified L2 Hardware/CDI, MultiSourceAllocWatch, and Per-Surface Reconciler.
type NodeAgent struct {
	mu               sync.Mutex
	cfg              Config
	registry         *vendors.Registry
	idStore          *model.InventoryIDStore
	wal              *ledger.WAL
	walReplay        []ledger.WALRecord
	uds              *state.ScopedServer
	dpManager        *l1.DevicePluginManager
	exporter         *l1.UnifiedExporter
	reconciler       *Reconciler
	faultEngine      *fault.Engine
	faultLogSink     *fault.LogSink
	overridesStore   *state.OverridesStore
	allocWatch       *ledger.MultiSourceAllocWatch
	hamiCodecs       map[string]vendors.HAMiCodec     // groupName -> HAMiCodec
	txCoordsByRes    map[string]*ledger.TxCoordinator // resourceName -> shared TxCoordinator (P0-04, P0-11)
	pendingTickets   map[string]*AllocationTicket     // ticketID -> pending two-stage kubelet allocation (P0-02, P0-05)
	ticketSeq        uint64
	ticketTTL        time.Duration
	mokkaStaged      *mokka.StagedNodeSurface
	nriEngine        *inject.NRIEngine
	hwTree           *hw.RenderedHardwareTree
	cdiMgr           *cdi.Manager
	l2Surf           *unifiedL2HardwareSurface
	draSurf          *draSurface
	doctorReport     inject.DoctorReport
	inventories      map[string]model.Inventory
	allocSets        map[string]*model.AllocationSet // setUID -> AllocationSet
	allocByContainer map[string]string               // podUID|containerName -> setUID
	revision         uint64
	managedLabels    []string
	managedAnnos     []string
	controllerFaults map[string]FaultIntentAck                // Controller-owned fault acks (preserves sequence & protects manual faults; Codex P1-08/P1-09)
	consoleOverrides map[string]state.DeviceTelemetryOverride // Console-owned overrides (protects manual kmockctl overrides; Phase 4A)
	overridesDirty   bool                                     // Retries Publish() on next sync if previous publish failed (Codex P1-13)
	draining         bool                                     // Atomic reload admission gate rejecting new Allocate/Commit calls (Codex P0-03)
	inFlightAllocs   int                                      // Number of concurrent in-flight allocations/ticket promotions (Codex P0-03)
}

// NewNodeAgent performs fail-closed startup validation (Profile -> Doctor -> OwnershipPlan -> Inventory -> WAL)
// and wires all Phase 1A planes without publishing capacity until Start() is called.
func NewNodeAgent(cfg Config) (*NodeAgent, error) {
	if cfg.NodeName == "" {
		return nil, errors.New("nodeName must not be empty")
	}
	if cfg.Profile == nil {
		return nil, errors.New("profile must not be nil")
	}
	if err := cfg.Profile.Validate(); err != nil {
		return nil, fmt.Errorf("profile validation failed: %w", err)
	}

	// 1. Node capability probe & L2 fidelity gate (E14).
	probe := cfg.NodeProbe
	if probe == nil {
		probe = inject.OSNodeProbe{}
	}
	docReport := inject.RunDoctor(probe)
	if err := inject.ValidateProfileAgainstCapabilities(cfg.Profile, docReport); err != nil {
		return nil, fmt.Errorf("capability check failed: %w", err)
	}

	// 2. OwnershipPlan fail-closed conflict validation (E02 / E16).
	if err := ownership.ValidateNodeOwnership(cfg.Profile.OwnershipConfigs(cfg.NodeName), cfg.ObservedExternal, nil); err != nil {
		return nil, fmt.Errorf("ownership conflict detected: %w", err)
	}

	// 3. Open durable InventoryIDStore & WAL Ledger.
	idStore, err := model.OpenInventoryIDStore(filepath.Join(cfg.StateRoot, "inventory-ids.json"))
	if err != nil {
		return nil, fmt.Errorf("open inventory id store: %w", err)
	}
	wal, replay, err := ledger.OpenWAL(filepath.Join(cfg.StateRoot, "ledger.wal"))
	if err != nil {
		return nil, fmt.Errorf("open ledger wal: %w", err)
	}

	// 4. Build hardware inventory via capability-split Vendor plugins.
	reg := cfg.VendorRegistry
	if reg == nil {
		reg = defaults.NewDefaultRegistry()
	}
	inventories := make(map[string]model.Inventory, len(cfg.Profile.Spec.AcceleratorGroups))
	var faultInit []model.DeviceCapacity
	nodeMeta := model.NodeMeta{NodeName: cfg.NodeName}
	for _, g := range cfg.Profile.Spec.AcceleratorGroups {
		vp, ok := reg.Get(g.Vendor)
		if !ok {
			_ = wal.Close()
			return nil, fmt.Errorf("vendor plugin %q not registered", g.Vendor)
		}
		inv, err := vp.BuildInventory(nodeMeta, g, idStore)
		if err != nil {
			_ = wal.Close()
			return nil, fmt.Errorf("build inventory for group %q: %w", g.Name, err)
		}
		inventories[g.Name] = inv
		for _, d := range inv.Devices {
			faultInit = append(faultInit, model.DeviceCapacity{
				DeviceUID:              d.Identity.UID,
				Healthy:                d.Healthy,
				BusPresent:             d.BusPresent,
				PhysicalMemoryBytes:    d.PhysicalMemoryBytes,
				SchedulableMemoryBytes: d.AllocatableMemBytes,
				PhysicalComputeBP:      d.ComputeBasisPoints,
				SchedulableComputeBP:   d.ComputeBasisPoints,
			})
		}
	}

	// P1-21: Verify post-inventory canonical PCI BDF uniqueness across all groups (covers auto-generated BDFs!).
	seenResolvedBDF := make(map[string]string)
	for gName, inv := range inventories {
		for _, d := range inv.Devices {
			bdf := strings.ToLower(strings.TrimSpace(d.Identity.EffectiveBDF))
			if bdf == "" {
				continue
			}
			if prev, exists := seenResolvedBDF[bdf]; exists && prev != gName {
				_ = wal.Close()
				return nil, fmt.Errorf("resolved PCI BDF %q overlaps between groups %q and %q", bdf, prev, gName)
			}
			seenResolvedBDF[bdf] = gName
		}
	}

	// 5. Initialize Scoped UDS Server & Fault Engine.
	uds, err := state.NewScopedServer(cfg.RunRoot, cfg.StateRoot, cfg.SnapshotTTL)
	if err != nil {
		_ = wal.Close()
		return nil, fmt.Errorf("start scoped uds server: %w", err)
	}
	faultEng := fault.NewEngine(uds.AgentEpoch(), 1000, faultInit)

	simLogDir := cfg.SimLogDir
	if simLogDir == "" {
		simLogDir = filepath.Join(cfg.RunRoot, "logs")
	}
	logSink, err := fault.NewLogSink(fault.LogSinkConfig{
		NodeName:            cfg.NodeName,
		Mode:                cfg.Profile.Spec.KernelLog.Mode,
		HostWriteAuthorized: cfg.Profile.Spec.KernelLog.HostWriteAuthorized,
		SimulatedLogDir:     simLogDir,
		HostKmsgPath:        cfg.HostKmsgPath,
	})
	if err != nil {
		uds.Shutdown()
		_ = wal.Close()
		return nil, fmt.Errorf("init fault log sink: %w", err)
	}
	ovStore, err := state.NewOverridesStore(filepath.Join(cfg.StateRoot, "overrides.yaml"))
	if err != nil {
		uds.Shutdown()
		_ = wal.Close()
		return nil, fmt.Errorf("init overrides store: %w", err)
	}

	// 6. Initialize Unified L1 Exporter wired to all vendor MetricsProviders.
	var metricsProviders []model.MetricsProvider
	for _, v := range reg.All() {
		if mp, ok := v.(model.MetricsProvider); ok {
			metricsProviders = append(metricsProviders, mp)
		}
	}
	exporter := l1.NewUnifiedExporter(metricsProviders...)

	ticketTTL := cfg.TicketTTL
	if ticketTTL <= 0 {
		ticketTTL = 2 * time.Minute
	}
	a := &NodeAgent{
		cfg:              cfg,
		registry:         reg,
		idStore:          idStore,
		wal:              wal,
		walReplay:        replay,
		uds:              uds,
		exporter:         exporter,
		faultEngine:      faultEng,
		faultLogSink:     logSink,
		overridesStore:   ovStore,
		hamiCodecs:       make(map[string]vendors.HAMiCodec),
		txCoordsByRes:    make(map[string]*ledger.TxCoordinator),
		pendingTickets:   make(map[string]*AllocationTicket),
		ticketTTL:        ticketTTL,
		doctorReport:     docReport,
		inventories:      inventories,
		allocSets:        make(map[string]*model.AllocationSet),
		allocByContainer: make(map[string]string),
		controllerFaults: make(map[string]FaultIntentAck),
	}
	var uidRes ledger.PodUIDResolver
	if r, ok := cfg.ClusterStore.(ledger.PodUIDResolver); ok {
		uidRes = r
	}
	a.allocWatch = ledger.NewMultiSourceAllocWatch(cfg.NodeName, uidRes, a)

	// Replay active AllocationSets from WAL AND restore exact FaultEngine quotas on restart (P0-09, E06)!
	for _, rec := range replay {
		if rec.AllocationSet == nil {
			continue
		}
		switch rec.Type {
		case ledger.WALCommitted:
			cp := *rec.AllocationSet
			cp.Entries = append([]model.AllocationEntry(nil), rec.AllocationSet.Entries...)
			a.allocSets[cp.UID] = &cp
			a.allocByContainer[containerAllocKey(cp.PodUID, cp.ContainerName)] = cp.UID
		case ledger.WALRevoked, ledger.WALReleased, ledger.WALRolledBack:
			delete(a.allocSets, rec.AllocationSet.UID)
			delete(a.allocByContainer, containerAllocKey(rec.AllocationSet.PodUID, rec.AllocationSet.ContainerName))
		}
	}
	for _, s := range a.allocSets {
		for _, e := range s.Entries {
			if rerr := a.faultEngine.RestoreAllocation(e.DeviceUID, e.MemoryBytes, e.ComputeBasisPoints); rerr != nil {
				uds.Shutdown()
				_ = wal.Close()
				return nil, fmt.Errorf("restore WAL quota for set %q device %q: %w", s.UID, e.DeviceUID, rerr)
			}
		}
	}

	// P1-20: Verify active allocation ownership protection against PERSISTED prior OwnershipCheckpoint
	// (never comparing the newly loaded Profile against itself!).
	cpPath := filepath.Join(cfg.StateRoot, "ownership-checkpoint.json")
	priorCP, cpErr := loadOwnershipCheckpoint(cpPath)
	if cpErr != nil {
		uds.Shutdown()
		_ = wal.Close()
		return nil, fmt.Errorf("load ownership checkpoint: %w", cpErr)
	}
	if len(a.allocSets) > 0 {
		activeStates := a.activeOwnershipStatesLocked(priorCP)
		if err := ownership.ValidateNodeOwnership(cfg.Profile.OwnershipConfigs(cfg.NodeName), cfg.ObservedExternal, activeStates); err != nil {
			uds.Shutdown()
			_ = wal.Close()
			return nil, fmt.Errorf("ownership validation with active allocations failed: %w", err)
		}
	}

	// 7. Initialize Lifecycle-Aware Device Plugin Manager wired to per-container AllocationSet handler (E09).
	dpMgr, err := l1.NewDevicePluginManager(cfg.DevicePluginDir, cfg.KubeletSockPath, cfg.Registrar, a.handleContainerAllocate)
	if err != nil {
		uds.Shutdown()
		_ = wal.Close()
		return nil, fmt.Errorf("init device plugin manager: %w", err)
	}
	dpMgr.SetRequireRegistrar(cfg.RequireClusterClients)
	a.dpManager = dpMgr

	// 7.5 Auto-register production HAMi v2.11.1 codecs for all groups with hami.enabled=true (P0-03)!
	for _, g := range cfg.Profile.Spec.AcceleratorGroups {
		if g.HAMi != nil && g.HAMi.Enabled {
			codec, cerr := BuildHAMiCodecForGroup(g)
			if cerr != nil {
				uds.Shutdown()
				_ = wal.Close()
				return nil, fmt.Errorf("auto-register HAMi codec for group %q: %w", g.Name, cerr)
			}
			if codec != nil {
				a.RegisterHAMiCodec(g.Name, codec)
			}
		}
	}

	// 8. Wire Per-Surface Reconciler (Stage 1: uds [+ unified_l2_hardware + mokka_l2_hardware] -> Stage 2: device_plugin, node_metadata, hami_node_registration, exporter).
	surfaces := []SurfaceApplier{
		&udsSurface{agent: a},
	}
	hasNVIDIAL2 := false
	hasAnyL2 := false
	hasAnyDRA := false
	for _, g := range cfg.Profile.Spec.AcceleratorGroups {
		if g.Fidelity == ownership.FidelityL2 && g.OwnershipPlan.HardwareSurfaces == ownership.PublisherKmockGPU {
			hasAnyL2 = true
			if g.Vendor == model.VendorNVIDIA {
				hasNVIDIAL2 = true
			}
		}
		if dra.GroupUsesDRA(g) {
			hasAnyDRA = true
		}
	}
	// P2-03: Explicit DRA capability flag gate prevents mismatched Helm/agent DRA startup!
	if hasAnyDRA && cfg.DRAEnabled != nil && !*cfg.DRAEnabled {
		uds.Shutdown()
		_ = wal.Close()
		return nil, errors.New("profile declares allocationEngine=dra but agent was started with --enable-dra=false (fail-closed)")
	}
	if hasAnyL2 {
		hwRoot := cfg.HardwareRoot
		if hwRoot == "" {
			hwRoot = filepath.Join(cfg.StateRoot, "hw")
		}
		hwRenderer, rerr := hw.NewUnifiedHardwareRenderer(hwRoot)
		if rerr != nil {
			uds.Shutdown()
			_ = wal.Close()
			return nil, fmt.Errorf("init unified L2 hardware renderer: %w", rerr)
		}
		var cdiMgr *cdi.Manager
		if cfg.CDISpecDir != "" {
			keyPath := filepath.Join(cfg.StateRoot, "cdi-trust.key")
			cm, cerr := cdi.NewManagerWithKeyFile(cfg.CDISpecDir, keyPath, 5*time.Minute)
			if cerr != nil {
				uds.Shutdown()
				_ = wal.Close()
				return nil, fmt.Errorf("init signed CDI manager: %w", cerr)
			}
			cdiMgr = cm
			a.cdiMgr = cm
		}
		l2Surf := &unifiedL2HardwareSurface{
			agent:      a,
			hwRenderer: hwRenderer,
			cdiMgr:     cdiMgr,
			shimRoot:   cfg.ShimRoot,
		}
		a.l2Surf = l2Surf
		surfaces = append(surfaces, l2Surf)
	}
	if hasNVIDIAL2 {
		driverRoot := cfg.MokkaDriverRoot
		if driverRoot == "" {
			driverRoot = filepath.Join(cfg.StateRoot, "mokka", "driver")
		}
		surfaces = append(surfaces, &mokkaL2Surface{
			agent:      a,
			driverRoot: driverRoot,
			cdiDir:     cfg.CDISpecDir,
			enableCDI:  docReport.RecommendedL2Mode == "raw/cdi",
		})
	}
	surfaces = append(surfaces,
		&dpSurface{agent: a},
		&metadataSurface{agent: a},
		&hamiNodeRegSurface{agent: a},
		&exporterSurface{agent: a},
	)
	if hasAnyDRA {
		pluginRoot := cfg.DRAPluginRoot
		if pluginRoot == "" {
			pluginRoot = filepath.Join(cfg.RunRoot, "dra-plugins")
		}
		regDir := cfg.DRARegDir
		if regDir == "" {
			regDir = filepath.Join(cfg.RunRoot, "dra-reg")
		}
		cdiDir := cfg.CDISpecDir
		if cdiDir == "" {
			cdiDir = filepath.Join(cfg.RunRoot, "cdi")
		}
		ds := &draSurface{
			agent:      a,
			sliceStore: cfg.DRASliceStore,
			claimStore: cfg.DRAClaimStore,
			pluginRoot: pluginRoot,
			regDir:     regDir,
			cdiDir:     cdiDir,
			keyPath:    filepath.Join(cfg.StateRoot, "cdi-trust.key"),
		}
		a.draSurf = ds
		surfaces = append(surfaces, ds)
	}
	a.reconciler = NewReconciler(surfaces...)

	// P1-18: If DRA was removed from profile after a prior crash, clean up orphaned DRA ResourceSlices!
	if !hasAnyDRA && cfg.DRASliceStore != nil {
		_ = cfg.DRASliceStore.DeleteNodeSlices(context.Background(), cfg.NodeName)
	}

	// Persist current ownership checkpoint for future active-allocation restart validation (P1-20).
	if err := saveOwnershipCheckpoint(cpPath, cfg.Profile.Spec.AcceleratorGroups); err != nil {
		uds.Shutdown()
		_ = wal.Close()
		return nil, fmt.Errorf("save ownership checkpoint: %w", err)
	}

	return a, nil
}

// Start performs the initial Per-Surface Reconcile publishing revision 1.
func (a *NodeAgent) Start(ctx context.Context) error {
	return a.Publish(ctx)
}

// Publish snapshots the current Inventory + Allocations + Faults into a new ImmutableView
// and drives the Per-Surface Reconciler.
func (a *NodeAgent) Publish(ctx context.Context) error {
	a.mu.Lock()
	a.revision++
	view := a.buildImmutableViewLocked()
	a.mu.Unlock()
	return a.reconciler.Reconcile(ctx, view)
}

// DoctorReport returns the node's probed capability report.
func (a *NodeAgent) DoctorReport() inject.DoctorReport { return a.doctorReport }

// DevicePluginManager exposes the Lifecycle-Aware DP manager (for ListAndWatch, Allocate, kubelet restart checks).
func (a *NodeAgent) DevicePluginManager() *l1.DevicePluginManager { return a.dpManager }

// Exporter exposes the Unified L1 Prometheus Exporter.
func (a *NodeAgent) Exporter() *l1.UnifiedExporter { return a.exporter }

// Reconciler exposes the Per-Surface Revision board.
func (a *NodeAgent) Reconciler() *Reconciler { return a.reconciler }

// FaultEngine exposes the Fault Engine.
func (a *NodeAgent) FaultEngine() *fault.Engine { return a.faultEngine }

// UDSServer exposes the Scoped Local State Server.
func (a *NodeAgent) UDSServer() *state.ScopedServer { return a.uds }

// CurrentView returns a read-only copy of the current ImmutableView.
func (a *NodeAgent) CurrentView() model.ImmutableView {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.buildImmutableViewLocked()
}

// AllocationTicket represents a single-use unconfirmed kubelet Allocate() reservation
// created when real kubelet calls Allocate() without PodUID/ContainerName (P0-02).
// Once Pod Informer / PodResources confirms the container, BindAllocationTicket promotes it to an AllocationSet.
type AllocationTicket struct {
	TicketID     string
	ResourceName string
	DeviceIDs    []string
	CreatedAt    time.Time
}

// handleContainerAllocate is the single unified Allocate() entry point for BOTH:
//  1. HAMi multi-resource transactions (routed directly through registered TxCoordinator sharing a.wal, P0-04 & P0-11)
//  2. Real kubelet non-HAMi whole-card requests without PodUID (mints a single-use AllocationTicket, P0-02)
//  3. Resolved whole-card per-(PodUID, ContainerName) requests with atomic all-or-nothing FaultEngine reservation (P0-10)
func (a *NodeAgent) handleContainerAllocate(ctx context.Context, req l1.RawAllocateRequest) (l1.ContainerAllocateResponse, error) {
	// Route 1: Resource belongs to a registered HAMi TxCoordinator (primary OR secondary resource! P0-04, P0-11).
	a.mu.Lock()
	if a.draining {
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, ErrAgentDraining
	}
	a.inFlightAllocs++
	coord := a.txCoordsByRes[req.ResourceName]
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.inFlightAllocs--
		a.mu.Unlock()
	}()
	if coord != nil {
		resp, err := coord.Allocate(ctx, ledger.AllocateCall{
			PodUID:        req.PodUID,
			Namespace:     req.Namespace,
			PodName:       req.PodName,
			ContainerName: req.ContainerName,
			ResourceName:  req.ResourceName,
			DeviceIDs:     req.DeviceIDs,
		})
		if err != nil {
			return l1.ContainerAllocateResponse{}, err
		}
		// Secondary resources return non-conflicting empty mounts without duplicating quota deduction!
		if !resp.IsPrimary {
			return l1.ContainerAllocateResponse{
				AllocationSetUID: resp.AllocationSetUID,
			}, nil
		}
		// Codex P0-04: TxCoordinator already reserved FaultEngine quota, started UDS, and wrote
		// the single WALCommitted record BEFORE releasing the node lock — no duplicate CommitHAMiAllocationSet!
		mounts := map[string]string{}
		if resp.MountSourceDir != "" {
			targetDir := resp.MountTargetDir
			if targetDir == "" {
				targetDir = "/run/kmockgpu/allocation"
			}
			mounts[targetDir] = resp.MountSourceDir
		}
		return l1.ContainerAllocateResponse{
			AllocationSetUID: resp.AllocationSetUID,
			Envs:             resp.Env,
			Mounts:           mounts,
		}, nil
	}

	// Route 2: Real kubelet v1beta1 AllocateRequest does NOT carry PodUID/ContainerName (P0-02).
	// Mint a single-use AllocationTicket reserving the requested devices until authoritative PodUID binding!
	if req.PodUID == "" || req.ContainerName == "" {
		return a.mintAllocationTicket(req)
	}

	// Route 3: Resolved whole-card allocation with atomic all-or-nothing batch reservation (P0-10).
	a.mu.Lock()

	ckey := containerAllocKey(req.PodUID, req.ContainerName)
	setUID := model.ComputeAllocationSetUID(req.PodUID, req.ContainerName, 1)
	set, exists := a.allocSets[setUID]
	var workingSet model.AllocationSet
	if exists {
		workingSet = *set
		workingSet.Entries = append([]model.AllocationEntry(nil), set.Entries...)
	} else {
		workingSet = model.AllocationSet{
			UID:           setUID,
			NodeName:      a.cfg.NodeName,
			PodUID:        req.PodUID,
			Namespace:     req.Namespace,
			PodName:       req.PodName,
			ContainerName: req.ContainerName,
			Generation:    1,
			TxKey:         model.ComputeTxKey(req.PodUID, req.ContainerName, req.ResourceName),
			Phase:         model.AllocationPhaseBound,
			Revision:      a.revision,
		}
	}

	// Pre-validate ALL devices and assemble an atomic FaultEngine batch BEFORE mutating any state (P0-10)!
	var (
		batch        []fault.AllocationItem
		newEntries   []model.AllocationEntry
		visibleUUIDs []string
	)
	for _, devID := range req.DeviceIDs {
		if a.entryAlreadyPresent(&workingSet, req.ResourceName, devID) {
			visibleUUIDs = append(visibleUUIDs, devID)
			continue
		}
		devSpec, ok := a.findDeviceLocked(devID)
		if !ok {
			a.mu.Unlock()
			return l1.ContainerAllocateResponse{}, fmt.Errorf("requested device %q not found in node inventory", devID)
		}
		batch = append(batch, fault.AllocationItem{
			DeviceUID: devSpec.Identity.UID,
			MemBytes:  devSpec.AllocatableMemBytes,
			ComputeBP: devSpec.ComputeBasisPoints,
		})
		newEntries = append(newEntries, model.AllocationEntry{
			Vendor:             devSpec.Identity.Vendor,
			ResourceName:       req.ResourceName,
			DeviceUID:          devSpec.Identity.UID,
			VendorUUID:         devSpec.Identity.VendorUUID,
			MemoryBytes:        devSpec.AllocatableMemBytes,
			ComputeBasisPoints: devSpec.ComputeBasisPoints,
			Source:             model.AllocationSourceDevicePlugin,
		})
		visibleUUIDs = append(visibleUUIDs, devSpec.Identity.VendorUUID)
	}

	if len(batch) > 0 {
		if err := a.faultEngine.RecordAllocationBatch(batch); err != nil {
			a.mu.Unlock()
			return l1.ContainerAllocateResponse{}, err
		}
	}
	workingSet.Entries = append(workingSet.Entries, newEntries...)

	// Persist to WAL BEFORE exposing via UDS; roll back FaultEngine batch on WAL/UDS failure (P0-10)!
	if _, err := a.wal.Append(ledger.WALRecord{
		Type:          ledger.WALCommitted,
		TxKey:         workingSet.TxKey,
		AllocationSet: &workingSet,
		NodeName:      a.cfg.NodeName,
		PodUID:        req.PodUID,
	}); err != nil {
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, fmt.Errorf("persist allocation set to wal: %w", err)
	}

	if err := a.uds.StartAllocationSurface(&workingSet); err != nil {
		for _, item := range batch {
			_ = a.faultEngine.ReleaseAllocation(item.DeviceUID, item.MemBytes, item.ComputeBP)
		}
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, fmt.Errorf("start container allocation UDS: %w", err)
	}

	a.allocSets[workingSet.UID] = &workingSet
	a.allocByContainer[ckey] = workingSet.UID
	allocDir := a.uds.AllocationDir(workingSet.UID)
	a.mu.Unlock()

	// Refresh Exporter & view immediately so metrics never serve stale allocation usage (P2-02).
	a.exporter.UpdateView(a.CurrentView())

	return l1.ContainerAllocateResponse{
		AllocationSetUID: workingSet.UID,
		Envs: map[string]string{
			"KMOCKGPU_ALLOCATION_SET":  workingSet.UID,
			"KMOCKGPU_VISIBLE_DEVICES": fmt.Sprintf("%v", visibleUUIDs),
		},
		Mounts: map[string]string{
			"/run/kmockgpu/allocation": allocDir,
		},
	}, nil
}

func (a *NodeAgent) mintAllocationTicket(req l1.RawAllocateRequest) (l1.ContainerAllocateResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	var batch []fault.AllocationItem
	for _, devID := range req.DeviceIDs {
		devSpec, ok := a.findDeviceLocked(devID)
		if !ok {
			return l1.ContainerAllocateResponse{}, fmt.Errorf("ticket allocation: device %q not found", devID)
		}
		batch = append(batch, fault.AllocationItem{
			DeviceUID: devSpec.Identity.UID,
			MemBytes:  devSpec.AllocatableMemBytes,
			ComputeBP: devSpec.ComputeBasisPoints,
		})
	}
	if err := a.faultEngine.RecordAllocationBatch(batch); err != nil {
		return l1.ContainerAllocateResponse{}, err
	}

	a.ticketSeq++
	tid := fmt.Sprintf("tkt-%d-%d", a.uds.AgentEpoch(), a.ticketSeq)
	a.pendingTickets[tid] = &AllocationTicket{
		TicketID:     tid,
		ResourceName: req.ResourceName,
		DeviceIDs:    append([]string(nil), req.DeviceIDs...),
		CreatedAt:    time.Now().UTC(),
	}
	return l1.ContainerAllocateResponse{
		TicketID: tid,
		Envs: map[string]string{
			"KMOCKGPU_ALLOCATION_TICKET": tid,
		},
	}, nil
}

// BindAllocationTicket binds a previously minted two-stage kubelet AllocationTicket to an authoritative
// (PodUID, ContainerName) once Pod Informer / PodResources confirms container identity (P0-02, Codex P0-03).
func (a *NodeAgent) BindAllocationTicket(ctx context.Context, ticketID, podUID, namespace, podName, containerName string) (l1.ContainerAllocateResponse, error) {
	a.mu.Lock()
	if a.draining {
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, ErrAgentDraining
	}
	tkt, ok := a.pendingTickets[ticketID]
	if !ok {
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, fmt.Errorf("allocation ticket %q not found or already consumed", ticketID)
	}
	// Hold inFlightAllocs across ticket promotion so BeginDrainForReload NEVER observes a zero-blocker gap (Codex P0-03)!
	a.inFlightAllocs++
	delete(a.pendingTickets, ticketID)
	for _, devID := range tkt.DeviceIDs {
		if devSpec, found := a.findDeviceLocked(devID); found {
			_ = a.faultEngine.ReleaseAllocation(devSpec.Identity.UID, devSpec.AllocatableMemBytes, devSpec.ComputeBasisPoints)
		}
	}
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		a.inFlightAllocs--
		a.mu.Unlock()
	}()

	resp, err := a.handleContainerAllocate(ctx, l1.RawAllocateRequest{
		ResourceName:  tkt.ResourceName,
		DeviceIDs:     tkt.DeviceIDs,
		PodUID:        podUID,
		Namespace:     namespace,
		PodName:       podName,
		ContainerName: containerName,
	})
	if err != nil {
		// Restore ticket if promotion failed so active reservation is never silently lost.
		a.mu.Lock()
		a.pendingTickets[ticketID] = tkt
		for _, devID := range tkt.DeviceIDs {
			if devSpec, found := a.findDeviceLocked(devID); found {
				_ = a.faultEngine.RecordAllocation(devSpec.Identity.UID, devSpec.AllocatableMemBytes, devSpec.ComputeBasisPoints)
			}
		}
		a.mu.Unlock()
		return l1.ContainerAllocateResponse{}, err
	}
	return resp, nil
}

// ReapExpiredTickets reclaims quota held by unconsumed two-stage kubelet AllocationTickets past TicketTTL (P0-05),
// preserving tickets whose devices are still actively observed in live AllocWatch snapshots (Codex P0-01).
func (a *NodeAgent) ReapExpiredTickets(now time.Time) int {
	observedDevs := make(map[string]bool)
	if a.allocWatch != nil {
		for _, s := range a.allocWatch.MergedSnapshot() {
			for _, e := range s.Entries {
				observedDevs[e.DeviceUID] = true
			}
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	reaped := 0
	for tid, tkt := range a.pendingTickets {
		if now.Sub(tkt.CreatedAt) >= a.ticketTTL {
			stillObserved := false
			for _, devID := range tkt.DeviceIDs {
				if devSpec, found := a.findDeviceLocked(devID); found && observedDevs[devSpec.Identity.UID] {
					stillObserved = true
					break
				}
			}
			if stillObserved {
				continue
			}
			for _, devID := range tkt.DeviceIDs {
				if devSpec, found := a.findDeviceLocked(devID); found {
					_ = a.faultEngine.ReleaseAllocation(devSpec.Identity.UID, devSpec.AllocatableMemBytes, devSpec.ComputeBasisPoints)
				}
			}
			delete(a.pendingTickets, tid)
			reaped++
		}
	}
	return reaped
}

// BeginDrainForReload atomically closes the allocation admission gate and verifies zero active allocations,
// zero pending tickets, and zero in-flight allocations before permitting profile reload/removal (Codex P0-03).
func (a *NodeAgent) BeginDrainForReload() ([]BlockingPodInfo, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	blockers := a.activeBlockingPodsLocked()
	if len(blockers) > 0 || a.inFlightAllocs > 0 {
		if a.inFlightAllocs > 0 && len(blockers) == 0 {
			blockers = append(blockers, BlockingPodInfo{
				PodUID:        "in-flight-allocate",
				PodName:       "in-flight-kubelet-allocate",
				ContainerName: "pending",
			})
		}
		return blockers, false
	}
	a.draining = true
	return nil, true
}

// CancelDrain reopens the allocation admission gate if a reload is aborted before Uninstall.
func (a *NodeAgent) CancelDrain() {
	a.mu.Lock()
	a.draining = false
	a.mu.Unlock()
}

// BindTicketByDevices reconciles an observed (PodUID, ContainerName, ResourceName, DeviceIDs) from PodResources/Informer
// against a matching pending AllocationTicket, preventing permanent ticket quota leaks in real kubelet L1-A mode (P0-05).
func (a *NodeAgent) BindTicketByDevices(ctx context.Context, podUID, namespace, podName, containerName, resourceName string, deviceIDs []string) (bool, error) {
	a.mu.Lock()
	var matchedTID string
	for tid, tkt := range a.pendingTickets {
		if tkt.ResourceName == resourceName && sameStringSet(tkt.DeviceIDs, deviceIDs) {
			matchedTID = tid
			break
		}
	}
	a.mu.Unlock()
	if matchedTID == "" {
		return false, nil
	}
	_, err := a.BindAllocationTicket(ctx, matchedTID, podUID, namespace, podName, containerName)
	return err == nil, err
}

// LookupDevice implements ledger.DeviceLookup & dra.NodeHooks so MultiSourceAllocWatch and DRA
// resolve canonical DeviceSpecs with live FaultEngine health & bus presence synced!
func (a *NodeAgent) LookupDevice(id string) (model.DeviceSpec, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	d, ok := a.findDeviceLocked(id)
	if !ok {
		return model.DeviceSpec{}, false
	}
	if fd, fOk := a.faultEngine.DeviceState(d.Identity.UID); fOk {
		d.Healthy = fd.Healthy
		d.BusPresent = fd.BusPresent
	}
	d.DriverInitFailed = a.faultEngine.DeviceDriverInitFailed(d.Identity.UID)
	d.ActiveFaultCodes = a.faultEngine.ActiveFaultCodes(d.Identity.UID)
	return d, true
}

// AllocWatch exposes the NodeAgent's wired MultiSourceAllocWatch instance (P0-01).
func (a *NodeAgent) AllocWatch() *ledger.MultiSourceAllocWatch { return a.allocWatch }

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]int, len(a))
	for _, s := range a {
		m[s]++
	}
	for _, s := range b {
		if m[s] == 0 {
			return false
		}
		m[s]--
	}
	return true
}

// ReleasePod durably revokes all AllocationSets owned by podUID (P0-10, P1-14):
//  1. Persist WALRevoked AND revoke UDS surface FIRST (failing closed on persistence error!)
//  2. ONLY release FaultEngine quota and memory maps AFTER revocation is durable!
//  3. Refresh Exporter view immediately (P2-02).
func (a *NodeAgent) ReleasePod(podUID string) error {
	a.mu.Lock()
	var toRelease []*model.AllocationSet
	for _, s := range a.allocSets {
		if s.PodUID == podUID {
			cp := *s
			cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
			toRelease = append(toRelease, &cp)
		}
	}
	a.mu.Unlock()

	var errs []error
	for _, s := range toRelease {
		s.Phase = model.AllocationPhaseRevoked
		if _, err := a.wal.Append(ledger.WALRecord{
			Type:          ledger.WALRevoked,
			TxKey:         s.TxKey,
			AllocationSet: s,
			NodeName:      a.cfg.NodeName,
			PodUID:        s.PodUID,
		}); err != nil {
			errs = append(errs, fmt.Errorf("persist revoke WAL for %s: %w", s.UID, err))
			continue
		}
		if err := a.uds.RevokeAllocationSet(s.UID); err != nil {
			errs = append(errs, fmt.Errorf("revoke UDS for %s: %w", s.UID, err))
			continue
		}
		a.mu.Lock()
		for _, e := range s.Entries {
			_ = a.faultEngine.ReleaseAllocation(e.DeviceUID, e.MemoryBytes, e.ComputeBasisPoints)
		}
		delete(a.allocSets, s.UID)
		delete(a.allocByContainer, containerAllocKey(s.PodUID, s.ContainerName))
		a.mu.Unlock()
	}

	if a.allocWatch != nil {
		a.allocWatch.ForgetPod(podUID)
	}
	a.exporter.UpdateView(a.CurrentView())
	return errors.Join(errs...)
}

func (a *NodeAgent) activeOwnershipStatesLocked(priorCP *OwnershipCheckpoint) map[string]ownership.ActiveAllocationState {
	countsByGroup := make(map[string]int)
	for _, s := range a.allocSets {
		seenGroup := make(map[string]bool)
		for _, e := range s.Entries {
			if dev, ok := a.findDeviceLocked(e.DeviceUID); ok && !seenGroup[dev.Identity.GroupName] {
				seenGroup[dev.Identity.GroupName] = true
				countsByGroup[dev.Identity.GroupName]++
			}
		}
	}
	out := make(map[string]ownership.ActiveAllocationState, len(countsByGroup))
	for _, g := range a.cfg.Profile.Spec.AcceleratorGroups {
		if cnt := countsByGroup[g.Name]; cnt > 0 {
			curPlan := g.OwnershipPlan
			curFid := g.Fidelity
			if priorCP != nil {
				if rec, ok := priorCP.Groups[g.Name]; ok {
					curPlan = rec.OwnershipPlan
					curFid = rec.Fidelity
				}
			}
			out[g.Name] = ownership.ActiveAllocationState{
				GroupName:       g.Name,
				ActiveSetCount:  cnt,
				CurrentPlan:     curPlan,
				CurrentFidelity: curFid,
			}
		}
	}
	return out
}

func (a *NodeAgent) isDRAGroupLocked(groupName string) bool {
	for _, g := range a.cfg.Profile.Spec.AcceleratorGroups {
		if g.Name == groupName {
			return dra.GroupUsesDRA(g)
		}
	}
	return false
}

// Uninstall gracefully executes Revoke -> Discard with bounded timeout, removing sockets,
// NFD feature files, CDI specs, and ONLY kmockgpu-managed Node labels/annotations (E17).
func (a *NodeAgent) Uninstall(ctx context.Context) (warnings []string, err error) {
	a.mu.Lock()
	activeCount := len(a.allocSets)
	a.mu.Unlock()

	warnings, err = a.reconciler.Uninstall(ctx, activeCount)
	if cerr := a.wal.Close(); cerr != nil && err == nil {
		err = cerr
	}
	return warnings, err
}

func (a *NodeAgent) entryAlreadyPresent(set *model.AllocationSet, resName, devID string) bool {
	for _, e := range set.Entries {
		if e.ResourceName == resName && (e.DeviceUID == devID || e.VendorUUID == devID) {
			return true
		}
	}
	return false
}

func (a *NodeAgent) findDeviceLocked(devID string) (model.DeviceSpec, bool) {
	// Codex P1-02: Strip HAMi virtual slot suffix (e.g., "<uid>-vgpu-0") so virtual IDs resolve to physical cards.
	canonicalID := devID
	if idx := strings.LastIndex(devID, "-vgpu-"); idx > 0 {
		canonicalID = devID[:idx]
	}
	lowerID := strings.ToLower(canonicalID)
	for _, inv := range a.inventories {
		for _, d := range inv.Devices {
			if d.Identity.UID == canonicalID || d.Identity.VendorUUID == canonicalID || strings.ToLower(d.Identity.UID) == lowerID {
				return d, true
			}
		}
	}
	return model.DeviceSpec{}, false
}

func (a *NodeAgent) buildImmutableViewLocked() model.ImmutableView {
	groups := make(map[string]model.Inventory, len(a.inventories))
	byUID := make(map[string]model.DeviceSpec)
	summaries := make(map[string]model.CapacitySummary, len(a.inventories))

	// Compute live allocated quotas per DeviceUID from active AllocationSets.
	allocMemByDev := make(map[string]uint64)
	allocBPByDev := make(map[string]int64)
	allocSetsCopy := make(map[string]*model.AllocationSet, len(a.allocSets))
	for uid, s := range a.allocSets {
		cp := *s
		cp.Entries = append([]model.AllocationEntry(nil), s.Entries...)
		allocSetsCopy[uid] = &cp
		for _, e := range s.Entries {
			allocMemByDev[e.DeviceUID] += e.MemoryBytes
			allocBPByDev[e.DeviceUID] += e.ComputeBasisPoints
		}
	}

	// Load active non-expired runtime telemetry overrides (§4.4 precedence: Explicit Override > Synthetic Telemetry).
	var overrides map[string]state.DeviceTelemetryOverride
	if a.overridesStore != nil {
		if ovDoc, err := a.overridesStore.Load(time.Now().UTC()); err == nil {
			overrides = ovDoc.Devices
		}
	}

	for gName, inv := range a.inventories {
		devsCopy := make([]model.DeviceSpec, len(inv.Devices))
		caps := make([]model.DeviceCapacity, len(inv.Devices))
		for i, d := range inv.Devices {
			// Sync authoritative health, bus presence & driver-init state from FaultEngine (E11).
			if fd, ok := a.faultEngine.DeviceState(d.Identity.UID); ok {
				d.Healthy = fd.Healthy
				d.BusPresent = fd.BusPresent
			}
			d.DriverInitFailed = a.faultEngine.DeviceDriverInitFailed(d.Identity.UID)
			d.ActiveFaultCodes = a.faultEngine.ActiveFaultCodes(d.Identity.UID)
			// Synthetic telemetry from Allocation Ledger.
			d.AllocatedMemoryBytes = allocMemByDev[d.Identity.UID]
			d.AllocatedComputeBP = allocBPByDev[d.Identity.UID]
			// Explicit Runtime Overrides ALWAYS win over Synthetic Telemetry (§4.4).
			if ov, ok := overrides[d.Identity.UID]; ok {
				if ov.TemperatureMilliC != nil {
					d.TemperatureMilliC = *ov.TemperatureMilliC
				}
				if ov.PowerUsageMilliWatts != nil {
					d.PowerUsageMilliWatts = *ov.PowerUsageMilliWatts
				}
				if ov.MemoryUsedBytes != nil {
					d.AllocatedMemoryBytes = *ov.MemoryUsedBytes
				}
				if ov.ComputeUtilBP != nil {
					d.AllocatedComputeBP = *ov.ComputeUtilBP
				}
			}
			devsCopy[i] = d
			byUID[d.Identity.UID] = d
			caps[i] = model.DeviceCapacity{
				DeviceUID:              d.Identity.UID,
				Healthy:                d.Healthy,
				BusPresent:             d.BusPresent,
				PhysicalMemoryBytes:    d.PhysicalMemoryBytes,
				SchedulableMemoryBytes: d.AllocatableMemBytes,
				PhysicalComputeBP:      d.ComputeBasisPoints,
				SchedulableComputeBP:   d.ComputeBasisPoints,
				AllocatedMemoryBytes:   allocMemByDev[d.Identity.UID],
				AllocatedComputeBP:     allocBPByDev[d.Identity.UID],
			}
		}
		groups[gName] = model.Inventory{GroupName: gName, Vendor: inv.Vendor, Devices: devsCopy}
		summaries[gName] = model.SummarizeCapacity(caps)
	}

	return model.ImmutableView{
		NodeName:       a.cfg.NodeName,
		AgentEpoch:     a.uds.AgentEpoch(),
		Revision:       a.revision,
		GeneratedAt:    time.Now().UTC(),
		Groups:         groups,
		DevicesByUID:   byUID,
		AllocationSets: allocSetsCopy,
		Summaries:      summaries,
	}
}

func containerAllocKey(podUID, containerName string) string {
	return podUID + "|" + containerName
}

// --- Per-Surface Appliers ---

type udsSurface struct{ agent *NodeAgent }

func (u *udsSurface) Name() string        { return "uds" }
func (u *udsSurface) Stage() SurfaceStage { return StagePrereq }
func (u *udsSurface) Apply(_ context.Context, view model.ImmutableView) error {
	var allDevs []model.AllocationEntry
	for _, d := range view.DevicesByUID {
		allDevs = append(allDevs, model.AllocationEntry{
			Vendor:             d.Identity.Vendor,
			DeviceUID:          d.Identity.UID,
			VendorUUID:         d.Identity.VendorUUID,
			MemoryBytes:        d.AllocatableMemBytes,
			ComputeBasisPoints: d.ComputeBasisPoints,
		})
	}
	sort.Slice(allDevs, func(i, j int) bool { return allDevs[i].DeviceUID < allDevs[j].DeviceUID })
	if err := u.agent.uds.StartManagementSurface(view.Revision, allDevs); err != nil {
		return err
	}
	healthMap := make(map[string]state.DeviceHealthSnapshot, len(view.DevicesByUID))
	for uid, d := range view.DevicesByUID {
		healthMap[uid] = state.DeviceHealthSnapshot{
			Healthy:              d.Healthy,
			BusPresent:           d.BusPresent,
			DriverInitFailed:     d.DriverInitFailed,
			FaultCodes:           append([]string(nil), d.ActiveFaultCodes...),
			Model:                d.Model,
			PhysicalCardID:       d.Identity.PhysicalCardID,
			CardLocalID:          d.Identity.CardLocalID,
			LogicalIndex:         d.Identity.LogicalIndex,
			AllocatedMemoryBytes: d.AllocatedMemoryBytes,
			TemperatureMilliC:    d.TemperatureMilliC,
			PowerUsageMilliWatts: d.PowerUsageMilliWatts,
		}
	}
	for _, set := range view.AllocationSets {
		if err := u.agent.uds.StartAllocationSurface(set); err != nil {
			return err
		}
	}
	u.agent.uds.RenewActiveSnapshots(healthMap)
	return nil
}
func (u *udsSurface) Revoke(_ context.Context) error {
	u.agent.uds.Shutdown()
	_ = os.Remove(filepath.Join(u.agent.cfg.RunRoot, "management", "state.sock"))
	_ = os.Remove(filepath.Join(u.agent.cfg.RunRoot, "management", "snapshot.json"))
	return nil
}

type dpSurface struct{ agent *NodeAgent }

func (d *dpSurface) Name() string        { return "device_plugin" }
func (d *dpSurface) Stage() SurfaceStage { return StagePublish }
func (d *dpSurface) Apply(ctx context.Context, view model.ImmutableView) error {
	var specs []model.ResourceSpec
	// P0-07: Compute DRA-owned DeviceUID set so runtime DP publication can NEVER intersect DRA devices!
	draDevUIDs := make(map[string]bool)
	for _, g := range d.agent.cfg.Profile.Spec.AcceleratorGroups {
		if !dra.GroupUsesDRA(g) {
			continue
		}
		if inv, ok := view.Groups[g.Name]; ok {
			for _, dev := range inv.Devices {
				draDevUIDs[dev.Identity.UID] = true
			}
		}
	}
	for _, v := range d.agent.registry.All() {
		rp, ok := v.(model.ResourceProvider)
		if !ok {
			continue
		}
		resSpecs, err := rp.BuildResources(view)
		if err != nil {
			return err
		}
		for _, rs := range resSpecs {
			for _, rd := range rs.Devices {
				if draDevUIDs[rd.OwnerDeviceUID] {
					return fmt.Errorf("E16 runtime intersection violation: Device Plugin resource %q attempted to publish DRA-owned device %q",
						rs.ResourceName, rd.OwnerDeviceUID)
				}
			}
		}
		specs = append(specs, resSpecs...)
	}
	return d.agent.dpManager.ReconcileResources(ctx, view.Revision, specs)
}
func (d *dpSurface) Revoke(_ context.Context) error {
	d.agent.dpManager.RevokeAll()
	return nil
}

type metadataSurface struct{ agent *NodeAgent }

func (m *metadataSurface) Name() string        { return "node_metadata" }
func (m *metadataSurface) Stage() SurfaceStage { return StagePublish }
func (m *metadataSurface) Apply(ctx context.Context, view model.ImmutableView) error {
	// Codex P0-09: Kubernetes label values are strictly capped at 63 chars; store bounded hash label + full annotation!
	fullProfileName := m.agent.cfg.Profile.Metadata.Name
	labels := map[string]string{
		"kmockgpu.io/managed": "true",
		"kmockgpu.io/profile": BoundedLabelValue(fullProfileName),
	}
	annos := map[string]string{
		"kmockgpu.io/profile-name": fullProfileName,
		"kmockgpu.io/revision":     fmt.Sprintf("%d", view.Revision),
		"kmockgpu.io/epoch":        fmt.Sprintf("%d", view.AgentEpoch),
	}
	for _, g := range m.agent.cfg.Profile.Spec.AcceleratorGroups {
		labels[fmt.Sprintf("kmockgpu.io/vendor.%s", g.Vendor)] = "true"
	}

	m.agent.mu.Lock()
	m.agent.managedLabels = mapKeys(labels)
	m.agent.managedAnnos = mapKeys(annos)
	m.agent.mu.Unlock()

	if m.agent.cfg.MetadataClient != nil {
		if err := m.agent.cfg.MetadataClient.PatchManagedMetadata(ctx, view.NodeName, labels, annos); err != nil {
			return err
		}
	}
	if m.agent.cfg.NFDFeatureDir != "" {
		if err := os.MkdirAll(m.agent.cfg.NFDFeatureDir, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(m.agent.cfg.NFDFeatureDir, "kmockgpu-features"), []byte("kmockgpu.io/managed=true\n"), 0o644); err != nil {
			return err
		}
	}
	// NOTE (P0-09): Never write an empty `{}` placeholder CDI file into CDISpecDir;
	// real CDI v0.6.0 specs are managed exclusively by cdiSurface / mokkaL2Surface!
	return nil
}
func (m *metadataSurface) Revoke(ctx context.Context) error {
	m.agent.mu.Lock()
	lKeys := append([]string(nil), m.agent.managedLabels...)
	aKeys := append([]string(nil), m.agent.managedAnnos...)
	m.agent.mu.Unlock()

	var errs []error
	// P2-02: Aggregate cleanup errors so an API failure never skips local NFD/CDI cleanup!
	if m.agent.cfg.MetadataClient != nil {
		if err := m.agent.cfg.MetadataClient.RemoveManagedMetadata(ctx, m.agent.cfg.NodeName, lKeys, aKeys); err != nil {
			errs = append(errs, err)
		}
	}
	if m.agent.cfg.NFDFeatureDir != "" {
		if err := os.Remove(filepath.Join(m.agent.cfg.NFDFeatureDir, "kmockgpu-features")); err != nil && !os.IsNotExist(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type exporterSurface struct{ agent *NodeAgent }

func (e *exporterSurface) Name() string        { return "exporter" }
func (e *exporterSurface) Stage() SurfaceStage { return StagePublish }
func (e *exporterSurface) Apply(_ context.Context, view model.ImmutableView) error {
	e.agent.exporter.UpdateView(view)
	return nil
}
func (e *exporterSurface) Revoke(_ context.Context) error { return nil }

func mapKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
