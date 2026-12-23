package dra

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"google.golang.org/grpc"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	drav1 "k8s.io/kubelet/pkg/apis/dra/v1"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
)

// ClaimStore looks up Kubernetes ResourceClaim objects during NodePrepareResources.
type ClaimStore interface {
	GetClaim(ctx context.Context, namespace, name string) (*resourcev1.ResourceClaim, error)
}

// KubeClaimStore fetches real resource.k8s.io/v1 ResourceClaims from the Kubernetes API Server.
type KubeClaimStore struct {
	cs kubernetes.Interface
}

func NewKubeClaimStore(cs kubernetes.Interface) *KubeClaimStore {
	return &KubeClaimStore{cs: cs}
}

func (k *KubeClaimStore) GetClaim(ctx context.Context, namespace, name string) (*resourcev1.ResourceClaim, error) {
	return k.cs.ResourceV1().ResourceClaims(namespace).Get(ctx, name, metav1.GetOptions{})
}

// MemoryClaimStore is an in-memory ClaimStore for hermetic unit/integration tests.
type MemoryClaimStore struct {
	mu     sync.RWMutex
	claims map[string]*resourcev1.ResourceClaim // ns/name -> claim
}

func NewMemoryClaimStore() *MemoryClaimStore {
	return &MemoryClaimStore{claims: make(map[string]*resourcev1.ResourceClaim)}
}

func (m *MemoryClaimStore) Put(c *resourcev1.ResourceClaim) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.claims[c.Namespace+"/"+c.Name] = c.DeepCopy()
}

func (m *MemoryClaimStore) GetClaim(_ context.Context, namespace, name string) (*resourcev1.ResourceClaim, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.claims[namespace+"/"+name]
	if !ok {
		return nil, fmt.Errorf("ResourceClaim %s/%s not found", namespace, name)
	}
	return c.DeepCopy(), nil
}

// NodeHooks bridges the DRA gRPC plugin directly to NodeAgent's authoritative DRA device index,
// FaultEngine quota reservation, WAL Ledger persistence, and Scoped UDS allocation surfaces.
type NodeHooks interface {
	// LookupDRADevice strictly resolves <driverName, poolName, deviceName> from DRA-owned inventory only (P0-08).
	LookupDRADevice(driverName, poolName, deviceName string) (model.DeviceSpec, bool)
	CommitDRAAllocation(ctx context.Context, set model.AllocationSet) (allocDir string, err error)
	RevokeDRAAllocationBySetUID(ctx context.Context, setUID string) error
	RevokeDRADriverClaim(ctx context.Context, driverName, claimUID string) error
	AgentEpoch() uint64
	CurrentRevision() uint64
}

type preparedClaimRecord struct {
	claimUID   string
	generation uint64
	setUIDs    []string
	bindings   []PreparedDeviceBinding
	devices    []*drav1.Device
}

// PluginServer implements real Kubernetes kubelet DRAPluginServer (v1.DRAPlugin) AND
// kubelet pluginregistration RegistrationServer over Unix Domain Sockets.
type PluginServer struct {
	drav1.UnimplementedDRAPluginServer
	registerapi.UnimplementedRegistrationServer

	nodeName   string
	driverName string
	pluginDir  string
	regDir     string
	pluginSock string
	regSock    string
	claims     ClaimStore
	hooks      NodeHooks
	cdiMgr     *ClaimCDIManager
	nowFunc    func() time.Time

	mu         sync.Mutex
	claimLocks map[string]*sync.Mutex          // per-claim serialization (Codex P0-11)
	claimGens  map[string]uint64               // monotonic per-(driver, claimUID) generation (Codex P0-13)
	prepared   map[string]*preparedClaimRecord // claimUID -> prepared record
	registered bool
	regError   string
	grpcSrv    *grpc.Server
	regGRPCSrv *grpc.Server
	pluginLn   net.Listener
	regLn      net.Listener
}

// PluginConfig configures one DRA driver gRPC server for a node.
type PluginConfig struct {
	NodeName   string
	DriverName string
	PluginDir  string // e.g., /var/lib/kubelet/plugins/<driverName>
	RegDir     string // e.g., /var/lib/kubelet/plugins_registry
	Claims     ClaimStore
	Hooks      NodeHooks
	CDIManager *ClaimCDIManager
	NowFunc    func() time.Time
}

// NewPluginServer creates a DRAPluginServer + RegistrationServer instance.
func NewPluginServer(cfg PluginConfig) (*PluginServer, error) {
	if cfg.NodeName == "" || cfg.DriverName == "" {
		return nil, errors.New("nodeName and driverName are required")
	}
	if cfg.Hooks == nil {
		return nil, errors.New("DRA NodeHooks must not be nil")
	}
	if cfg.CDIManager == nil {
		return nil, errors.New("DRA ClaimCDIManager must not be nil")
	}
	nowFn := cfg.NowFunc
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &PluginServer{
		nodeName:   cfg.NodeName,
		driverName: cfg.DriverName,
		pluginDir:  cfg.PluginDir,
		regDir:     cfg.RegDir,
		claims:     cfg.Claims,
		hooks:      cfg.Hooks,
		cdiMgr:     cfg.CDIManager,
		nowFunc:    nowFn,
		claimLocks: make(map[string]*sync.Mutex),
		claimGens:  make(map[string]uint64),
		prepared:   make(map[string]*preparedClaimRecord),
	}, nil
}

// Start binds the DRA plugin UDS and kubelet pluginregistration UDS and serves gRPC.
// P2-01: Captures server pointers locally before launching goroutines to prevent Stop() data races.
func (p *PluginServer) Start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.grpcSrv != nil {
		return nil
	}
	if p.pluginDir == "" || p.regDir == "" {
		return errors.New("pluginDir and regDir must be configured before Start()")
	}
	if err := os.MkdirAll(p.pluginDir, 0o755); err != nil {
		return fmt.Errorf("create DRA pluginDir: %w", err)
	}
	if err := os.MkdirAll(p.regDir, 0o755); err != nil {
		return fmt.Errorf("create DRA regDir: %w", err)
	}

	p.pluginSock = filepath.Join(p.pluginDir, "dra.sock")
	p.regSock = filepath.Join(p.regDir, sanitizeFilenamePart(p.driverName)+"-reg.sock")
	if err := removeIfSocket(p.pluginSock); err != nil {
		return err
	}
	if err := removeIfSocket(p.regSock); err != nil {
		return err
	}

	pluginLn, err := net.Listen("unix", p.pluginSock)
	if err != nil {
		return fmt.Errorf("listen DRA plugin socket %s: %w", p.pluginSock, err)
	}
	regLn, err := net.Listen("unix", p.regSock)
	if err != nil {
		_ = pluginLn.Close()
		_ = os.Remove(p.pluginSock)
		return fmt.Errorf("listen DRA registrar socket %s: %w", p.regSock, err)
	}

	grpcSrv := grpc.NewServer()
	drav1.RegisterDRAPluginServer(grpcSrv, p)
	regSrv := grpc.NewServer()
	registerapi.RegisterRegistrationServer(regSrv, p)

	p.grpcSrv = grpcSrv
	p.regGRPCSrv = regSrv
	p.pluginLn = pluginLn
	p.regLn = regLn

	go func(s *grpc.Server, l net.Listener) { _ = s.Serve(l) }(grpcSrv, pluginLn)
	go func(s *grpc.Server, l net.Listener) { _ = s.Serve(l) }(regSrv, regLn)
	return nil
}

// Stop gracefully stops both gRPC servers and removes ONLY this driver's sockets and CDI files (Codex P2-01).
func (p *PluginServer) Stop() error {
	p.mu.Lock()
	grpcSrv := p.grpcSrv
	regSrv := p.regGRPCSrv
	pSock := p.pluginSock
	rSock := p.regSock
	p.grpcSrv = nil
	p.regGRPCSrv = nil
	p.pluginLn = nil
	p.regLn = nil
	p.mu.Unlock()

	if regSrv != nil {
		regSrv.Stop()
	}
	if grpcSrv != nil {
		grpcSrv.Stop()
	}
	var errs []error
	if pSock != "" {
		if err := os.Remove(pSock); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if rSock != "" {
		if err := os.Remove(rSock); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if err := p.cdiMgr.RemoveDriverSpecs(p.driverName); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (p *PluginServer) PluginSocketPath() string       { return p.pluginSock }
func (p *PluginServer) RegistrationSocketPath() string { return p.regSock }
func (p *PluginServer) DriverName() string             { return p.driverName }
func (p *PluginServer) IsRegistered() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.registered
}
func (p *PluginServer) RegistrationError() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.regError
}

// RenewActiveClaimCDISpecs refreshes Agent-HMAC-signed CDI specs for all active prepared claims
// BEFORE TTL expiry (Codex P1-12).
func (p *PluginServer) RenewActiveClaimCDISpecs(now time.Time) error {
	p.mu.Lock()
	recs := make([]*preparedClaimRecord, 0, len(p.prepared))
	for _, r := range p.prepared {
		recs = append(recs, r)
	}
	p.mu.Unlock()

	var errs []error
	for _, r := range recs {
		cl := p.lockForClaim(r.claimUID)
		cl.Lock()
		p.mu.Lock()
		cur, stillActive := p.prepared[r.claimUID]
		p.mu.Unlock()
		if stillActive && cur != nil {
			if _, _, err := p.cdiMgr.WriteClaimSpec(
				p.driverName,
				cur.claimUID,
				cur.generation,
				p.hooks.AgentEpoch(),
				p.hooks.CurrentRevision(),
				cur.bindings,
				now,
			); err != nil {
				errs = append(errs, fmt.Errorf("renew DRA CDI spec for claim %s: %w", cur.claimUID, err))
			}
		}
		cl.Unlock()
	}
	return errors.Join(errs...)
}

// SeedClaimGeneration seeds the monotonic generation counter on startup from replayed WAL records (P0-13, P1-12).
func (p *PluginServer) SeedClaimGeneration(claimUID string, gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if gen > p.claimGens[claimUID] {
		p.claimGens[claimUID] = gen
	}
}

// RestorePreparedClaim reconstructs an active preparedClaimRecord from WAL-replayed AllocationSets
// after an Agent restart so subsequent NodePrepareResources retries for the same claimUID are
// strictly idempotent (zero duplicate quota reservation) and immediately tracked for CDI renewal (Codex P0-09).
func (p *PluginServer) RestorePreparedClaim(
	claimUID string,
	sets []*model.AllocationSet,
	lookupDev func(deviceUID string) (model.DeviceSpec, bool),
	allocDirFor func(setUID string) string,
	poolFor func(dev model.DeviceSpec) string,
) error {
	if claimUID == "" || len(sets) == 0 {
		return nil
	}
	var (
		maxGen   uint64
		setUIDs  []string
		bindings []PreparedDeviceBinding
		devMeta  []struct {
			baseReq string
			shareID string
			pool    string
			devName string
		}
	)
	for _, s := range sets {
		if s == nil {
			continue
		}
		if s.Generation > maxGen {
			maxGen = s.Generation
		}
		setUIDs = append(setUIDs, s.UID)
		baseReq := s.ContainerName
		shareID := ""
		if idx := strings.IndexByte(s.ContainerName, ':'); idx > 0 {
			baseReq = s.ContainerName[:idx]
			shareID = s.ContainerName[idx+1:]
		}
		allocDir := ""
		if allocDirFor != nil {
			allocDir = allocDirFor(s.UID)
		}
		for _, e := range s.Entries {
			dev, ok := lookupDev(e.DeviceUID)
			if !ok {
				continue
			}
			effShare := shareID
			if effShare == "" {
				effShare = e.PartitionUID
			}
			bindings = append(bindings, PreparedDeviceBinding{
				RequestName: baseReq,
				ShareID:     effShare,
				Device:      dev,
				AllocSetUID: s.UID,
				AllocDir:    allocDir,
			})
			pool := p.nodeName
			if poolFor != nil {
				pool = poolFor(dev)
			}
			devMeta = append(devMeta, struct {
				baseReq string
				shareID string
				pool    string
				devName string
			}{
				baseReq: baseReq,
				shareID: effShare,
				pool:    pool,
				devName: DRADeviceName(dev),
			})
		}
	}
	if len(bindings) == 0 {
		return nil
	}
	if maxGen == 0 {
		maxGen = 1
	}

	_, cdiIDsByKey, err := p.cdiMgr.WriteClaimSpec(
		p.driverName,
		claimUID,
		maxGen,
		p.hooks.AgentEpoch(),
		p.hooks.CurrentRevision(),
		bindings,
		p.nowFunc(),
	)
	if err != nil {
		return fmt.Errorf("refresh restored DRA CDI spec for claim %s: %w", claimUID, err)
	}

	outDevs := make([]*drav1.Device, 0, len(devMeta))
	for _, m := range devMeta {
		bKey := BindingKey(m.baseReq, m.devName, m.shareID)
		d := &drav1.Device{
			RequestNames: []string{m.baseReq},
			PoolName:     m.pool,
			DeviceName:   m.devName,
			CdiDeviceIds: cdiIDsByKey[bKey],
		}
		if m.shareID != "" {
			s := m.shareID
			d.ShareId = &s
		}
		outDevs = append(outDevs, d)
	}

	p.mu.Lock()
	if maxGen > p.claimGens[claimUID] {
		p.claimGens[claimUID] = maxGen
	}
	p.prepared[claimUID] = &preparedClaimRecord{
		claimUID:   claimUID,
		generation: maxGen,
		setUIDs:    setUIDs,
		bindings:   bindings,
		devices:    outDevs,
	}
	p.mu.Unlock()
	return nil
}

// --- pluginregistration/v1.RegistrationServer ---

func (p *PluginServer) GetInfo(_ context.Context, _ *registerapi.InfoRequest) (*registerapi.PluginInfo, error) {
	return &registerapi.PluginInfo{
		Type:              registerapi.DRAPlugin,
		Name:              p.driverName,
		Endpoint:          p.pluginSock,
		SupportedVersions: []string{drav1.DRAPluginService},
	}, nil
}

func (p *PluginServer) NotifyRegistrationStatus(_ context.Context, status *registerapi.RegistrationStatus) (*registerapi.RegistrationStatusResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registered = status.GetPluginRegistered()
	p.regError = status.GetError()
	return &registerapi.RegistrationStatusResponse{}, nil
}

// --- dra/v1.DRAPluginServer ---

func (p *PluginServer) NodePrepareResources(ctx context.Context, req *drav1.NodePrepareResourcesRequest) (*drav1.NodePrepareResourcesResponse, error) {
	resp := &drav1.NodePrepareResourcesResponse{
		Claims: make(map[string]*drav1.NodePrepareResourceResponse, len(req.GetClaims())),
	}
	for _, claimRef := range req.GetClaims() {
		uid := claimRef.GetUid()
		if uid == "" || claimRef.GetNamespace() == "" || claimRef.GetName() == "" {
			resp.Claims[uid] = &drav1.NodePrepareResourceResponse{
				Error: "invalid claim reference: namespace, name, and uid are required",
			}
			continue
		}
		devs, err := p.prepareSingleClaim(ctx, claimRef)
		if err != nil {
			resp.Claims[uid] = &drav1.NodePrepareResourceResponse{Error: err.Error()}
			continue
		}
		resp.Claims[uid] = &drav1.NodePrepareResourceResponse{Devices: devs}
	}
	return resp, nil
}

func (p *PluginServer) NodeUnprepareResources(ctx context.Context, req *drav1.NodeUnprepareResourcesRequest) (*drav1.NodeUnprepareResourcesResponse, error) {
	resp := &drav1.NodeUnprepareResourcesResponse{
		Claims: make(map[string]*drav1.NodeUnprepareResourceResponse, len(req.GetClaims())),
	}
	for _, claimRef := range req.GetClaims() {
		uid := claimRef.GetUid()
		if err := p.unprepareSingleClaim(ctx, uid); err != nil {
			resp.Claims[uid] = &drav1.NodeUnprepareResourceResponse{Error: err.Error()}
			continue
		}
		resp.Claims[uid] = &drav1.NodeUnprepareResourceResponse{}
	}
	return resp, nil
}

func (p *PluginServer) lockForClaim(claimUID string) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	l, ok := p.claimLocks[claimUID]
	if !ok {
		l = &sync.Mutex{}
		p.claimLocks[claimUID] = l
	}
	return l
}

func (p *PluginServer) prepareSingleClaim(ctx context.Context, ref *drav1.Claim) ([]*drav1.Device, error) {
	// P0-11: Serialize all Prepare/Unprepare operations for the same (driver, claimUID)!
	cl := p.lockForClaim(ref.Uid)
	cl.Lock()
	defer cl.Unlock()

	p.mu.Lock()
	existing := p.prepared[ref.Uid]
	p.mu.Unlock()
	if existing != nil {
		// Idempotent replay: verify CDI spec is still valid (E15) before returning cached devices!
		if _, verr := p.cdiMgr.VerifyClaimSpec(p.driverName, ref.Uid, p.hooks.AgentEpoch(), p.nowFunc()); verr == nil {
			return append([]*drav1.Device(nil), existing.devices...), nil
		}
		// Refresh expired/epoch-shifted CDI spec for already-prepared claim without double-deducting quota!
		if _, _, werr := p.cdiMgr.WriteClaimSpec(
			p.driverName, ref.Uid, existing.generation, p.hooks.AgentEpoch(), p.hooks.CurrentRevision(), existing.bindings, p.nowFunc(),
		); werr == nil {
			if _, verr := p.cdiMgr.VerifyClaimSpec(p.driverName, ref.Uid, p.hooks.AgentEpoch(), p.nowFunc()); verr == nil {
				return append([]*drav1.Device(nil), existing.devices...), nil
			}
		}
		return nil, fmt.Errorf("prepared claim %s failed E15 CDI verification", ref.Uid)
	}

	if p.claims == nil {
		return nil, errors.New("DRA ClaimStore is not configured (fail-closed)")
	}
	claim, err := p.claims.GetClaim(ctx, ref.Namespace, ref.Name)
	if err != nil {
		return nil, fmt.Errorf("fetch ResourceClaim %s/%s: %w", ref.Namespace, ref.Name, err)
	}
	// P0-08: Strict Claim UID check prevents delayed Prepare from consuming a recreated claim!
	if string(claim.UID) != ref.Uid {
		return nil, fmt.Errorf("ResourceClaim %s/%s UID mismatch (got %q, expected %q): refusing stale prepare",
			ref.Namespace, ref.Name, claim.UID, ref.Uid)
	}
	if claim.Status.Allocation == nil || len(claim.Status.Allocation.Devices.Results) == 0 {
		return nil, fmt.Errorf("ResourceClaim %s/%s has no device allocation", ref.Namespace, ref.Name)
	}

	// Collect allocation results belonging strictly to this driver & node's authoritative DRA pool index (P0-08)!
	type allocatedDev struct {
		result   resourcev1.DeviceRequestAllocationResult
		baseReq  string
		shareID  string
		spec     model.DeviceSpec
		memBytes uint64
		compBP   int64
	}
	var matched []allocatedDev
	for _, res := range claim.Status.Allocation.Devices.Results {
		if res.Driver != p.driverName {
			continue
		}
		// P1-13: Reject unsupported AdminAccess explicitly instead of silently charging workload quota!
		if res.AdminAccess != nil && *res.AdminAccess {
			return nil, fmt.Errorf("ResourceClaim %s/%s request %q uses AdminAccess, which is not authorized for workload DRA preparation",
				ref.Namespace, ref.Name, res.Request)
		}
		// P0-08: Resolve strictly through <driver, pool, deviceName> DRA-only index!
		devSpec, found := p.hooks.LookupDRADevice(p.driverName, res.Pool, res.Device)
		if !found {
			return nil, fmt.Errorf("allocated DRA device (%s, %s, %s) not found in node %q DRA inventory (fail-closed)",
				p.driverName, res.Pool, res.Device, p.nodeName)
		}
		if !devSpec.Healthy || !devSpec.BusPresent {
			return nil, fmt.Errorf("allocated DRA device %q is unhealthy or bus-absent (fail-closed)", res.Device)
		}

		// P1-13: Distinguish explicit 0-valued ConsumedCapacity from omitted key!
		memBytes := devSpec.AllocatableMemBytes
		if qty, ok := lookupCapacity(res.ConsumedCapacity, p.driverName, "memory"); ok {
			if qty.Value() < 0 {
				return nil, fmt.Errorf("negative consumed memory capacity on request %q", res.Request)
			}
			memBytes = uint64(qty.Value())
		}
		compBP := devSpec.ComputeBasisPoints
		if qty, ok := lookupCapacity(res.ConsumedCapacity, p.driverName, "computeBasisPoints"); ok {
			if qty.Value() < 0 {
				return nil, fmt.Errorf("negative consumed computeBasisPoints on request %q", res.Request)
			}
			compBP = qty.Value()
		}

		// P1-14: Normalize prioritized firstAvailable subrequest ("training/h100" -> "training").
		baseReq := normalizeBaseRequestName(res.Request)
		shareID := ""
		if res.ShareID != nil {
			shareID = string(*res.ShareID)
		}
		matched = append(matched, allocatedDev{
			result:   res,
			baseReq:  baseReq,
			shareID:  shareID,
			spec:     devSpec,
			memBytes: memBytes,
			compBP:   compBP,
		})
	}
	if len(matched) == 0 {
		return nil, fmt.Errorf("ResourceClaim %s/%s contains no devices for driver %q", ref.Namespace, ref.Name, p.driverName)
	}

	// P0-13: Allocate a fresh monotonic generation so persistent claim reuse & retries NEVER collide with revoked tombstones!
	p.mu.Lock()
	p.claimGens[ref.Uid]++
	gen := p.claimGens[ref.Uid]
	p.mu.Unlock()

	// P0-09 & P0-10: Group entries by (baseReq, shareID) and create an independent, driver+claim+request-scoped
	// AllocationSet so:
	//  - Two drivers in the same claim NEVER collide on AllocationSet UID or revoke each other!
	//  - Two containers consuming different requests ("training" vs "monitoring") get isolated directories!
	type reqGroupKey struct {
		baseReq string
		shareID string
	}
	byReq := make(map[reqGroupKey][]allocatedDev)
	var reqKeys []reqGroupKey
	for _, m := range matched {
		k := reqGroupKey{baseReq: m.baseReq, shareID: m.shareID}
		if _, seen := byReq[k]; !seen {
			reqKeys = append(reqKeys, k)
		}
		byReq[k] = append(byReq[k], m)
	}
	sort.Slice(reqKeys, func(i, j int) bool {
		if reqKeys[i].baseReq != reqKeys[j].baseReq {
			return reqKeys[i].baseReq < reqKeys[j].baseReq
		}
		return reqKeys[i].shareID < reqKeys[j].shareID
	})

	var committedSetUIDs []string
	var bindings []PreparedDeviceBinding

	rollbackCommitted := func() {
		for _, suid := range committedSetUIDs {
			_ = p.hooks.RevokeDRAAllocationBySetUID(ctx, suid)
		}
	}

	for _, rk := range reqKeys {
		items := byReq[rk]
		// Synthetic PodUID scopes strictly to (driverName, claimUID) so Unprepare on driver A NEVER touches driver B (P0-09)!
		scopedPodUID := DRADriverClaimPodUID(p.driverName, ref.Uid)
		scopedContainer := rk.baseReq
		if rk.shareID != "" {
			scopedContainer += ":" + rk.shareID
		}
		setUID := model.ComputeAllocationSetUID(scopedPodUID, scopedContainer, gen)

		entries := make([]model.AllocationEntry, 0, len(items))
		for _, m := range items {
			entries = append(entries, model.AllocationEntry{
				Vendor:             m.spec.Identity.Vendor,
				ResourceName:       p.driverName,
				DeviceUID:          m.spec.Identity.UID,
				VendorUUID:         m.spec.Identity.VendorUUID,
				PartitionUID:       m.shareID,
				MemoryBytes:        m.memBytes,
				ComputeBasisPoints: m.compBP,
				Source:             model.AllocationSourceDRA,
			})
		}

		set := model.AllocationSet{
			UID:           setUID,
			NodeName:      p.nodeName,
			PodUID:        scopedPodUID,
			Namespace:     ref.Namespace,
			PodName:       ref.Name,
			ContainerName: scopedContainer,
			Generation:    gen,
			TxKey:         model.ComputeTxKey(scopedPodUID, scopedContainer, fmt.Sprintf("%s|gen=%d", p.driverName, gen)),
			Entries:       entries,
			Phase:         model.AllocationPhaseBound,
			Revision:      p.hooks.CurrentRevision(),
		}

		allocDir, err := p.hooks.CommitDRAAllocation(ctx, set)
		if err != nil {
			rollbackCommitted()
			return nil, fmt.Errorf("commit DRA allocation for claim %s req %s: %w", ref.Uid, rk.baseReq, err)
		}
		committedSetUIDs = append(committedSetUIDs, set.UID)

		for _, m := range items {
			bindings = append(bindings, PreparedDeviceBinding{
				RequestName: m.baseReq,
				ShareID:     m.shareID,
				Device:      m.spec,
				AllocSetUID: set.UID,
				AllocDir:    allocDir,
			})
		}
	}

	// Write AND immediately verify Agent-HMAC-signed read-only CDI v0.6.0 spec (E15).
	_, cdiIDsByKey, err := p.cdiMgr.WriteClaimSpec(
		p.driverName,
		ref.Uid,
		gen,
		p.hooks.AgentEpoch(),
		p.hooks.CurrentRevision(),
		bindings,
		p.nowFunc(),
	)
	if err != nil {
		rollbackCommitted()
		return nil, fmt.Errorf("write DRA CDI spec for claim %s: %w", ref.Uid, err)
	}
	if _, err := p.cdiMgr.VerifyClaimSpec(p.driverName, ref.Uid, p.hooks.AgentEpoch(), p.nowFunc()); err != nil {
		_ = p.cdiMgr.RemoveClaimSpec(p.driverName, ref.Uid)
		rollbackCommitted()
		return nil, fmt.Errorf("verify DRA CDI spec for claim %s: %w", ref.Uid, err)
	}

	outDevs := make([]*drav1.Device, 0, len(matched))
	for _, m := range matched {
		devName := DRADeviceName(m.spec)
		bKey := BindingKey(m.baseReq, devName, m.shareID)
		d := &drav1.Device{
			RequestNames: []string{m.baseReq}, // P1-14: Normalized base request name!
			PoolName:     m.result.Pool,
			DeviceName:   m.result.Device,
			CdiDeviceIds: cdiIDsByKey[bKey],
		}
		if m.result.ShareID != nil {
			s := string(*m.result.ShareID)
			d.ShareId = &s
		}
		outDevs = append(outDevs, d)
	}

	p.mu.Lock()
	p.prepared[ref.Uid] = &preparedClaimRecord{
		claimUID:   ref.Uid,
		generation: gen,
		setUIDs:    committedSetUIDs,
		bindings:   bindings,
		devices:    outDevs,
	}
	p.mu.Unlock()
	return outDevs, nil
}

func (p *PluginServer) unprepareSingleClaim(ctx context.Context, claimUID string) error {
	cl := p.lockForClaim(claimUID)
	cl.Lock()
	defer cl.Unlock()

	// Always remove THIS driver's CDI spec and revoke ONLY THIS driver's allocations for claimUID (P0-09)!
	var errs []error
	if err := p.cdiMgr.RemoveClaimSpec(p.driverName, claimUID); err != nil {
		errs = append(errs, err)
	}
	if err := p.hooks.RevokeDRADriverClaim(ctx, p.driverName, claimUID); err != nil {
		errs = append(errs, err)
	}
	p.mu.Lock()
	delete(p.prepared, claimUID)
	p.mu.Unlock()
	return errors.Join(errs...)
}

// DRADriverClaimPodUID constructs the driver-scoped synthetic PodUID preventing multi-driver collisions (Codex P0-09).
func DRADriverClaimPodUID(driverName, claimUID string) string {
	return "dra-claim|" + driverName + "|" + claimUID
}

func normalizeBaseRequestName(req string) string {
	if idx := strings.IndexByte(req, '/'); idx > 0 {
		return req[:idx]
	}
	return req
}

func lookupCapacity(caps map[resourcev1.QualifiedName]resource.Quantity, driverName, key string) (resource.Quantity, bool) {
	if len(caps) == 0 {
		return resource.Quantity{}, false
	}
	if q, ok := caps[resourcev1.QualifiedName(key)]; ok {
		return q, true
	}
	if q, ok := caps[resourcev1.QualifiedName(driverName+"/"+key)]; ok {
		return q, true
	}
	return resource.Quantity{}, false
}

func removeIfSocket(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("refusing to remove non-socket path %s (fail-closed)", path)
	}
	return os.Remove(path)
}
