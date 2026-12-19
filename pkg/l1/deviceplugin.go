package l1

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
	"syscall"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

// KubeletRegistration records one Register() call made by a Device Plugin endpoint to kubelet.
type KubeletRegistration struct {
	Version      string
	Endpoint     string
	ResourceName string
	RegisteredAt time.Time
}

// KubeletRegistrar abstracts the kubelet v1beta1 Registration RPC for both real kubelet gRPC and unit tests.
type KubeletRegistrar interface {
	Register(ctx context.Context, reg KubeletRegistration) error
}

// GRPCKubeletRegistrar implements real Kubernetes v1beta1 RegistrationClient over kubelet.sock (P0-01).
type GRPCKubeletRegistrar struct {
	KubeletSockPath string
	Timeout         time.Duration
}

// Register dials kubelet's Unix domain socket and executes the real v1beta1 Register RPC.
func (r *GRPCKubeletRegistrar) Register(ctx context.Context, reg KubeletRegistration) error {
	if r.KubeletSockPath == "" {
		return errors.New("kubelet socket path is empty")
	}
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := grpc.NewClient(
		"unix://"+r.KubeletSockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("create kubelet grpc client (%s): %w", r.KubeletSockPath, err)
	}
	defer func() { _ = conn.Close() }()

	client := pluginapi.NewRegistrationClient(conn)
	ver := reg.Version
	if ver == "" {
		ver = pluginapi.Version
	}
	_, err = client.Register(callCtx, &pluginapi.RegisterRequest{
		Version:      ver,
		Endpoint:     reg.Endpoint,
		ResourceName: reg.ResourceName,
		Options:      &pluginapi.DevicePluginOptions{},
	})
	if err != nil {
		return fmt.Errorf("kubelet Register(%s -> %s): %w", reg.ResourceName, reg.Endpoint, err)
	}
	return nil
}

// RawAllocateRequest models the EXACT fields real kubelet sends in v1beta1.ContainerAllocateRequest (P0-02):
// real kubelet ONLY provides ResourceName (via endpoint) and DeviceIDs (NO PodUID or ContainerName!).
type RawAllocateRequest struct {
	ResourceName string
	DeviceIDs    []string
	// Optional hints populated ONLY by internal/unit callers; production gRPC path leaves these empty
	// and resolves identity via two-stage Pod Informer / HAMi annotations / AllocationTicket.
	PodUID        string
	Namespace     string
	PodName       string
	ContainerName string
}

// ContainerAllocateRequest is kept as a type alias for backward compatibility with existing callers.
type ContainerAllocateRequest = RawAllocateRequest

// ContainerAllocateResponse models the kubelet Device Plugin ContainerAllocateResponse.
type ContainerAllocateResponse struct {
	AllocationSetUID string
	TicketID         string
	Envs             map[string]string
	Mounts           map[string]string // containerPath -> hostPath (read-only)
	Annotations      map[string]string
}

// AllocationHandler links Device Plugin Allocate() to the authoritative Allocation Ledger / TxCoordinator.
type AllocationHandler func(ctx context.Context, req RawAllocateRequest) (ContainerAllocateResponse, error)

// ListAndWatchFrame is one event-driven protobuf-verified frame emitted to kubelet.
type ListAndWatchFrame struct {
	Revision     uint64
	ResourceName string
	Devices      []ProtoDevice
	WireBytes    []byte
	ProtoSize    int
	EmittedAt    time.Time
}

type managedPlugin struct {
	pluginapi.UnimplementedDevicePluginServer

	mu                sync.RWMutex
	resourceName      string
	socketName        string
	socketPath        string
	listener          net.Listener
	grpcServer        *grpc.Server
	maxBytes          int
	includeTopo       bool
	revision          uint64
	latestFrame       *ListAndWatchFrame
	deviceIDSet       map[string]bool // Exact set of KubeletDevIDs belonging to THIS resource (P0-11)
	subscribers       map[chan ListAndWatchFrame]struct{}
	allocHandler      AllocationHandler
	registeredKubelet fileIdentity // Last kubelet.sock identity (inode + mtime) successfully registered (P1-01)
	closed            bool
}

func (p *managedPlugin) startServerLocked() error {
	_ = os.Remove(p.socketPath)
	ln, err := net.Listen("unix", p.socketPath)
	if err != nil {
		return fmt.Errorf("listen device plugin socket %s: %w", p.socketPath, err)
	}
	_ = os.Chmod(p.socketPath, 0o660)

	srv := grpc.NewServer()
	pluginapi.RegisterDevicePluginServer(srv, p)
	p.listener = ln
	p.grpcServer = srv
	go func(s *grpc.Server, l net.Listener) {
		_ = s.Serve(l)
	}(srv, ln)
	return nil
}

func (p *managedPlugin) restartEndpointLocked() error {
	if p.grpcServer != nil {
		p.grpcServer.Stop()
		p.grpcServer = nil
	}
	if p.listener != nil {
		_ = p.listener.Close()
		p.listener = nil
	}
	return p.startServerLocked()
}

// --- Real Kubernetes v1beta1 DevicePluginServer RPCs (P0-01) ---

func (p *managedPlugin) GetDevicePluginOptions(_ context.Context, _ *pluginapi.Empty) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{
		PreStartRequired:                false,
		GetPreferredAllocationAvailable: false,
	}, nil
}

func (p *managedPlugin) ListAndWatch(_ *pluginapi.Empty, stream pluginapi.DevicePlugin_ListAndWatchServer) error {
	ch, unsub := p.subscribe()
	defer unsub()

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return nil
		case frame, ok := <-ch:
			if !ok {
				return nil
			}
			resp := toKubeletListAndWatchResponse(frame.Devices)
			// Pre-send real proto.Size() check against actual k8s v1beta1 protobuf message!
			actualSize := proto.Size(resp)
			maxB := p.maxBytes
			if maxB <= 0 {
				maxB = DefaultSafeListAndWatchBudget
			}
			if err := ValidateBudget(actualSize, maxB); err != nil {
				return fmt.Errorf("refusing to send oversized ListAndWatchResponse for %s: %w", p.resourceName, err)
			}
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
	}
}

func (p *managedPlugin) Allocate(ctx context.Context, req *pluginapi.AllocateRequest) (*pluginapi.AllocateResponse, error) {
	p.mu.RLock()
	handler := p.allocHandler
	resName := p.resourceName
	p.mu.RUnlock()

	if handler == nil {
		return nil, errors.New("allocation handler not configured")
	}

	out := &pluginapi.AllocateResponse{
		ContainerResponses: make([]*pluginapi.ContainerAllocateResponse, 0, len(req.ContainerRequests)),
	}
	for _, creq := range req.ContainerRequests {
		if err := p.validateDeviceIDs(creq.DevicesIds); err != nil {
			return nil, err
		}
		cresp, err := handler(ctx, RawAllocateRequest{
			ResourceName: resName,
			DeviceIDs:    append([]string(nil), creq.DevicesIds...),
		})
		if err != nil {
			return nil, err
		}
		kresp := &pluginapi.ContainerAllocateResponse{
			Envs:        cresp.Envs,
			Annotations: cresp.Annotations,
		}
		for ctrPath, hostPath := range cresp.Mounts {
			kresp.Mounts = append(kresp.Mounts, &pluginapi.Mount{
				ContainerPath: ctrPath,
				HostPath:      hostPath,
				ReadOnly:      true,
			})
		}
		out.ContainerResponses = append(out.ContainerResponses, kresp)
	}
	return out, nil
}

func (p *managedPlugin) validateDeviceIDs(ids []string) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, id := range ids {
		if !p.deviceIDSet[id] {
			return fmt.Errorf("device ID %q does not belong to resource %q", id, p.resourceName)
		}
	}
	return nil
}

func toKubeletListAndWatchResponse(devs []ProtoDevice) *pluginapi.ListAndWatchResponse {
	out := &pluginapi.ListAndWatchResponse{
		Devices: make([]*pluginapi.Device, len(devs)),
	}
	for i, d := range devs {
		kd := &pluginapi.Device{
			ID:     d.ID,
			Health: d.Health,
		}
		if len(d.NUMANodes) > 0 {
			nodes := make([]*pluginapi.NUMANode, len(d.NUMANodes))
			for j, n := range d.NUMANodes {
				nodes[j] = &pluginapi.NUMANode{ID: n}
			}
			kd.Topology = &pluginapi.TopologyInfo{Nodes: nodes}
		}
		out.Devices[i] = kd
	}
	return out
}

func (p *managedPlugin) subscribe() (chan ListAndWatchFrame, func()) {
	ch := make(chan ListAndWatchFrame, 8)
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		close(ch)
		return ch, func() {}
	}
	p.subscribers[ch] = struct{}{}
	if p.latestFrame != nil {
		ch <- *p.latestFrame
	}
	p.mu.Unlock()

	unsub := func() {
		p.mu.Lock()
		if _, ok := p.subscribers[ch]; ok {
			delete(p.subscribers, ch)
			close(ch)
		}
		p.mu.Unlock()
	}
	return ch, unsub
}

func (p *managedPlugin) publish(frame ListAndWatchFrame, idSet map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if frame.Revision < p.revision {
		return
	}
	p.revision = frame.Revision
	p.deviceIDSet = idSet
	cp := frame
	p.latestFrame = &cp
	for ch := range p.subscribers {
		select {
		case ch <- cp:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- cp:
			default:
			}
		}
	}
}

func (p *managedPlugin) stop() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	for ch := range p.subscribers {
		close(ch)
		delete(p.subscribers, ch)
	}
	srv := p.grpcServer
	p.grpcServer = nil
	ln := p.listener
	p.listener = nil
	sockPath := p.socketPath
	p.mu.Unlock()

	if srv != nil {
		srv.Stop()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if sockPath != "" {
		_ = os.Remove(sockPath)
	}
}

// DevicePluginManager implements kmockgpu's Lifecycle-Aware Device Plugin manager (P0-01, P0-02, P1-01):
//   - Real Kubernetes v1beta1 DevicePlugin gRPC server per resource over Unix domain sockets
//   - Event-driven ListAndWatch with startup worst-case AND real proto.Size() pre-send validation
//   - Dynamic runtime resource add/remove with socket lifecycle management
//   - kubelet restart detection rebuilding deleted plugin sockets and retrying failed registrations
//   - Strict DeviceID-to-resource validation on every Allocate() call
type DevicePluginManager struct {
	mu               sync.RWMutex
	socketDir        string
	kubeletSockPath  string
	registrar        KubeletRegistrar
	requireRegistrar bool
	allocHandler     AllocationHandler
	plugins          map[string]*managedPlugin // resourceName -> plugin
	regCount         int
}

// NewDevicePluginManager creates a Lifecycle-Aware Device Plugin manager.
func NewDevicePluginManager(socketDir, kubeletSockPath string, registrar KubeletRegistrar, allocHandler AllocationHandler) (*DevicePluginManager, error) {
	if socketDir == "" {
		return nil, errors.New("socketDir must not be empty")
	}
	if err := os.MkdirAll(socketDir, 0o755); err != nil {
		return nil, fmt.Errorf("create device plugin socket dir: %w", err)
	}
	return &DevicePluginManager{
		socketDir:       socketDir,
		kubeletSockPath: kubeletSockPath,
		registrar:       registrar,
		allocHandler:    allocHandler,
		plugins:         make(map[string]*managedPlugin),
	}, nil
}

// SetRequireRegistrar enforces fail-closed registration in cluster mode (P0-01):
// refuses to report ready if Registrar is nil.
func (m *DevicePluginManager) SetRequireRegistrar(req bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requireRegistrar = req
}

// ReconcileResources dynamically registers new resources (starting real v1beta1 gRPC servers),
// pushes event-driven updates to existing ones, and cleanly revokes & unlinks removed resources.
func (m *DevicePluginManager) ReconcileResources(ctx context.Context, revision uint64, specs []model.ResourceSpec) error {
	prepared := make(map[string]struct {
		spec  model.ResourceSpec
		frame ListAndWatchFrame
		idSet map[string]bool
	}, len(specs))

	for _, spec := range specs {
		if spec.ResourceName == "" {
			return errors.New("resource spec missing resourceName")
		}
		if _, dup := prepared[spec.ResourceName]; dup {
			return fmt.Errorf("duplicate resourceName %q in reconcile batch", spec.ResourceName)
		}
		maxBytes := spec.MaxListAndWatchBytes
		if maxBytes <= 0 {
			maxBytes = DefaultSafeListAndWatchBudget
		}

		devIDs := make([]string, len(spec.Devices))
		protoDevs := make([]ProtoDevice, len(spec.Devices))
		idSet := make(map[string]bool, len(spec.Devices))
		for i, d := range spec.Devices {
			devIDs[i] = d.KubeletDevID
			idSet[d.KubeletDevID] = true
			health := HealthUnhealthy
			if d.Healthy {
				health = HealthHealthy
			}
			protoDevs[i] = ProtoDevice{
				ID:        d.KubeletDevID,
				Health:    health,
				NUMANodes: append([]int64(nil), d.NUMANodes...),
			}
		}

		// Startup worst-case budget check AND actual v1beta1 proto.Size() check!
		worstBytes := WorstCaseProtoSize(devIDs, spec.IncludeTopology)
		if err := ValidateBudget(worstBytes, maxBytes); err != nil {
			return fmt.Errorf("resource %q failed worst-case proto.Size() budget: %w", spec.ResourceName, err)
		}
		kResp := toKubeletListAndWatchResponse(protoDevs)
		actualBytes := proto.Size(kResp)
		if err := ValidateBudget(actualBytes, maxBytes); err != nil {
			return fmt.Errorf("resource %q failed pre-send proto.Size() budget: %w", spec.ResourceName, err)
		}
		wire := MarshalListAndWatchResponse(protoDevs)

		prepared[spec.ResourceName] = struct {
			spec  model.ResourceSpec
			frame ListAndWatchFrame
			idSet map[string]bool
		}{
			spec: spec,
			frame: ListAndWatchFrame{
				Revision:     revision,
				ResourceName: spec.ResourceName,
				Devices:      protoDevs,
				WireBytes:    wire,
				ProtoSize:    actualBytes,
				EmittedAt:    time.Now().UTC(),
			},
			idSet: idSet,
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.requireRegistrar && m.registrar == nil && len(prepared) > 0 {
		return errors.New("cluster mode requires a kubelet KubeletRegistrar; refusing to publish unmanaged sockets")
	}

	// Revoke removed resources cleanly.
	for resName, plug := range m.plugins {
		if _, keep := prepared[resName]; !keep {
			plug.stop()
			delete(m.plugins, resName)
		}
	}

	curKubeletID := statFileIdentity(m.kubeletSockPath)

	for resName, item := range prepared {
		plug, exists := m.plugins[resName]
		if !exists {
			sockName := sanitizeSocketName(resName)
			sockPath := filepath.Join(m.socketDir, sockName)
			plug = &managedPlugin{
				resourceName: resName,
				socketName:   sockName,
				socketPath:   sockPath,
				maxBytes:     item.spec.MaxListAndWatchBytes,
				includeTopo:  item.spec.IncludeTopology,
				subscribers:  make(map[chan ListAndWatchFrame]struct{}),
				allocHandler: m.allocHandler,
			}
			plug.publish(item.frame, item.idSet)
			if err := plug.startServerLocked(); err != nil {
				plug.stop()
				return err
			}
			m.plugins[resName] = plug

			if m.registrar != nil {
				if err := m.registrar.Register(ctx, KubeletRegistration{
					Version:      pluginapi.Version,
					Endpoint:     sockName,
					ResourceName: resName,
					RegisteredAt: time.Now().UTC(),
				}); err != nil {
					plug.stop()
					delete(m.plugins, resName)
					return fmt.Errorf("register resource %q with kubelet: %w", resName, err)
				}
				plug.registeredKubelet = curKubeletID
				m.regCount++
			}
		} else {
			plug.publish(item.frame, item.idSet)
		}
	}

	return nil
}

// SubscribeListAndWatch opens an internal event-driven ListAndWatch stream for resourceName.
func (m *DevicePluginManager) SubscribeListAndWatch(resourceName string) (<-chan ListAndWatchFrame, func(), error) {
	m.mu.RLock()
	plug, ok := m.plugins[resourceName]
	m.mu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("device plugin for resource %q is not registered", resourceName)
	}
	ch, unsub := plug.subscribe()
	return ch, unsub, nil
}

// Allocate routes an allocation request after verifying the resource & every requested DeviceID belong to it (P0-11).
func (m *DevicePluginManager) Allocate(ctx context.Context, req RawAllocateRequest) (ContainerAllocateResponse, error) {
	m.mu.RLock()
	plug, ok := m.plugins[req.ResourceName]
	handler := m.allocHandler
	m.mu.RUnlock()
	if !ok {
		return ContainerAllocateResponse{}, fmt.Errorf("resource %q not registered on this node", req.ResourceName)
	}
	if err := plug.validateDeviceIDs(req.DeviceIDs); err != nil {
		return ContainerAllocateResponse{}, err
	}
	if handler == nil {
		return ContainerAllocateResponse{}, errors.New("allocation handler not configured")
	}
	return handler(ctx, req)
}

// CheckKubeletRestart inspects BOTH kubelet.sock identity (inode + mtime) AND every plugin's own socket existence (P1-01):
//   - If kubelet deleted plugin sockets on restart or kubelet.sock was recreated (even reusing the same inode), recreates & re-serves the gRPC endpoint
//   - Only advances registeredKubelet AFTER Register() succeeds so transient failures retry on subsequent checks
//   - Never returns a fake re-registration count when registrar is nil
func (m *DevicePluginManager) CheckKubeletRestart(ctx context.Context) (reRegistered int, err error) {
	if m.kubeletSockPath == "" {
		return 0, nil
	}
	curID := statFileIdentity(m.kubeletSockPath)
	if !curID.valid {
		return 0, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.registrar == nil {
		if m.requireRegistrar {
			return 0, errors.New("cannot re-register after kubelet restart: registrar is nil")
		}
		return 0, nil
	}

	names := make([]string, 0, len(m.plugins))
	for name := range m.plugins {
		names = append(names, name)
	}
	sort.Strings(names)

	var errs []error
	for _, name := range names {
		plug := m.plugins[name]
		_, sockErr := os.Stat(plug.socketPath)
		sockMissing := os.IsNotExist(sockErr)
		kubeletChanged := plug.registeredKubelet.valid && curID != plug.registeredKubelet
		neverRegistered := !plug.registeredKubelet.valid

		if !sockMissing && !kubeletChanged && !neverRegistered {
			continue
		}

		// Rebuild deleted or stale plugin gRPC socket endpoint BEFORE calling kubelet Register() (P1-01).
		if sockMissing || kubeletChanged {
			plug.mu.Lock()
			rerr := plug.restartEndpointLocked()
			plug.mu.Unlock()
			if rerr != nil {
				errs = append(errs, fmt.Errorf("rebuild endpoint %q: %w", name, rerr))
				continue
			}
		}

		if rerr := m.registrar.Register(ctx, KubeletRegistration{
			Version:      pluginapi.Version,
			Endpoint:     plug.socketName,
			ResourceName: plug.resourceName,
			RegisteredAt: time.Now().UTC(),
		}); rerr != nil {
			// Do NOT update plug.registeredKubelet so next tick retries!
			errs = append(errs, fmt.Errorf("re-register %q after kubelet restart: %w", name, rerr))
			continue
		}

		plug.registeredKubelet = curID
		m.regCount++
		reRegistered++
	}

	return reRegistered, errors.Join(errs...)
}

// WatchKubeletRestart polls kubelet.sock & plugin endpoints at interval until ctx is cancelled.
func (m *DevicePluginManager) WatchKubeletRestart(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = m.CheckKubeletRestart(ctx)
		}
	}
}

// ActiveResources returns sorted active resource names currently served by this manager.
func (m *DevicePluginManager) ActiveResources() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.plugins))
	for name := range m.plugins {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// SocketPaths returns all currently active socket paths on disk.
func (m *DevicePluginManager) SocketPaths() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.plugins))
	for _, p := range m.plugins {
		out = append(out, p.socketPath)
	}
	sort.Strings(out)
	return out
}

// RevokeAll cleanly stops all gRPC servers, closes streams, and removes all socket files (E17).
func (m *DevicePluginManager) RevokeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for name, plug := range m.plugins {
		plug.stop()
		delete(m.plugins, name)
	}
}

func sanitizeSocketName(resourceName string) string {
	r := strings.NewReplacer("/", "-", ".", "-", "_", "-")
	return "kmockgpu-" + r.Replace(resourceName) + ".sock"
}

type fileIdentity struct {
	ino         uint64
	modTimeNano int64
	valid       bool
}

func statFileIdentity(path string) fileIdentity {
	if path == "" {
		return fileIdentity{}
	}
	fi, err := os.Stat(path)
	if err != nil {
		return fileIdentity{}
	}
	var ino uint64
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		ino = st.Ino
	}
	return fileIdentity{
		ino:         ino,
		modTimeNano: fi.ModTime().UnixNano(),
		valid:       true,
	}
}
