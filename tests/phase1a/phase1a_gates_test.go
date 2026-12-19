package phase1a_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/defaults"
)

type recordingRegistrar struct {
	mu   sync.Mutex
	regs []l1.KubeletRegistration
}

func (r *recordingRegistrar) Register(_ context.Context, reg l1.KubeletRegistration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.regs = append(r.regs, reg)
	return nil
}

func (r *recordingRegistrar) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.regs)
}

type fakeNodeProbe struct {
	runtimeKind string
	containerd  string
	nri         bool
	kubeletSock bool
	kernel      string
	overlayFS   bool
	capMknod    bool
	selinux     string
	topoPolicy  string
	cpuPolicy   string
}

func (f fakeNodeProbe) RuntimeKind() string           { return f.runtimeKind }
func (f fakeNodeProbe) ContainerdVersion() string     { return f.containerd }
func (f fakeNodeProbe) NRISocketAvailable() bool      { return f.nri }
func (f fakeNodeProbe) KubeletSockAvailable() bool    { return f.kubeletSock }
func (f fakeNodeProbe) KernelVersion() string         { return f.kernel }
func (f fakeNodeProbe) OverlayFSAvailable() bool      { return f.overlayFS }
func (f fakeNodeProbe) HasCapMknod() bool             { return f.capMknod }
func (f fakeNodeProbe) SELinuxMode() string           { return f.selinux }
func (f fakeNodeProbe) TopologyManagerPolicy() string { return f.topoPolicy }
func (f fakeNodeProbe) CPUManagerPolicy() string      { return f.cpuPolicy }

func shortTempDir(t *testing.T) string {
	t.Helper()
	// Short path keeps unix socket path under macOS sun_path 104-byte ceiling.
	dir, err := os.MkdirTemp("/tmp", "kmock1a-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func modernContainerdProbe() fakeNodeProbe {
	return fakeNodeProbe{
		runtimeKind: "containerd",
		containerd:  "2.4.3",
		nri:         true,
		kubeletSock: true,
		kernel:      "6.8.0",
		overlayFS:   true,
		capMknod:    true,
		selinux:     "disabled",
		topoPolicy:  "single-numa-node",
		cpuPolicy:   "static",
	}
}

// ============================================================================
// E02: Two plugins registering the same resourceName -> Fail-Closed rejection
// ============================================================================
func TestE02_OwnershipConflictRejectedBeforePublish(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load four-vendor profile: %v", err)
	}
	base := shortTempDir(t)
	dpDir := filepath.Join(base, "dp")

	// External nvidia-device-plugin already owns nvidia.com/gpu on this node!
	_, err = agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e02",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: dpDir,
		Profile:         prof,
		NodeProbe:       modernContainerdProbe(),
		ObservedExternal: []ownership.ObservedExternalPlugin{
			{ResourceName: "nvidia.com/gpu", SocketName: "nvidia-gpu.sock", Source: "nvidia-device-plugin"},
		},
	})
	if err == nil {
		t.Fatalf("E02 FAILED: expected NewNodeAgent to reject conflict with external nvidia-device-plugin")
	}
	if !strings.Contains(err.Error(), "nvidia.com/gpu") {
		t.Fatalf("expected error naming conflicting resource nvidia.com/gpu, got: %v", err)
	}
	// Verify zero sockets were created before rejection.
	if entries, rerr := os.ReadDir(dpDir); rerr == nil && len(entries) > 0 {
		t.Fatalf("sockets must not be published when ownership validation fails: %v", entries)
	}
}

// ============================================================================
// E06: kubelet restart -> auto re-register without duplicate Ledger deduction
// ============================================================================
func TestE06_KubeletRestartAutoReregisterNoDuplicateLedger(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	base := shortTempDir(t)
	dpDir := filepath.Join(base, "dp")
	kubeletSock := filepath.Join(base, "kubelet.sock")
	if err := os.WriteFile(kubeletSock, []byte("v1"), 0o600); err != nil {
		t.Fatalf("create fake kubelet.sock: %v", err)
	}

	reg := &recordingRegistrar{}
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e06",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: dpDir,
		KubeletSockPath: kubeletSock,
		Profile:         prof,
		Registrar:       reg,
		NodeProbe:       modernContainerdProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()

	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := reg.Count(); got != 4 {
		t.Fatalf("expected 4 initial registrations (4 vendors), got %d", got)
	}

	// Allocate 1 NVIDIA GPU to Pod A before kubelet restarts.
	view := na.CurrentView()
	nvDev := view.Groups["nvidia-a100-pool"].Devices[0]
	if _, err := na.DevicePluginManager().Allocate(context.Background(), l1.ContainerAllocateRequest{
		PodUID:        "pod-e06-a",
		Namespace:     "default",
		PodName:       "gpu-job",
		ContainerName: "trainer",
		ResourceName:  "nvidia.com/gpu",
		DeviceIDs:     []string{nvDev.Identity.UID},
	}); err != nil {
		t.Fatalf("Allocate before kubelet restart: %v", err)
	}
	beforeSummary := na.FaultEngine().Summary()

	// Simulate kubelet restart: create the replacement socket BEFORE atomically replacing
	// kubelet.sock so Linux ext4/tmpfs cannot reuse the unlinked inode immediately, and advance mtime.
	newKubeletTmp := filepath.Join(base, "kubelet.sock.new")
	if err := os.WriteFile(newKubeletTmp, []byte("v2-restarted"), 0o600); err != nil {
		t.Fatalf("create new kubelet.sock: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(newKubeletTmp, future, future)
	if err := os.Rename(newKubeletTmp, kubeletSock); err != nil {
		t.Fatalf("rename kubelet.sock: %v", err)
	}

	reReg, err := na.DevicePluginManager().CheckKubeletRestart(context.Background())
	if err != nil {
		t.Fatalf("CheckKubeletRestart: %v", err)
	}
	if reReg != 4 || reg.Count() != 8 {
		t.Fatalf("expected 4 re-registrations (total 8), got reReg=%d total=%d", reReg, reg.Count())
	}

	// Verify Ledger & FaultEngine did NOT duplicate allocation deduction!
	afterSummary := na.FaultEngine().Summary()
	if afterSummary.HealthyAllocatedMemoryBytes != beforeSummary.HealthyAllocatedMemoryBytes {
		t.Fatalf("kubelet restart duplicated allocation deduction: before=%d after=%d",
			beforeSummary.HealthyAllocatedMemoryBytes, afterSummary.HealthyAllocatedMemoryBytes)
	}
	if sets := na.CurrentView().AllocationSets; len(sets) != 1 {
		t.Fatalf("expected exactly 1 AllocationSet after kubelet restart, got %d", len(sets))
	}
}

// ============================================================================
// E08: Same-name Pod deleted and immediately recreated -> zero inheritance
// ============================================================================
func TestE08_SameNamePodRecreateNoInheritance(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e08",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		NodeProbe:       modernContainerdProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	nvDevs := na.CurrentView().Groups["nvidia-a100-pool"].Devices
	// Pod v1 allocates nv-0.
	resp1, err := na.DevicePluginManager().Allocate(context.Background(), l1.ContainerAllocateRequest{
		PodUID:        "uid-v1",
		Namespace:     "default",
		PodName:       "recreate-pod",
		ContainerName: "app",
		ResourceName:  "nvidia.com/gpu",
		DeviceIDs:     []string{nvDevs[0].Identity.UID},
	})
	if err != nil {
		t.Fatalf("allocate v1: %v", err)
	}

	// Delete Pod v1 and immediately recreate same-name Pod v2 on nv-1.
	if err := na.ReleasePod("uid-v1"); err != nil {
		t.Fatalf("release v1: %v", err)
	}
	resp2, err := na.DevicePluginManager().Allocate(context.Background(), l1.ContainerAllocateRequest{
		PodUID:        "uid-v2",
		Namespace:     "default",
		PodName:       "recreate-pod",
		ContainerName: "app",
		ResourceName:  "nvidia.com/gpu",
		DeviceIDs:     []string{nvDevs[1].Identity.UID},
	})
	if err != nil {
		t.Fatalf("allocate v2: %v", err)
	}

	if resp1.AllocationSetUID == resp2.AllocationSetUID {
		t.Fatalf("new PodUID MUST get a distinct AllocationSetUID")
	}
	// v1 snapshot must be gone; v2 snapshot must expose ONLY nv-1 (never nv-0!).
	if _, err := os.Stat(filepath.Join(resp1.Mounts["/run/kmockgpu/allocation"], "snapshot.json")); !os.IsNotExist(err) {
		t.Fatalf("deleted Pod v1 snapshot must be revoked/removed")
	}
	snap2, err := state.ReadSnapshotWithFallback(filepath.Join(resp2.Mounts["/run/kmockgpu/allocation"], "snapshot.json"), time.Now().UTC())
	if err != nil {
		t.Fatalf("read v2 snapshot: %v", err)
	}
	if len(snap2.VisibleDevices) != 1 || snap2.VisibleDevices[0].DeviceUID != nvDevs[1].Identity.UID {
		t.Fatalf("Pod v2 inherited wrong devices: %+v", snap2.VisibleDevices)
	}
}

// ============================================================================
// E09: Multi-container Pod requesting different cards -> per-container isolation
// ============================================================================
func TestE09_MultiContainerPodIsolatedAllocationSets(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e09",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		NodeProbe:       modernContainerdProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	view := na.CurrentView()
	nvDev := view.Groups["nvidia-a100-pool"].Devices[0]
	ascDev := view.Groups["ascend-910b4-pool"].Devices[0]

	respC1, err := na.DevicePluginManager().Allocate(context.Background(), l1.ContainerAllocateRequest{
		PodUID:        "pod-multi-1",
		Namespace:     "default",
		PodName:       "pipeline",
		ContainerName: "preprocess-nv",
		ResourceName:  "nvidia.com/gpu",
		DeviceIDs:     []string{nvDev.Identity.UID},
	})
	if err != nil {
		t.Fatalf("allocate container 1: %v", err)
	}
	respC2, err := na.DevicePluginManager().Allocate(context.Background(), l1.ContainerAllocateRequest{
		PodUID:        "pod-multi-1",
		Namespace:     "default",
		PodName:       "pipeline",
		ContainerName: "train-ascend",
		ResourceName:  "huawei.com/Ascend910B4",
		DeviceIDs:     []string{ascDev.Identity.UID},
	})
	if err != nil {
		t.Fatalf("allocate container 2: %v", err)
	}

	if respC1.AllocationSetUID == respC2.AllocationSetUID {
		t.Fatalf("distinct containers in same Pod MUST have distinct AllocationSetUIDs")
	}
	snap1, err := state.ReadSnapshotWithFallback(filepath.Join(respC1.Mounts["/run/kmockgpu/allocation"], "snapshot.json"), time.Now().UTC())
	if err != nil {
		t.Fatalf("read c1 snapshot: %v", err)
	}
	snap2, err := state.ReadSnapshotWithFallback(filepath.Join(respC2.Mounts["/run/kmockgpu/allocation"], "snapshot.json"), time.Now().UTC())
	if err != nil {
		t.Fatalf("read c2 snapshot: %v", err)
	}
	if len(snap1.VisibleDevices) != 1 || snap1.VisibleDevices[0].Vendor != model.VendorNVIDIA {
		t.Fatalf("container 1 snapshot isolation breach: %+v", snap1.VisibleDevices)
	}
	if len(snap2.VisibleDevices) != 1 || snap2.VisibleDevices[0].Vendor != model.VendorAscend {
		t.Fatalf("container 2 snapshot isolation breach: %+v", snap2.VisibleDevices)
	}
}

// ============================================================================
// E13: High-memory 4x32GiB & 8x80GiB worst-case proto.Size() budget enforcement
// ============================================================================
func TestE13_HighMemoryNodesWorstCaseProtoBudget(t *testing.T) {
	for _, profileFile := range []string{
		"../../profiles/ascend-910b4-4x32g-l1.yaml",
		"../../profiles/high-memory-8x80g-l1.yaml",
	} {
		t.Run(filepath.Base(profileFile), func(t *testing.T) {
			prof, err := v1alpha1.LoadProfile(profileFile)
			if err != nil {
				t.Fatalf("load %s: %v", profileFile, err)
			}
			base := shortTempDir(t)
			na, err := agent.NewNodeAgent(agent.Config{
				NodeName:        "worker-e13",
				RunRoot:         filepath.Join(base, "run"),
				StateRoot:       filepath.Join(base, "state"),
				DevicePluginDir: filepath.Join(base, "dp"),
				Profile:         prof,
				NodeProbe:       modernContainerdProbe(),
			})
			if err != nil {
				t.Fatalf("NewNodeAgent: %v", err)
			}
			defer func() { _, _ = na.Uninstall(context.Background()) }()

			if err := na.Start(context.Background()); err != nil {
				t.Fatalf("Start high-memory profile failed: %v", err)
			}
			for _, res := range na.DevicePluginManager().ActiveResources() {
				ch, unsub, err := na.DevicePluginManager().SubscribeListAndWatch(res)
				if err != nil {
					t.Fatalf("subscribe %s: %v", res, err)
				}
				frame := <-ch
				unsub()
				if frame.ProtoSize >= l1.DefaultGRPCMaxRecvMsgSize {
					t.Fatalf("resource %s exceeded 4 MiB gRPC ceiling: %d bytes", res, frame.ProtoSize)
				}
				t.Logf("E13 %s resource=%s devices=%d wireBytes=%d", filepath.Base(profileFile), res, len(frame.Devices), frame.ProtoSize)
			}
		})
	}

	// Negative test: 8x80GiB with memoryFactor=1 MUST fail closed because 655,360 devices exceed 4 MiB!
	t.Run("reject_8x80g_factor1", func(t *testing.T) {
		prof, err := v1alpha1.LoadProfile("../../profiles/high-memory-8x80g-l1.yaml")
		if err != nil {
			t.Fatalf("load profile: %v", err)
		}
		prof.Spec.AcceleratorGroups[0].Resources.Registration.MemoryFactor = 1
		base := shortTempDir(t)
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        "worker-e13-fail",
			RunRoot:         filepath.Join(base, "run"),
			StateRoot:       filepath.Join(base, "state"),
			DevicePluginDir: filepath.Join(base, "dp"),
			Profile:         prof,
			NodeProbe:       modernContainerdProbe(),
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		defer func() { _, _ = na.Uninstall(context.Background()) }()
		if err := na.Start(context.Background()); err == nil {
			t.Fatalf("expected 8x80GiB memoryFactor=1 to fail worst-case proto.Size() budget")
		}
	})
}

// ============================================================================
// E14 (L1-A): K3s without NRI -> L1-A passes, L2 explicitly rejected
// ============================================================================
func TestE14_K3sWithoutNRIAllowsL1RejectsL2(t *testing.T) {
	k3sNoNRI := fakeNodeProbe{
		runtimeKind: "k3s-containerd",
		containerd:  "2.3.1",
		nri:         false,
		kubeletSock: true,
		kernel:      "6.6.0",
		overlayFS:   true,
		topoPolicy:  "none",
	}

	report := inject.RunDoctor(k3sNoNRI)
	if !report.L1Supported || report.L2Supported || report.RecommendedL2Mode != "unsupported" {
		t.Fatalf("unexpected K3s no-NRI doctor report: %+v", report)
	}

	// L1-A profile MUST start cleanly on K3s without NRI!
	l1Prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load L1 profile: %v", err)
	}
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "k3s-node-1",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         l1Prof,
		NodeProbe:       k3sNoNRI,
	})
	if err != nil {
		t.Fatalf("E14 FAILED: L1-A profile should succeed on K3s without NRI: %v", err)
	}
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start L1 on K3s: %v", err)
	}
	_, _ = na.Uninstall(context.Background())

	// L2 profile MUST be explicitly rejected fail-closed on K3s without NRI!
	l2Prof, err := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
	if err != nil {
		t.Fatalf("load L2 profile: %v", err)
	}
	if _, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "k3s-node-1",
		RunRoot:         filepath.Join(base, "run2"),
		StateRoot:       filepath.Join(base, "state2"),
		DevicePluginDir: filepath.Join(base, "dp2"),
		Profile:         l2Prof,
		NodeProbe:       k3sNoNRI,
	}); err == nil {
		t.Fatalf("E14 FAILED: L2 profile MUST be rejected when NRI is unavailable")
	}

	// Also verify containerd 2.0.x NRI+CDI defect guard -> forces "raw" mode, while 2.4.3 allows "raw/cdi".
	rep20 := inject.RunDoctor(fakeNodeProbe{runtimeKind: "containerd", containerd: "2.0.5", nri: true, kernel: "6.8.0"})
	if rep20.RecommendedL2Mode != "raw" {
		t.Fatalf("containerd 2.0.x must force raw mode, got %q", rep20.RecommendedL2Mode)
	}
	rep24 := inject.RunDoctor(modernContainerdProbe())
	if rep24.RecommendedL2Mode != "raw/cdi" {
		t.Fatalf("containerd 2.4.3 should support raw/cdi, got %q", rep24.RecommendedL2Mode)
	}
}

// ============================================================================
// E17: Graceful Uninstall -> zero residual sockets, NFD, CDI, or managed metadata
// ============================================================================
func TestE17_GracefulUninstallCleansAllManagedArtifacts(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	base := shortTempDir(t)
	dpDir := filepath.Join(base, "dp")
	nfdDir := filepath.Join(base, "nfd")
	cdiDir := filepath.Join(base, "cdi")

	metaClient := agent.NewMemoryNodeMetadataClient(
		map[string]string{"node.kubernetes.io/instance-type": "c7.4xlarge"},
		map[string]string{"external.io/keep": "true"},
	)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e17",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: dpDir,
		NFDFeatureDir:   nfdDir,
		CDISpecDir:      cdiDir,
		Profile:         prof,
		MetadataClient:  metaClient,
		NodeProbe:       modernContainerdProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if len(na.DevicePluginManager().SocketPaths()) != 4 {
		t.Fatalf("expected 4 active device plugin sockets before uninstall")
	}
	if metaClient.Labels["kmockgpu.io/managed"] != "true" {
		t.Fatalf("expected kmockgpu.io/managed label before uninstall")
	}

	warnings, err := na.Uninstall(context.Background())
	if err != nil {
		t.Fatalf("Uninstall error: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings when uninstalling idle node, got %v", warnings)
	}

	// Verify ZERO residual sockets, NFD, CDI, or kmockgpu-managed labels/annotations.
	if entries, _ := os.ReadDir(dpDir); len(entries) != 0 {
		t.Fatalf("residual device plugin sockets left after uninstall: %v", entries)
	}
	if entries, _ := os.ReadDir(nfdDir); len(entries) != 0 {
		t.Fatalf("residual NFD feature files left after uninstall: %v", entries)
	}
	if entries, _ := os.ReadDir(cdiDir); len(entries) != 0 {
		t.Fatalf("residual CDI spec files left after uninstall: %v", entries)
	}
	for k := range metaClient.Labels {
		if strings.HasPrefix(k, "kmockgpu.io/") {
			t.Fatalf("residual kmockgpu label %q left after uninstall", k)
		}
	}
	for k := range metaClient.Annotations {
		if strings.HasPrefix(k, "kmockgpu.io/") {
			t.Fatalf("residual kmockgpu annotation %q left after uninstall", k)
		}
	}
	// Verify external node labels/annotations were NOT touched!
	if metaClient.Labels["node.kubernetes.io/instance-type"] != "c7.4xlarge" || metaClient.Annotations["external.io/keep"] != "true" {
		t.Fatalf("uninstall corrupted unmanaged external metadata: labels=%v annos=%v", metaClient.Labels, metaClient.Annotations)
	}
}

// ============================================================================
// Core Phase 1A Invariants: Four-Vendor Metrics, Dynamic Resource Removal,
// Per-Surface Reconciler Isolation, and Slot-Reorder Stable UIDs
// ============================================================================
type stubSurface struct {
	name      string
	stage     agent.SurfaceStage
	failErr   error
	applyHits int
}

func (s *stubSurface) Name() string              { return s.name }
func (s *stubSurface) Stage() agent.SurfaceStage { return s.stage }
func (s *stubSurface) Apply(_ context.Context, _ model.ImmutableView) error {
	s.applyHits++
	return s.failErr
}
func (s *stubSurface) Revoke(_ context.Context) error { return nil }

func TestPhase1A_CoreInvariants(t *testing.T) {
	t.Run("four_vendor_unified_exporter_and_cli", func(t *testing.T) {
		prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
		if err != nil {
			t.Fatalf("load profile: %v", err)
		}
		base := shortTempDir(t)
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        "worker-all4",
			RunRoot:         filepath.Join(base, "run"),
			StateRoot:       filepath.Join(base, "state"),
			DevicePluginDir: filepath.Join(base, "dp"),
			Profile:         prof,
			NodeProbe:       modernContainerdProbe(),
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		defer func() { _, _ = na.Uninstall(context.Background()) }()
		if err := na.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		// Verify Unified Exporter HTTP /metrics emits all four vendor metric families!
		rec := httptest.NewRecorder()
		na.Exporter().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("metrics HTTP status=%d", rec.Code)
		}
		body := rec.Body.String()
		for _, expected := range []string{
			"DCGM_FI_DEV_GPU_TEMP",
			"npu_chip_info_hbm_total_memory",
			"mx_gpu_memory_total_bytes",
			"xpu_memory_total_bytes",
			"kmockgpu_agent_revision",
		} {
			if !strings.Contains(body, expected) {
				t.Fatalf("Unified Exporter missing expected metric %q", expected)
			}
		}

		// Verify built-in CLIProvider renders output for all 4 vendors & returns 0-device message when empty.
		reg := defaults.NewDefaultRegistry()
		view := na.CurrentView()
		for _, tc := range []struct {
			vendor model.VendorID
			group  string
			expect string
		}{
			{model.VendorNVIDIA, "nvidia-a100-pool", "NVIDIA-SMI"},
			{model.VendorAscend, "ascend-910b4-pool", "npu-smi"},
			{model.VendorMetaX, "metax-c500-pool", "mx-smi"},
			{model.VendorKunlunXin, "kunlun-r300-pool", "xpu-smi"},
		} {
			v, _ := reg.Get(tc.vendor)
			cli := v.(model.CLIProvider)
			res := cli.Execute(context.Background(), model.CLIRequest{VisibleDevices: view.Groups[tc.group].Devices})
			if res.ExitCode != 0 || !strings.Contains(res.Stdout, tc.expect) {
				t.Fatalf("CLI %s unexpected output: %+v", tc.vendor, res)
			}
			emptyRes := cli.Execute(context.Background(), model.CLIRequest{VisibleDevices: nil})
			if !strings.Contains(strings.ToLower(emptyRes.Stdout), "no ") {
				t.Fatalf("CLI %s empty view must report no devices, got: %q", tc.vendor, emptyRes.Stdout)
			}
		}
	})

	t.Run("dynamic_runtime_resource_add_and_remove", func(t *testing.T) {
		base := shortTempDir(t)
		dpDir := filepath.Join(base, "dp")
		mgr, err := l1.NewDevicePluginManager(dpDir, "", &recordingRegistrar{}, nil)
		if err != nil {
			t.Fatalf("NewDevicePluginManager: %v", err)
		}
		defer mgr.RevokeAll()

		// Rev 1: Register Ascend whole-card + -core (soft-slice mode).
		if err := mgr.ReconcileResources(context.Background(), 1, []model.ResourceSpec{
			{ResourceName: "huawei.com/Ascend910B4", Devices: []model.ResourceDevice{{KubeletDevID: "d0", Healthy: true}}},
			{ResourceName: "huawei.com/Ascend910B4-core", Devices: []model.ResourceDevice{{KubeletDevID: "c-0", Healthy: true}}},
		}); err != nil {
			t.Fatalf("rev 1 reconcile: %v", err)
		}
		if len(mgr.ActiveResources()) != 2 {
			t.Fatalf("expected 2 active resources, got %v", mgr.ActiveResources())
		}

		// Rev 2: Switch to hard-slice template mode -> dynamically revoke -core socket!
		if err := mgr.ReconcileResources(context.Background(), 2, []model.ResourceSpec{
			{ResourceName: "huawei.com/Ascend910B4", Devices: []model.ResourceDevice{{KubeletDevID: "d0", Healthy: true}}},
		}); err != nil {
			t.Fatalf("rev 2 reconcile: %v", err)
		}
		if got := mgr.ActiveResources(); len(got) != 1 || got[0] != "huawei.com/Ascend910B4" {
			t.Fatalf("expected -core dynamically removed, got %v", got)
		}
		if entries, _ := os.ReadDir(dpDir); len(entries) != 1 {
			t.Fatalf("expected revoked -core socket file deleted, remaining: %v", entries)
		}
	})

	t.Run("per_surface_reconciler_barrier_and_non_regression", func(t *testing.T) {
		s1 := &stubSurface{name: "uds", stage: agent.StagePrereq, failErr: errors.New("uds disk full")}
		s2Good := &stubSurface{name: "dp", stage: agent.StagePublish}
		s2Bad := &stubSurface{name: "meta", stage: agent.StagePublish, failErr: errors.New("api timeout")}

		rec := agent.NewReconciler(s1, s2Good, s2Bad)

		// Stage 1 failure MUST block Stage 2 surfaces from publishing!
		if err := rec.Reconcile(context.Background(), model.ImmutableView{Revision: 1}); err == nil {
			t.Fatalf("expected stage 1 barrier error")
		}
		if s2Good.applyHits != 0 || s2Bad.applyHits != 0 {
			t.Fatalf("stage 2 must NOT run when stage 1 prerequisite fails")
		}

		// Fix Stage 1; Stage 2 s2Good succeeds while s2Bad degrades WITHOUT rolling back s2Good!
		s1.failErr = nil
		if err := rec.Reconcile(context.Background(), model.ImmutableView{Revision: 2}); err == nil {
			t.Fatalf("expected degraded error from s2Bad")
		}
		board := rec.Board()
		byName := make(map[string]agent.SurfaceStatus)
		for _, st := range board {
			byName[st.Name] = st
		}
		if byName["dp"].ObservedRevision != 2 || byName["dp"].Degraded {
			t.Fatalf("healthy dp surface must stay committed at rev=2: %+v", byName["dp"])
		}
		if !byName["meta"].Degraded || byName["meta"].ObservedRevision != 0 {
			t.Fatalf("failing meta surface must be degraded at rev=0: %+v", byName["meta"])
		}

		// Regressive revision (rev=1 < observed rev=2) MUST be rejected!
		if err := rec.Reconcile(context.Background(), model.ImmutableView{Revision: 1}); err == nil {
			t.Fatalf("expected monotonic non-regression guard to reject rev=1 < observed rev=2")
		}
	})

	t.Run("slot_reordering_preserves_stable_device_uid", func(t *testing.T) {
		base := shortTempDir(t)
		store, err := model.OpenInventoryIDStore(filepath.Join(base, "inventory-ids.json"))
		if err != nil {
			t.Fatalf("open id store: %v", err)
		}
		prof, err := v1alpha1.LoadProfile("../../profiles/ascend-910b4-4x32g-l1.yaml")
		if err != nil {
			t.Fatalf("load profile: %v", err)
		}
		reg := defaults.NewDefaultRegistry()
		vp, _ := reg.Get(model.VendorAscend)

		g1 := prof.Spec.AcceleratorGroups[0]
		inv1, err := vp.BuildInventory(model.NodeMeta{NodeName: "node-stable"}, g1, store)
		if err != nil {
			t.Fatalf("build inv1: %v", err)
		}
		uidsBySlot1 := make(map[string]string)
		for _, d := range inv1.Devices {
			uidsBySlot1[d.Identity.SlotKey] = d.Identity.UID
		}

		// Reverse slots array order in Profile and reload from disk!
		g2 := g1
		g2.Slots = append([]v1alpha1.SlotSpec(nil), g1.Slots...)
		for i, j := 0, len(g2.Slots)-1; i < j; i, j = i+1, j-1 {
			g2.Slots[i], g2.Slots[j] = g2.Slots[j], g2.Slots[i]
		}
		store2, err := model.OpenInventoryIDStore(filepath.Join(base, "inventory-ids.json"))
		if err != nil {
			t.Fatalf("reopen id store: %v", err)
		}
		inv2, err := vp.BuildInventory(model.NodeMeta{NodeName: "node-stable"}, g2, store2)
		if err != nil {
			t.Fatalf("build inv2: %v", err)
		}
		for _, d := range inv2.Devices {
			if uidsBySlot1[d.Identity.SlotKey] != d.Identity.UID {
				t.Fatalf("slot %q UID drifted after reordering: %s != %s", d.Identity.SlotKey, uidsBySlot1[d.Identity.SlotKey], d.Identity.UID)
			}
		}
	})
}
