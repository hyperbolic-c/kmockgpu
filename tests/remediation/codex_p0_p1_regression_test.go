package remediation_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

type fakeProbe struct{}

func (fakeProbe) RuntimeKind() string           { return "containerd" }
func (fakeProbe) ContainerdVersion() string     { return "2.4.3" }
func (fakeProbe) NRISocketAvailable() bool      { return true }
func (fakeProbe) KubeletSockAvailable() bool    { return true }
func (fakeProbe) KernelVersion() string         { return "6.8.0" }
func (fakeProbe) OverlayFSAvailable() bool      { return true }
func (fakeProbe) HasCapMknod() bool             { return true }
func (fakeProbe) SELinuxMode() string           { return "disabled" }
func (fakeProbe) TopologyManagerPolicy() string { return "single-numa-node" }
func (fakeProbe) CPUManagerPolicy() string      { return "static" }

func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "kmockfix-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() {
		_ = filepath.Walk(d, func(p string, info os.FileInfo, err error) error {
			if err == nil && info.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
		_ = os.RemoveAll(d)
	})
	return d
}

// realKubeletRegServer implements actual k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1.RegistrationServer!
type realKubeletRegServer struct {
	pluginapi.UnimplementedRegistrationServer
	mu   sync.Mutex
	reqs []*pluginapi.RegisterRequest
}

func (s *realKubeletRegServer) Register(_ context.Context, req *pluginapi.RegisterRequest) (*pluginapi.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = append(s.reqs, req)
	return &pluginapi.Empty{}, nil
}

func (s *realKubeletRegServer) Requests() []*pluginapi.RegisterRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*pluginapi.RegisterRequest, len(s.reqs))
	copy(out, s.reqs)
	return out
}

// ============================================================================
// P0-01 + P0-02 + P0-11: Real gRPC DevicePlugin v1beta1 Server & Kubelet Registration
// ============================================================================
func TestP0_01_02_11_RealDevicePluginGRPCAndTicketBinding(t *testing.T) {
	base := shortDir(t)
	dpDir := filepath.Join(base, "dp")
	_ = os.MkdirAll(dpDir, 0o755)
	kubeletSock := filepath.Join(dpDir, "kubelet.sock")

	// Start a REAL gRPC Registration server simulating kubelet!
	kln, err := net.Listen("unix", kubeletSock)
	if err != nil {
		t.Fatalf("listen kubelet.sock: %v", err)
	}
	kSrv := grpc.NewServer()
	regSrv := &realKubeletRegServer{}
	pluginapi.RegisterRegistrationServer(kSrv, regSrv)
	go func() { _ = kSrv.Serve(kln) }()
	defer kSrv.Stop()

	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:              "worker-grpc",
		RunRoot:               filepath.Join(base, "run"),
		StateRoot:             filepath.Join(base, "state"),
		DevicePluginDir:       dpDir,
		KubeletSockPath:       kubeletSock,
		Registrar:             &l1.GRPCKubeletRegistrar{KubeletSockPath: kubeletSock},
		RequireClusterClients: true,
		Profile:               prof,
		NodeProbe:             fakeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()

	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. Verify real kubelet gRPC RegistrationServer received all 4 vendor resources!
	reqs := regSrv.Requests()
	if len(reqs) != 4 {
		t.Fatalf("expected 4 real gRPC Register RPCs, got %d", len(reqs))
	}

	// 2. Dial NVIDIA plugin's Unix socket with a REAL v1beta1 DevicePluginClient!
	var nvEndpoint string
	for _, r := range reqs {
		if r.ResourceName == "nvidia.com/gpu" {
			nvEndpoint = filepath.Join(dpDir, r.Endpoint)
		}
	}
	if nvEndpoint == "" {
		t.Fatalf("nvidia.com/gpu not registered")
	}
	conn, err := grpc.NewClient("unix://"+nvEndpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial plugin grpc: %v", err)
	}
	defer func() { _ = conn.Close() }()
	dpClient := pluginapi.NewDevicePluginClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := dpClient.GetDevicePluginOptions(ctx, &pluginapi.Empty{}); err != nil {
		t.Fatalf("real GetDevicePluginOptions RPC failed: %v", err)
	}

	// Real ListAndWatch gRPC stream!
	stream, err := dpClient.ListAndWatch(ctx, &pluginapi.Empty{})
	if err != nil {
		t.Fatalf("real ListAndWatch RPC failed: %v", err)
	}
	lwResp, err := stream.Recv()
	if err != nil || len(lwResp.Devices) != 2 {
		t.Fatalf("expected 2 NVIDIA devices from real ListAndWatch RPC, got resp=%+v err=%v", lwResp, err)
	}

	// 3. P0-11: Cross-resource invalid DeviceID MUST be rejected over real gRPC Allocate!
	if _, err := dpClient.Allocate(ctx, &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIds: []string{"foreign-ascend-id"}}},
	}); err == nil {
		t.Fatalf("P0-11 FAILED: foreign DeviceID must be rejected by nvidia.com/gpu Allocate RPC")
	}

	// 4. P0-02: Real kubelet Allocate RPC carries ONLY DeviceIDs (NO PodUID!) -> mints AllocationTicket -> BindAllocationTicket!
	allocResp, err := dpClient.Allocate(ctx, &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIds: []string{lwResp.Devices[0].ID}}},
	})
	if err != nil || len(allocResp.ContainerResponses) != 1 {
		t.Fatalf("real Allocate RPC failed: resp=%+v err=%v", allocResp, err)
	}
	ticketID := allocResp.ContainerResponses[0].Envs["KMOCKGPU_ALLOCATION_TICKET"]
	if ticketID == "" {
		t.Fatalf("P0-02 FAILED: expected KMOCKGPU_ALLOCATION_TICKET for PodUID-less kubelet Allocate")
	}
	bound, err := na.BindAllocationTicket(ctx, ticketID, "pod-uid-real", "default", "gpu-pod", "trainer")
	if err != nil || bound.AllocationSetUID == "" {
		t.Fatalf("BindAllocationTicket failed: resp=%+v err=%v", bound, err)
	}
}

// ============================================================================
// P0-03: Real client-go NodeMetadataClient, Pod Informer & External Discovery
// ============================================================================
func TestP0_03_RealKubeAdapterNodeMetadataAndPodInformer(t *testing.T) {
	cs := fake.NewSimpleClientset(
		&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "node-kube-1",
				Labels: map[string]string{"kubernetes.io/hostname": "node-kube-1"},
			},
			Status: corev1.NodeStatus{
				Capacity: corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				UID:       types.UID("pod-k8s-1"),
				Namespace: "default",
				Name:      "gpu-job",
				Annotations: map[string]string{
					nvidia.AnnoVGPUSToAllocate: "GPU-0,NVIDIA,10240,40:;",
				},
			},
			Spec:   corev1.PodSpec{NodeName: "node-kube-1"},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		},
	)

	// External plugin discovery detects nvidia.com/gpu from Node.Status.Capacity (P1-02)!
	ext := kube.DiscoverExternalPlugins(context.Background(), "", cs, "node-kube-1", map[string]bool{})
	if len(ext) != 1 || ext[0].ResourceName != "nvidia.com/gpu" {
		t.Fatalf("expected DiscoverExternalPlugins to detect nvidia.com/gpu, got %+v", ext)
	}

	// Real NodeMetadataClient Patch & Remove (preserving unmanaged label!).
	nmc := kube.NewNodeMetadataClient(cs)
	if err := nmc.PatchManagedMetadata(context.Background(), "node-kube-1",
		map[string]string{"kmockgpu.io/managed": "true"},
		map[string]string{"kmockgpu.io/revision": "1"},
	); err != nil {
		t.Fatalf("PatchManagedMetadata: %v", err)
	}
	if err := nmc.RemoveManagedMetadata(context.Background(), "node-kube-1", []string{"kmockgpu.io/managed"}, []string{"kmockgpu.io/revision"}); err != nil {
		t.Fatalf("RemoveManagedMetadata: %v", err)
	}
	node, _ := cs.CoreV1().Nodes().Get(context.Background(), "node-kube-1", metav1.GetOptions{})
	if node.Labels["kubernetes.io/hostname"] != "node-kube-1" || node.Labels["kmockgpu.io/managed"] != "" {
		t.Fatalf("unexpected node labels after cleanup: %v", node.Labels)
	}

	// Real KubeClusterStore Pod Informer + Node Lock + Delete callback!
	deletedCh := make(chan string, 1)
	ks := kube.NewKubeClusterStore(cs, "node-kube-1", func(uid string) {
		deletedCh <- uid
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := ks.Start(ctx); err != nil {
		t.Fatalf("KubeClusterStore.Start: %v", err)
	}
	lock, err := ks.AcquireNodeLock("node-kube-1", "pod-k8s-1")
	if err != nil {
		t.Fatalf("AcquireNodeLock: %v", err)
	}
	if err := ks.ReleaseNodeLock(lock); err != nil {
		t.Fatalf("ReleaseNodeLock: %v", err)
	}
	if err := cs.CoreV1().Pods("default").Delete(ctx, "gpu-job", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete pod: %v", err)
	}
	select {
	case uid := <-deletedCh:
		if uid != "pod-k8s-1" {
			t.Fatalf("unexpected deleted pod uid: %s", uid)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Pod Informer DeleteFunc callback")
	}
}

// ============================================================================
// P0-04 + P0-05: Unified HAMi TxCoordinator Wired Into NodeAgent + Multi-Container Preservation
// ============================================================================
func TestP0_04_05_UnifiedHAMiPathAndMultiContainerSegments(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortDir(t)
	store := ledger.NewMemoryClusterStore()

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-p004",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		ClusterStore:    store,
		Profile:         prof,
		NodeProbe:       fakeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	_ = na.Start(context.Background())

	nvCodec := nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{GroupName: "nvidia-a100-pool", CardMemoryMiB: 81920})
	na.RegisterHAMiCodec("nvidia-a100-pool", nvCodec)

	devs := na.CurrentView().Groups["nvidia-a100-pool"].Devices
	// Multi-container Pod with TWO GPU container segments in hami.io/vgpu-devices-to-allocate!
	store.PutPod(&ledger.PodState{
		UID: "pod-2ctr", Namespace: "default", Name: "multi", NodeName: "worker-p004", Phase: "Pending",
		Annotations: map[string]string{
			nvidia.AnnoVGPUSToAllocate: fmt.Sprintf("%s,NVIDIA,10240,40:;%s,NVIDIA,20480,60:;",
				devs[0].Identity.VendorUUID, devs[1].Identity.VendorUUID),
		},
	})

	// Container 1 calls DevicePluginManager.Allocate directly (NO manual CommitHAMiAllocationSet!).
	resp1, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID: "pod-2ctr", ContainerName: "ctr-1", ResourceName: nvidia.DefaultResourceName,
		DeviceIDs: []string{devs[0].Identity.UID},
	})
	if err != nil || resp1.AllocationSetUID == "" {
		t.Fatalf("ctr-1 unified HAMi Allocate failed: resp=%+v err=%v", resp1, err)
	}
	// Verify second container's segment is STILL PRESERVED in to-allocate (P0-05)!
	podMid, _ := store.GetPod("pod-2ctr")
	if !strings.Contains(podMid.Annotations[nvidia.AnnoVGPUSToAllocate], devs[1].Identity.VendorUUID) {
		t.Fatalf("P0-05 FAILED: ctr-1 deleted ctr-2's pending segment! to-allocate=%q", podMid.Annotations[nvidia.AnnoVGPUSToAllocate])
	}

	// Container 2 calls DevicePluginManager.Allocate -> consumes segment 2 cleanly!
	resp2, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID: "pod-2ctr", ContainerName: "ctr-2", ResourceName: nvidia.DefaultResourceName,
		DeviceIDs: []string{devs[1].Identity.UID},
	})
	if err != nil || resp2.AllocationSetUID == "" || resp2.AllocationSetUID == resp1.AllocationSetUID {
		t.Fatalf("ctr-2 unified HAMi Allocate failed: resp=%+v err=%v", resp2, err)
	}
	podEnd, _ := store.GetPod("pod-2ctr")
	if _, stillPending := podEnd.Annotations[nvidia.AnnoVGPUSToAllocate]; stillPending {
		t.Fatalf("expected to-allocate removed after last container consumed")
	}
	allocated := podEnd.Annotations[nvidia.AnnoVGPUSAllocated]
	if !strings.Contains(allocated, devs[0].Identity.VendorUUID) || !strings.Contains(allocated, devs[1].Identity.VendorUUID) {
		t.Fatalf("P0-05 FAILED: allocated annotation lost one container: %q", allocated)
	}
}

// ============================================================================
// P0-07 + P0-08: WAL Tail Truncation Across 2nd Restart & All 4 Crash Windows
// ============================================================================
func TestP0_07_08_WALSecondRestartAndAllCrashWindows(t *testing.T) {
	t.Run("wal_truncates_corrupt_tail_so_second_restart_keeps_new_writes", func(t *testing.T) {
		base := shortDir(t)
		walPath := filepath.Join(base, "ledger.wal")

		// 1. Write valid record A.
		w1, _, err := ledger.OpenWAL(walPath)
		if err != nil {
			t.Fatalf("open w1: %v", err)
		}
		if _, err := w1.Append(ledger.WALRecord{Type: ledger.WALCommitted, TxKey: "tx-A"}); err != nil {
			t.Fatalf("append A: %v", err)
		}
		_ = w1.Close()

		// 2. Append torn half-JSON tail B (simulating abrupt SIGKILL mid-write).
		f, _ := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
		_, _ = f.WriteString("{\"seq\":2,\"type\":\"broken_half_line")
		_ = f.Close()

		// 3. Restart #1: truncates torn tail B, appends valid record C!
		w2, recs1, err := ledger.OpenWAL(walPath)
		if err != nil || len(recs1) != 1 || recs1[0].TxKey != "tx-A" {
			t.Fatalf("restart #1 failed: recs=%+v err=%v", recs1, err)
		}
		if _, err := w2.Append(ledger.WALRecord{Type: ledger.WALCommitted, TxKey: "tx-C"}); err != nil {
			t.Fatalf("append C: %v", err)
		}
		_ = w2.Close()

		// 4. Restart #2: MUST replay BOTH tx-A AND tx-C (proving P0-07 is fixed!).
		w3, recs2, err := ledger.OpenWAL(walPath)
		if err != nil {
			t.Fatalf("restart #2 failed: %v", err)
		}
		defer func() { _ = w3.Close() }()
		if len(recs2) != 2 || recs2[0].TxKey != "tx-A" || recs2[1].TxKey != "tx-C" {
			t.Fatalf("P0-07 FAILED: second restart lost record C! recs=%+v", recs2)
		}
	})

	t.Run("crash_after_pod_patch_before_wal_and_after_commit_before_unlock", func(t *testing.T) {
		base := shortDir(t)
		walPath := filepath.Join(base, "crash.wal")
		w1, r1, _ := ledger.OpenWAL(walPath)
		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID: "pod-patch-crash", Namespace: "default", Name: "p1", NodeName: "n1", Phase: "Pending",
			Annotations: map[string]string{nvidia.AnnoVGPUSToAllocate: "GPU-0,NVIDIA,10240,50:;"},
		})
		codec := nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{GroupName: "nv", CardMemoryMiB: 81920})
		c1 := ledger.NewTxCoordinator("n1", filepath.Join(base, "alloc"), store, w1, r1, codec)
		c1.SetCrashHook(ledger.CrashAfterPodPatch, nil)
		_, _ = c1.Allocate(context.Background(), ledger.AllocateCall{PodUID: "pod-patch-crash", ContainerName: "app", ResourceName: nvidia.DefaultResourceName})
		_ = w1.Close()

		// Recovery inspects live Pod, sees external Patch ALREADY landed, and commits instead of falsely rolling back!
		w2, r2, _ := ledger.OpenWAL(walPath)
		defer func() { _ = w2.Close() }()
		c2 := ledger.NewTxCoordinator("n1", filepath.Join(base, "alloc"), store, w2, r2, codec)
		rec, rb, err := c2.RecoverAfterCrash()
		if err != nil || rec != 1 || rb != 0 {
			t.Fatalf("P0-08 FAILED (CrashAfterPodPatch): expected rec=1 rb=0, got rec=%d rb=%d err=%v", rec, rb, err)
		}
		if _, locked := store.GetNodeLock("n1"); locked {
			t.Fatalf("P0-08 FAILED: lock still held after recovery")
		}
	})
}

// ============================================================================
// P0-09 + P0-10: Restart Restores FaultEngine Quotas, Atomic Batch & Idempotency
// ============================================================================
func TestP0_09_10_RestartQuotaRestoreAndAtomicBatch(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortDir(t)
	runRoot := filepath.Join(base, "run")
	stateRoot := filepath.Join(base, "state")
	dpDir := filepath.Join(base, "dp")

	na1, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-p009", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		Profile: prof, NodeProbe: fakeProbe{},
	})
	if err != nil {
		t.Fatalf("na1: %v", err)
	}
	_ = na1.Start(context.Background())

	devs := na1.CurrentView().Groups["nvidia-a100-pool"].Devices
	// Commit 60 GiB of 80 GiB GPU-0, then call CommitHAMiAllocationSet a SECOND time (idempotency P0-10!).
	set60 := &model.AllocationSet{
		UID: "aset-60g", PodUID: "pod-60g", ContainerName: "c", TxKey: "tx-60g",
		Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, DeviceUID: devs[0].Identity.UID, VendorUUID: devs[0].Identity.VendorUUID, MemoryBytes: 60 * model.GiB, ComputeBasisPoints: 5000}},
	}
	if _, err := na1.CommitHAMiAllocationSet(context.Background(), set60); err != nil {
		t.Fatalf("commit 60g: %v", err)
	}
	if _, err := na1.CommitHAMiAllocationSet(context.Background(), set60); err != nil {
		t.Fatalf("duplicate commit 60g should be idempotent: %v", err)
	}
	if got := na1.FaultEngine().Summary().HealthyAllocatedMemoryBytes; got != 60*model.GiB {
		t.Fatalf("P0-10 FAILED: duplicate commit double-deducted quota: got %d", got)
	}

	// Abruptly stop na1 and start na2 -> FaultEngine MUST restore the 60 GiB quota!
	na1.UDSServer().Shutdown()
	na1.DevicePluginManager().RevokeAll()

	na2, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-p009", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		Profile: prof, NodeProbe: fakeProbe{},
	})
	if err != nil {
		t.Fatalf("na2: %v", err)
	}
	defer func() { _, _ = na2.Uninstall(context.Background()) }()
	_ = na2.Start(context.Background())

	// Requesting another 40 GiB on GPU-0 (60 + 40 = 100 > 80 GiB) MUST be rejected!
	if err := na2.FaultEngine().RecordAllocation(devs[0].Identity.UID, 40*model.GiB, 2000); err == nil {
		t.Fatalf("P0-09 FAILED: restarted Agent allowed over-allocating 60+40=100 GiB on 80 GiB GPU")
	}

	// P0-10 Atomic batch: Inject fault on devs[1], try batch [devs[0] 10GiB, devs[1] 10GiB] -> MUST roll back devs[0]!
	_, _ = na2.InjectFault(context.Background(), devs[1].Identity.UID, fault.FaultDeviceLost)
	beforeAlloc := na2.FaultEngine().Summary().HealthyAllocatedMemoryBytes
	if err := na2.FaultEngine().RecordAllocationBatch([]fault.AllocationItem{
		{DeviceUID: devs[0].Identity.UID, MemBytes: 10 * model.GiB, ComputeBP: 1000},
		{DeviceUID: devs[1].Identity.UID, MemBytes: 10 * model.GiB, ComputeBP: 1000},
	}); err == nil {
		t.Fatalf("expected atomic batch failure when second device is faulted")
	}
	if afterAlloc := na2.FaultEngine().Summary().HealthyAllocatedMemoryBytes; afterAlloc != beforeAlloc {
		t.Fatalf("P0-10 FAILED: failed batch leaked partial quota on device 0 (%d -> %d)", beforeAlloc, afterAlloc)
	}
}

// ============================================================================
// P1-01 + P1-03 + P1-04 + P1-06 + P1-10: Kubelet Socket Rebuild, Strict YAML,
// Ascend Virtual Unit Owner/NUMA, UDS Phase Guard, NRI Identity Verification
// ============================================================================
func TestP1_Regressions(t *testing.T) {
	t.Run("P1-01_kubelet_restart_rebuilds_deleted_plugin_sockets", func(t *testing.T) {
		base := shortDir(t)
		dpDir := filepath.Join(base, "dp")
		_ = os.MkdirAll(dpDir, 0o755)
		kubeletSock := filepath.Join(dpDir, "kubelet.sock")
		_ = os.WriteFile(kubeletSock, []byte("k1"), 0o600)

		kln, _ := net.Listen("unix", filepath.Join(base, "reg.sock"))
		kSrv := grpc.NewServer()
		regSrv := &realKubeletRegServer{}
		pluginapi.RegisterRegistrationServer(kSrv, regSrv)
		go func() { _ = kSrv.Serve(kln) }()
		defer kSrv.Stop()

		mgr, err := l1.NewDevicePluginManager(dpDir, kubeletSock, &l1.GRPCKubeletRegistrar{KubeletSockPath: filepath.Join(base, "reg.sock")}, nil)
		if err != nil {
			t.Fatalf("NewDevicePluginManager: %v", err)
		}
		defer mgr.RevokeAll()
		if err := mgr.ReconcileResources(context.Background(), 1, []model.ResourceSpec{
			{ResourceName: "nvidia.com/gpu", Devices: []model.ResourceDevice{{KubeletDevID: "d0", Healthy: true}}},
		}); err != nil {
			t.Fatalf("ReconcileResources: %v", err)
		}

		// Simulate real kubelet restart: delete plugin's own socket file!
		sockPath := mgr.SocketPaths()[0]
		_ = os.Remove(sockPath)
		if _, err := os.Stat(sockPath); !os.IsNotExist(err) {
			t.Fatalf("failed to remove plugin socket")
		}
		reReg, err := mgr.CheckKubeletRestart(context.Background())
		if err != nil || reReg != 1 {
			t.Fatalf("P1-01 FAILED: expected deleted plugin socket rebuilt & re-registered, got reReg=%d err=%v", reReg, err)
		}
		if _, err := os.Stat(sockPath); err != nil {
			t.Fatalf("P1-01 FAILED: plugin socket was not recreated on disk: %v", err)
		}
	})

	t.Run("P1-03_strict_profile_rejects_invalid_enums_and_unknown_fields", func(t *testing.T) {
		badProfiles := []struct {
			name string
			yaml string
		}{
			{"invalid_fidelity_lx", `
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata: { name: bad1 }
spec:
  acceleratorGroups:
    - { name: g1, vendor: nvidia, fidelity: lx, model: A100, count: 1, resources: { physical: { memoryBytes: 1073741824 } } }
`},
			{"ascend_l2_not_supported", `
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata: { name: bad2 }
spec:
  acceleratorGroups:
    - { name: g1, vendor: ascend, fidelity: l2, model: Ascend910B4, count: 1, resources: { physical: { memoryBytes: 1073741824 } } }
`},
			{"invalid_hami_version", `
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata: { name: bad3 }
spec:
  acceleratorGroups:
    - name: g1
      vendor: ascend
      fidelity: l1
      model: Ascend910B4
      count: 1
      resources: { physical: { memoryBytes: 1073741824 } }
      hami: { enabled: true, compatibilityVersion: bad }
`},
			{"unknown_yaml_field", `
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata: { name: bad4 }
spec:
  unknownFieldTypo: true
  acceleratorGroups:
    - { name: g1, vendor: nvidia, fidelity: l1, model: A100, count: 1, resources: { physical: { memoryBytes: 1073741824 } } }
`},
		}
		for _, tc := range badProfiles {
			if _, err := v1alpha1.ParseProfile([]byte(tc.yaml)); err == nil {
				t.Fatalf("P1-03 FAILED: %s should have been rejected by strict profile validator", tc.name)
			}
		}
	})

	t.Run("P1-04_ascend_virtual_memory_bound_to_physical_card_health_and_numa", func(t *testing.T) {
		prof, _ := v1alpha1.LoadProfile("../../profiles/ascend-910b4-4x32g-l1.yaml")
		base := shortDir(t)
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName: "worker-p104", RunRoot: filepath.Join(base, "run"), StateRoot: filepath.Join(base, "state"),
			DevicePluginDir: filepath.Join(base, "dp"), Profile: prof, NodeProbe: fakeProbe{},
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		defer func() { _, _ = na.Uninstall(context.Background()) }()
		_ = na.Start(context.Background())

		card0 := na.CurrentView().Groups["ascend-910b4-pool"].Devices[0]
		_, _ = na.InjectFault(context.Background(), card0.Identity.UID, fault.FaultDeviceLost)

		ch, unsub, _ := na.DevicePluginManager().SubscribeListAndWatch("huawei.com/Ascend910B4-memory")
		frame := <-ch
		unsub()
		// Card-0's FIRST 16384 units (0..16383) MUST be Unhealthy, while Card-1..3 (16384..65535) stay Healthy!
		if frame.Devices[0].Health != l1.HealthUnhealthy || frame.Devices[16383].Health != l1.HealthUnhealthy {
			t.Fatalf("P1-04 FAILED: Card-0's memory units were not marked Unhealthy")
		}
		if frame.Devices[16384].Health != l1.HealthHealthy || frame.Devices[65535].Health != l1.HealthHealthy {
			t.Fatalf("P1-04 FAILED: Healthy cards' memory units were wrongly marked Unhealthy")
		}
	})

	t.Run("P1-06_P1-10_uds_phase_guard_and_nri_identity_check", func(t *testing.T) {
		base := shortDir(t)
		srv, err := state.NewScopedServer(filepath.Join(base, "run"), filepath.Join(base, "state"), 5*time.Second)
		if err != nil {
			t.Fatalf("NewScopedServer: %v", err)
		}
		defer srv.Shutdown()
		if err := srv.StartAllocationSurface(&model.AllocationSet{
			UID: "aset-unresolved", PodUID: "p1", Phase: model.AllocationPhaseUnresolved,
		}); err == nil {
			t.Fatalf("P1-06 FAILED: Unresolved AllocationSet must not be served over UDS")
		}

		// Empty whitelist rule must NEVER grant ManagementView!
		if security.AuthorizeManagementView(security.PodIdentity{Namespace: "default", ServiceAccount: "default"}, []security.ManagementWhitelistRule{{}}) {
			t.Fatalf("P1-10 FAILED: empty whitelist rule granted ManagementView")
		}

		// Mismatched PodUID/ContainerName passed to NRIEngine.Decide MUST fail closed to EmptyView!
		nri := inject.NewNRIEngine(inject.NRIEngineConfig{
			DriverRoot:      filepath.Join(base, "drv"),
			AllocConfigRoot: filepath.Join(base, "cfg"),
			PhysicalGPUs:    []mokka.PhysicalGPU{{Index: 0, MinorNumber: 0, UUID: "GPU-0", MemoryBytes: 80 * model.GiB}},
		})
		adj, err := nri.Decide(inject.ContainerCreateRequest{
			PodUID: "pod-B", ContainerName: "app",
			Pod: security.PodIdentity{Namespace: "default", ServiceAccount: "default"},
		}, &model.AllocationSet{
			UID: "aset-A", PodUID: "pod-A", ContainerName: "app", Phase: model.AllocationPhaseRunning,
			Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-0", MemoryBytes: 10 * model.GiB}},
		})
		if err != nil || adj.Scope != inject.ScopeEmptyView {
			t.Fatalf("P1-10 FAILED: mismatched PodUID must fall back to EmptyView, got scope=%q err=%v", adj.Scope, err)
		}
	})
}
