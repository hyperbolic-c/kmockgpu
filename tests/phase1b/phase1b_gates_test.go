package phase1b_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/ascend"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/kunlun"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/metax"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
)

type fakeProbe struct {
	runtimeKind string
	containerd  string
	nri         bool
}

func (f fakeProbe) RuntimeKind() string           { return f.runtimeKind }
func (f fakeProbe) ContainerdVersion() string     { return f.containerd }
func (f fakeProbe) NRISocketAvailable() bool      { return f.nri }
func (f fakeProbe) KubeletSockAvailable() bool    { return true }
func (f fakeProbe) KernelVersion() string         { return "6.8.0" }
func (f fakeProbe) OverlayFSAvailable() bool      { return true }
func (f fakeProbe) HasCapMknod() bool             { return true }
func (f fakeProbe) SELinuxMode() string           { return "disabled" }
func (f fakeProbe) TopologyManagerPolicy() string { return "single-numa-node" }
func (f fakeProbe) CPUManagerPolicy() string      { return "static" }

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "kmock1b-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func ascendSchedulerYAML(factor int) []byte {
	return []byte(fmt.Sprintf(`
vnpus:
  hamiVnpuCore: true
  configs:
    - commonWord: Ascend910B4
      chipName: 910B4
      resourceName: huawei.com/Ascend910B4
      resourceMemoryName: huawei.com/Ascend910B4-memory
      resourceCoreName: huawei.com/Ascend910B4-core
      memoryAllocatable: 32768
      memoryCapacity: 32768
      memoryFactor: %d
      aiCore: 20
      aiCPU: 7
      templates:
        - { name: vir05_1c_8g, memory: 8192, aiCore: 5, aiCPU: 1 }
        - { name: vir10_3c_16g, memory: 16384, aiCore: 10, aiCPU: 3 }
`, factor))
}

// ============================================================================
// E03: Two Pods Sharing One Physical Card (NVIDIA & Ascend HAMi v2.11.1 L1-B/C)
// ============================================================================
func TestE03_HAMiSharedCardQuotaIsolation_NVIDIAAndAscend(t *testing.T) {
	t.Run("nvidia_hami_v2.11_shared_gpu", func(t *testing.T) {
		prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
		if err != nil {
			t.Fatalf("load profile: %v", err)
		}
		base := shortTempDir(t)
		meta := agent.NewMemoryNodeMetadataClient(nil, nil)
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        "worker-e03-nv",
			RunRoot:         filepath.Join(base, "run"),
			StateRoot:       filepath.Join(base, "state"),
			DevicePluginDir: filepath.Join(base, "dp"),
			Profile:         prof,
			MetadataClient:  meta,
			NodeProbe:       fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		defer func() { _, _ = na.Uninstall(context.Background()) }()
		if err := na.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		nvCodec := nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{
			GroupName:     "nvidia-a100-pool",
			DeviceSplit:   10,
			CardMemoryMiB: 81920,
		})
		na.RegisterHAMiCodec("nvidia-a100-pool", nvCodec)
		if err := na.SyncHAMiNodeRegistration(context.Background()); err != nil {
			t.Fatalf("SyncHAMiNodeRegistration: %v", err)
		}
		if _, ok := meta.Annotations[nvidia.AnnoNodeRegister]; !ok {
			t.Fatalf("missing %s node annotation", nvidia.AnnoNodeRegister)
		}

		// Two Pods share physical GPU-0 (Pod A: 10 GiB / 40%, Pod B: 20 GiB / 60%).
		gpu0UUID := na.CurrentView().Groups["nvidia-a100-pool"].Devices[0].Identity.VendorUUID
		wal, replay, _ := ledger.OpenWAL(filepath.Join(base, "tx.wal"))
		defer func() { _ = wal.Close() }()
		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID: "pod-nv-a", Namespace: "default", Name: "share-a", NodeName: "worker-e03-nv", Phase: "Pending",
			Annotations: map[string]string{
				nvidia.AnnoVGPUSToAllocate: fmt.Sprintf("%s,NVIDIA,10240,40:;", gpu0UUID),
			},
		})
		store.PutPod(&ledger.PodState{
			UID: "pod-nv-b", Namespace: "default", Name: "share-b", NodeName: "worker-e03-nv", Phase: "Pending",
			Annotations: map[string]string{
				nvidia.AnnoVGPUSToAllocate: fmt.Sprintf("%s,NVIDIA,20480,60:;", gpu0UUID),
			},
		})
		coord := ledger.NewTxCoordinator("worker-e03-nv", filepath.Join(base, "run", "allocations"), store, wal, replay, nvCodec)

		// Allocate Pod A (secondary gpumem first, then primary gpu -> order-independent!)
		for _, res := range []string{nvidia.ResourceGPUMem, nvidia.DefaultResourceName, nvidia.ResourceGPUCores} {
			if _, err := coord.Allocate(context.Background(), ledger.AllocateCall{
				PodUID: "pod-nv-a", ContainerName: "app", ResourceName: res,
			}); err != nil {
				t.Fatalf("pod-nv-a Allocate(%s): %v", res, err)
			}
		}
		// Allocate Pod B on the SAME GPU-0
		for _, res := range []string{nvidia.DefaultResourceName, nvidia.ResourceGPUMem, nvidia.ResourceGPUCores} {
			if _, err := coord.Allocate(context.Background(), ledger.AllocateCall{
				PodUID: "pod-nv-b", ContainerName: "app", ResourceName: res,
			}); err != nil {
				t.Fatalf("pod-nv-b Allocate(%s): %v", res, err)
			}
		}

		activeSets := coord.ActiveAllocationSets()
		if len(activeSets) != 2 {
			t.Fatalf("expected 2 AllocationSets, got %d", len(activeSets))
		}
		dirs := make(map[string]string)
		for _, s := range activeSets {
			d, err := na.CommitHAMiAllocationSet(context.Background(), s)
			if err != nil {
				t.Fatalf("CommitHAMiAllocationSet(%s): %v", s.PodUID, err)
			}
			dirs[s.PodUID] = d
		}

		// Verify Pod A & Pod B snapshots have strictly independent memory/compute quotas on the same GPU!
		snapA, err := state.ReadSnapshotWithFallback(filepath.Join(dirs["pod-nv-a"], "snapshot.json"), time.Now().UTC())
		if err != nil {
			t.Fatalf("read snapA: %v", err)
		}
		snapB, err := state.ReadSnapshotWithFallback(filepath.Join(dirs["pod-nv-b"], "snapshot.json"), time.Now().UTC())
		if err != nil {
			t.Fatalf("read snapB: %v", err)
		}
		if len(snapA.VisibleDevices) != 1 || snapA.VisibleDevices[0].MemoryBytes != 10*model.GiB || snapA.VisibleDevices[0].ComputeBasisPoints != 4000 {
			t.Fatalf("Pod A quota mismatch: %+v", snapA.VisibleDevices)
		}
		if len(snapB.VisibleDevices) != 1 || snapB.VisibleDevices[0].MemoryBytes != 20*model.GiB || snapB.VisibleDevices[0].ComputeBasisPoints != 6000 {
			t.Fatalf("Pod B quota mismatch: %+v", snapB.VisibleDevices)
		}
		if snapA.VisibleDevices[0].VendorUUID != snapB.VisibleDevices[0].VendorUUID {
			t.Fatalf("expected both pods to share the same physical GPU UUID")
		}
	})

	t.Run("ascend_hami_v2.11_shared_npu", func(t *testing.T) {
		prof, err := v1alpha1.LoadProfile("../../profiles/ascend-910b4-4x32g-l1.yaml")
		if err != nil {
			t.Fatalf("load ascend profile: %v", err)
		}
		base := shortTempDir(t)
		meta := agent.NewMemoryNodeMetadataClient(nil, nil)
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        "worker-e03-asc",
			RunRoot:         filepath.Join(base, "run"),
			StateRoot:       filepath.Join(base, "state"),
			DevicePluginDir: filepath.Join(base, "dp"),
			Profile:         prof,
			MetadataClient:  meta,
			NodeProbe:       fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		defer func() { _, _ = na.Uninstall(context.Background()) }()
		if err := na.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}

		rawCodec, err := ascend.NewCodec(ascend.LocalProfileConfig{
			CommonWord:    "Ascend910B4",
			CardCount:     4,
			CardMemoryMiB: 32768,
			MemoryFactor:  2,
			PartitionMode: ascend.PartitionModeSoftCore,
		}, ascendSchedulerYAML(2))
		if err != nil {
			t.Fatalf("ascend.NewCodec: %v", err)
		}
		ascCodec := ascend.NewHAMiCodecWrapper("ascend-910b4-pool", rawCodec)
		na.RegisterHAMiCodec("ascend-910b4-pool", ascCodec)
		if err := na.SyncHAMiNodeRegistration(context.Background()); err != nil {
			t.Fatalf("SyncHAMiNodeRegistration: %v", err)
		}
		if meta.Annotations["hami-vnpu-core"] != "true" {
			t.Fatalf("expected hami-vnpu-core=true on soft-slice Ascend node")
		}

		// Share Ascend card 0 between two Pods (8 GiB / 25% and 16 GiB / 50%).
		npu0UUID := na.CurrentView().Groups["ascend-910b4-pool"].Devices[0].Identity.VendorUUID
		wal, replay, _ := ledger.OpenWAL(filepath.Join(base, "tx.wal"))
		defer func() { _ = wal.Close() }()
		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID: "pod-asc-a", Namespace: "default", Name: "npu-a", NodeName: "worker-e03-asc", Phase: "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": fmt.Sprintf("%s,Ascend910B4,8192,25:;", npu0UUID),
			},
		})
		store.PutPod(&ledger.PodState{
			UID: "pod-asc-b", Namespace: "default", Name: "npu-b", NodeName: "worker-e03-asc", Phase: "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": fmt.Sprintf("%s,Ascend910B4,16384,50:;", npu0UUID),
			},
		})
		coord := ledger.NewTxCoordinator("worker-e03-asc", filepath.Join(base, "run", "allocations"), store, wal, replay, ascCodec)

		for _, podUID := range []string{"pod-asc-a", "pod-asc-b"} {
			for _, res := range []string{"huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4"} {
				if _, err := coord.Allocate(context.Background(), ledger.AllocateCall{
					PodUID: podUID, ContainerName: "npu-ctr", ResourceName: res,
				}); err != nil {
					t.Fatalf("%s Allocate(%s): %v", podUID, res, err)
				}
			}
		}

		dirs := make(map[string]string)
		for _, s := range coord.ActiveAllocationSets() {
			d, err := na.CommitHAMiAllocationSet(context.Background(), s)
			if err != nil {
				t.Fatalf("commit %s: %v", s.PodUID, err)
			}
			dirs[s.PodUID] = d
		}
		snapA, _ := state.ReadSnapshotWithFallback(filepath.Join(dirs["pod-asc-a"], "snapshot.json"), time.Now().UTC())
		snapB, _ := state.ReadSnapshotWithFallback(filepath.Join(dirs["pod-asc-b"], "snapshot.json"), time.Now().UTC())
		if snapA.VisibleDevices[0].MemoryBytes != 8*model.GiB || snapA.VisibleDevices[0].ComputeBasisPoints != 2500 {
			t.Fatalf("Ascend Pod A mismatch: %+v", snapA.VisibleDevices)
		}
		if snapB.VisibleDevices[0].MemoryBytes != 16*model.GiB || snapB.VisibleDevices[0].ComputeBasisPoints != 5000 {
			t.Fatalf("Ascend Pod B mismatch: %+v", snapB.VisibleDevices)
		}
	})
}

// ============================================================================
// E04: Unallocated Pod Forced to 0 Devices (Env Tamper / Missing Config Proof)
// ============================================================================
func TestE04_UnallocatedPodZeroDevicesEnforced(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e04",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		NodeProbe:       fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	_ = na.Start(context.Background())

	emptyDir, err := na.ProvisionEmptyView("pod-no-gpu", "app")
	if err != nil {
		t.Fatalf("ProvisionEmptyView: %v", err)
	}
	snap, err := state.ReadSnapshotWithFallback(filepath.Join(emptyDir, "snapshot.json"), time.Now().UTC())
	if err != nil {
		t.Fatalf("read empty snapshot: %v", err)
	}
	if len(snap.VisibleDevices) != 0 {
		t.Fatalf("E04 FAILED: unallocated pod must see 0 devices, got %d", len(snap.VisibleDevices))
	}

	// Missing snapshot path also fails closed (0 devices).
	if _, err := state.ReadSnapshotWithFallback(filepath.Join(base, "missing", "snapshot.json"), time.Now().UTC()); err == nil {
		t.Fatalf("missing snapshot must fail closed")
	}
}

// ============================================================================
// E05: Agent Restart Preserves Parent Inode, Rejects Expired Snapshot & Revoked Reconnect
// ============================================================================
func TestE05_AgentRestartInodeAndRevocation(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortTempDir(t)
	runRoot := filepath.Join(base, "run")
	stateRoot := filepath.Join(base, "state")
	dpDir := filepath.Join(base, "dp")

	na1, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-e05", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		Profile: prof, NodeProbe: fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
		SnapshotTTL: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("na1: %v", err)
	}
	_ = na1.Start(context.Background())

	gpu0 := na1.CurrentView().Groups["nvidia-a100-pool"].Devices[0]
	set := &model.AllocationSet{
		UID: "aset-e05-keep", PodUID: "pod-e05", ContainerName: "c1", TxKey: "tx-e05",
		Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, DeviceUID: gpu0.Identity.UID, VendorUUID: gpu0.Identity.VendorUUID, MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 2500}},
	}
	allocDir, err := na1.CommitHAMiAllocationSet(context.Background(), set)
	if err != nil {
		t.Fatalf("commit set: %v", err)
	}
	var stBefore syscall.Stat_t
	if err := syscall.Stat(allocDir, &stBefore); err != nil {
		t.Fatalf("stat before: %v", err)
	}
	epoch1 := na1.UDSServer().AgentEpoch()
	// Simulate abrupt stop of agent #1 without revoking active allocations.
	na1.UDSServer().Shutdown()
	na1.DevicePluginManager().RevokeAll()

	// Expired snapshot fails closed!
	if _, err := state.ReadSnapshotWithFallback(filepath.Join(allocDir, "snapshot.json"), time.Now().UTC().Add(1*time.Minute)); err == nil {
		t.Fatalf("expired snapshot must fail closed")
	}

	// Start agent #2 -> reloads WAL AllocationSet, preserves exact parent dir inode, advances epoch!
	na2, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-e05", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		Profile: prof, NodeProbe: fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
	})
	if err != nil {
		t.Fatalf("na2: %v", err)
	}
	defer func() { _, _ = na2.Uninstall(context.Background()) }()
	if err := na2.Start(context.Background()); err != nil {
		t.Fatalf("na2 start: %v", err)
	}

	var stAfter syscall.Stat_t
	if err := syscall.Stat(allocDir, &stAfter); err != nil {
		t.Fatalf("stat after: %v", err)
	}
	if stBefore.Ino != stAfter.Ino {
		t.Fatalf("E05 FAILED: parent dir inode changed across restart (%d -> %d)", stBefore.Ino, stAfter.Ino)
	}
	if na2.UDSServer().AgentEpoch() <= epoch1 {
		t.Fatalf("agentEpoch must monotonically increase")
	}

	// ReleasePod revokes AllocationSet -> snapshot removed and cannot be revived on next restart!
	if err := na2.ReleasePod("pod-e05"); err != nil {
		t.Fatalf("ReleasePod: %v", err)
	}
	if err := na2.UDSServer().StartAllocationSurface(set); err == nil {
		t.Fatalf("revoked AllocationSet must never be re-served")
	}
}

// ============================================================================
// E07: Pod Force-Deleted or Agent Interrupted During HAMi Allocation -> Rollback
// ============================================================================
func TestE07_HAMiAllocationInterruptAndForceDeleteRollback(t *testing.T) {
	base := shortTempDir(t)
	walPath := filepath.Join(base, "e07.wal")
	wal, replay, _ := ledger.OpenWAL(walPath)

	store := ledger.NewMemoryClusterStore()
	store.PutPod(&ledger.PodState{
		UID: "pod-e07-del", Namespace: "default", Name: "doomed-pod", NodeName: "node-e07", Phase: "Pending",
		Annotations: map[string]string{
			nvidia.AnnoVGPUSToAllocate: "GPU-0000,NVIDIA,10240,50:;",
		},
	})
	nvCodec := nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{GroupName: "nv", CardMemoryMiB: 81920})
	coord1 := ledger.NewTxCoordinator("node-e07", filepath.Join(base, "alloc"), store, wal, replay, nvCodec)
	coord1.SetCrashHook(ledger.CrashAfterAnnotationConsume, nil)

	// Agent crashes mid-allocation AFTER consuming pending annotation, then Pod is force-deleted!
	_, err := coord1.Allocate(context.Background(), ledger.AllocateCall{
		PodUID: "pod-e07-del", ContainerName: "app", ResourceName: nvidia.DefaultResourceName,
	})
	if err == nil {
		t.Fatalf("expected injected crash")
	}
	_ = wal.Close()
	store.MarkPodDeleted("pod-e07-del")

	wal2, replay2, _ := ledger.OpenWAL(walPath)
	defer func() { _ = wal2.Close() }()
	coord2 := ledger.NewTxCoordinator("node-e07", filepath.Join(base, "alloc"), store, wal2, replay2, nvCodec)
	rec, rb, err := coord2.RecoverAfterCrash()
	if err != nil || rec != 0 || rb != 1 {
		t.Fatalf("E07 FAILED: expected clean rollback (rec=0 rb=1), got rec=%d rb=%d err=%v", rec, rb, err)
	}
	if _, locked := store.GetNodeLock("node-e07"); locked {
		t.Fatalf("E07 FAILED: node lock leaked after force-deleted pod recovery")
	}
	if len(coord2.ActiveAllocationSets()) != 0 {
		t.Fatalf("E07 FAILED: AllocationSet leaked after rollback")
	}
}

// ============================================================================
// E10: Single Card device_lost -> Layered Convergence (<1s DP, No Double Deduction, HAMi Removal)
// ============================================================================
func TestE10_SingleCardDeviceLostLayeredConvergence(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/ascend-910b4-4x32g-l1.yaml")
	base := shortTempDir(t)
	meta := agent.NewMemoryNodeMetadataClient(nil, nil)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-e10",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		MetadataClient:  meta,
		NodeProbe:       fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	rawCodec, _ := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord: "Ascend910B4", CardCount: 4, CardMemoryMiB: 32768, MemoryFactor: 2, PartitionMode: ascend.PartitionModeSoftCore,
	}, ascendSchedulerYAML(2))
	ascCodec := ascend.NewHAMiCodecWrapper("ascend-910b4-pool", rawCodec)
	na.RegisterHAMiCodec("ascend-910b4-pool", ascCodec)
	_ = na.SyncHAMiNodeRegistration(context.Background())

	devs := na.CurrentView().Groups["ascend-910b4-pool"].Devices
	// Allocate Card-0 (whole 32 GiB) and Card-1 (shared 10 GiB + 12 GiB = 22 GiB).
	if _, err := na.CommitHAMiAllocationSet(context.Background(), &model.AllocationSet{
		UID: "aset-c0", PodUID: "pod-c0", ContainerName: "c", TxKey: "tx-c0",
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: devs[0].Identity.UID, MemoryBytes: 32 * model.GiB, ComputeBasisPoints: 10000}},
	}); err != nil {
		t.Fatalf("alloc card 0: %v", err)
	}
	if _, err := na.CommitHAMiAllocationSet(context.Background(), &model.AllocationSet{
		UID: "aset-c1a", PodUID: "pod-c1a", ContainerName: "c", TxKey: "tx-c1a",
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: devs[1].Identity.UID, MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 3000}},
	}); err != nil {
		t.Fatalf("alloc card 1a: %v", err)
	}
	if _, err := na.CommitHAMiAllocationSet(context.Background(), &model.AllocationSet{
		UID: "aset-c1b", PodUID: "pod-c1b", ContainerName: "c", TxKey: "tx-c1b",
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: devs[1].Identity.UID, MemoryBytes: 12 * model.GiB, ComputeBasisPoints: 5000}},
	}); err != nil {
		t.Fatalf("alloc card 1b: %v", err)
	}

	// Subscribe to L1 Device Plugin ListAndWatch stream BEFORE injecting fault to measure <1s SLA!
	stream, unsub, err := na.DevicePluginManager().SubscribeListAndWatch("huawei.com/Ascend910B4")
	if err != nil {
		t.Fatalf("subscribe ListAndWatch: %v", err)
	}
	defer unsub()
	<-stream // drain initial healthy frame

	injectStart := time.Now()
	if _, err := na.InjectFault(context.Background(), devs[0].Identity.UID, fault.FaultDeviceLost); err != nil {
		t.Fatalf("InjectFault: %v", err)
	}

	// Layer 1: Immediate local blocking of new allocations on faulted Card-0.
	if err := na.FaultEngine().RecordAllocation(devs[0].Identity.UID, 1*model.GiB, 100); err == nil {
		t.Fatalf("E10 FAILED: faulted card must immediately block new allocations locally")
	}

	// Layer 2: L1 Device Plugin pushes Unhealthy in < 1s (while keeping Capacity=4)!
	select {
	case frame := <-stream:
		elapsed := time.Since(injectStart)
		if elapsed >= time.Second {
			t.Fatalf("E10 SLA VIOLATION: ListAndWatch push took %v >= 1s", elapsed)
		}
		if len(frame.Devices) != 4 {
			t.Fatalf("device_lost must keep 4 devices in list (Capacity unchanged), got %d", len(frame.Devices))
		}
		unhealthy := 0
		for _, d := range frame.Devices {
			if d.ID == devs[0].Identity.UID && d.Health == "Unhealthy" {
				unhealthy++
			}
		}
		if unhealthy != 1 {
			t.Fatalf("expected Card-0 reported Unhealthy in ListAndWatch frame: %+v", frame.Devices)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("E10 FAILED: timed out waiting for <1s ListAndWatch Unhealthy push")
	}

	// Layer 3: Exact per-healthy-card accounting (ZERO double-deduction!).
	sum := na.FaultEngine().Summary()
	if sum.HealthyCards != 3 ||
		sum.HealthyAllocatedMemoryBytes != 22*model.GiB ||
		sum.UnavailableAllocatedMemoryBytes != 32*model.GiB ||
		sum.AvailableHealthyMemoryBytes != 74*model.GiB { // 10 GiB (Card-1) + 32 GiB (Card-2) + 32 GiB (Card-3)
		t.Fatalf("E10 FAILED: per-healthy-card accounting wrong: %+v", sum)
	}

	// Layer 4: HAMi node registration annotation excludes faulted Card-0 (only 3 healthy NPUs advertised!).
	var regDevices []vendors.HAMiNodeDevice
	if err := json.Unmarshal([]byte(meta.Annotations["hami.io/node-register-Ascend910B4"]), &regDevices); err != nil {
		t.Fatalf("unmarshal HAMi node register: %v", err)
	}
	if len(regDevices) != 3 {
		t.Fatalf("E10 FAILED: HAMi registration must exclude faulted card, got %d devices", len(regDevices))
	}
	// Layer 5: Existing Pod on Card-0 stays present (for external self-healing controller to evict).
	if _, stillExists := na.CurrentView().AllocationSets["aset-c0"]; !stillExists {
		t.Fatalf("E10 FAILED: existing Pod AllocationSet on faulted card must remain until external eviction")
	}
}

// ============================================================================
// E12: Fault Inject -> Clear -> Re-Inject + Multi-Subscriber Cursors + Overrides Precedence
// ============================================================================
func TestE12_FaultLifecycleMultiSubscriberAndOverridesPrecedence(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-e12", RunRoot: filepath.Join(base, "run"), StateRoot: filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"), Profile: prof,
		NodeProbe: fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	_ = na.Start(context.Background())

	devUID := na.CurrentView().Groups["nvidia-a100-pool"].Devices[0].Identity.UID

	// Inject -> Clear -> Re-Inject same fault type (ecc_double_bit).
	ev1, err := na.InjectFault(context.Background(), devUID, fault.FaultECCDoubleBit)
	if err != nil {
		t.Fatalf("inject 1: %v", err)
	}
	ev2, err := na.ClearFault(context.Background(), devUID, fault.FaultECCDoubleBit)
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	ev3, err := na.InjectFault(context.Background(), devUID, fault.FaultECCDoubleBit)
	if err != nil {
		t.Fatalf("inject 2: %v", err)
	}

	if ev1.FaultID == ev3.FaultID {
		t.Fatalf("E12 FAILED: re-injected fault must generate a new FaultID (%s == %s)", ev1.FaultID, ev3.FaultID)
	}
	if !(ev1.Sequence < ev2.Sequence && ev2.Sequence < ev3.Sequence) {
		t.Fatalf("E12 FAILED: sequences must strictly increase: %d, %d, %d", ev1.Sequence, ev2.Sequence, ev3.Sequence)
	}

	// Independent multi-subscriber cursor replay.
	subA := na.FaultEngine().EventsSince(0)
	subB := na.FaultEngine().EventsSince(ev2.Sequence)
	if len(subA) != 3 || len(subB) != 1 || subB[0].FaultID != ev3.FaultID {
		t.Fatalf("E12 FAILED: multi-subscriber cursor mismatch subA=%d subB=%+v", len(subA), subB)
	}

	// Verify §4.4 explicit runtime override precedence over synthetic telemetry!
	hotTemp := int64(89000) // 89°C explicit operator override
	if _, err := na.OverridesStore().Upsert(state.DeviceTelemetryOverride{
		OperationID:       "op-hot-1",
		DeviceUID:         devUID,
		TemperatureMilliC: &hotTemp,
		ExpiresAt:         time.Now().UTC().Add(5 * time.Minute),
	}, 0, time.Now().UTC()); err != nil {
		t.Fatalf("upsert override: %v", err)
	}
	_ = na.Publish(context.Background())
	if got := na.CurrentView().DevicesByUID[devUID].TemperatureMilliC; got != 89000 {
		t.Fatalf("explicit override did not take precedence over synthetic telemetry: got %d", got)
	}
	// Verify optimistic revision conflict rejection!
	if _, err := na.OverridesStore().Upsert(state.DeviceTelemetryOverride{
		OperationID: "op-stale", DeviceUID: devUID, TemperatureMilliC: &hotTemp,
	}, 999, time.Now().UTC()); err == nil {
		t.Fatalf("expected revision conflict error for stale expectedRevision=999")
	}
}

// ============================================================================
// E14 (L1-B/C): K3s Without NRI -> Full HAMi L1-B/C Works, L2 Explicitly Rejected
// ============================================================================
func TestE14_K3sWithoutNRI_HAMiL1BC_WorksAndL2Rejected(t *testing.T) {
	k3sNoNRI := fakeProbe{runtimeKind: "k3s-containerd", containerd: "2.3.1", nri: false}
	prof, _ := v1alpha1.LoadProfile("../../profiles/ascend-910b4-4x32g-l1.yaml")
	base := shortTempDir(t)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName: "k3s-l1bc", RunRoot: filepath.Join(base, "run"), StateRoot: filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"), Profile: prof, NodeProbe: k3sNoNRI,
	})
	if err != nil {
		t.Fatalf("E14(L1-B/C) FAILED: L1-B/C profile must run on K3s without NRI: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	_ = na.Start(context.Background())

	dev := na.CurrentView().Groups["ascend-910b4-pool"].Devices[0]
	dir, err := na.CommitHAMiAllocationSet(context.Background(), &model.AllocationSet{
		UID: "aset-k3s-1", PodUID: "pod-k3s", ContainerName: "app", TxKey: "tx-k3s",
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: dev.Identity.UID, MemoryBytes: 8 * model.GiB, ComputeBasisPoints: 5000}},
	})
	if err != nil {
		t.Fatalf("commit HAMi allocation on K3s: %v", err)
	}
	snap, err := state.ReadSnapshotWithFallback(filepath.Join(dir, "snapshot.json"), time.Now().UTC())
	if err != nil || len(snap.VisibleDevices) != 1 || snap.VisibleDevices[0].MemoryBytes != 8*model.GiB {
		t.Fatalf("E14(L1-C) scoped view mismatch on K3s: snap=%+v err=%v", snap, err)
	}

	// L2 profile still explicitly rejected by doctor!
	l2Prof, _ := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
	if err := inject.ValidateProfileAgainstCapabilities(l2Prof, inject.RunDoctor(k3sNoNRI)); err == nil {
		t.Fatalf("E14 FAILED: L2 must be rejected on K3s without NRI")
	}
}

// ============================================================================
// E18: Multi-Node Kind Fault Log Isolation (Zero Host /dev/kmsg Pollution, Zero Cross-Node Bleed)
// ============================================================================
func TestE18_MultiNodeSimulatedFaultLogZeroHostPollution(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	base := shortTempDir(t)
	hostKmsgCanary := filepath.Join(base, "host-kmsg-canary")
	if err := os.WriteFile(hostKmsgCanary, nil, 0o600); err != nil {
		t.Fatalf("create host kmsg canary: %v", err)
	}
	sharedSimDir := filepath.Join(base, "sim-logs")

	newNode := func(name string) *agent.NodeAgent {
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        name,
			RunRoot:         filepath.Join(base, name, "run"),
			StateRoot:       filepath.Join(base, name, "state"),
			DevicePluginDir: filepath.Join(base, name, "dp"),
			SimLogDir:       sharedSimDir,
			HostKmsgPath:    hostKmsgCanary,
			Profile:         prof,
			NodeProbe:       fakeProbe{runtimeKind: "containerd", containerd: "2.4.3", nri: true},
		})
		if err != nil {
			t.Fatalf("NewNodeAgent(%s): %v", name, err)
		}
		_ = na.Start(context.Background())
		return na
	}

	node1 := newNode("kind-worker-1")
	defer func() { _, _ = node1.Uninstall(context.Background()) }()
	node2 := newNode("kind-worker-2")
	defer func() { _, _ = node2.Uninstall(context.Background()) }()

	dev1 := node1.CurrentView().Groups["nvidia-a100-pool"].Devices[0].Identity.UID
	dev2 := node2.CurrentView().Groups["nvidia-a100-pool"].Devices[0].Identity.UID

	if _, err := node1.InjectFault(context.Background(), dev1, fault.FaultECCDoubleBit); err != nil {
		t.Fatalf("node1 inject: %v", err)
	}
	if _, err := node2.InjectFault(context.Background(), dev2, fault.FaultContainedError); err != nil {
		t.Fatalf("node2 inject: %v", err)
	}

	// 1. ZERO writes to host /dev/kmsg canary!
	canaryBytes, _ := os.ReadFile(hostKmsgCanary)
	if len(canaryBytes) != 0 || node1.FaultLogSink().HostWriteCount() != 0 || node2.FaultLogSink().HostWriteCount() != 0 {
		t.Fatalf("E18 FAILED: simulated mode polluted host kmsg! bytes=%q", string(canaryBytes))
	}

	// 2. Per-node simulated log files have ZERO cross-node fault misattribution!
	log1, err := os.ReadFile(node1.FaultLogSink().SimulatedLogPath())
	if err != nil {
		t.Fatalf("read node1 sim log: %v", err)
	}
	log2, err := os.ReadFile(node2.FaultLogSink().SimulatedLogPath())
	if err != nil {
		t.Fatalf("read node2 sim log: %v", err)
	}
	if !strings.Contains(string(log1), "node=kind-worker-1") || !strings.Contains(string(log1), "48") || strings.Contains(string(log1), "kind-worker-2") {
		t.Fatalf("E18 node1 log cross-bleed or missing Xid 48: %s", string(log1))
	}
	if !strings.Contains(string(log2), "node=kind-worker-2") || !strings.Contains(string(log2), "94") || strings.Contains(string(log2), "kind-worker-1") {
		t.Fatalf("E18 node2 log cross-bleed or missing Xid 94: %s", string(log2))
	}
}

// ============================================================================
// Phase 1B Prototypes: MetaX sGPU & KunlunXin vXPU (Explicitly Marked Prototype)
// ============================================================================
func TestPhase1B_MetaXAndKunlunPrototypes(t *testing.T) {
	mx := metax.NewSGPUHAMiPrototype("metax-sgpu", 65536)
	if !mx.IsPrototype() {
		t.Fatalf("MetaX sGPU must remain marked as prototype until Phase 2 E2E")
	}
	// Bare integer -> GiB, "2048Mi" -> MiB, "1Gi" -> 1024 MiB, QoS enum validation.
	req1, err := mx.ConvertPodRequest(vendors.PodView{
		UID:         "pod-mx-1",
		Annotations: map[string]string{metax.AnnoSGPUQoS: metax.QoSFixedShare},
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c",
			Limits: map[string]string{
				metax.DefaultSGPUResource: "1",
				metax.ResourceSGPUVMemory: "4", // bare integer = 4 GiB = 4096 MiB
				metax.ResourceSGPUVCore:   "50",
			},
		}},
	}, "c")
	if err != nil || req1.MemoryBytes != 4096*model.MiB || req1.ComputeBasisPoints != 5000 || req1.QoS != metax.QoSFixedShare {
		t.Fatalf("MetaX bare-GiB conversion mismatch: %+v err=%v", req1, err)
	}
	if m, err := metax.ParseMetaXVMemoryMiB("2048Mi", 65536); err != nil || m != 2048 {
		t.Fatalf("MetaX 2048Mi mismatch: %d err=%v", m, err)
	}
	if _, err := mx.ConvertPodRequest(vendors.PodView{
		UID:         "pod-mx-bad-qos",
		Annotations: map[string]string{metax.AnnoSGPUQoS: "InvalidQoS"},
		Containers:  []vendors.PodContainerResources{{ContainerName: "c", Limits: map[string]string{metax.DefaultSGPUResource: "1"}}},
	}, "c"); err == nil {
		t.Fatalf("expected invalid MetaX QoS enum rejection")
	}

	kl := kunlun.NewVXPUHAMiPrototype("kunlun-vxpu", 32768)
	if !kl.IsPrototype() {
		t.Fatalf("KunlunXin vXPU must remain marked as prototype until Phase 2 E2E")
	}
	klReq, err := kl.ConvertPodRequest(vendors.PodView{
		UID: "pod-kl-1",
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c",
			Limits: map[string]string{
				kunlun.VXPUResource:       "1",
				kunlun.ResourceVXPUMemory: "8192",
			},
		}},
	}, "c")
	if err != nil || klReq.MemoryBytes != 8192*model.MiB {
		t.Fatalf("KunlunXin vXPU conversion mismatch: %+v err=%v", klReq, err)
	}
}
