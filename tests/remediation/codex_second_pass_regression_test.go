package remediation_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	drav1 "k8s.io/kubelet/pkg/apis/dra/v1"
)

func shortSecondPassTmp(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "km2p-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// TestSecondPass_P0_02_CrashBeforePatchWithPrePopulatedAllocatedRollsBack verifies that when
// upstream HAMi v2.11.1 pre-populates BOTH to-allocate AND allocated annotations on Bind(),
// a crash right after WALJournalPrepared rolls back cleanly instead of falsely committing!
func TestSecondPass_P0_02_CrashBeforePatchWithPrePopulatedAllocatedRollsBack(t *testing.T) {
	tmp := shortSecondPassTmp(t)
	store := ledger.NewMemoryClusterStore()
	gpuUUID := "GPU-11111111-2222-3333-4444-555555555555"
	rawSeg := gpuUUID + ",NVIDIA,10240,0:;"
	store.PutPod(&ledger.PodState{
		UID:            "pod-prepop-1",
		Namespace:      "default",
		Name:           "vgpu-prepop",
		NodeName:       "node-1",
		Phase:          "Pending",
		ContainerNames: []string{"app"},
		ContainerLimits: map[string]map[string]string{
			"app": {"nvidia.com/gpu": "1", "nvidia.com/gpumem": "10240"},
		},
		Annotations: map[string]string{
			"hami.io/vgpu-node":        "node-1",
			nvidia.AnnoVGPUSToAllocate: rawSeg,
			// Upstream HAMi v2.11.1 scheduler pre-populates vgpu-devices-allocated on Bind()!
			nvidia.AnnoVGPUSAllocated: rawSeg,
		},
	})

	walPath := filepath.Join(tmp, "ledger.wal")
	wal1, replay1, err := ledger.OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	parser := nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{GroupName: "nv", CardMemoryMiB: 81920})
	c1 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal1, replay1, parser)
	c1.SetCrashHook(ledger.CrashAfterJournalPrepared, nil)

	_, err = c1.Allocate(context.Background(), ledger.AllocateCall{
		PodUID:        "pod-prepop-1",
		ContainerName: "app",
		ResourceName:  "nvidia.com/gpu",
		DeviceIDs:     []string{"slot-0"},
	})
	if err == nil {
		t.Fatal("expected simulated crash at CrashAfterJournalPrepared")
	}
	_ = wal1.Close()

	// Restart and recover: because to-allocate is STILL unconsumed, recovery MUST roll back (NOT commit)!
	wal2, replay2, err := ledger.OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL restart: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	c2 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal2, replay2, parser)
	rec, rb, err := c2.RecoverAfterCrash()
	if err != nil {
		t.Fatalf("RecoverAfterCrash: %v", err)
	}
	if rec != 0 || rb != 1 {
		t.Fatalf("P0-02 FAILED: expected recovered=0 rolledBack=1 when to-allocate unchanged, got recovered=%d rolledBack=%d", rec, rb)
	}
	if len(c2.ActiveAllocationSets()) != 0 {
		t.Fatalf("P0-02 FAILED: crashed uncommitted tx must NOT appear in ActiveAllocationSets")
	}
}

// TestSecondPass_P0_03_NoDeadlockBetweenHAMiCommitAndPodResourcesPolling stresses concurrent
// CommitHAMiAllocationSet and AllocWatch.IngestPodResources under a strict timeout to guarantee
// zero lock-order inversion between NodeAgent.mu and MultiSourceAllocWatch.mu.
func TestSecondPass_P0_03_NoDeadlockBetweenHAMiCommitAndPodResourcesPolling(t *testing.T) {
	prof, err := v1alpha1.LoadProfile(filepath.Join("..", "..", "profiles", "nvidia-hami-l1b.yaml"))
	if err != nil {
		t.Fatalf("LoadProfile: %v", err)
	}
	tmp := shortSecondPassTmp(t)
	store := ledger.NewMemoryClusterStore()
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-deadlock",
		RunRoot:         filepath.Join(tmp, "run"),
		StateRoot:       filepath.Join(tmp, "state"),
		DevicePluginDir: filepath.Join(tmp, "dp"),
		Profile:         prof,
		ClusterStore:    store,
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	ctx := context.Background()
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	view := na.CurrentView()
	var devUID string
	for uid := range view.DevicesByUID {
		devUID = uid
		break
	}

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 40 {
				set := &model.AllocationSet{
					UID:           model.ComputeAllocationSetUID("pod-dl", "ctr", uint64(i+1)),
					NodeName:      "node-deadlock",
					PodUID:        "pod-dl",
					ContainerName: "ctr",
					Generation:    uint64(i + 1),
					TxKey:         "tx-dl",
					Entries: []model.AllocationEntry{{
						Vendor:             model.VendorNVIDIA,
						ResourceName:       "nvidia.com/gpu",
						DeviceUID:          devUID,
						MemoryBytes:        1024 * model.MiB,
						ComputeBasisPoints: 100,
						Source:             model.AllocationSourceHAMi,
					}},
				}
				_, _ = na.CommitHAMiAllocationSet(ctx, set)
				_ = na.ReleasePod("pod-dl")
			}
		}()
		go func() {
			defer wg.Done()
			aw := na.AllocWatch()
			for range 80 {
				aw.IngestPodResources([]ledger.AllocationObservation{{
					Namespace:     "default",
					PodName:       "obs-pod",
					ContainerName: "app",
					ResourceName:  "nvidia.com/gpu",
					DeviceIDs:     []string{devUID + "-vgpu-0"},
					ObservedAt:    time.Now().UTC(),
				}})
			}
		}()
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("P0-03 FAILED: deadlock detected between CommitHAMiAllocationSet and AllocWatch.IngestPodResources")
	}
}

// TestSecondPass_P0_05_RejectUnboundedNVIDIAVirtualSplit ensures sharing.maxInstances > 64 fails closed.
func TestSecondPass_P0_05_RejectUnboundedNVIDIAVirtualSplit(t *testing.T) {
	prof, err := v1alpha1.LoadProfile(filepath.Join("..", "..", "profiles", "nvidia-hami-l1b.yaml"))
	if err != nil {
		t.Fatalf("LoadProfile: %v", err)
	}
	prof.Spec.AcceleratorGroups[0].Resources.Sharing.MaxInstances = 500
	if err := prof.Validate(); err == nil || !strings.Contains(err.Error(), "maxInstances") {
		t.Fatalf("P0-05 FAILED: expected maxInstances validation error, got %v", err)
	}
}

// TestSecondPass_P0_09_DRARestartIdempotentPrepareAndUnprepare verifies that restarting NodeAgent
// between NodePrepareResources and NodeUnprepareResources restores active prepared claims so a
// retried NodePrepareResources for the same claimUID succeeds idempotently without double-charging quota!
func TestSecondPass_P0_09_DRARestartIdempotentPrepareAndUnprepare(t *testing.T) {
	prof, err := v1alpha1.LoadProfile(filepath.Join("..", "..", "profiles", "dra-mixed-nvidia-ascend.yaml"))
	if err != nil {
		t.Fatalf("LoadProfile: %v", err)
	}
	tmp := shortSecondPassTmp(t)
	sliceStore := dra.NewMemorySliceStore()
	claimStore := dra.NewMemoryClaimStore()
	draEnabled := true

	newAgent := func() *agent.NodeAgent {
		na, err := agent.NewNodeAgent(agent.Config{
			NodeName:        "node-dra-restart",
			RunRoot:         filepath.Join(tmp, "run"),
			StateRoot:       filepath.Join(tmp, "state"),
			DevicePluginDir: filepath.Join(tmp, "dp"),
			DRAPluginRoot:   filepath.Join(tmp, "dra-plugins"),
			DRARegDir:       filepath.Join(tmp, "dra-reg"),
			CDISpecDir:      filepath.Join(tmp, "cdi"),
			DRAEnabled:      &draEnabled,
			DRASliceStore:   sliceStore,
			DRAClaimStore:   claimStore,
			Profile:         prof,
		})
		if err != nil {
			t.Fatalf("NewNodeAgent: %v", err)
		}
		if err := na.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		return na
	}

	ctx := context.Background()
	na1 := newAgent()
	slices, _ := sliceStore.ListNodeSlices(ctx, "node-dra-restart")
	if len(slices) == 0 || len(slices[0].Spec.Devices) == 0 {
		t.Fatalf("expected published DRA ResourceSlice")
	}
	devName := slices[0].Spec.Devices[0].Name
	poolName := slices[0].Spec.Pool.Name

	claimUID := "claim-restart-001"
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-restart", Namespace: "default", UID: types.UID(claimUID)},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{
						Request: "gpu",
						Driver:  "gpu.nvidia.kmockgpu.io",
						Pool:    poolName,
						Device:  devName,
					}},
				},
			},
		},
	})

	p1 := na1.DRAPlugin("gpu.nvidia.kmockgpu.io")
	resp1, err := p1.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "rc-restart", Uid: claimUID}},
	})
	if err != nil || resp1.Claims[claimUID].Error != "" {
		t.Fatalf("initial NodePrepareResources failed: err=%v claimErr=%q", err, resp1.Claims[claimUID].Error)
	}
	// Simulate crash/restart (stop gRPC servers without revoking WAL).
	_ = p1.Stop()
	na1.DevicePluginManager().RevokeAll()
	na1.UDSServer().Shutdown()

	// Restart NodeAgent from same StateRoot/RunRoot -> WAL restores DRA AllocationSet AND prepared cache!
	na2 := newAgent()
	defer func() { _, _ = na2.Uninstall(ctx) }()
	p2 := na2.DRAPlugin("gpu.nvidia.kmockgpu.io")

	// Retry NodePrepareResources for the SAME whole-card claimUID -> MUST succeed idempotently!
	resp2, err := p2.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "rc-restart", Uid: claimUID}},
	})
	if err != nil || resp2.Claims[claimUID].Error != "" {
		t.Fatalf("P0-09 FAILED: post-restart idempotent NodePrepareResources failed: err=%v claimErr=%q", err, resp2.Claims[claimUID].Error)
	}
	if len(resp2.Claims[claimUID].Devices) != 1 || len(resp2.Claims[claimUID].Devices[0].CdiDeviceIds) == 0 {
		t.Fatalf("P0-09 FAILED: expected restored CDI device IDs, got %+v", resp2.Claims[claimUID].Devices)
	}

	// Unprepare after restart MUST cleanly release all WAL-restored quota!
	unp, err := p2.NodeUnprepareResources(ctx, &drav1.NodeUnprepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "rc-restart", Uid: claimUID}},
	})
	if err != nil || unp.Claims[claimUID].Error != "" {
		t.Fatalf("post-restart NodeUnprepareResources failed: err=%v claimErr=%q", err, unp.Claims[claimUID].Error)
	}
	for uid, d := range na2.CurrentView().DevicesByUID {
		if d.AllocatedMemoryBytes != 0 {
			t.Fatalf("P0-09 FAILED: residual allocated memory on %s after post-restart unprepare: %d", uid, d.AllocatedMemoryBytes)
		}
	}

	// Verify virtual slot lookup via DevicePluginManager / LookupDevice (P1-02 sanity).
	var anyUID string
	for uid := range na2.CurrentView().DevicesByUID {
		anyUID = uid
		break
	}
	if _, ok := na2.LookupDevice(anyUID + "-vgpu-3"); !ok {
		t.Fatalf("P1-02 FAILED: LookupDevice did not resolve virtual slot ID %s-vgpu-3", anyUID)
	}
	_ = l1.RawAllocateRequest{}
}
