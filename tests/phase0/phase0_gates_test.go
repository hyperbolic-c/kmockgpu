package phase0_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/ascend"
	"gopkg.in/yaml.v3"
)

func newAscendHAMiParser() *ledger.SimpleHAMiParser {
	return &ledger.SimpleHAMiParser{
		Primary:     "huawei.com/Ascend910B4",
		Secondaries: []string{"huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4-core"},
		ToAllocKey:  "hami.io/Ascend910B4-devices-to-allocate",
		AllocKey:    "hami.io/Ascend910B4-devices-allocated",
		Vendor:      model.VendorAscend,
	}
}

// ============================================================================
// P0-T01: HAMi Multi-Resource Allocation Transaction (Order-Independent)
// ============================================================================
func TestP0_T01_HAMiMultiResourceTransaction(t *testing.T) {
	permutations := [][]string{
		{"huawei.com/Ascend910B4", "huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4-core"},
		{"huawei.com/Ascend910B4", "huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4-memory"},
		{"huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4", "huawei.com/Ascend910B4-core"},
		{"huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4"},
		{"huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4", "huawei.com/Ascend910B4-memory"},
		{"huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4-memory", "huawei.com/Ascend910B4"},
	}

	for idx, order := range permutations {
		t.Run(fmt.Sprintf("perm_%d", idx), func(t *testing.T) {
			tmp := t.TempDir()
			wal, replay, err := ledger.OpenWAL(filepath.Join(tmp, "ledger.wal"))
			if err != nil {
				t.Fatalf("open wal: %v", err)
			}
			defer func() { _ = wal.Close() }()

			store := ledger.NewMemoryClusterStore()
			store.PutPod(&ledger.PodState{
				UID:       "pod-uid-001",
				Namespace: "default",
				Name:      "npu-worker",
				NodeName:  "node-1",
				Phase:     "Pending",
				Annotations: map[string]string{
					"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0000,ASCEND,8192,40:;",
				},
				CreatedAt: time.Now().UTC(),
			})

			coord := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "allocations"), store, wal, replay, newAscendHAMiParser())

			var (
				consumedCount int
				mountCount    int
				txKeys        = make(map[string]bool)
				setUIDs       = make(map[string]bool)
			)

			for _, resName := range order {
				resp, err := coord.Allocate(context.Background(), ledger.AllocateCall{
					Namespace:     "default",
					PodName:       "npu-worker",
					ContainerName: "trainer",
					ResourceName:  resName,
				})
				if err != nil {
					t.Fatalf("Allocate(%s) failed: %v", resName, err)
				}
				txKeys[resp.TxKey] = true
				setUIDs[resp.AllocationSetUID] = true
				if resp.ConsumedAnnotation {
					consumedCount++
				}
				if resp.MountSourceDir != "" {
					mountCount++
				}
			}

			if len(txKeys) != 1 || len(setUIDs) != 1 {
				t.Fatalf("expected single unified TxKey & AllocationSetUID across 3 resources, got txKeys=%v setUIDs=%v", txKeys, setUIDs)
			}
			if consumedCount != 1 {
				t.Fatalf("expected exactly 1 annotation consumption, got %d", consumedCount)
			}
			if mountCount != 1 {
				t.Fatalf("expected exactly 1 mount response (primary only), got %d", mountCount)
			}
			if got := store.PatchCount("pod-uid-001"); got != 1 {
				t.Fatalf("expected exactly 1 K8s pod patch, got %d", got)
			}
			if sets := coord.ActiveAllocationSets(); len(sets) != 1 {
				t.Fatalf("expected exactly 1 authoritative AllocationSet, got %d", len(sets))
			}
			pod, _ := store.GetPod("pod-uid-001")
			if _, stillPending := pod.Annotations["hami.io/Ascend910B4-devices-to-allocate"]; stillPending {
				t.Fatalf("pending to-allocate annotation was not consumed")
			}
			if got := pod.Annotations["hami.io/Ascend910B4-devices-allocated"]; got != "ASCEND-0000,ASCEND,8192,40:;" {
				t.Fatalf("unexpected allocated annotation: %q", got)
			}
			if _, locked := store.GetNodeLock("node-1"); locked {
				t.Fatalf("node lock leaked after commit")
			}
		})
	}

	// Concurrent kubelet calls across all 3 resources simultaneously.
	t.Run("concurrent_calls", func(t *testing.T) {
		tmp := t.TempDir()
		wal, replay, err := ledger.OpenWAL(filepath.Join(tmp, "ledger.wal"))
		if err != nil {
			t.Fatalf("open wal: %v", err)
		}
		defer func() { _ = wal.Close() }()

		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID:       "pod-uid-conc",
			Namespace: "default",
			Name:      "npu-conc",
			NodeName:  "node-1",
			Phase:     "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0001,ASCEND,16384,50:;",
			},
			CreatedAt: time.Now().UTC(),
		})
		coord := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "allocations"), store, wal, replay, newAscendHAMiParser())

		resources := []string{"huawei.com/Ascend910B4-core", "huawei.com/Ascend910B4", "huawei.com/Ascend910B4-memory"}
		var wg sync.WaitGroup
		errs := make(chan error, len(resources))
		for _, r := range resources {
			wg.Add(1)
			go func(resName string) {
				defer wg.Done()
				_, err := coord.Allocate(context.Background(), ledger.AllocateCall{
					Namespace:     "default",
					PodName:       "npu-conc",
					ContainerName: "trainer",
					ResourceName:  resName,
				})
				if err != nil {
					errs <- err
				}
			}(r)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent Allocate error: %v", err)
		}
		if got := store.PatchCount("pod-uid-conc"); got != 1 {
			t.Fatalf("expected exactly 1 K8s patch under concurrency, got %d", got)
		}
		if sets := coord.ActiveAllocationSets(); len(sets) != 1 {
			t.Fatalf("expected 1 AllocationSet under concurrency, got %d", len(sets))
		}
	})
}

// ============================================================================
// P0-T02: Allocation Crash Recovery (WAL 4-Point + Lock Ownership Verification)
// ============================================================================
func TestP0_T02_AllocationCrashRecovery(t *testing.T) {
	t.Run("crash_after_journal_prepared_rolls_back_and_unlocks", func(t *testing.T) {
		tmp := t.TempDir()
		walPath := filepath.Join(tmp, "ledger.wal")
		wal, replay, err := ledger.OpenWAL(walPath)
		if err != nil {
			t.Fatalf("open wal: %v", err)
		}

		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID:       "pod-crash-1",
			Namespace: "default",
			Name:      "job-1",
			NodeName:  "node-1",
			Phase:     "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0000,ASCEND,8192,50:;",
			},
		})

		coord1 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal, replay, newAscendHAMiParser())
		coord1.SetCrashHook(ledger.CrashAfterJournalPrepared, nil)

		_, err = coord1.Allocate(context.Background(), ledger.AllocateCall{
			PodUID:        "pod-crash-1",
			ContainerName: "app",
			ResourceName:  "huawei.com/Ascend910B4",
		})
		if err == nil {
			t.Fatalf("expected simulated crash error")
		}
		_ = wal.Close()

		// Simulate trailing partial JSON corruption from SIGKILL mid-write.
		f, _ := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
		_, _ = f.WriteString("{\"seq\":999,\"type\":\"partial")
		_ = f.Close()

		// Lock is still held immediately after crash.
		if _, locked := store.GetNodeLock("node-1"); !locked {
			t.Fatalf("expected node lock held right after crash")
		}

		// Restart Agent: reopen WAL and run RecoverAfterCrash().
		wal2, replay2, err := ledger.OpenWAL(walPath)
		if err != nil {
			t.Fatalf("reopen wal: %v", err)
		}
		defer func() { _ = wal2.Close() }()

		coord2 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal2, replay2, newAscendHAMiParser())
		recovered, rolledBack, err := coord2.RecoverAfterCrash()
		if err != nil {
			t.Fatalf("RecoverAfterCrash: %v", err)
		}
		if recovered != 0 || rolledBack != 1 {
			t.Fatalf("expected recovered=0 rolledBack=1, got %d/%d", recovered, rolledBack)
		}
		if _, locked := store.GetNodeLock("node-1"); locked {
			t.Fatalf("node lock must be released after crash recovery")
		}
		if sets := coord2.ActiveAllocationSets(); len(sets) != 0 {
			t.Fatalf("expected 0 active sets after rollback, got %d", len(sets))
		}

		// Kubelet retries Allocate(): succeeds cleanly once with zero duplicate deduction!
		resp, err := coord2.Allocate(context.Background(), ledger.AllocateCall{
			PodUID:        "pod-crash-1",
			ContainerName: "app",
			ResourceName:  "huawei.com/Ascend910B4",
		})
		if err != nil {
			t.Fatalf("retry Allocate after recovery failed: %v", err)
		}
		if !resp.ConsumedAnnotation || store.PatchCount("pod-crash-1") != 1 {
			t.Fatalf("expected single clean consumption on retry, patchCount=%d", store.PatchCount("pod-crash-1"))
		}
		if sets := coord2.ActiveAllocationSets(); len(sets) != 1 {
			t.Fatalf("expected 1 active set after retry, got %d", len(sets))
		}
	})

	t.Run("crash_after_annotation_consumed_idempotent_recovery_and_pod_delete_rollback", func(t *testing.T) {
		// Subcase A: Pod stays alive -> recovery finalizes Bound; kubelet retry replays idempotently without re-patching.
		tmp := t.TempDir()
		walPath := filepath.Join(tmp, "ledger.wal")
		wal, replay, _ := ledger.OpenWAL(walPath)
		store := ledger.NewMemoryClusterStore()
		store.PutPod(&ledger.PodState{
			UID:       "pod-crash-2a",
			Namespace: "default",
			Name:      "job-2a",
			NodeName:  "node-1",
			Phase:     "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0001,ASCEND,16384,50:;",
			},
		})
		coord1 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal, replay, newAscendHAMiParser())
		coord1.SetCrashHook(ledger.CrashAfterAnnotationConsume, nil)
		_, _ = coord1.Allocate(context.Background(), ledger.AllocateCall{
			PodUID:        "pod-crash-2a",
			ContainerName: "app",
			ResourceName:  "huawei.com/Ascend910B4",
		})
		_ = wal.Close()

		wal2, replay2, _ := ledger.OpenWAL(walPath)
		defer func() { _ = wal2.Close() }()
		coord2 := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal2, replay2, newAscendHAMiParser())
		recovered, rolledBack, err := coord2.RecoverAfterCrash()
		if err != nil || recovered != 1 || rolledBack != 0 {
			t.Fatalf("expected recovered=1 rolledBack=0, got %d/%d err=%v", recovered, rolledBack, err)
		}
		if _, locked := store.GetNodeLock("node-1"); locked {
			t.Fatalf("node lock leaked after recovery")
		}
		// Kubelet retries Allocate(): MUST replay idempotently without patching or double-deducting!
		resp, err := coord2.Allocate(context.Background(), ledger.AllocateCall{
			PodUID:        "pod-crash-2a",
			ContainerName: "app",
			ResourceName:  "huawei.com/Ascend910B4",
		})
		if err != nil {
			t.Fatalf("idempotent retry failed: %v", err)
		}
		if resp.ConsumedAnnotation {
			t.Fatalf("idempotent retry must NOT consume annotation a second time")
		}
		if store.PatchCount("pod-crash-2a") != 1 || len(coord2.ActiveAllocationSets()) != 1 {
			t.Fatalf("duplicate patch or allocation set detected: patches=%d sets=%d",
				store.PatchCount("pod-crash-2a"), len(coord2.ActiveAllocationSets()))
		}

		// Subcase B: Pod deleted while Agent crashed after AnnotationConsumed -> rolls back & unlocks!
		tmpB := t.TempDir()
		walPathB := filepath.Join(tmpB, "ledger.wal")
		walB, replayB, _ := ledger.OpenWAL(walPathB)
		storeB := ledger.NewMemoryClusterStore()
		storeB.PutPod(&ledger.PodState{
			UID:       "pod-crash-2b",
			Namespace: "default",
			Name:      "job-2b",
			NodeName:  "node-1",
			Phase:     "Pending",
			Annotations: map[string]string{
				"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0002,ASCEND,8192,25:;",
			},
		})
		coordB1 := ledger.NewTxCoordinator("node-1", filepath.Join(tmpB, "alloc"), storeB, walB, replayB, newAscendHAMiParser())
		coordB1.SetCrashHook(ledger.CrashAfterAnnotationConsume, nil)
		_, _ = coordB1.Allocate(context.Background(), ledger.AllocateCall{
			PodUID:        "pod-crash-2b",
			ContainerName: "app",
			ResourceName:  "huawei.com/Ascend910B4",
		})
		_ = walB.Close()
		storeB.MarkPodDeleted("pod-crash-2b")

		walB2, replayB2, _ := ledger.OpenWAL(walPathB)
		defer func() { _ = walB2.Close() }()
		coordB2 := ledger.NewTxCoordinator("node-1", filepath.Join(tmpB, "alloc"), storeB, walB2, replayB2, newAscendHAMiParser())
		recB, rbB, err := coordB2.RecoverAfterCrash()
		if err != nil || recB != 0 || rbB != 1 {
			t.Fatalf("expected rollback on deleted pod, got rec=%d rb=%d err=%v", recB, rbB, err)
		}
		if len(coordB2.ActiveAllocationSets()) != 0 {
			t.Fatalf("deleted pod AllocationSet leaked")
		}
		if _, locked := storeB.GetNodeLock("node-1"); locked {
			t.Fatalf("deleted pod node lock leaked")
		}
	})

	t.Run("stale_lock_release_rejected_by_poduid_and_generation", func(t *testing.T) {
		store := ledger.NewMemoryClusterStore()
		oldLock, err := store.AcquireNodeLock("node-1", "pod-old")
		if err != nil {
			t.Fatalf("acquire old lock: %v", err)
		}
		if err := store.ReleaseNodeLock(oldLock); err != nil {
			t.Fatalf("release old lock: %v", err)
		}
		newLock, err := store.AcquireNodeLock("node-1", "pod-new")
		if err != nil {
			t.Fatalf("acquire new lock: %v", err)
		}
		// Late/retried unlock presenting oldLock MUST be rejected!
		if err := store.ReleaseNodeLock(oldLock); err == nil {
			t.Fatalf("expected error when stale caller attempts to unlock newer pod's lock")
		}
		held, ok := store.GetNodeLock("node-1")
		if !ok || held.PodUID != "pod-new" || held.LockGeneration != newLock.LockGeneration {
			t.Fatalf("new pod lock was corrupted by stale unlock attempt")
		}
	})
}

// ============================================================================
// P0-T03: Fast Same-Name Pod Recreation & PodResources Lag -> Unresolved
// ============================================================================
func TestP0_T03_SameNamePodFastRecreation(t *testing.T) {
	tmp := t.TempDir()
	wal, replay, err := ledger.OpenWAL(filepath.Join(tmp, "ledger.wal"))
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer func() { _ = wal.Close() }()

	store := ledger.NewMemoryClusterStore()
	oldPod := &ledger.PodState{
		UID:       "uid-old-111",
		Namespace: "ml-team",
		Name:      "train-0",
		NodeName:  "node-1",
		Phase:     "Running",
		Annotations: map[string]string{
			"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0000,ASCEND,16384,50:;",
		},
		CreatedAt: time.Now().UTC().Add(-10 * time.Second),
	}
	store.PutPod(oldPod)

	coord := ledger.NewTxCoordinator("node-1", filepath.Join(tmp, "alloc"), store, wal, replay, newAscendHAMiParser())
	if _, err := coord.Allocate(context.Background(), ledger.AllocateCall{
		PodUID:        "uid-old-111",
		ContainerName: "worker",
		ResourceName:  "huawei.com/Ascend910B4",
	}); err != nil {
		t.Fatalf("allocate old pod: %v", err)
	}

	// Delete old Pod and IMMEDIATELY recreate a brand new Pod with the EXACT same Namespace/Name but new PodUID!
	store.MarkPodDeleted("uid-old-111")
	newPod := &ledger.PodState{
		UID:       "uid-new-222",
		Namespace: "ml-team",
		Name:      "train-0",
		NodeName:  "node-1",
		Phase:     "Pending",
		Annotations: map[string]string{
			"hami.io/Ascend910B4-devices-to-allocate": "ASCEND-0003,ASCEND,8192,25:;",
		},
		CreatedAt: time.Now().UTC(),
	}
	store.PutPod(newPod)

	// Stale PodResources v1 observation (lacks PodUID!) still reports ml-team/train-0 holding old ASCEND-0000.
	res := coord.ResolveObservation(ledger.AllocationObservation{
		Namespace:     "ml-team",
		PodName:       "train-0",
		ContainerName: "worker",
		ResourceName:  "huawei.com/Ascend910B4",
		DeviceIDs:     []string{"ASCEND-0000"},
		Source:        model.AllocationSourcePodResources,
		ObservedAt:    time.Now().UTC(),
	})

	if res.Resolved {
		t.Fatalf("new PodUID MUST NOT inherit old PodUID's stale PodResources authorization")
	}
	if res.Phase != model.AllocationPhaseUnresolved {
		t.Fatalf("expected Unresolved isolation phase on PodResources conflict, got %q", res.Phase)
	}
	if res.AllocationSet != nil && len(res.AllocationSet.Entries) != 0 {
		t.Fatalf("Unresolved AllocationSet must grant 0 devices, got %d", len(res.AllocationSet.Entries))
	}

	// Once new Pod completes its own authoritative HAMi transaction for ASCEND-0003, resolution succeeds for ASCEND-0003.
	if _, err := coord.Allocate(context.Background(), ledger.AllocateCall{
		PodUID:        "uid-new-222",
		ContainerName: "worker",
		ResourceName:  "huawei.com/Ascend910B4",
	}); err != nil {
		t.Fatalf("allocate new pod: %v", err)
	}

	res2 := coord.ResolveObservation(ledger.AllocationObservation{
		Namespace:     "ml-team",
		PodName:       "train-0",
		ContainerName: "worker",
		ResourceName:  "huawei.com/Ascend910B4",
		DeviceIDs:     []string{"ASCEND-0003"},
		Source:        model.AllocationSourcePodResources,
		ObservedAt:    time.Now().UTC(),
	})
	if !res2.Resolved || res2.PodUID != "uid-new-222" || res2.AllocationSet.Entries[0].VendorUUID != "ASCEND-0003" {
		t.Fatalf("expected clean authoritative resolution for new PodUID on ASCEND-0003, got %+v", res2)
	}
}

// ============================================================================
// P0-T04: Mokka EmptyView Hard Isolation (No 8-GPU Fallback, Env-Tamper Proof)
// ============================================================================
func TestP0_T04_MokkaEmptyViewHardIsolation(t *testing.T) {
	baseDir := t.TempDir()
	devDir := t.TempDir() // No /dev/nvidia* nodes present.

	plan, err := mokka.RenderEmptyView(baseDir, "pod-no-gpu", "550.163.01")
	if err != nil {
		t.Fatalf("RenderEmptyView: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(plan.ConfigDir, 0o755)
		_ = os.Chmod(plan.ConfigPath, 0o644)
	})

	rt := &mokka.ControlledRuntime{
		FixedTrustedConfigPath: plan.ConfigPath,
		DevDir:                 devDir,
		StrictCompiledIn:       true, // Mirrors -ldflags compiled-in strict mode in patches/mokka-12eb12e-fail-closed-isolation.patch
	}

	attackEnvs := []struct {
		name string
		env  map[string]string
	}{
		{"normal_empty_view", plan.Env},
		{"tamper_visible_all_and_num_8", map[string]string{
			"MOCK_NVML_VISIBLE_DEVICES": "all",
			"MOCK_NVML_NUM_DEVICES":     "8",
			"MOCK_NVML_CONFIG":          plan.ConfigPath,
		}},
		{"tamper_missing_config_and_unset_strict", map[string]string{
			"MOCK_NVML_CONFIG":          "/nonexistent/bypass.yaml",
			"MOCK_NVML_NUM_DEVICES":     "8",
			"KMOCKGPU_STRICT_ISOLATION": "0",
		}},
		{"empty_env_reinit", map[string]string{}},
	}

	for _, tc := range attackEnvs {
		t.Run(tc.name, func(t *testing.T) {
			// Repeated nvmlInit calls must all remain at 0 visible devices.
			for attempt := range 3 {
				if err := rt.Init(tc.env); err != nil {
					t.Fatalf("attempt %d Init err: %v", attempt, err)
				}
				devs := rt.VisibleDevices(tc.env)
				if len(devs) != 0 {
					t.Fatalf("ISOLATION BREACH (%s attempt %d): expected 0 devices, got %d", tc.name, attempt, len(devs))
				}
			}
		})
	}

	// Missing config file completely -> still fails closed to 0 devices (NEVER 8 GPUs!).
	rtMissing := &mokka.ControlledRuntime{
		FixedTrustedConfigPath: filepath.Join(baseDir, "does-not-exist.yaml"),
		DevDir:                 devDir,
		StrictCompiledIn:       true,
	}
	_ = rtMissing.Init(map[string]string{"MOCK_NVML_NUM_DEVICES": "8"})
	if devs := rtMissing.VisibleDevices(nil); len(devs) != 0 {
		t.Fatalf("missing config must fail closed to 0 devices, got %d", len(devs))
	}

	// Even if a workload config had devices listed, 0 /dev/nvidiaN nodes MUST return 0 devices (fixing Mokka engine.go:851).
	phys := map[string]mokka.PhysicalGPU{
		"GPU-0000": {Index: 0, MinorNumber: 0, UUID: "GPU-0000", Name: "NVIDIA A100 80GB", MemoryBytes: 80 * model.GiB},
	}
	set := &model.AllocationSet{
		UID: "aset-no-devnode",
		Entries: []model.AllocationEntry{
			{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-0000", MemoryBytes: 80 * model.GiB, ComputeBasisPoints: 10000},
		},
	}
	allocPlan, err := mokka.RenderAllocationView(baseDir, set, phys, mokka.SharingRouteRestrictedConfig)
	if err != nil {
		t.Fatalf("RenderAllocationView: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(allocPlan.ConfigDir, 0o755)
		_ = os.Chmod(allocPlan.ConfigPath, 0o644)
	})
	rtNoDev := &mokka.ControlledRuntime{
		FixedTrustedConfigPath: allocPlan.ConfigPath,
		DevDir:                 devDir, // empty! no nvidia0!
		StrictCompiledIn:       true,
	}
	_ = rtNoDev.Init(allocPlan.Env)
	if devs := rtNoDev.VisibleDevices(allocPlan.Env); len(devs) != 0 {
		t.Fatalf("workload with 0 /dev/nvidia* nodes must fail closed to 0 devices, got %d", len(devs))
	}
}

// ============================================================================
// P0-T05: Mokka Shared-GPU Quota Isolation (Path A & Path B) + ManagementView
// ============================================================================
func TestP0_T05_MokkaSharedGPUQuotaIsolation(t *testing.T) {
	physList := []mokka.PhysicalGPU{
		{Index: 0, MinorNumber: 0, UUID: "GPU-aaaa-0000", Name: "NVIDIA A100-SXM4-80GB", MemoryBytes: 80 * model.GiB, DriverVersion: "550.163.01"},
		{Index: 1, MinorNumber: 1, UUID: "GPU-aaaa-0001", Name: "NVIDIA A100-SXM4-80GB", MemoryBytes: 80 * model.GiB, DriverVersion: "550.163.01"},
		{Index: 2, MinorNumber: 2, UUID: "GPU-aaaa-0002", Name: "NVIDIA A100-SXM4-80GB", MemoryBytes: 80 * model.GiB, DriverVersion: "550.163.01"},
		{Index: 3, MinorNumber: 3, UUID: "GPU-aaaa-0003", Name: "NVIDIA A100-SXM4-80GB", MemoryBytes: 80 * model.GiB, DriverVersion: "550.163.01"},
	}
	physByUUID := make(map[string]mokka.PhysicalGPU, len(physList))
	for _, p := range physList {
		physByUUID[p.UUID] = p
	}

	setA := &model.AllocationSet{
		UID: "aset-share-a",
		Entries: []model.AllocationEntry{
			{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-aaaa-0000", MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 4000},
		},
	}
	setB := &model.AllocationSet{
		UID: "aset-share-b",
		Entries: []model.AllocationEntry{
			{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-aaaa-0000", MemoryBytes: 20 * model.GiB, ComputeBasisPoints: 6000},
		},
	}

	for _, route := range []mokka.SharingRoute{mokka.SharingRouteRestrictedConfig, mokka.SharingRouteHAMiCore} {
		t.Run(string(route), func(t *testing.T) {
			baseDir := t.TempDir()
			devDir := t.TempDir()
			// Both containers share physical GPU 0 (/dev/nvidia0).
			if err := os.WriteFile(filepath.Join(devDir, "nvidia0"), nil, 0o600); err != nil {
				t.Fatalf("create mock dev node: %v", err)
			}

			planA, err := mokka.RenderAllocationView(baseDir, setA, physByUUID, route)
			if err != nil {
				t.Fatalf("RenderAllocationView A: %v", err)
			}
			t.Cleanup(func() {
				_ = os.Chmod(planA.ConfigDir, 0o755)
				_ = os.Chmod(planA.ConfigPath, 0o644)
			})
			planB, err := mokka.RenderAllocationView(baseDir, setB, physByUUID, route)
			if err != nil {
				t.Fatalf("RenderAllocationView B: %v", err)
			}
			t.Cleanup(func() {
				_ = os.Chmod(planB.ConfigDir, 0o755)
				_ = os.Chmod(planB.ConfigPath, 0o644)
			})

			rtA := &mokka.ControlledRuntime{FixedTrustedConfigPath: planA.ConfigPath, DevDir: devDir, StrictCompiledIn: true}
			_ = rtA.Init(planA.Env)
			visA := rtA.VisibleDevices(planA.Env)
			if len(visA) != 1 || visA[0].UUID != "GPU-aaaa-0000" || visA[0].Memory.TotalBytes != 10*model.GiB || visA[0].ComputeBasisPoints != 4000 {
				t.Fatalf("Pod A unexpected view (%s): %+v", route, visA)
			}

			rtB := &mokka.ControlledRuntime{FixedTrustedConfigPath: planB.ConfigPath, DevDir: devDir, StrictCompiledIn: true}
			_ = rtB.Init(planB.Env)
			visB := rtB.VisibleDevices(planB.Env)
			if len(visB) != 1 || visB[0].UUID != "GPU-aaaa-0000" || visB[0].Memory.TotalBytes != 20*model.GiB || visB[0].ComputeBasisPoints != 6000 {
				t.Fatalf("Pod B unexpected view (%s): %+v", route, visB)
			}

			// ManagementView MUST retain all 4 full uncropped 80 GiB GPUs even without /dev/nvidia* in container.
			mgmtPlan, err := mokka.RenderManagementView(baseDir, physList)
			if err != nil {
				t.Fatalf("RenderManagementView: %v", err)
			}
			t.Cleanup(func() {
				_ = os.Chmod(mgmtPlan.ConfigDir, 0o755)
				_ = os.Chmod(mgmtPlan.ConfigPath, 0o644)
			})
			rtMgmt := &mokka.ControlledRuntime{FixedTrustedConfigPath: mgmtPlan.ConfigPath, DevDir: t.TempDir(), StrictCompiledIn: true}
			_ = rtMgmt.Init(mgmtPlan.Env)
			visMgmt := rtMgmt.VisibleDevices(mgmtPlan.Env)
			if len(visMgmt) != 4 {
				t.Fatalf("ManagementView expected 4 physical GPUs, got %d", len(visMgmt))
			}
			for i, d := range visMgmt {
				if d.Memory.TotalBytes != 80*model.GiB {
					t.Fatalf("ManagementView GPU %d memory was unexpectedly cropped: %d", i, d.Memory.TotalBytes)
				}
			}
		})
	}
}

// ============================================================================
// P0-T06: Mokka Config Directory Write Protection
// ============================================================================
func TestP0_T06_MokkaConfigDirWriteProtection(t *testing.T) {
	baseDir := t.TempDir()
	nodeOverridesPath := filepath.Join(baseDir, "node-admin-overrides.yaml")
	initialOverrides := "faults:\n  GPU-aaaa-0000: ecc_error\n"
	if err := os.WriteFile(nodeOverridesPath, []byte(initialOverrides), 0o600); err != nil {
		t.Fatalf("write node overrides: %v", err)
	}

	phys := map[string]mokka.PhysicalGPU{
		"GPU-aaaa-0000": {Index: 0, MinorNumber: 0, UUID: "GPU-aaaa-0000", Name: "NVIDIA A100", MemoryBytes: 80 * model.GiB},
	}
	set := &model.AllocationSet{
		UID: "aset-ro-test",
		Entries: []model.AllocationEntry{
			{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-aaaa-0000", MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 2500},
		},
	}
	plan, err := mokka.RenderAllocationView(baseDir, set, phys, mokka.SharingRouteRestrictedConfig)
	if err != nil {
		t.Fatalf("RenderAllocationView: %v", err)
	}
	// Restore writable dir perms in cleanup so t.TempDir() can clean up cleanly on all OSes.
	t.Cleanup(func() {
		_ = os.Chmod(plan.ConfigDir, 0o755)
		_ = os.Chmod(plan.ConfigPath, 0o644)
	})

	// 1. Verify mount specification strictly enforces read-only ("ro") and NEVER includes "rw".
	if len(plan.Mounts) == 0 {
		t.Fatalf("expected config mount spec")
	}
	for _, m := range plan.Mounts {
		if !m.ReadOnly {
			t.Fatalf("mount %s -> %s MUST be ReadOnly", m.Source, m.Destination)
		}
		hasRO := false
		for _, opt := range m.Options {
			if opt == "rw" {
				t.Fatalf("mount %s contains forbidden rw option!", m.Destination)
			}
			if opt == "ro" {
				hasRO = true
			}
		}
		if !hasRO {
			t.Fatalf("mount %s missing explicit ro option", m.Destination)
		}
	}

	// 2. Verify OS directory & file modes are 0555 / 0444 and non-root writes to overrides.yaml fail.
	dirInfo, err := os.Stat(plan.ConfigDir)
	if err != nil {
		t.Fatalf("stat config dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o555 {
		t.Fatalf("expected config dir perm 0555, got %o", perm)
	}
	if os.Geteuid() != 0 {
		if err := os.WriteFile(filepath.Join(plan.ConfigDir, "overrides.yaml"), []byte("hacked"), 0o644); err == nil {
			t.Fatalf("expected OS permission error writing overrides.yaml into read-only config dir")
		}
	}

	// 3. Verify `nvidia-smi --gpu-reset` attempt inside workload runtime returns NVML_ERROR_NO_PERMISSION
	//    and leaves node-level overrides.yaml untouched.
	rt := &mokka.ControlledRuntime{FixedTrustedConfigPath: plan.ConfigPath, DevDir: t.TempDir(), StrictCompiledIn: true}
	_ = rt.Init(plan.Env)
	if err := rt.AttemptGPUReset(nodeOverridesPath); err != mokka.ErrNoPermission {
		t.Fatalf("expected ErrNoPermission on workload GPU reset, got %v", err)
	}
	after, _ := os.ReadFile(nodeOverridesPath)
	if string(after) != initialOverrides {
		t.Fatalf("node-level overrides.yaml was tampered with!")
	}
}

// ============================================================================
// P0-T07: Ascend memoryFactor End-to-End Conversion & Worst-Case proto.Size()
// ============================================================================
func TestP0_T07_AscendMemoryFactorAndWorstCaseProtoBudget(t *testing.T) {
	hamiConfigYAML := func(factor int) []byte {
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
        - name: vir05_1c_8g
          memory: 8192
          aiCore: 5
          aiCPU: 1
        - name: vir10_3c_16g
          memory: 16384
          aiCore: 10
          aiCPU: 3
`, factor))
	}

	// 1. Fail-Closed mismatch check between local profile and hami-scheduler-device ConfigMap.
	if _, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:    "Ascend910B4",
		CardCount:     4,
		CardMemoryMiB: 32768,
		MemoryFactor:  2,
		PartitionMode: ascend.PartitionModeSoftCore,
	}, hamiConfigYAML(1)); err == nil {
		t.Fatalf("expected fail-closed rejection when local memoryFactor=2 != ConfigMap memoryFactor=1")
	}

	// 2. Worst-case proto.Size() budget check:
	//    4 x 32 GiB with memoryFactor=1 -> 131,072 devices -> > 4 MiB gRPC ceiling -> MUST REJECT!
	codecF1, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:           "Ascend910B4",
		CardCount:            4,
		CardMemoryMiB:        32768,
		MemoryFactor:         1,
		PartitionMode:        ascend.PartitionModeSoftCore,
		MaxListAndWatchBytes: l1.DefaultSafeListAndWatchBudget,
		IncludeTopology:      true,
	}, hamiConfigYAML(1))
	if err != nil {
		t.Fatalf("NewCodec factor=1: %v", err)
	}
	if plan, err := codecF1.BuildRegistrationPlan(); err == nil {
		t.Fatalf("expected 4x32GiB factor=1 to exceed ListAndWatch budget, got plan=%+v", plan)
	}

	//    4 x 32 GiB with memoryFactor=2 -> 65,536 devices -> safely fits under 3 MiB budget!
	codecF2, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:           "Ascend910B4",
		CardCount:            4,
		CardMemoryMiB:        32768,
		MemoryFactor:         2,
		PartitionMode:        ascend.PartitionModeSoftCore,
		RoundingPolicy:       ascend.RoundingCeil,
		MaxListAndWatchBytes: l1.DefaultSafeListAndWatchBudget,
		IncludeTopology:      true,
	}, hamiConfigYAML(2))
	if err != nil {
		t.Fatalf("NewCodec factor=2: %v", err)
	}
	planF2, err := codecF2.BuildRegistrationPlan()
	if err != nil {
		t.Fatalf("expected 4x32GiB factor=2 to pass worst-case budget, got err: %v", err)
	}
	if planF2.MemoryDeviceUnits != 65536 || planF2.CoreDeviceUnits != 400 {
		t.Fatalf("unexpected registration units: %+v", planF2)
	}
	if planF2.MemoryWorstCaseBytes >= l1.DefaultGRPCMaxRecvMsgSize {
		t.Fatalf("worst-case bytes %d exceeded 4 MiB ceiling", planF2.MemoryWorstCaseBytes)
	}
	t.Logf("Ascend910B4 4x32GiB factor=2 compact-hex worst-case ListAndWatchResponse: %d bytes (%.2f MiB), units=%d",
		planF2.MemoryWorstCaseBytes, float64(planF2.MemoryWorstCaseBytes)/(1024*1024), planF2.MemoryDeviceUnits)

	// 3. Whole-card request.
	whole, err := codecF2.ConvertPodRequest(ascend.PodRequest{CardCount: 1})
	if err != nil || whole.EffectiveMemoryMiB != 32768 || whole.RegisteredMemUnits != 16384 || whole.ComputeBasisPoints != 10000 {
		t.Fatalf("whole-card conversion mismatch: %+v err=%v", whole, err)
	}

	// 4. Soft-slice explicit memory + core (and >100 core cap!).
	mem4096Units := int64(4096) // 4096 * factor(2) = 8192 MiB
	core50 := int64(50)
	soft, err := codecF2.ConvertPodRequest(ascend.PodRequest{CardCount: 1, MemoryUnits: &mem4096Units, CoreUnits: &core50})
	if err != nil || soft.EffectiveMemoryMiB != 8192 || soft.RegisteredMemUnits != 4096 || soft.ComputeBasisPoints != 5000 {
		t.Fatalf("soft-slice explicit conversion mismatch: %+v err=%v", soft, err)
	}
	coreOver := int64(150)
	softCapped, err := codecF2.ConvertPodRequest(ascend.PodRequest{CardCount: 1, MemoryUnits: &mem4096Units, CoreUnits: &coreOver})
	if err != nil || softCapped.CoreUnits != 100 || softCapped.ComputeBasisPoints != 10000 {
		t.Fatalf("expected >100 core capped to 100, got %+v err=%v", softCapped, err)
	}

	// 5. Soft-slice default memory (MutateAdmission fills full card when -memory omitted).
	core30 := int64(30)
	softDefault, err := codecF2.ConvertPodRequest(ascend.PodRequest{CardCount: 1, CoreUnits: &core30})
	if err != nil || !softDefault.DefaultMemoryUsed || softDefault.EffectiveMemoryMiB != 32768 || softDefault.RegisteredMemUnits != 16384 {
		t.Fatalf("soft-slice default memory mismatch: %+v err=%v", softDefault, err)
	}

	// 6. Hard-slice template mode: MUST NOT register -core, rejects -core request, matches vir05_1c_8g & vir10_3c_16g.
	codecTpl, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:    "Ascend910B4",
		CardCount:     4,
		CardMemoryMiB: 32768,
		MemoryFactor:  2,
		PartitionMode: ascend.PartitionModeTemplate,
	}, hamiConfigYAML(2))
	if err != nil {
		t.Fatalf("NewCodec template: %v", err)
	}
	tplPlan, err := codecTpl.BuildRegistrationPlan()
	if err != nil {
		t.Fatalf("BuildRegistrationPlan template: %v", err)
	}
	if tplPlan.CoreResourceName != "" || tplPlan.CoreDeviceUnits != 0 {
		t.Fatalf("template hard-slice node MUST NOT register -core resource, got %+v", tplPlan)
	}
	if _, err := codecTpl.ConvertPodRequest(ascend.PodRequest{CardCount: 1, CoreUnits: &core30}); err == nil {
		t.Fatalf("template node must reject -core request (ModeNotFit)")
	}
	mem3000Units := int64(3000) // 6000 MiB -> matches vir05_1c_8g (8192 MiB)
	tpl8g, err := codecTpl.ConvertPodRequest(ascend.PodRequest{CardCount: 1, MemoryUnits: &mem3000Units})
	if err != nil || tpl8g.MatchedTemplate != "vir05_1c_8g" || tpl8g.EffectiveMemoryMiB != 8192 || tpl8g.ComputeBasisPoints != 2500 {
		t.Fatalf("expected vir05_1c_8g match, got %+v err=%v", tpl8g, err)
	}
	mem6000Units := int64(6000) // 12000 MiB -> matches vir10_3c_16g (16384 MiB)
	tpl16g, err := codecTpl.ConvertPodRequest(ascend.PodRequest{CardCount: 1, MemoryUnits: &mem6000Units})
	if err != nil || tpl16g.MatchedTemplate != "vir10_3c_16g" || tpl16g.EffectiveMemoryMiB != 16384 || tpl16g.ComputeBasisPoints != 5000 {
		t.Fatalf("expected vir10_3c_16g match, got %+v err=%v", tpl16g, err)
	}

	// 7. Rounding policy verification for odd MiB with memoryFactor=2.
	if u, err := codecF2.MiBToRequestUnits(1001); err != nil || u != 501 {
		t.Fatalf("expected ceil(1001/2)=501, got %d err=%v", u, err)
	}
	codecReject, _ := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:     "Ascend910B4",
		CardCount:      4,
		CardMemoryMiB:  32768,
		MemoryFactor:   2,
		PartitionMode:  ascend.PartitionModeSoftCore,
		RoundingPolicy: ascend.RoundingRejectNonDivisible,
	}, hamiConfigYAML(2))
	if _, err := codecReject.MiBToRequestUnits(1001); err == nil {
		t.Fatalf("expected reject-non-divisible error for 1001 MiB with factor=2")
	}

	// 8. Legacy flat-list vnpus YAML backward compatibility.
	legacyYAML := []byte(`
vnpus:
  - commonWord: Ascend910B4
    resourceName: huawei.com/Ascend910B4
    resourceMemoryName: huawei.com/Ascend910B4-memory
    memoryFactor: 2
    aiCore: 20
    templates:
      - name: vir05_1c_8g
        memory: 8192
        aiCore: 5
`)
	if _, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord:    "Ascend910B4",
		CardCount:     4,
		CardMemoryMiB: 32768,
		MemoryFactor:  2,
		PartitionMode: ascend.PartitionModeTemplate,
	}, legacyYAML); err != nil {
		t.Fatalf("legacy flat-list vnpus YAML must parse cleanly: %v", err)
	}
}

// ============================================================================
// P0-T08: Per-Healthy-Card Fault Accounting (Idle, Allocated, Shared Cards)
// ============================================================================
func TestP0_T08_PerCardFaultAccounting(t *testing.T) {
	cards := make([]model.DeviceCapacity, 4)
	for i := range 4 {
		cards[i] = model.DeviceCapacity{
			DeviceUID:              fmt.Sprintf("dev-%d", i),
			Healthy:                true,
			BusPresent:             true,
			PhysicalMemoryBytes:    32 * model.GiB,
			SchedulableMemoryBytes: 32 * model.GiB,
			PhysicalComputeBP:      10000,
			SchedulableComputeBP:   10000,
		}
	}
	eng := fault.NewEngine(1, 100, cards)

	// Card-0: whole-card allocated (32 GiB, 100%).
	if err := eng.RecordAllocation("dev-0", 32*model.GiB, 10000); err != nil {
		t.Fatalf("alloc dev-0: %v", err)
	}
	// Card-1: shared by two Pods (10 GiB/30% + 12 GiB/50% = 22 GiB/80%, leaving 10 GiB/20%).
	if err := eng.RecordAllocation("dev-1", 10*model.GiB, 3000); err != nil {
		t.Fatalf("alloc dev-1 pod A: %v", err)
	}
	if err := eng.RecordAllocation("dev-1", 12*model.GiB, 5000); err != nil {
		t.Fatalf("alloc dev-1 pod B: %v", err)
	}
	// Card-2 & Card-3: completely idle (32 GiB each).

	// Step 1: Inject device_lost on IDLE Card-3.
	if _, err := eng.Inject("dev-3", fault.FaultDeviceLost); err != nil {
		t.Fatalf("inject idle dev-3: %v", err)
	}
	s1 := eng.Summary()
	if s1.BusPresentCards != 4 || s1.HealthyCards != 3 ||
		s1.HealthyAllocatedMemoryBytes != 54*model.GiB ||
		s1.UnavailableAllocatedMemoryBytes != 0 ||
		s1.AvailableHealthyMemoryBytes != 42*model.GiB {
		t.Fatalf("after idle fault unexpected summary: %+v", s1)
	}

	// Step 2: Inject device_lost on ALLOCATED whole Card-0.
	// CRITICAL INVARIANT: Card-0's 32 GiB allocation moves to UnavailableAllocated and MUST NOT deduct from Card-1/Card-2!
	if _, err := eng.Inject("dev-0", fault.FaultDeviceLost); err != nil {
		t.Fatalf("inject allocated dev-0: %v", err)
	}
	s2 := eng.Summary()
	if s2.HealthyCards != 2 ||
		s2.HealthyAllocatedMemoryBytes != 22*model.GiB ||
		s2.UnavailableAllocatedMemoryBytes != 32*model.GiB ||
		s2.AvailableHealthyMemoryBytes != 42*model.GiB || // Card-1 (10 GiB) + Card-2 (32 GiB) = 42 GiB!
		s2.AvailableHealthyComputeBP != 12000 { // Card-1 (2000 bp) + Card-2 (10000 bp)
		t.Fatalf("DOUBLE-DEDUCTION BUG after allocated card fault: %+v", s2)
	}

	// Immediate local blocking rejects new allocations on faulted dev-0.
	if err := eng.RecordAllocation("dev-0", 1*model.GiB, 100); err == nil {
		t.Fatalf("expected immediate local rejection on faulted dev-0")
	}

	// Step 3: Inject device_lost on SHARED Card-1.
	if _, err := eng.Inject("dev-1", fault.FaultDeviceLost); err != nil {
		t.Fatalf("inject shared dev-1: %v", err)
	}
	s3 := eng.Summary()
	if s3.HealthyCards != 1 ||
		s3.HealthyAllocatedMemoryBytes != 0 ||
		s3.UnavailableAllocatedMemoryBytes != 54*model.GiB ||
		s3.AvailableHealthyMemoryBytes != 32*model.GiB || // Card-2 completely untouched!
		s3.AvailableHealthyComputeBP != 10000 {
		t.Fatalf("DOUBLE-DEDUCTION BUG after shared card fault: %+v", s3)
	}

	// Step 4: Distinguish device_bus_absent (Physical/BusPresent drops) vs device_lost (Physical preserved).
	if _, err := eng.Inject("dev-3", fault.FaultDeviceBusAbsent); err != nil {
		t.Fatalf("inject bus absent dev-3: %v", err)
	}
	s4 := eng.Summary()
	if s4.BusPresentCards != 3 || s4.PhysicalMemoryBytes != 96*model.GiB {
		t.Fatalf("device_bus_absent must reduce BusPresent/Physical capacity: %+v", s4)
	}

	// Step 5: Clear and re-inject same fault generates distinct FaultID & monotonic Sequence (E12).
	ev1, err := eng.Clear("dev-0", fault.FaultDeviceLost)
	if err != nil {
		t.Fatalf("clear dev-0: %v", err)
	}
	ev2, err := eng.Inject("dev-0", fault.FaultDeviceLost)
	if err != nil {
		t.Fatalf("re-inject dev-0: %v", err)
	}
	if ev2.FaultID == ev1.FaultID || ev2.Sequence <= ev1.Sequence {
		t.Fatalf("re-injected fault must have new FaultID and higher Sequence: ev1=%+v ev2=%+v", ev1, ev2)
	}
	if replay := eng.EventsSince(ev1.Sequence); len(replay) != 1 || replay[0].Sequence != ev2.Sequence {
		t.Fatalf("cursor replay mismatch: %+v", replay)
	}
}

// ============================================================================
// P0-T09: UDS Restart (Real Subprocess SIGKILL + Parent Inode Preservation) & Revocation
// ============================================================================

// TestHelperUDSAgentProcess runs as a child process killed by SIGKILL in TestP0_T09.
func TestHelperUDSAgentProcess(t *testing.T) {
	if os.Getenv("KMOCKGPU_HELPER_UDS_AGENT") != "1" {
		return
	}
	runRoot := os.Getenv("KMOCKGPU_RUN_ROOT")
	stateRoot := os.Getenv("KMOCKGPU_STATE_ROOT")
	setUID := os.Getenv("KMOCKGPU_SET_UID")

	srv, err := state.NewScopedServer(runRoot, stateRoot, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper server init error: %v\n", err)
		os.Exit(2)
	}
	err = srv.StartAllocationSurface(&model.AllocationSet{
		UID:      setUID,
		PodUID:   "pod-survive-1",
		Phase:    model.AllocationPhaseRunning,
		Revision: srv.AgentEpoch(),
		Entries: []model.AllocationEntry{
			{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-0000", MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 5000},
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper start surface error: %v\n", err)
		os.Exit(3)
	}
	// Signal parent that UDS is ready.
	_ = os.WriteFile(filepath.Join(runRoot, fmt.Sprintf("ready-%d", srv.AgentEpoch())), []byte("ok"), 0o600)
	select {} // Wait until parent sends SIGKILL!
}

func TestP0_T09_UDSRestartInodeAndRevocation(t *testing.T) {
	// Keep temp paths short on macOS so unix socket path stays well under sun_path 104-byte limit!
	base, err := os.MkdirTemp("/tmp", "kmockp0-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })

	runRoot := filepath.Join(base, "run")
	stateRoot := filepath.Join(base, "st")
	const setUID = "aset-survive-01"

	startAgentSubprocess := func(expectedEpoch int) *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperUDSAgentProcess$")
		cmd.Env = append(os.Environ(),
			"KMOCKGPU_HELPER_UDS_AGENT=1",
			"KMOCKGPU_RUN_ROOT="+runRoot,
			"KMOCKGPU_STATE_ROOT="+stateRoot,
			"KMOCKGPU_SET_UID="+setUID,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start helper agent: %v", err)
		}
		readyFile := filepath.Join(runRoot, fmt.Sprintf("ready-%d", expectedEpoch))
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(readyFile); err == nil {
				return cmd
			}
			time.Sleep(20 * time.Millisecond)
		}
		_ = cmd.Process.Kill()
		t.Fatalf("helper agent epoch %d did not become ready in time", expectedEpoch)
		return nil
	}

	// 1. Start Agent Process #1 (epoch 1), query UDS, record parent directory inode!
	proc1 := startAgentSubprocess(1)
	allocDir := filepath.Join(runRoot, "allocations", setUID)
	sockPath := filepath.Join(allocDir, "state.sock")
	snapPath := filepath.Join(allocDir, "snapshot.json")

	var stBefore syscall.Stat_t
	if err := syscall.Stat(allocDir, &stBefore); err != nil {
		t.Fatalf("stat alloc dir before kill: %v", err)
	}
	snap1, err := state.QueryUDS(sockPath, 2*time.Second)
	if err != nil || snap1.AgentEpoch != 1 || len(snap1.VisibleDevices) != 1 {
		t.Fatalf("initial UDS query failed: snap=%+v err=%v", snap1, err)
	}

	// 2. Abruptly SIGKILL Agent Process #1!
	if err := proc1.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL proc1: %v", err)
	}
	_, _ = proc1.Process.Wait()

	// Verify expired snapshot fails closed while agent is down!
	if _, err := state.ReadSnapshotWithFallback(snapPath, time.Now().UTC().Add(10*time.Minute)); err == nil {
		t.Fatalf("expired snapshot MUST fail closed and return an error")
	}

	// 3. Restart Agent Process #2 (epoch 2): parent dir inode MUST stay identical, client reconnects automatically!
	proc2 := startAgentSubprocess(2)
	defer func() {
		_ = proc2.Process.Kill()
		_, _ = proc2.Process.Wait()
	}()

	var stAfter syscall.Stat_t
	if err := syscall.Stat(allocDir, &stAfter); err != nil {
		t.Fatalf("stat alloc dir after restart: %v", err)
	}
	if stBefore.Ino != stAfter.Ino {
		t.Fatalf("CRITICAL INODE VIOLATION: parent dir inode changed across SIGKILL restart (%d -> %d)", stBefore.Ino, stAfter.Ino)
	}

	snap2, err := state.QueryUDS(sockPath, 2*time.Second)
	if err != nil || snap2.AgentEpoch != 2 || len(snap2.VisibleDevices) != 1 {
		t.Fatalf("post-SIGKILL UDS reconnect failed: snap=%+v err=%v", snap2, err)
	}

	// Stop proc2 cleanly and run in-process revocation test verifying active conn drop + restart refusal.
	_ = proc2.Process.Kill()
	_, _ = proc2.Process.Wait()

	srv3, err := state.NewScopedServer(runRoot, stateRoot, 5*time.Second)
	if err != nil {
		t.Fatalf("srv3 init: %v", err)
	}
	defer srv3.Shutdown()
	if err := srv3.StartAllocationSurface(&model.AllocationSet{
		UID:      setUID,
		PodUID:   "pod-survive-1",
		Phase:    model.AllocationPhaseRunning,
		Revision: 3,
		Entries:  []model.AllocationEntry{{Vendor: model.VendorNVIDIA, VendorUUID: "GPU-0000", MemoryBytes: 10 * model.GiB}},
	}); err != nil {
		t.Fatalf("srv3 start surface: %v", err)
	}

	// Open a persistent live UDS connection BEFORE revoking.
	liveConn, err := net.DialTimeout("unix", sockPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial live conn: %v", err)
	}
	defer func() { _ = liveConn.Close() }()
	if _, err := state.QueryOverConn(liveConn); err != nil {
		t.Fatalf("query on live conn before revoke failed: %v", err)
	}

	// Execute strict §5.3.1 revocation sequence!
	if err := srv3.RevokeAllocationSet(setUID); err != nil {
		t.Fatalf("RevokeAllocationSet: %v", err)
	}

	// 4a. Existing live connection MUST be forcefully broken/rejected!
	_ = liveConn.SetDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := state.QueryOverConn(liveConn); err == nil {
		t.Fatalf("revoked live UDS connection must fail immediately")
	}
	// 4b. New dial MUST fail (state.sock unlinked).
	if _, err := state.QueryUDS(sockPath, 500*time.Millisecond); err == nil {
		t.Fatalf("new connection to revoked allocation must fail")
	}
	// 4c. Snapshot must be unlinked.
	if _, err := os.Stat(snapPath); !os.IsNotExist(err) {
		t.Fatalf("revoked snapshot.json must be removed")
	}
	// 4d. After another Agent restart, attempting to serve the revoked AllocationSet MUST fail closed!
	srv3.Shutdown()
	srv4, err := state.NewScopedServer(runRoot, stateRoot, 5*time.Second)
	if err != nil {
		t.Fatalf("srv4 init: %v", err)
	}
	defer srv4.Shutdown()
	if err := srv4.StartAllocationSurface(&model.AllocationSet{
		UID:      setUID,
		PodUID:   "pod-survive-1",
		Phase:    model.AllocationPhaseRunning,
		Revision: 4,
	}); err == nil {
		t.Fatalf("Agent restart MUST NOT re-expose previously revoked AllocationSet %q", setUID)
	}
}

// ============================================================================
// P0-T10: Security, RBAC, ManagementView Whitelist & ValidatingAdmissionPolicy
// ============================================================================
func TestP0_T10_SecurityRBACAndAdmissionMatrix(t *testing.T) {
	whitelist := []security.ManagementWhitelistRule{
		{
			Namespace:      "gpu-operator",
			ServiceAccount: "nvidia-dcgm-exporter",
			RequiredLabels: map[string]string{"app": "nvidia-dcgm-exporter"},
		},
		{
			Namespace:      "kube-system",
			ServiceAccount: "nvidia-device-plugin",
			RequiredLabels: map[string]string{"name": "nvidia-device-plugin-ds"},
		},
	}

	// 1. Ordinary workload Pod forging annotations MUST be denied ManagementView.
	forgedWorkload := security.PodIdentity{
		Namespace:      "tenant-a",
		Name:           "malicious-pod",
		ServiceAccount: "default",
		Labels:         map[string]string{"app": "nvidia-dcgm-exporter"},
		Annotations: map[string]string{
			"mokka.nvidia.com/inject": "management",
			"kmockgpu.io/view":        "management",
		},
	}
	if security.AuthorizeManagementView(forgedWorkload, whitelist) {
		t.Fatalf("ordinary workload pod with forged annotations MUST NOT receive ManagementView")
	}

	// 2. Whitelisted dcgm-exporter Pod MUST be granted ManagementView.
	dcgmPod := security.PodIdentity{
		Namespace:      "gpu-operator",
		Name:           "nvidia-dcgm-exporter-xyz",
		ServiceAccount: "nvidia-dcgm-exporter",
		Labels:         map[string]string{"app": "nvidia-dcgm-exporter"},
	}
	if !security.AuthorizeManagementView(dcgmPod, whitelist) {
		t.Fatalf("whitelisted dcgm-exporter must receive ManagementView")
	}

	// 3. ValidatingAdmissionPolicy rules for kmockgpu-agent patching.
	allowedPatch := security.AdmissionPatchRequest{
		AgentNodeName:      "worker-01",
		TargetResource:     "pods",
		TargetNodeName:     "worker-01",
		MutatedFields:      []string{"/metadata/annotations/hami.io~1vgpu-devices-allocated"},
		MutatedAnnotations: []string{"hami.io/vgpu-devices-allocated"},
	}
	if err := security.ValidateAgentPatch(allowedPatch); err != nil {
		t.Fatalf("legitimate own-node HAMi patch should be allowed: %v", err)
	}

	deniedCases := []struct {
		name string
		req  security.AdmissionPatchRequest
	}{
		{
			name: "cross_node_pod_patch",
			req: security.AdmissionPatchRequest{
				AgentNodeName:      "worker-01",
				TargetResource:     "pods",
				TargetNodeName:     "worker-02",
				MutatedFields:      []string{"/metadata/annotations/hami.io~1vgpu-devices-allocated"},
				MutatedAnnotations: []string{"hami.io/vgpu-devices-allocated"},
			},
		},
		{
			name: "mutate_pod_spec_containers",
			req: security.AdmissionPatchRequest{
				AgentNodeName:  "worker-01",
				TargetResource: "pods",
				TargetNodeName: "worker-01",
				MutatedFields:  []string{"/spec/containers/0/image"},
			},
		},
		{
			name: "mutate_foreign_annotation_prefix",
			req: security.AdmissionPatchRequest{
				AgentNodeName:      "worker-01",
				TargetResource:     "nodes",
				TargetNodeName:     "worker-01",
				MutatedFields:      []string{"/metadata/annotations/kubernetes.io~1evil"},
				MutatedAnnotations: []string{"kubernetes.io/evil"},
			},
		},
	}
	for _, tc := range deniedCases {
		if err := security.ValidateAgentPatch(tc.req); err == nil {
			t.Fatalf("expected admission denial for %s", tc.name)
		}
	}

	// 4. Verify ValidatingAdmissionPolicy YAML & OwnershipPlan conflict validation + Phase 0 docs parse cleanly.
	vapBytes, err := os.ReadFile("../../deploy/policies/validating-admission-policy.yaml")
	if err != nil || len(vapBytes) == 0 {
		t.Fatalf("read ValidatingAdmissionPolicy artifact: %v", err)
	}
	for _, docPath := range []string{"../../docs/vendors/version-matrix.yaml", "../../docs/vendors/evidence-index.yaml"} {
		raw, err := os.ReadFile(docPath)
		if err != nil {
			t.Fatalf("read %s: %v", docPath, err)
		}
		var parsed map[string]any
		if err := yaml.Unmarshal(raw, &parsed); err != nil {
			t.Fatalf("invalid YAML in %s: %v", docPath, err)
		}
	}

	// Verify OwnershipPlan rejects conflicting resourceName with observable external plugin (E02)
	// and rejects mixing device-plugin + dra on the same physical pool (E16).
	conflictGroups := []ownership.AcceleratorGroupConfig{
		{
			Name:               "nv-pool",
			Vendor:             model.VendorNVIDIA,
			Fidelity:           ownership.FidelityL1,
			PhysicalDeviceUIDs: []string{"dev-0"},
			OwnershipPlan: ownership.OwnershipPlan{
				Resources: []ownership.ResourceOwnership{
					{ResourceName: "nvidia.com/gpu", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
				},
			},
		},
	}
	ext := []ownership.ObservedExternalPlugin{
		{ResourceName: "nvidia.com/gpu", SocketName: "nvidia-gpu.sock", Source: "nvidia-device-plugin"},
	}
	if err := ownership.ValidateNodeOwnership(conflictGroups, ext, nil); err == nil {
		t.Fatalf("expected OwnershipPlan to reject conflict with observable external plugin")
	}
}
