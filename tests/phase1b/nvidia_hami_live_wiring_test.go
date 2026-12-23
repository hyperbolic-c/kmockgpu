package phase1b_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
)

// TestNVIDIAHAMiL1B_VirtualDeviceSplitAndPodUIDLessKubeletAllocate verifies the exact wire contract
// required for live HAMi v2.11.1 scheduler interoperability:
//  1. profiles/nvidia-hami-l1b.yaml advertises cards*maxInstances (2*10=20) virtual nvidia.com/gpu slots to kubelet
//  2. hami.io/node-nvidia-register emits count=10 and mode="hami-core" for every healthy GPU
//  3. Two PodUID-less real-kubelet Allocate() calls with virtual device IDs cleanly consume
//     hami.io/vgpu-devices-to-allocate -> hami.io/vgpu-devices-allocated on the SAME physical GPU
//     and release hami.io/mutex.lock after each pod.
func TestNVIDIAHAMiL1B_VirtualDeviceSplitAndPodUIDLessKubeletAllocate(t *testing.T) {
	profPath := filepath.Join("..", "..", "profiles", "nvidia-hami-l1b.yaml")
	prof, err := v1alpha1.LoadProfile(profPath)
	if err != nil {
		t.Fatalf("LoadProfile(%s): %v", profPath, err)
	}

	tmp, err := os.MkdirTemp("/tmp", "km-nvhami-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	store := ledger.NewMemoryClusterStore()
	metaClient := agent.NewMemoryNodeMetadataClient(nil, nil)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "kind-hami-worker",
		RunRoot:         filepath.Join(tmp, "run"),
		StateRoot:       filepath.Join(tmp, "state"),
		DevicePluginDir: filepath.Join(tmp, "dp"),
		Profile:         prof,
		ClusterStore:    store,
		MetadataClient:  metaClient,
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	ctx := context.Background()
	if err := na.Start(ctx); err != nil {
		t.Fatalf("NodeAgent.Start: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	// 1. Verify kubelet ListAndWatch emits 2 * 10 = 20 virtual nvidia.com/gpu slots!
	ch, unsub, err := na.DevicePluginManager().SubscribeListAndWatch("nvidia.com/gpu")
	if err != nil {
		t.Fatalf("SubscribeListAndWatch: %v", err)
	}
	defer unsub()
	frame := <-ch
	if len(frame.Devices) != 20 {
		t.Fatalf("expected 20 virtual nvidia.com/gpu slots (2 cards x 10 split), got %d", len(frame.Devices))
	}

	// 2. Verify hami.io/node-nvidia-register has count=10, mode="hami-core", and hami.io/node-handshake is set!
	annos := metaClient.Annotations
	regRaw := annos[nvidia.AnnoNodeRegister]
	if regRaw == "" {
		t.Fatalf("missing %s node annotation after Start()", nvidia.AnnoNodeRegister)
	}
	if !strings.HasPrefix(annos[nvidia.AnnoNodeHandshake], "Reported_") {
		t.Fatalf("expected Reported_* handshake annotation, got %q", annos[nvidia.AnnoNodeHandshake])
	}
	var regDevs []vendors.HAMiNodeDevice
	if err := json.Unmarshal([]byte(regRaw), &regDevs); err != nil {
		t.Fatalf("unmarshal %s: %v", nvidia.AnnoNodeRegister, err)
	}
	if len(regDevs) != 2 {
		t.Fatalf("expected 2 physical GPUs in %s, got %d", nvidia.AnnoNodeRegister, len(regDevs))
	}
	for _, d := range regDevs {
		if d.Count != 10 {
			t.Fatalf("expected Count=10 for %s, got %d", d.ID, d.Count)
		}
		if d.Mode != "hami-core" {
			t.Fatalf("expected Mode=hami-core for %s, got %q", d.ID, d.Mode)
		}
		if !d.Health || d.Devmem != 81920 {
			t.Fatalf("unexpected device registration fields: %+v", d)
		}
	}

	targetGPUUUID := regDevs[0].ID

	// 3. Simulate real hami-scheduler binpacking Pod 1 (10240 MiB) and Pod 2 (20480 MiB) onto targetGPUUUID,
	//    followed by PodUID-less real kubelet Allocate() RPCs passing virtual slot IDs!
	store.PutPod(&ledger.PodState{
		UID:            "pod-hami-1",
		Namespace:      "default",
		Name:           "vgpu-pod-1",
		NodeName:       "kind-hami-worker",
		Phase:          "Pending",
		ContainerNames: []string{"app"},
		ContainerLimits: map[string]map[string]string{
			"app": {"nvidia.com/gpu": "1", "nvidia.com/gpumem": "10240"},
		},
		Annotations: map[string]string{
			"hami.io/vgpu-node":        "kind-hami-worker",
			nvidia.AnnoVGPUSToAllocate: targetGPUUUID + ",NVIDIA,10240,0:;",
		},
	})

	resp1, err := na.DevicePluginManager().Allocate(ctx, l1.RawAllocateRequest{
		ResourceName: "nvidia.com/gpu",
		DeviceIDs:    []string{frame.Devices[0].ID},
	})
	if err != nil {
		t.Fatalf("Pod 1 PodUID-less kubelet Allocate failed: %v", err)
	}
	if resp1.AllocationSetUID == "" || resp1.Mounts["/run/kmockgpu/allocation"] == "" {
		t.Fatalf("Pod 1 missing authoritative AllocationSet/mount: %+v", resp1)
	}
	pod1After, _ := store.GetPod("pod-hami-1")
	if _, stillPending := pod1After.Annotations[nvidia.AnnoVGPUSToAllocate]; stillPending {
		t.Fatalf("Pod 1 %s was not consumed", nvidia.AnnoVGPUSToAllocate)
	}
	if !strings.Contains(pod1After.Annotations[nvidia.AnnoVGPUSAllocated], targetGPUUUID+",NVIDIA,10240,0") {
		t.Fatalf("Pod 1 unexpected allocated annotation: %q", pod1After.Annotations[nvidia.AnnoVGPUSAllocated])
	}
	if _, locked := store.GetNodeLock("kind-hami-worker"); locked {
		t.Fatalf("node lock was not released after Pod 1 allocation")
	}

	// Pod 2 binpacked onto the SAME physical GPU with 20480 MiB!
	store.PutPod(&ledger.PodState{
		UID:            "pod-hami-2",
		Namespace:      "default",
		Name:           "vgpu-pod-2",
		NodeName:       "kind-hami-worker",
		Phase:          "Pending",
		ContainerNames: []string{"app"},
		ContainerLimits: map[string]map[string]string{
			"app": {"nvidia.com/gpu": "1", "nvidia.com/gpumem": "20480"},
		},
		Annotations: map[string]string{
			"hami.io/vgpu-node":        "kind-hami-worker",
			nvidia.AnnoVGPUSToAllocate: targetGPUUUID + ",NVIDIA,20480,0:;",
		},
	})

	resp2, err := na.DevicePluginManager().Allocate(ctx, l1.RawAllocateRequest{
		ResourceName: "nvidia.com/gpu",
		DeviceIDs:    []string{frame.Devices[1].ID},
	})
	if err != nil {
		t.Fatalf("Pod 2 PodUID-less kubelet Allocate failed: %v", err)
	}
	if resp2.AllocationSetUID == "" || resp2.AllocationSetUID == resp1.AllocationSetUID {
		t.Fatalf("Pod 2 must receive distinct AllocationSetUID, got %q (pod1=%q)", resp2.AllocationSetUID, resp1.AllocationSetUID)
	}
	pod2After, _ := store.GetPod("pod-hami-2")
	if !strings.Contains(pod2After.Annotations[nvidia.AnnoVGPUSAllocated], targetGPUUUID+",NVIDIA,20480,0") {
		t.Fatalf("Pod 2 unexpected allocated annotation: %q", pod2After.Annotations[nvidia.AnnoVGPUSAllocated])
	}
	if _, locked := store.GetNodeLock("kind-hami-worker"); locked {
		t.Fatalf("node lock was not released after Pod 2 allocation")
	}
}
