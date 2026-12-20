package phase2_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/kunlun"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/metax"
)

func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "kmockp2-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type modernNodeProbe struct{}

func (modernNodeProbe) RuntimeKind() string           { return "containerd" }
func (modernNodeProbe) ContainerdVersion() string     { return "2.4.3" }
func (modernNodeProbe) NRISocketAvailable() bool      { return true }
func (modernNodeProbe) KubeletSockAvailable() bool    { return true }
func (modernNodeProbe) KernelVersion() string         { return "6.8.0" }
func (modernNodeProbe) OverlayFSAvailable() bool      { return true }
func (modernNodeProbe) HasCapMknod() bool             { return true }
func (modernNodeProbe) SELinuxMode() string           { return "disabled" }
func (modernNodeProbe) TopologyManagerPolicy() string { return "single-numa-node" }
func (modernNodeProbe) CPUManagerPolicy() string      { return "static" }

func modernProbe() inject.NodeProbe {
	return modernNodeProbe{}
}

type fakePodUIDResolver struct {
	pods map[string]string // "ns/name" -> podUID
}

func (r *fakePodUIDResolver) ResolvePodUID(namespace, podName string) (string, bool) {
	uid, ok := r.pods[namespace+"/"+podName]
	return uid, ok
}

type mapDeviceLookup struct {
	devs map[string]model.DeviceSpec
}

func (l *mapDeviceLookup) LookupDevice(id string) (model.DeviceSpec, bool) {
	if d, ok := l.devs[id]; ok {
		return d, true
	}
	for _, d := range l.devs {
		if d.Identity.VendorUUID == id {
			return d, true
		}
	}
	return model.DeviceSpec{}, false
}

// ============================================================================
// Phase 2-1: MetaX Whole-Card + sGPU Full L1-B/C Closure (§3.3 / §7)
// ============================================================================
func TestPhase2_MetaXWholeCardAndSGPUFullClosure(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/metax-sgpu-l1b.yaml")
	if err != nil {
		t.Fatalf("load metax-sgpu-l1b profile: %v", err)
	}
	base := shortDir(t)
	store := ledger.NewMemoryClusterStore()

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-mx",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		ClusterStore:    store,
		NodeProbe:       modernProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()

	sgpuCodec := metax.NewSGPUHAMiCodec(metax.SGPUCodecConfig{
		GroupName:     "metax-c500-sgpu-pool",
		CardMemoryMiB: 65536,
		MaxSplitCount: 16,
	})
	wholeCodec := metax.NewWholeGPUHAMiCodec(metax.WholeGPUCodecConfig{
		GroupName:     "metax-c500-sgpu-pool",
		CardMemoryMiB: 65536,
	})
	if sgpuCodec.IsPrototype() || wholeCodec.IsPrototype() {
		t.Fatalf("Phase 2 MetaX codecs must be production (IsPrototype == false)")
	}

	na.RegisterHAMiCodec(sgpuCodec.PrimaryResourceName(), sgpuCodec)
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. Verify Node registration + topology matrices for both codecs.
	view := na.CurrentView()
	regPatch, err := sgpuCodec.EncodeNodeRegistration(view)
	if err != nil {
		t.Fatalf("EncodeNodeRegistration sGPU: %v", err)
	}
	if regPatch.SetAnnotations[metax.AnnoNodeGPUDevices] == "" || regPatch.SetAnnotations[metax.AnnoSGPUTopology] == "" {
		t.Fatalf("expected metax node-gpu-devices & sgpu-topology annotations, got %+v", regPatch.SetAnnotations)
	}
	wholePatch, err := wholeCodec.EncodeNodeRegistration(view)
	if err != nil {
		t.Fatalf("EncodeNodeRegistration whole: %v", err)
	}
	if wholePatch.SetAnnotations[metax.AnnoWholeTopologyLosses] == "" || wholePatch.SetAnnotations[metax.AnnoWholeTopologyScores] == "" {
		t.Fatalf("expected whole-card topology losses/scores, got %+v", wholePatch.SetAnnotations)
	}

	// 2. Verify vmemory quantity parsing, integer truncation, zero-value rejection, and online/offline QoS rules (§3.3).
	if mib, err := metax.ParseMetaXVMemoryQuantityMiB("4", 65536); err != nil || mib != 4096 {
		t.Fatalf("bare int '4' should be 4096 MiB, got %d err=%v", mib, err)
	}
	if mib, err := metax.ParseMetaXVMemoryQuantityMiB("2048Mi", 65536); err != nil || mib != 2048 {
		t.Fatalf("'2048Mi' should be 2048 MiB, got %d err=%v", mib, err)
	}
	if mib, err := metax.ParseMetaXVMemoryQuantityMiB("1536Ki", 65536); err != nil || mib != 1 {
		t.Fatalf("'1536Ki' should integer-truncate to 1 MiB, got %d err=%v", mib, err)
	}
	if _, err := metax.ParseMetaXVMemoryQuantityMiB("512Ki", 65536); err == nil {
		t.Fatalf("512Ki truncating to 0 MiB must be rejected")
	}
	if _, err := metax.ParseMetaXVMemoryQuantityMiB("0", 65536); err == nil {
		t.Fatalf("zero vmemory must be rejected")
	}

	// Offline workload with FixedShare MUST be rejected; online defaults to FixedShare!
	_, err = sgpuCodec.ConvertPodRequest(vendors.PodView{
		UID: "pod-offline-bad",
		Annotations: map[string]string{
			metax.AnnoSGPUAppClass: "offline",
			metax.AnnoSGPUQoS:      metax.QoSFixedShare,
		},
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c1",
			Limits:        map[string]string{metax.DefaultSGPUResource: "1", metax.ResourceSGPUVMemory: "4", metax.ResourceSGPUVCore: "50"},
		}},
	}, "c1")
	if err == nil {
		t.Fatalf("offline app-class with FixedShare QoS must be rejected")
	}

	onlineReq, err := sgpuCodec.ConvertPodRequest(vendors.PodView{
		UID:         "pod-online-ok",
		Annotations: map[string]string{metax.AnnoSGPUAppClass: "online"},
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c1",
			Limits:        map[string]string{metax.DefaultSGPUResource: "1", metax.ResourceSGPUVMemory: "8Gi", metax.ResourceSGPUVCore: "40"},
		}},
	}, "c1")
	if err != nil || onlineReq.QoS != metax.QoSFixedShare || onlineReq.MemoryBytes != 8*model.GiB || onlineReq.ComputeBasisPoints != 4000 {
		t.Fatalf("unexpected online sGPU conversion: %+v err=%v", onlineReq, err)
	}

	// 3. Full two-Pod shared-card sGPU HAMi transaction + multi-container preservation + UDS isolation!
	card0 := view.Groups["metax-c500-sgpu-pool"].Devices[0]
	store.PutPod(&ledger.PodState{
		UID:            "pod-mx-multi",
		Namespace:      "default",
		Name:           "mx-multi",
		NodeName:       "worker-mx",
		Phase:          "Pending",
		ContainerNames: []string{"ctr-a", "ctr-b"},
		Annotations: map[string]string{
			"hami.io/vgpu-node":      "worker-mx",
			metax.AnnoSGPUQoS:        metax.QoSBurstShare,
			metax.AnnoSGPUToAllocate: fmt.Sprintf("%s,METAX-SGPU,16384,30:;%s,METAX-SGPU,8192,20:;", card0.Identity.VendorUUID, card0.Identity.VendorUUID),
		},
	})

	resp1, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID:        "pod-mx-multi",
		Namespace:     "default",
		PodName:       "mx-multi",
		ContainerName: "ctr-a",
		ResourceName:  metax.DefaultSGPUResource,
		DeviceIDs:     []string{"sgpu-0-0"},
	})
	if err != nil {
		t.Fatalf("Allocate ctr-a failed: %v", err)
	}
	podAfterA, _ := store.GetPod("pod-mx-multi")
	if strings.TrimSpace(podAfterA.Annotations[metax.AnnoSGPUToAllocate]) == "" {
		t.Fatalf("multi-container second sGPU segment was lost after ctr-a!")
	}
	if podAfterA.Annotations[metax.AnnoSGPUNativeAllocated] == "" || podAfterA.Annotations[metax.AnnoSGPUTimestamp] == "" {
		t.Fatalf("expected native metax sGPU allocation JSON & timestamp annotations")
	}

	resp2, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID:        "pod-mx-multi",
		Namespace:     "default",
		PodName:       "mx-multi",
		ContainerName: "ctr-b",
		ResourceName:  metax.DefaultSGPUResource,
		DeviceIDs:     []string{"sgpu-0-1"},
	})
	if err != nil {
		t.Fatalf("Allocate ctr-b failed: %v", err)
	}

	// Verify both containers have distinct UDS AllocationSet views with exact shared-card quotas (16GiB/30% vs 8GiB/20%).
	snapA, err := state.QueryUDS(filepath.Join(resp1.Mounts["/run/kmockgpu/allocation"], "state.sock"), 2*time.Second)
	if err != nil || len(snapA.VisibleDevices) != 1 || snapA.VisibleDevices[0].MemoryBytes != 16*model.GiB {
		t.Fatalf("ctr-a UDS snapshot mismatch: snap=%+v err=%v", snapA, err)
	}
	snapB, err := state.QueryUDS(filepath.Join(resp2.Mounts["/run/kmockgpu/allocation"], "state.sock"), 2*time.Second)
	if err != nil || len(snapB.VisibleDevices) != 1 || snapB.VisibleDevices[0].MemoryBytes != 8*model.GiB {
		t.Fatalf("ctr-b UDS snapshot mismatch: snap=%+v err=%v", snapB, err)
	}
}

// ============================================================================
// Phase 2-2: KunlunXin Whole-Card + vXPU Full L1-B/C Closure (§3.3 / §7)
// ============================================================================
func TestPhase2_KunlunWholeCardAndVXPUFullClosure(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/kunlun-vxpu-l1b.yaml")
	if err != nil {
		t.Fatalf("load kunlun-vxpu-l1b profile: %v", err)
	}
	base := shortDir(t)
	store := ledger.NewMemoryClusterStore()

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-kl",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		ClusterStore:    store,
		NodeProbe:       modernProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()

	vxpuCodec := kunlun.NewVXPUHAMiCodec(kunlun.VXPUCodecConfig{
		GroupName:            "kunlun-r300-vxpu-pool",
		CardMemoryMiB:        32768,
		MaxPartitionsPerCard: 4,
		MemoryGranularityMiB: 1024,
	})
	wholeCodec := kunlun.NewWholeXPUHAMiCodec(kunlun.WholeXPUCodecConfig{
		GroupName:     "kunlun-r300-vxpu-pool",
		CardMemoryMiB: 32768,
	})
	if vxpuCodec.IsPrototype() || wholeCodec.IsPrototype() {
		t.Fatalf("Phase 2 KunlunXin codecs must be production (IsPrototype == false)")
	}

	na.RegisterHAMiCodec(vxpuCodec.PrimaryResourceName(), vxpuCodec)
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	view := na.CurrentView()
	devs := view.Groups["kunlun-r300-vxpu-pool"].Devices

	// 1. Verify whole-card use/nouse UUID filter & contradiction rejection + BAIDU_COM_DEVICE_IDX encoding.
	if err := kunlun.ValidateUUIDFilters(devs[0].Identity.VendorUUID, devs[0].Identity.VendorUUID); err == nil {
		t.Fatalf("contradictory use-gpuuuid and nouse-gpuuuid must be rejected")
	}
	filtered, err := kunlun.FilterDevicesByUUIDFilters(devs, devs[0].Identity.VendorUUID+","+devs[2].Identity.VendorUUID, devs[2].Identity.VendorUUID)
	if err == nil {
		t.Fatalf("expected contradiction error when same UUID in both lists, got %d devs", len(filtered))
	}
	filtered, err = kunlun.FilterDevicesByUUIDFilters(devs, devs[0].Identity.VendorUUID+","+devs[1].Identity.VendorUUID, devs[3].Identity.VendorUUID)
	if err != nil || len(filtered) != 2 {
		t.Fatalf("expected 2 filtered XPUs, got %d err=%v", len(filtered), err)
	}
	if idxStr := kunlun.EncodeBaiduDeviceIdx([]int{0, 2}); idxStr != "0,2" {
		t.Fatalf("unexpected BAIDU_COM_DEVICE_IDX=%q", idxStr)
	}

	// 2. Verify vXPU granularity & SR-IOV VF anti-conflation guard (§3.3).
	if _, err := vxpuCodec.ConvertPodRequest(vendors.PodView{
		UID:         "pod-vf-bad",
		Annotations: map[string]string{kunlun.AnnoVXPUPartitionMode: kunlun.PartitionModeSRIOVVF},
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c1",
			Limits:        map[string]string{kunlun.VXPUResource: "1", kunlun.ResourceVXPUMemory: "8192"},
		}},
	}, "c1"); err == nil {
		t.Fatalf("vXPU codec MUST reject SR-IOV VF partition mode conflation")
	}
	if _, err := vxpuCodec.ConvertPodRequest(vendors.PodView{
		UID: "pod-gran-bad",
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c1",
			Limits:        map[string]string{kunlun.VXPUResource: "1", kunlun.ResourceVXPUMemory: "1500"},
		}},
	}, "c1"); err == nil {
		t.Fatalf("vXPU memory 1500 MiB (not multiple of 1024 MiB) must be rejected")
	}
	norm, err := vxpuCodec.ConvertPodRequest(vendors.PodView{
		UID: "pod-vxpu-ok",
		Containers: []vendors.PodContainerResources{{
			ContainerName: "c1",
			Limits:        map[string]string{kunlun.VXPUResource: "1", kunlun.ResourceVXPUMemory: "8192"},
		}},
	}, "c1")
	if err != nil || norm.MemoryBytes != 8*model.GiB || norm.ComputeBasisPoints != 2500 {
		t.Fatalf("unexpected vXPU conversion: %+v err=%v", norm, err)
	}

	// 3. Full vXPU HAMi transaction via TxCoordinator + UDS verification.
	store.PutPod(&ledger.PodState{
		UID:       "pod-kl-1",
		Namespace: "default",
		Name:      "kl-job",
		NodeName:  "worker-kl",
		Phase:     "Pending",
		Annotations: map[string]string{
			"hami.io/vgpu-node":      "worker-kl",
			kunlun.AnnoXPUToAllocate: fmt.Sprintf("%s,XPU,8192,25:;", devs[0].Identity.VendorUUID),
		},
	})
	resp, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID:        "pod-kl-1",
		Namespace:     "default",
		PodName:       "kl-job",
		ContainerName: "worker",
		ResourceName:  kunlun.VXPUResource,
		DeviceIDs:     []string{"vx-0-0"},
	})
	if err != nil {
		t.Fatalf("Kunlun vXPU Allocate failed: %v", err)
	}
	snap, err := state.QueryUDS(filepath.Join(resp.Mounts["/run/kmockgpu/allocation"], "state.sock"), 2*time.Second)
	if err != nil || len(snap.VisibleDevices) != 1 || snap.VisibleDevices[0].MemoryBytes != 8*model.GiB {
		t.Fatalf("Kunlun vXPU UDS mismatch: snap=%+v err=%v", snap, err)
	}
}

// ============================================================================
// Phase 2-3: Unified Multi-Vendor L2 Hardware Renderer & Multi-Source AllocWatch
// ============================================================================
func TestPhase2_UnifiedMultiVendorL2HardwareAndAllocWatch(t *testing.T) {
	base := shortDir(t)
	renderer, err := hw.NewUnifiedHardwareRenderer(filepath.Join(base, "hw"))
	if err != nil {
		t.Fatalf("NewUnifiedHardwareRenderer: %v", err)
	}

	devices := []model.DeviceSpec{
		{
			Identity: model.DeviceIdentity{UID: "dev-nv0", Vendor: model.VendorNVIDIA, PhysicalIndex: 0, VendorUUID: "GPU-NV-0", EffectiveBDF: "0000:11:00.0", NUMANode: 0},
			Model:    "A100-80GB", DriverVersion: "550.163.01", AllocatableMemBytes: 80 * model.GiB, ComputeBasisPoints: 10000, Healthy: true, BusPresent: true,
		},
		{
			Identity: model.DeviceIdentity{UID: "dev-asc0", Vendor: model.VendorAscend, PhysicalIndex: 0, VendorUUID: "NPU-ASC-0", EffectiveBDF: "0000:21:00.0", NUMANode: 0},
			Model:    "Ascend910B4", DriverVersion: "24.1.rc3", AllocatableMemBytes: 32 * model.GiB, ComputeBasisPoints: 10000, Healthy: true, BusPresent: true,
		},
		{
			Identity: model.DeviceIdentity{UID: "dev-mx0", Vendor: model.VendorMetaX, PhysicalIndex: 0, VendorUUID: "GPU-MX-0", EffectiveBDF: "0000:31:00.0", NUMANode: 1},
			Model:    "MetaX-C500", DriverVersion: "2.27.0", AllocatableMemBytes: 64 * model.GiB, ComputeBasisPoints: 10000, Healthy: true, BusPresent: true,
		},
		{
			Identity: model.DeviceIdentity{UID: "dev-kl0", Vendor: model.VendorKunlunXin, PhysicalIndex: 0, VendorUUID: "XPU-KL-0", EffectiveBDF: "0000:41:00.0", NUMANode: 1},
			Model:    "KunlunXin-R300", DriverVersion: "4.0.21", AllocatableMemBytes: 32 * model.GiB, ComputeBasisPoints: 10000, Healthy: true, BusPresent: true,
		},
	}

	tree, err := renderer.Render(devices)
	if err != nil {
		t.Fatalf("Render 4 vendors: %v", err)
	}
	if len(tree.ActiveVendors) != 4 || len(tree.PCIDevices) != 4 {
		t.Fatalf("expected 4 merged vendors & 4 PCI devices, got vendors=%v pci=%d", tree.ActiveVendors, len(tree.PCIDevices))
	}

	// Verify merged /proc/modules has all 4 vendor kernel modules!
	kmodBytes, err := os.ReadFile(tree.ProcModules)
	if err != nil {
		t.Fatalf("read /proc/modules: %v", err)
	}
	kmodStr := string(kmodBytes)
	for _, mod := range []string{"nvidia ", "drv_davinci_intf_host ", "metax ", "xpu "} {
		if !strings.Contains(kmodStr, mod) {
			t.Fatalf("merged /proc/modules missing %q:\n%s", mod, kmodStr)
		}
	}

	// Verify Ascend version.info and PCI vendor hex codes on disk.
	if raw, err := os.ReadFile(filepath.Join(tree.PCISysfsDir, "0000:21:00.0", "vendor")); err != nil || strings.TrimSpace(string(raw)) != "0x19e5" {
		t.Fatalf("unexpected Ascend PCI vendor: %q err=%v", string(raw), err)
	}
	if _, err := os.Stat(tree.VendorMetadata["ascend.versionInfo"]); err != nil {
		t.Fatalf("expected Ascend version.info staged: %v", err)
	}

	// Verify BDF collision across vendors is rejected!
	collisionDevs := append([]model.DeviceSpec(nil), devices...)
	collisionDevs[1].Identity.EffectiveBDF = "0000:11:00.0"
	if _, err := renderer.Render(collisionDevs); err == nil {
		t.Fatalf("expected cross-vendor PCI BDF collision error")
	}

	// Verify overlayfs + procfs-hook capability plan across Linux 6.8 vs Linux 5.4.
	modernPlan := renderer.BuildOverlayMountPlan(6, 8, "/opt/kmockgpu/libmockfs.so")
	if !modernPlan.KernelSupportsMountAPI || !modernPlan.ProcfsHookEnabled {
		t.Fatalf("expected procfs-hook enabled on Linux 6.8: %+v", modernPlan)
	}
	legacyPlan := renderer.BuildOverlayMountPlan(5, 4, "/opt/kmockgpu/libmockfs.so")
	if legacyPlan.ProcfsHookEnabled || len(legacyPlan.Warnings) == 0 {
		t.Fatalf("expected procfs-hook disabled with warning on Linux 5.4: %+v", legacyPlan)
	}

	// Verify MultiSourceAllocWatch precedence & fail-closed PodUID resolution!
	resolver := &fakePodUIDResolver{pods: map[string]string{"default/pod-a": "uid-pod-a"}}
	lookup := &mapDeviceLookup{devs: map[string]model.DeviceSpec{"dev-asc0": devices[1]}}
	aw := ledger.NewMultiSourceAllocWatch("worker-hw", resolver, lookup)

	res, skip := aw.IngestPodResources([]ledger.AllocationObservation{
		{Namespace: "default", PodName: "pod-a", ContainerName: "app", ResourceName: "huawei.com/Ascend910B4", DeviceIDs: []string{"dev-asc0"}},
		{Namespace: "default", PodName: "ghost-pod", ContainerName: "app", ResourceName: "huawei.com/Ascend910B4", DeviceIDs: []string{"dev-asc0"}},
	})
	if res != 1 || skip != 1 {
		t.Fatalf("expected 1 resolved and 1 fail-closed skipped PodResources observation, got res=%d skip=%d", res, skip)
	}
	gotSet, ok := aw.ResolveContainer("uid-pod-a", "app")
	if !ok || len(gotSet.Entries) != 1 || gotSet.Entries[0].Vendor != model.VendorAscend {
		t.Fatalf("unexpected resolved AllocationSet from PodResources: %+v ok=%v", gotSet, ok)
	}
	// Authoritative Ledger update must take precedence over PodResources!
	aw.UpdateFromLedger(&model.AllocationSet{
		UID: "aset-ledger-1", PodUID: "uid-pod-a", ContainerName: "app", Phase: model.AllocationPhaseBound,
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: "dev-asc0", MemoryBytes: 8 * model.GiB, Source: model.AllocationSourceHAMi}},
	})
	gotSet, _ = aw.ResolveContainer("uid-pod-a", "app")
	if gotSet.UID != "aset-ledger-1" || gotSet.Entries[0].MemoryBytes != 8*model.GiB {
		t.Fatalf("Ledger precedence failed: got %+v", gotSet)
	}
}

// ============================================================================
// Phase 2-4: E11 (driver_init_fail preserves PCI sysfs, fails real C libdcmi.so!)
//   - Live C-to-Go ABI Verification (Healthy, EmptyView, ECC 0x80E01801)
//
// ============================================================================
func TestPhase2_E11_DriverInitFailAndRealAscendDCMICShim(t *testing.T) {
	// Build real C shims (libkmock_client.a, libdcmi.(so|dylib), dcmi_abi_test) via make!
	shimsDir, err := filepath.Abs("../../shims")
	if err != nil {
		t.Fatalf("abs shims dir: %v", err)
	}
	buildCmd := exec.Command("make", "-C", shimsDir, "all")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("make -C shims all failed: %v\n%s", err, string(out))
	}

	shlibExt := "so"
	if runtime.GOOS == "darwin" {
		shlibExt = "dylib"
	}
	libDCMI := filepath.Join(shimsDir, "build", "libdcmi_test."+shlibExt)
	abiTestBin := filepath.Join(shimsDir, "build", "dcmi_abi_test")

	prof, err := v1alpha1.LoadProfile("../../profiles/ascend-l2-dcmi.yaml")
	if err != nil {
		t.Fatalf("load ascend-l2-dcmi profile: %v", err)
	}
	base := shortDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-ascend-l2",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		NodeProbe:       modernProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Render unified PCI sysfs surface & allocate 1 Ascend NPU to Pod A.
	renderer, err := hw.NewUnifiedHardwareRenderer(filepath.Join(base, "hw"))
	if err != nil {
		t.Fatalf("NewUnifiedHardwareRenderer: %v", err)
	}
	view := na.CurrentView()
	npu0 := view.Groups["ascend-910b4-l2-pool"].Devices[0]
	if _, err := renderer.Render(view.Groups["ascend-910b4-l2-pool"].Devices); err != nil {
		t.Fatalf("Render initial PCI sysfs: %v", err)
	}

	allocSet := &model.AllocationSet{
		UID:           model.ComputeAllocationSetUID("pod-ascend-1", "trainer", 1),
		NodeName:      "worker-ascend-l2",
		PodUID:        "pod-ascend-1",
		Namespace:     "default",
		PodName:       "ascend-job",
		ContainerName: "trainer",
		Generation:    1,
		Phase:         model.AllocationPhaseRunning,
		Revision:      view.Revision,
		Entries: []model.AllocationEntry{{
			Vendor:             model.VendorAscend,
			ResourceName:       "huawei.com/Ascend910B4",
			DeviceUID:          npu0.Identity.UID,
			VendorUUID:         npu0.Identity.VendorUUID,
			MemoryBytes:        16 * model.GiB,
			ComputeBasisPoints: 5000,
			Source:             model.AllocationSourcePodResources,
		}},
	}
	allocDir, err := na.CommitHAMiAllocationSet(context.Background(), allocSet)
	if err != nil {
		t.Fatalf("CommitHAMiAllocationSet: %v", err)
	}
	sockPath := filepath.Join(allocDir, "state.sock")
	snapPath := filepath.Join(allocDir, "snapshot.json")

	runABI := func(mode, scope, sock, snap string) {
		t.Helper()
		cmd := exec.Command(abiTestBin, libDCMI, mode)
		cmd.Env = append(os.Environ(),
			"KMOCKGPU_SCOPE="+scope,
			"KMOCKGPU_STATE_SOCK="+sock,
			"KMOCKGPU_SNAPSHOT_PATH="+snap,
			"KMOCKGPU_EXPECT_MEM_MB=16384",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("dcmi_abi_test mode=%s failed: %v\noutput: %s", mode, err, string(out))
		}
	}

	// 1. Healthy AllocationView -> real libdcmi sees 1 card, healthy=0, 16384 MiB!
	runABI("healthy", "allocation", sockPath, snapPath)

	// 2. E04 EmptyView -> unallocated container sees 0 Ascend cards!
	runABI("empty", "empty", "", "")

	// 3. ECC double-bit fault -> real libdcmi sees health=CRITICAL(3) & errorcode 0x80E01801!
	if _, err := na.InjectFault(context.Background(), npu0.Identity.UID, fault.FaultECCDoubleBit); err != nil {
		t.Fatalf("InjectFault ECC: %v", err)
	}
	runABI("ecc", "allocation", sockPath, snapPath)
	if _, err := na.ClearFault(context.Background(), npu0.Identity.UID, fault.FaultECCDoubleBit); err != nil {
		t.Fatalf("ClearFault ECC: %v", err)
	}

	// 4. E11: Inject driver_init_fail -> PCI sysfs MUST remain discoverable, while real libdcmi dcmi_init() FAILS!
	if _, err := na.InjectFault(context.Background(), npu0.Identity.UID, fault.FaultDriverInitFail); err != nil {
		t.Fatalf("InjectFault driver_init_fail: %v", err)
	}
	e11View := na.CurrentView()
	e11Devs := e11View.Groups["ascend-910b4-l2-pool"].Devices
	if !e11Devs[0].BusPresent || !e11Devs[0].DriverInitFailed {
		t.Fatalf("E11 invariant broken: expected BusPresent=true && DriverInitFailed=true, got %+v", e11Devs[0])
	}
	e11Tree, err := renderer.Render(e11Devs)
	if err != nil {
		t.Fatalf("Render PCI sysfs during E11: %v", err)
	}
	// PCI sysfs STILL exposes the Ascend card (vendor 0x19e5)!
	pciVendorPath := filepath.Join(e11Tree.PCISysfsDir, npu0.Identity.EffectiveBDF, "vendor")
	if raw, err := os.ReadFile(pciVendorPath); err != nil || strings.TrimSpace(string(raw)) != "0x19e5" {
		t.Fatalf("E11 FAILED: PCI sysfs must stay discoverable during driver_init_fail; raw=%q err=%v", string(raw), err)
	}
	// Real C libdcmi.so dcmi_init() MUST return DCMI_ERR_CODE_INNER_ERR (-8005)!
	runABI("driver_init_fail", "allocation", sockPath, snapPath)
}

// ============================================================================
// Phase 2-5: E15 (CDI Missing / Expired / Tampered / Stale Epoch -> Fail-Closed!)
// ============================================================================
func TestPhase2_E15_CDIFailClosedGuard(t *testing.T) {
	base := shortDir(t)
	renderer, _ := hw.NewUnifiedHardwareRenderer(filepath.Join(base, "hw"))
	tree, err := renderer.Render([]model.DeviceSpec{{
		Identity: model.DeviceIdentity{UID: "dev-asc0", Vendor: model.VendorAscend, PhysicalIndex: 0, VendorUUID: "NPU-0", EffectiveBDF: "0000:81:00.0"},
		Model:    "Ascend910B4", BusPresent: true, Healthy: true,
	}})
	if err != nil {
		t.Fatalf("Render hw: %v", err)
	}

	cdiMgr, err := cdi.NewManager(filepath.Join(base, "cdi"), 30*time.Second)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	now := time.Now().UTC()
	specPath, err := cdiMgr.WriteVendorSpec(
		model.VendorAscend, 7, 1, now, tree,
		[]cdi.Mount{{HostPath: "/opt/libdcmi.so", ContainerPath: "/usr/local/Ascend/driver/lib64/driver/libdcmi.so", Options: []string{"ro", "bind"}}},
		filepath.Join(base, "run", "management"),
	)
	if err != nil {
		t.Fatalf("WriteVendorSpec: %v", err)
	}

	nriEng := inject.NewMultiVendorNRIEngine(inject.MultiVendorNRIConfig{
		RunRoot:      filepath.Join(base, "run"),
		ShimRoot:     filepath.Join(base, "shims"),
		HardwareTree: tree,
		CDIManager:   cdiMgr,
		RequireCDI:   true,
		AgentEpoch:   7,
		Whitelist: []security.ManagementWhitelistRule{{
			Namespace: "mindcluster", ServiceAccount: "npu-exporter", RequiredLabels: map[string]string{"app": "npu-exporter"},
		}},
	})

	allocSet := &model.AllocationSet{
		UID: "aset-e15", PodUID: "pod-e15", ContainerName: "app", Phase: model.AllocationPhaseRunning,
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: "dev-asc0"}},
	}
	req := inject.ContainerCreateRequest{PodUID: "pod-e15", ContainerName: "app"}

	// 1. Valid non-expired CDI succeeds with AllocationView!
	adj, err := nriEng.Decide(model.VendorAscend, req, allocSet, now.Add(5*time.Second))
	if err != nil || adj.Scope != inject.ScopeAllocationView {
		t.Fatalf("valid CDI should succeed with AllocationView, got adj=%+v err=%v", adj, err)
	}

	// 2. Expired CDI -> E15 Fail-Closed (ErrCDIExpired)!
	if adj, err := nriEng.Decide(model.VendorAscend, req, allocSet, now.Add(2*time.Minute)); !errors.Is(err, cdi.ErrCDIExpired) || adj != nil {
		t.Fatalf("E15 FAILED: expired CDI must fail closed with ErrCDIExpired, got adj=%+v err=%v", adj, err)
	}

	// 3. Stale AgentEpoch -> E15 Fail-Closed (ErrCDIStaleEpoch)!
	staleEng := inject.NewMultiVendorNRIEngine(inject.MultiVendorNRIConfig{
		RunRoot: filepath.Join(base, "run"), HardwareTree: tree, CDIManager: cdiMgr, RequireCDI: true, AgentEpoch: 8,
	})
	if adj, err := staleEng.Decide(model.VendorAscend, req, allocSet, now.Add(5*time.Second)); !errors.Is(err, cdi.ErrCDIStaleEpoch) || adj != nil {
		t.Fatalf("E15 FAILED: stale epoch CDI must fail closed with ErrCDIStaleEpoch, got adj=%+v err=%v", adj, err)
	}

	// 4. Tampered CDI file (e.g. attacker injects rw mount) -> E15 Fail-Closed (ErrCDICorrupt)!
	raw, _ := os.ReadFile(specPath)
	var doc map[string]any
	_ = json.Unmarshal(raw, &doc)
	doc["kind"] = "huawei.com/npu"
	tampered := strings.Replace(string(raw), `"ro"`, `"rw"`, 1)
	_ = os.WriteFile(specPath, []byte(tampered), 0o644)
	if adj, err := nriEng.Decide(model.VendorAscend, req, allocSet, now.Add(5*time.Second)); !errors.Is(err, cdi.ErrCDICorrupt) || adj != nil {
		t.Fatalf("E15 FAILED: tampered CDI must fail closed with ErrCDICorrupt, got adj=%+v err=%v", adj, err)
	}

	// 5. Missing CDI file -> E15 Fail-Closed (ErrCDIMissing), NEVER falls back to unisolated host devices!
	_ = os.Remove(specPath)
	if adj, err := nriEng.Decide(model.VendorAscend, req, allocSet, now.Add(5*time.Second)); !errors.Is(err, cdi.ErrCDIMissing) || adj != nil {
		t.Fatalf("E15 FAILED: missing CDI must fail closed with ErrCDIMissing, got adj=%+v err=%v", adj, err)
	}
}

// ============================================================================
// Phase 2-6: External Self-Healing Controller Joint Loop (§5.5 Sequence Diagram)
// ============================================================================
func TestPhase2_ExternalSelfHealingControllerJointLoop(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	base := shortDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-heal",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		NodeProbe:       modernProbe(),
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	view := na.CurrentView()
	gpu0 := view.Groups["nvidia-a100-pool"].Devices[0]
	gpu1 := view.Groups["nvidia-a100-pool"].Devices[1]

	// 1. Pod A runs on GPU 0.
	if _, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID: "pod-a", Namespace: "default", PodName: "train-a", ContainerName: "main",
		ResourceName: "nvidia.com/gpu", DeviceIDs: []string{gpu0.Identity.UID},
	}); err != nil {
		t.Fatalf("Allocate pod-a on gpu0: %v", err)
	}

	// 2. Subscribe to L1 DP ListAndWatch & initialize external self-healer cursor.
	streamCh, unsub, err := na.DevicePluginManager().SubscribeListAndWatch("nvidia.com/gpu")
	if err != nil {
		t.Fatalf("SubscribeListAndWatch: %v", err)
	}
	defer unsub()
	<-streamCh // drain initial healthy frame
	healerCursor := uint64(0)

	// 3. Inject device_lost on GPU 0 -> verify <1s DP Unhealthy push + UnavailableAllocatedQuota retention!
	injectTime := time.Now()
	ev, err := na.InjectFault(context.Background(), gpu0.Identity.UID, fault.FaultDeviceLost)
	if err != nil {
		t.Fatalf("InjectFault: %v", err)
	}
	select {
	case frame := <-streamCh:
		if time.Since(injectTime) > time.Second {
			t.Fatalf("ListAndWatch notification exceeded 1s SLA")
		}
		foundUnhealthy := false
		for _, d := range frame.Devices {
			if d.ID == gpu0.Identity.UID && d.Health == l1.HealthUnhealthy {
				foundUnhealthy = true
			}
		}
		if !foundUnhealthy {
			t.Fatalf("expected gpu0 marked Unhealthy in ListAndWatch frame")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Unhealthy ListAndWatch frame")
	}

	// Verify Pod A's quota stays accounted under UnavailableAllocatedQuota (NOT auto-evicted by kmockgpu!).
	sumBeforeHeal := na.FaultEngine().Summary()
	if sumBeforeHeal.UnavailableAllocatedMemoryBytes == 0 {
		t.Fatalf("expected Pod A retained in UnavailableAllocatedMemoryBytes before external self-healer acts")
	}

	// 4. External Self-Healer consumes FaultEvent via cursor and evicts Pod A!
	events := na.FaultEngine().EventsSince(healerCursor)
	if len(events) == 0 || events[len(events)-1].Sequence != ev.Sequence {
		t.Fatalf("external self-healer missed FaultEvent seq=%d", ev.Sequence)
	}
	healerCursor = events[len(events)-1].Sequence
	// Self-healer identifies Pod A holding faulted gpu0 and triggers Pod deletion -> ReleasePod!
	if err := na.ReleasePod("pod-a"); err != nil {
		t.Fatalf("ReleasePod pod-a: %v", err)
	}

	// 5. Workload controller recreates Pod B -> blocked from faulted gpu0, lands cleanly on healthy gpu1!
	if _, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID: "pod-b", Namespace: "default", PodName: "train-b", ContainerName: "main",
		ResourceName: "nvidia.com/gpu", DeviceIDs: []string{gpu0.Identity.UID},
	}); err == nil {
		t.Fatalf("expected new allocation on faulted gpu0 to be locally blocked")
	}
	if _, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID: "pod-b", Namespace: "default", PodName: "train-b", ContainerName: "main",
		ResourceName: "nvidia.com/gpu", DeviceIDs: []string{gpu1.Identity.UID},
	}); err != nil {
		t.Fatalf("expected replacement pod-b to land cleanly on healthy gpu1: %v", err)
	}
	sumAfterHeal := na.FaultEngine().Summary()
	if sumAfterHeal.UnavailableAllocatedMemoryBytes != 0 || sumAfterHeal.HealthyAllocatedMemoryBytes != gpu1.AllocatableMemBytes {
		t.Fatalf("unexpected post-heal capacity summary: %+v", sumAfterHeal)
	}
}
