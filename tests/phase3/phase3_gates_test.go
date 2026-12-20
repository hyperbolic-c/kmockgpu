package phase3_test

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/hyperbolic-c/kmockgpu/pkg/capture"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/scale"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	drav1 "k8s.io/kubelet/pkg/apis/dra/v1"
	registerapi "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
)

// TestPhase3_CRDValidationAndFailClosed verifies strict KnownFields(true) decoding and fail-closed
// guards across MockAcceleratorProfile, MockNodePool, and MockFaultPolicy.
func TestPhase3_CRDValidationAndFailClosed(t *testing.T) {
	// 1. MockNodePool with empty nodeSelector must be rejected fail-closed.
	emptySel := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodePool
metadata:
  name: wildcard-pool
spec:
  profileRef: prof-a
  nodeSelector: {}
`)
	if _, err := v1alpha1.ParseNodePool(emptySel); err == nil {
		t.Fatal("expected MockNodePool with empty nodeSelector to be rejected fail-closed")
	}

	// 2. MockNodePool with unknown YAML field must be rejected (KnownFields strict mode).
	unknownField := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodePool
metadata:
  name: bad-pool
spec:
  profileRef: prof-a
  nodeSelector:
    pool: gpu
  bogusField: true
`)
	if _, err := v1alpha1.ParseNodePool(unknownField); err == nil {
		t.Fatal("expected MockNodePool with unknown field to fail strict decoding")
	}

	// 3. MockNodePool kernelLog.mode=host without hostWriteAuthorized=true must fail.
	unsafeHostLog := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodePool
metadata:
  name: unsafe-pool
spec:
  profileRef: prof-a
  nodeSelector:
    pool: gpu
  kernelLog:
    mode: host
    hostWriteAuthorized: false
`)
	if _, err := v1alpha1.ParseNodePool(unsafeHostLog); err == nil {
		t.Fatal("expected kernelLog.mode=host without hostWriteAuthorized=true to be rejected")
	}

	// 4. MockFaultPolicy without node targeting or with unsupported faultType must fail.
	noNodesPol := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockFaultPolicy
metadata:
  name: bad-fault
spec:
  enabled: true
  deviceSelector:
    vendor: nvidia
  faultType: device_lost
`)
	if _, err := v1alpha1.ParseFaultPolicy(noNodesPol); err == nil {
		t.Fatal("expected MockFaultPolicy without nodeSelector/nodeNames to be rejected")
	}

	badTypePol := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockFaultPolicy
metadata:
  name: bad-type
spec:
  enabled: true
  nodeNames: ["node-1"]
  deviceSelector:
    vendor: nvidia
  faultType: unknown_fault
`)
	if _, err := v1alpha1.ParseFaultPolicy(badTypePol); err == nil {
		t.Fatal("expected MockFaultPolicy with unknown faultType to be rejected")
	}
}

// TestPhase3_ControllerNodePoolOverlapAndGarbageCollection verifies fail-closed node overlap
// conflict handling, per-node MockNodeProfile rendering, and stale ConfigMap GC.
func TestPhase3_ControllerNodePoolOverlapAndGarbageCollection(t *testing.T) {
	ctx := context.Background()
	store := controller.NewMemoryStore()

	prof := &v1alpha1.MockAcceleratorProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindAcceleratorProfile,
		Metadata:   v1alpha1.ObjectMeta{Name: "h100-template"},
		Spec: v1alpha1.NodeProfileSpec{
			KernelLog: v1alpha1.KernelLogSpec{Mode: fault.KernelLogSimulated},
			AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{{
				Name:     "nvidia-pool",
				Vendor:   model.VendorNVIDIA,
				Fidelity: ownership.FidelityL1,
				Model:    "NVIDIA H100 80GB HBM3",
				Count:    2,
				OwnershipPlan: ownership.OwnershipPlan{
					Resources: []ownership.ResourceOwnership{{
						ResourceName:     "nvidia.com/gpu",
						Publisher:        ownership.PublisherKmockGPU,
						AllocationEngine: ownership.EngineDevicePlugin,
					}},
					MetricsPublisher: ownership.PublisherKmockGPU,
					HardwareSurfaces: ownership.PublisherDisabled,
				},
				Resources: v1alpha1.GroupResourcesSpec{
					Physical: v1alpha1.PhysicalResourceSpec{MemoryBytes: 80 * model.GiB},
				},
			}},
		},
	}
	prof.ApplyDefaults()
	store.Profiles[prof.Metadata.Name] = prof

	store.Nodes = []controller.NodeRecord{
		{Name: "node-1", Labels: map[string]string{"pool": "a"}},
		{Name: "node-2", Labels: map[string]string{"pool": "a", "tier": "shared"}}, // overlaps pool-a and pool-b!
		{Name: "node-3", Labels: map[string]string{"tier": "shared"}},
	}

	store.NodePools["pool-a"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata:   v1alpha1.ObjectMeta{Name: "pool-a"},
		Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{
			NodeSelector: map[string]string{"pool": "a"},
			ProfileRef:   "h100-template",
		},
	}
	store.NodePools["pool-b"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata:   v1alpha1.ObjectMeta{Name: "pool-b"},
		Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{
			NodeSelector: map[string]string{"tier": "shared"},
			ProfileRef:   "h100-template",
		},
	}

	rec := controller.NewReconciler(store, nil, "kmockgpu-system")
	now := time.Now().UTC()

	// Pass 1: node-2 overlaps both pools -> must NOT be synced; both pools record NodeOverlapConflict.
	summary, err := rec.ReconcileOnce(ctx, now)
	if err != nil {
		t.Fatalf("ReconcileOnce error: %v", err)
	}
	if summary.ProfilesSynced != 2 || summary.NodeConflicts != 2 {
		t.Fatalf("unexpected summary: %+v (want 2 synced, 2 conflict records across pools)", summary)
	}
	if _, leaked := store.ConfigMaps["node-2"]; leaked {
		t.Fatal("fail-closed violation: overlapping node-2 must NOT receive a rendered ConfigMap")
	}
	if _, ok := store.ConfigMaps["node-1"]; !ok {
		t.Fatal("node-1 should have a rendered MockNodeProfile ConfigMap")
	}
	if store.NodePools["pool-a"].Status.Conditions[0].Reason != "NodeOverlapConflict" {
		t.Fatalf("expected NodeOverlapConflict on pool-a, got %+v", store.NodePools["pool-a"].Status.Conditions)
	}

	// Pass 2: Resolve overlap by removing tier=shared from node-2 -> all 3 nodes sync cleanly!
	store.Nodes[1].Labels = map[string]string{"pool": "a"}
	summary, err = rec.ReconcileOnce(ctx, now.Add(time.Second))
	if err != nil {
		t.Fatalf("ReconcileOnce pass 2 error: %v", err)
	}
	if summary.ProfilesSynced != 3 || summary.NodeConflicts != 0 {
		t.Fatalf("expected 3 synced and 0 conflicts, got %+v", summary)
	}
	if store.NodePools["pool-a"].Status.Conditions[0].Status != "True" {
		t.Fatalf("expected pool-a Ready=True after conflict cleared")
	}

	// Pass 3: Delete pool-b -> node-3 ConfigMap must be garbage-collected (E17 hygiene)!
	delete(store.NodePools, "pool-b")
	summary, err = rec.ReconcileOnce(ctx, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("ReconcileOnce pass 3 error: %v", err)
	}
	if summary.ProfilesDeleted != 1 {
		t.Fatalf("expected 1 stale ConfigMap deleted, got %+v", summary)
	}
	if _, stillThere := store.ConfigMaps["node-3"]; stillThere {
		t.Fatal("stale ConfigMap for node-3 was not garbage-collected")
	}
}

// TestPhase3_ControllerFaultPolicyLifecycleAndAutoExpiry wires MockFaultPolicy through a real
// AdminSocketFaultDispatcher to a live NodeAgent AdminControlServer UDS.
func TestPhase3_ControllerFaultPolicyLifecycleAndAutoExpiry(t *testing.T) {
	ctx := context.Background()
	base := shortTempDir(t)
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}

	nodeName := "worker-fault-1"
	nodeAgent, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		Profile:         prof,
		Registrar:       &recordingRegistrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       testNodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := nodeAgent.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _, _ = nodeAgent.Uninstall(ctx) }()

	adminSrv, err := nodeAgent.StartAdminControl()
	if err != nil {
		t.Fatalf("StartAdminControl: %v", err)
	}
	defer adminSrv.Close()

	store := controller.NewMemoryStore()
	store.Nodes = []controller.NodeRecord{{Name: nodeName, Labels: map[string]string{"role": "gpu"}}}
	store.Profiles["four-vendor"] = &v1alpha1.MockAcceleratorProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindAcceleratorProfile,
		Metadata:   v1alpha1.ObjectMeta{Name: "four-vendor"},
		Spec:       prof.Spec,
	}
	store.NodePools["default-pool"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata:   v1alpha1.ObjectMeta{Name: "default-pool"},
		Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{
			NodeSelector: map[string]string{"role": "gpu"},
			ProfileRef:   "four-vendor",
		},
	}
	store.FaultPols["drop-nvidia-0"] = &v1alpha1.MockFaultPolicy{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindFaultPolicy,
		Metadata:   v1alpha1.ObjectMeta{Name: "drop-nvidia-0"},
		Generation: 1,
		Spec: v1alpha1.MockFaultPolicySpec{
			Enabled:   true,
			NodeNames: []string{nodeName},
			DeviceSelector: v1alpha1.FaultDeviceSelector{
				Vendor:   model.VendorNVIDIA,
				SlotKeys: []string{"nv-0"},
			},
			FaultType: fault.FaultDeviceLost,
			Duration:  "1m",
		},
	}

	dispatcher := &controller.AdminSocketFaultDispatcher{
		SocketForNode: func(n string) string {
			if n == nodeName {
				return adminSrv.SocketPath()
			}
			return ""
		},
		Timeout: 3 * time.Second,
	}
	rec := controller.NewReconciler(store, dispatcher, "kmockgpu-system")
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	// 1. First reconcile injects fault on nv-0 over live admin UDS!
	sum1, err := rec.ReconcileOnce(ctx, t0)
	if err != nil {
		t.Fatalf("ReconcileOnce t0: %v", err)
	}
	if sum1.FaultsInjected != 1 {
		t.Fatalf("expected 1 fault injected, got %+v", sum1)
	}
	if store.FaultPols["drop-nvidia-0"].Status.Phase != "Active" {
		t.Fatalf("expected policy phase Active, got %q", store.FaultPols["drop-nvidia-0"].Status.Phase)
	}
	nv0UID := model.ComputeDeviceUID(nodeName, "nvidia-a100-pool", "nv-0", 0)
	if dev, ok := nodeAgent.LookupDevice(nv0UID); !ok || dev.Healthy {
		t.Fatalf("expected live NodeAgent device %s to be Unhealthy after policy injection", nv0UID)
	}

	// 2. Second reconcile within duration is idempotent (0 new injects).
	sum2, err := rec.ReconcileOnce(ctx, t0.Add(30*time.Second))
	if err != nil {
		t.Fatalf("ReconcileOnce t0+30s: %v", err)
	}
	if sum2.FaultsInjected != 0 || sum2.FaultsCleared != 0 {
		t.Fatalf("expected idempotent no-op within TTL, got %+v", sum2)
	}

	// 3. Reconcile past 1m duration automatically clears the fault and transitions policy to Expired!
	sum3, err := rec.ReconcileOnce(ctx, t0.Add(61*time.Second))
	if err != nil {
		t.Fatalf("ReconcileOnce t0+61s: %v", err)
	}
	if sum3.FaultsCleared != 1 {
		t.Fatalf("expected 1 fault auto-cleared on TTL expiry, got %+v", sum3)
	}
	if store.FaultPols["drop-nvidia-0"].Status.Phase != "Expired" {
		t.Fatalf("expected policy phase Expired, got %q", store.FaultPols["drop-nvidia-0"].Status.Phase)
	}
	if dev, ok := nodeAgent.LookupDevice(nv0UID); !ok || !dev.Healthy {
		t.Fatalf("expected device %s to recover to Healthy after policy auto-expiry", nv0UID)
	}
}

// TestPhase3_E16_MutualExclusionDRAAndDevicePlugin validates E16 fail-closed rejection when
// DRA and Device Plugin overlap, while allowing coexistence on disjoint physical pools.
func TestPhase3_E16_MutualExclusionDRAAndDevicePlugin(t *testing.T) {
	// Negative 1: Same group mixing DP + DRA must be rejected.
	mixedGroup := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: e16-mixed-group
spec:
  acceleratorGroups:
    - name: bad-pool
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 2
      ownershipPlan:
        resources:
          - resourceName: "nvidia.com/gpu"
            publisher: kmockgpu
            allocationEngine: device-plugin
          - resourceName: "gpu.nvidia.kmockgpu.io"
            publisher: kmockgpu
            allocationEngine: dra
      resources:
        physical:
          memoryBytes: 85899345920
`)
	if _, err := v1alpha1.ParseProfile(mixedGroup); err == nil {
		t.Fatal("E16 VIOLATION: group mixing device-plugin and dra must be rejected")
	}

	// Negative 2: Disjoint group names sharing the SAME physical PCI BDF across DP and DRA must be rejected.
	overlapBDF := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: e16-overlap-bdf
spec:
  acceleratorGroups:
    - name: nv-dp
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      slots:
        - slotKey: "s0"
          pciBDF: "0000:01:00.0"
          numaNode: 0
      ownershipPlan:
        resources:
          - resourceName: "nvidia.com/gpu"
            publisher: kmockgpu
            allocationEngine: device-plugin
      resources:
        physical:
          memoryBytes: 85899345920
    - name: nv-dra
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      slots:
        - slotKey: "s1"
          pciBDF: "0000:01:00.0"
          numaNode: 0
      ownershipPlan:
        resources:
          - resourceName: "gpu.nvidia.kmockgpu.io"
            publisher: kmockgpu
            allocationEngine: dra
      resources:
        physical:
          memoryBytes: 85899345920
`)
	if _, err := v1alpha1.ParseProfile(overlapBDF); err == nil {
		t.Fatal("E16 VIOLATION: overlapping PCI BDF across DP and DRA groups must be rejected")
	}

	// Negative 3: DRA + HAMi enabled on the same group must be rejected.
	draWithHAMi := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: e16-dra-hami
spec:
  acceleratorGroups:
    - name: nv-dra-hami
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      ownershipPlan:
        resources:
          - resourceName: "gpu.nvidia.kmockgpu.io"
            publisher: kmockgpu
            allocationEngine: dra
      hami:
        enabled: true
        compatibilityVersion: v2.11.1
      resources:
        physical:
          memoryBytes: 85899345920
`)
	if _, err := v1alpha1.ParseProfile(draWithHAMi); err == nil {
		t.Fatal("E16 VIOLATION: group combining allocationEngine=dra with hami.enabled=true must be rejected")
	}

	// Positive: Valid preset profile with disjoint NVIDIA DRA + Ascend DP must pass!
	prof, err := v1alpha1.LoadProfile("../../profiles/dra-mixed-nvidia-ascend.yaml")
	if err != nil {
		t.Fatalf("expected disjoint DRA + DP profile to validate, got: %v", err)
	}
	if len(prof.Spec.AcceleratorGroups) != 2 {
		t.Fatalf("expected 2 accelerator groups, got %d", len(prof.Spec.AcceleratorGroups))
	}
}

// TestPhase3_DRA_ResourceSlice_LiveGRPC_PrepareUnprepare_CDI_E15_AndFaultSync verifies the full
// Kubernetes DRA lifecycle over real Unix Domain Socket gRPC servers:
//   - ResourceSlice publication & generation bump on device_lost fault
//   - Device Plugin isolation (DRA devices NEVER registered via Device Plugin)
//   - Real pluginregistration/v1 GetInfo & NotifyRegistrationStatus gRPC
//   - Real dra/v1 NodePrepareResources -> WAL + FaultEngine + Scoped UDS + Agent-HMAC CDI v0.6.0
//   - Idempotent Prepare, E15 tamper detection, Faulted device fail-closed reject, Unprepare & E17 Uninstall
func TestPhase3_DRA_ResourceSlice_LiveGRPC_PrepareUnprepare_CDI_E15_AndFaultSync(t *testing.T) {
	ctx := context.Background()
	base := shortTempDir(t)
	prof, err := v1alpha1.LoadProfile("../../profiles/dra-mixed-nvidia-ascend.yaml")
	if err != nil {
		t.Fatalf("load dra profile: %v", err)
	}

	nodeName := "dra-node-01"
	sliceStore := dra.NewMemorySliceStore()
	claimStore := dra.NewMemoryClaimStore()
	registrar := &recordingRegistrar{}
	cdiDir := filepath.Join(base, "cdi")

	nodeAgent, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		CDISpecDir:      cdiDir,
		DRAPluginRoot:   filepath.Join(base, "dra-plugins"),
		DRARegDir:       filepath.Join(base, "dra-reg"),
		DRASliceStore:   sliceStore,
		DRAClaimStore:   claimStore,
		Profile:         prof,
		Registrar:       registrar,
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       testNodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := nodeAgent.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. Verify E16 runtime isolation: Device Plugin registered ONLY Ascend, NEVER NVIDIA DRA!
	regs := registrar.Snapshot()
	if len(regs) != 1 || regs[0].ResourceName != "huawei.com/Ascend910B4" {
		t.Fatalf("E16 runtime leak: expected only huawei.com/Ascend910B4 in Device Plugin, got %+v", regs)
	}

	// 2. Verify ResourceSlice published with 2 healthy H100 devices, generation=1, attributes & capacity.
	slices, err := sliceStore.ListNodeSlices(ctx, nodeName)
	if err != nil || len(slices) != 1 {
		t.Fatalf("expected 1 ResourceSlice, got %d (err=%v)", len(slices), err)
	}
	sl := slices[0]
	if sl.Spec.Driver != "gpu.nvidia.kmockgpu.io" || sl.Spec.Pool.Generation != 1 || len(sl.Spec.Devices) != 2 {
		t.Fatalf("unexpected ResourceSlice: driver=%s gen=%d devices=%d", sl.Spec.Driver, sl.Spec.Pool.Generation, len(sl.Spec.Devices))
	}
	if sl.Spec.Devices[0].Attributes["architecture"].StringValue == nil || *sl.Spec.Devices[0].Attributes["architecture"].StringValue != "hopper" {
		t.Fatalf("missing extraAttribute architecture=hopper in ResourceSlice device: %+v", sl.Spec.Devices[0].Attributes)
	}

	// 3. Verify real kubelet pluginregistration/v1 gRPC handshake!
	drv := "gpu.nvidia.kmockgpu.io"
	pluginSrv := nodeAgent.DRAPlugin(drv)
	if pluginSrv == nil {
		t.Fatalf("DRA PluginServer for %s not started", drv)
	}
	regConn := dialUnixGRPC(t, pluginSrv.RegistrationSocketPath())
	defer func() { _ = regConn.Close() }()
	regClient := registerapi.NewRegistrationClient(regConn)

	info, err := regClient.GetInfo(ctx, &registerapi.InfoRequest{})
	if err != nil {
		t.Fatalf("Registration.GetInfo: %v", err)
	}
	if info.Type != registerapi.DRAPlugin || info.Name != drv || len(info.SupportedVersions) == 0 || info.SupportedVersions[0] != drav1.DRAPluginService {
		t.Fatalf("unexpected DRA PluginInfo: %+v", info)
	}
	if _, err := regClient.NotifyRegistrationStatus(ctx, &registerapi.RegistrationStatus{PluginRegistered: true}); err != nil {
		t.Fatalf("NotifyRegistrationStatus: %v", err)
	}
	if !pluginSrv.IsRegistered() {
		t.Fatal("expected PluginServer.IsRegistered() == true after registration callback")
	}

	// 4. Prepare a real ResourceClaim over dra/v1 gRPC!
	dev0Name := sl.Spec.Devices[0].Name
	dev1Name := sl.Spec.Devices[1].Name
	claimUID := "claim-uid-001"
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "train-claim-0",
			UID:       types.UID(claimUID),
		},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{
						Request: "gpu",
						Driver:  drv,
						Pool:    nodeName,
						Device:  dev0Name,
					}},
				},
			},
		},
	})

	draConn := dialUnixGRPC(t, pluginSrv.PluginSocketPath())
	defer func() { _ = draConn.Close() }()
	draClient := drav1.NewDRAPluginClient(draConn)

	prepResp, err := draClient.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "train-claim-0", Uid: claimUID}},
	})
	if err != nil {
		t.Fatalf("NodePrepareResources RPC error: %v", err)
	}
	cResp := prepResp.Claims[claimUID]
	if cResp == nil || cResp.Error != "" || len(cResp.Devices) != 1 || len(cResp.Devices[0].CdiDeviceIds) != 1 {
		t.Fatalf("unexpected NodePrepareResources response: %+v", cResp)
	}
	cdiID := cResp.Devices[0].CdiDeviceIds[0]
	if !strings.HasPrefix(cdiID, "gpu.nvidia.kmockgpu.io/claim="+claimUID+"-") {
		t.Fatalf("unexpected CDI device ID: %q", cdiID)
	}

	// Verify FaultEngine accounted 80 GiB allocated on dev0!
	beforeSum := nodeAgent.CurrentView().Summaries["nvidia-dra-pool"]
	if beforeSum.HealthyAllocatedMemoryBytes != 80*model.GiB {
		t.Fatalf("expected 80 GiB allocated via DRA, got %d", beforeSum.HealthyAllocatedMemoryBytes)
	}

	// 5. Idempotent re-Prepare must return identical CDI ID without double-deducting quota!
	prepResp2, err := draClient.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "train-claim-0", Uid: claimUID}},
	})
	if err != nil || prepResp2.Claims[claimUID].Error != "" {
		t.Fatalf("idempotent NodePrepareResources failed: %v / %+v", err, prepResp2)
	}
	if nodeAgent.CurrentView().Summaries["nvidia-dra-pool"].HealthyAllocatedMemoryBytes != 80*model.GiB {
		t.Fatal("idempotent DRA Prepare double-deducted FaultEngine memory quota!")
	}

	// 6. E15 Fail-Closed CDI verification on the generated per-claim CDI spec: valid -> tamper -> rejected!
	cdiMgr, err := dra.NewClaimCDIManager(cdiDir, filepath.Join(base, "state", "cdi-trust.key"), 5*time.Minute)
	if err != nil {
		t.Fatalf("open ClaimCDIManager: %v", err)
	}
	if _, err := cdiMgr.VerifyClaimSpec(drv, claimUID, nodeAgent.AgentEpoch(), time.Now().UTC()); err != nil {
		t.Fatalf("valid DRA CDI spec failed verification: %v", err)
	}
	specPath := cdiMgr.SpecPath(drv, claimUID)
	origBytes, err := os.ReadFile(specPath)
	if err != nil {
		t.Fatalf("read DRA CDI spec: %v", err)
	}
	tampered := strings.Replace(string(origBytes), `"ro"`, `"rw"`, 1)
	_ = os.WriteFile(specPath, []byte(tampered), 0o644)
	if _, err := cdiMgr.VerifyClaimSpec(drv, claimUID, nodeAgent.AgentEpoch(), time.Now().UTC()); !errors.Is(err, cdi.ErrCDICorrupt) {
		t.Fatalf("expected E15 ErrCDICorrupt on tampered DRA CDI spec, got: %v", err)
	}
	_ = os.WriteFile(specPath, origBytes, 0o644) // restore valid spec

	// 7. Fault injection (device_lost on dev1) -> ResourceSlice bumps generation=2 with only 1 healthy device,
	//    AND attempting NodePrepareResources for dev1 fails closed!
	if _, err := nodeAgent.InjectFault(ctx, dev1Name, fault.FaultDeviceLost); err != nil {
		t.Fatalf("InjectFault on dev1: %v", err)
	}
	slices2, err := sliceStore.ListNodeSlices(ctx, nodeName)
	if err != nil || len(slices2) != 1 || slices2[0].Spec.Pool.Generation != 2 || len(slices2[0].Spec.Devices) != 1 {
		t.Fatalf("expected ResourceSlice gen=2 with 1 healthy device after fault, got %+v", slices2)
	}

	faultClaimUID := "claim-uid-faulted"
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "fault-claim", UID: types.UID(faultClaimUID)},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{
						Request: "gpu", Driver: drv, Pool: nodeName, Device: dev1Name,
					}},
				},
			},
		},
	})
	badPrep, err := draClient.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "fault-claim", Uid: faultClaimUID}},
	})
	if err != nil {
		t.Fatalf("RPC transport error: %v", err)
	}
	if badPrep.Claims[faultClaimUID].Error == "" {
		t.Fatal("fail-closed violation: NodePrepareResources must reject unhealthy faulted DRA device")
	}

	// 8. NodeUnprepareResources releases quota and deletes per-claim CDI spec!
	unprepResp, err := draClient.NodeUnprepareResources(ctx, &drav1.NodeUnprepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "train-claim-0", Uid: claimUID}},
	})
	if err != nil || unprepResp.Claims[claimUID].Error != "" {
		t.Fatalf("NodeUnprepareResources failed: %v / %+v", err, unprepResp)
	}
	if nodeAgent.CurrentView().Summaries["nvidia-dra-pool"].HealthyAllocatedMemoryBytes != 0 {
		t.Fatal("expected 0 allocated bytes after NodeUnprepareResources")
	}
	if _, err := os.Stat(specPath); !os.IsNotExist(err) {
		t.Fatalf("expected per-claim CDI file %s removed on unprepare", specPath)
	}

	// 9. E17 Uninstall cleans up ResourceSlices and DRA sockets cleanly!
	if _, err := nodeAgent.Uninstall(ctx); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}
	remSlices, _ := sliceStore.ListNodeSlices(ctx, nodeName)
	if len(remSlices) != 0 {
		t.Fatalf("E17 leak: %d ResourceSlice(s) remained after Uninstall", len(remSlices))
	}
	if _, err := os.Stat(pluginSrv.PluginSocketPath()); !os.IsNotExist(err) {
		t.Fatal("E17 leak: DRA plugin socket remained after Uninstall")
	}
}

// TestPhase3_CaptureFourStepPipeline_CollectScrubGenerateDiff verifies the full kmock-capture
// four-step evidence & automated fidelity regression workflow (§5.6).
func TestPhase3_CaptureFourStepPipeline_CollectScrubGenerateDiff(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	// Step 1: Collect from a synthetic read-only /sys/bus/pci/devices + /proc/modules + /dev tree.
	sysPCI := filepath.Join(root, "sys-pci")
	for _, dev := range []struct {
		bdf, vendor, device, class, numa string
	}{
		{"0000:01:00.0", "0x10de", "0x2330", "0x030200", "0"},
		{"0000:81:00.0", "0x19e5", "0xd802", "0x120000", "1"},
	} {
		d := filepath.Join(sysPCI, dev.bdf)
		_ = os.MkdirAll(d, 0o755)
		_ = os.WriteFile(filepath.Join(d, "vendor"), []byte(dev.vendor+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(d, "device"), []byte(dev.device+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(d, "class"), []byte(dev.class+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(d, "numa_node"), []byte(dev.numa+"\n"), 0o644)
	}
	procMod := filepath.Join(root, "modules")
	_ = os.WriteFile(procMod, []byte("nvidia 12345 0 - Live 0x0\ndrv_davinci_intf_host 9999 0 - Live 0x0\next4 1000 1 - Live 0x0\n"), 0o644)
	devDir := filepath.Join(root, "dev")
	_ = os.MkdirAll(devDir, 0o755)
	_ = os.WriteFile(filepath.Join(devDir, "nvidia0"), nil, 0o644)
	_ = os.WriteFile(filepath.Join(devDir, "davinci0"), nil, 0o644)

	bundle, err := capture.OSReadOnlyCollector{
		SysPCIDir:       sysPCI,
		ProcModulesPath: procMod,
		DevDir:          devDir,
	}.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(bundle.PCIDevices) != 2 || len(bundle.KernelModules) != 2 || len(bundle.DevNodes) != 2 {
		t.Fatalf("unexpected collected hardware counts: pci=%d mods=%d devs=%d",
			len(bundle.PCIDevices), len(bundle.KernelModules), len(bundle.DevNodes))
	}

	// Enrich with raw sensitive host PII, SMI records, HAMi annotations, metrics & ABI symbols.
	rawHost := "prod-ai-cluster-node-09.internal.corp"
	rawIP := "192.168.88.42"
	rawMAC := "aa:bb:cc:dd:ee:09"
	rawNVUUID := "GPU-11111111-2222-3333-4444-555555555555"
	rawSerial := "SECRET-SN-99887766"

	bundle.Host.Hostname = rawHost
	bundle.Host.IPAddresses = []string{rawIP}
	bundle.Host.MACAddresses = []string{rawMAC}
	bundle.SMIDevices = []capture.SMIDeviceRecord{
		{
			Vendor:        model.VendorNVIDIA,
			Index:         0,
			Model:         "NVIDIA H100 80GB HBM3",
			DriverVersion: "550.163.01",
			UUID:          rawNVUUID,
			SerialNumber:  rawSerial,
			PCIBDF:        "0000:01:00.0",
			MemoryBytes:   80 * model.GiB,
			NUMANode:      0,
			Healthy:       true,
		},
		{
			Vendor:        model.VendorAscend,
			Index:         0,
			Model:         "Ascend910B4",
			DriverVersion: "24.1.rc2",
			UUID:          "ASCEND-RAW-UUID-7777",
			SerialNumber:  "ASCEND-SN-8888",
			PCIBDF:        "0000:81:00.0",
			MemoryBytes:   32 * model.GiB,
			NUMANode:      1,
			Healthy:       true,
		},
	}
	bundle.HAMiAnnotations = map[string]string{
		"hami.io/node-nvidia-register": fmt.Sprintf(`[{"id":"%s","node":"%s"}]`, rawNVUUID, rawHost),
	}
	bundle.Metrics = []capture.CapturedMetric{
		{Name: "DCGM_FI_DEV_GPU_TEMP", Labels: map[string]string{"UUID": rawNVUUID, "node": rawHost}, Value: 41},
		{Name: "npu_chip_info_hbm_total_memory", Labels: map[string]string{"node": rawHost}, Value: 32768},
	}
	bundle.ABISymbols = map[string][]string{
		"libdcmi.so": {"dcmi_init", "dcmi_get_card_list"},
	}

	// Step 2: Scrub (relationship-preserving anonymization).
	scrubbed, scrubRep, err := capture.Scrub(bundle, "test-salt-phase3")
	if err != nil {
		t.Fatalf("Scrub: %v", err)
	}
	if scrubRep.HostnamesRedacted != 1 || scrubRep.UUIDsRedacted != 2 || scrubRep.SerialsRedacted != 2 {
		t.Fatalf("unexpected scrub report: %+v", scrubRep)
	}
	scrubJSON, _ := json.Marshal(scrubbed)
	for _, secret := range []string{rawHost, rawIP, rawMAC, rawNVUUID, rawSerial} {
		if strings.Contains(string(scrubJSON), secret) {
			t.Fatalf("PII LEAK: raw token %q survived scrub!", secret)
		}
	}
	// Verify relationship preservation: anonymized NV UUID in SMIDevices matches HAMiAnnotations & Metrics!
	anonNVUUID := scrubbed.SMIDevices[0].UUID
	if !strings.Contains(scrubbed.HAMiAnnotations["hami.io/node-nvidia-register"], anonNVUUID) {
		t.Fatalf("relationship broken: HAMi annotation does not reference scrubbed UUID %q", anonNVUUID)
	}
	if scrubbed.Metrics[0].Labels["UUID"] != anonNVUUID {
		t.Fatalf("relationship broken: metric UUID %q != scrubbed SMI UUID %q", scrubbed.Metrics[0].Labels["UUID"], anonNVUUID)
	}

	// Step 3: Generate validated MockNodeProfile YAML + GoldenSnapshot JSON.
	profYAML, golden, prof, err := capture.Generate(scrubbed, "captured-mixed-node")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if !strings.Contains(string(profYAML), "Provenance:") {
		t.Fatal("generated profile YAML missing provenance header comment")
	}
	if _, err := v1alpha1.ParseProfile(profYAML); err != nil {
		t.Fatalf("generated profile YAML failed strict ParseProfile: %v", err)
	}

	// Step 4: Run live NodeAgent with the generated profile -> CaptureFromAgentView -> Diff PASS!
	agentDir := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "sim-captured-node",
		RunRoot:         filepath.Join(agentDir, "run"),
		StateRoot:       filepath.Join(agentDir, "state"),
		DevicePluginDir: filepath.Join(agentDir, "dp"),
		KubeletSockPath: filepath.Join(agentDir, "dp", "kubelet.sock"),
		Profile:         prof,
		Registrar:       &recordingRegistrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       testNodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent with generated profile: %v", err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start generated profile agent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	metricsText, err := na.Exporter().RenderMetrics()
	if err != nil {
		t.Fatalf("RenderMetrics: %v", err)
	}
	cand := capture.CaptureFromAgentView(
		na.CurrentView(),
		metricsText,
		map[string][]string{"libdcmi.so": {"dcmi_init", "dcmi_get_card_list"}},
		map[string]string{"hami.io/node-nvidia-register": "[]"},
	)

	passReport := capture.Diff(golden, cand)
	if !passReport.Passed || passReport.Errors != 0 {
		t.Fatalf("expected golden diff PASS against generated profile, got: %+v", passReport)
	}

	// Negative diff: drop 1 device, corrupt memory, remove metric & ABI symbol -> must classify all regressions!
	cand.PCIDevices = cand.PCIDevices[:1]
	cand.SMIDevices = cand.SMIDevices[:1]
	cand.SMIDevices[0].MemoryBytes = 16 * model.GiB
	cand.Metrics = nil
	cand.ABISymbols["libdcmi.so"] = []string{"dcmi_init"}

	failReport := capture.Diff(golden, cand)
	if failReport.Passed || failReport.Errors < 4 {
		t.Fatalf("expected classified regression errors, got: %+v", failReport)
	}
	cats := make(map[capture.DiffCategory]bool)
	for _, f := range failReport.Findings {
		cats[f.Category] = true
	}
	for _, want := range []capture.DiffCategory{
		capture.CatMissingDevice,
		capture.CatMemoryMismatch,
		capture.CatMissingMetric,
		capture.CatMissingABISymbol,
	} {
		if !cats[want] {
			t.Fatalf("expected diff category %q in findings %+v", want, failReport.Findings)
		}
	}
}

// TestPhase3_KWOKShardingPlannerAndScaleEstimator verifies HRW sharding invariants and
// quantitative API Server / etcd / RAM / Prometheus cardinality sizing.
func TestPhase3_KWOKShardingPlannerAndScaleEstimator(t *testing.T) {
	nodes := make([]string, 1000)
	for i := range nodes {
		nodes[i] = fmt.Sprintf("kwok-gpu-node-%04d", i)
	}

	plan8, err := scale.PlanShards(nodes, 8)
	if err != nil {
		t.Fatalf("PlanShards(8): %v", err)
	}
	total := 0
	seen := make(map[string]bool)
	for s, list := range plan8 {
		if len(list) < 80 || len(list) > 180 {
			t.Fatalf("shard %d poorly balanced: %d nodes out of 1000", s, len(list))
		}
		for _, n := range list {
			if seen[n] {
				t.Fatalf("duplicate node %q across shards", n)
			}
			seen[n] = true
			if !scale.OwnsNode(n, s, 8) {
				t.Fatalf("OwnsNode mismatch for %s on shard %d", n, s)
			}
			total++
		}
	}
	if total != 1000 {
		t.Fatalf("expected 1000 partitioned nodes, got %d", total)
	}

	// Scaling 8 -> 9 shards with HRW rendezvous hashing should remap ~1/9 (~11%) of nodes (<20%).
	moved := 0
	for _, n := range nodes {
		s8, _ := scale.AssignShard(n, 8)
		s9, _ := scale.AssignShard(n, 9)
		if s8 != s9 {
			moved++
		}
	}
	if moved > 200 {
		t.Fatalf("HRW churn too high on 8->9 scale: moved %d/1000 nodes", moved)
	}

	// Verify scale cost estimator verdicts.
	smallEst, err := scale.EstimateScale(scale.ScaleInput{
		Mode:           scale.ModeDaemonSetL1A,
		NodeCount:      50,
		DevicesPerNode: 8,
	})
	if err != nil || !strings.HasPrefix(smallEst.Recommendation, "DAEMONSET_RECOMMENDED") {
		t.Fatalf("unexpected 50-node estimate: %+v (err=%v)", smallEst, err)
	}

	largeDS, err := scale.EstimateScale(scale.ScaleInput{
		Mode:           scale.ModeDaemonSetL1BHAMi,
		NodeCount:      2000,
		DevicesPerNode: 8,
		PodsPerNode:    16,
	})
	if err != nil || len(largeDS.Warnings) == 0 || !strings.HasPrefix(largeDS.Recommendation, "KWOK_SHARDED_RECOMMENDED") {
		t.Fatalf("expected warnings & KWOK recommendation for 2000-node HAMi DaemonSet, got: %+v", largeDS)
	}

	largeKWOK, err := scale.EstimateScale(scale.ScaleInput{
		Mode:                  scale.ModeKWOKSharded,
		NodeCount:             2000,
		DevicesPerNode:        8,
		DisablePerCardMetrics: true,
	})
	if err != nil {
		t.Fatalf("EstimateScale KWOK: %v", err)
	}
	if largeKWOK.RecommendedShards != 8 {
		t.Fatalf("expected 8 shards for 2000 nodes (250/shard), got %d", largeKWOK.RecommendedShards)
	}
	if largeKWOK.TotalAgentRAMMiB >= largeDS.TotalAgentRAMMiB/10 {
		t.Fatalf("expected KWOK sharded RAM (%d MiB) to be >10x lower than DaemonSet (%d MiB)",
			largeKWOK.TotalAgentRAMMiB, largeDS.TotalAgentRAMMiB)
	}
}

type testNodeProbe struct{}

func (testNodeProbe) RuntimeKind() string           { return "containerd" }
func (testNodeProbe) ContainerdVersion() string     { return "2.4.3" }
func (testNodeProbe) NRISocketAvailable() bool      { return false }
func (testNodeProbe) KubeletSockAvailable() bool    { return true }
func (testNodeProbe) KernelVersion() string         { return "6.8.0" }
func (testNodeProbe) OverlayFSAvailable() bool      { return true }
func (testNodeProbe) HasCapMknod() bool             { return true }
func (testNodeProbe) SELinuxMode() string           { return "disabled" }
func (testNodeProbe) TopologyManagerPolicy() string { return "best-effort" }
func (testNodeProbe) CPUManagerPolicy() string      { return "static" }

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

func (r *recordingRegistrar) Snapshot() []l1.KubeletRegistration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]l1.KubeletRegistration(nil), r.regs...)
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "km3-*")
	if err != nil {
		t.Fatalf("create short temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func dialUnixGRPC(t *testing.T, sockPath string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		}),
	)
	if err != nil {
		t.Fatalf("dial unix grpc %s: %v", sockPath, err)
	}
	return conn
}
