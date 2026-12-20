package remediation_test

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
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/kunlun"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/metax"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type p2NodeProbe struct{}

func (p2NodeProbe) RuntimeKind() string           { return "containerd" }
func (p2NodeProbe) ContainerdVersion() string     { return "2.4.3" }
func (p2NodeProbe) NRISocketAvailable() bool      { return true }
func (p2NodeProbe) KubeletSockAvailable() bool    { return true }
func (p2NodeProbe) KernelVersion() string         { return "6.8.0" }
func (p2NodeProbe) OverlayFSAvailable() bool      { return true }
func (p2NodeProbe) HasCapMknod() bool             { return true }
func (p2NodeProbe) SELinuxMode() string           { return "disabled" }
func (p2NodeProbe) TopologyManagerPolicy() string { return "single-numa-node" }
func (p2NodeProbe) CPUManagerPolicy() string      { return "static" }

type recordingMetaClient struct {
	patches int
	annos   map[string]string
}

func (r *recordingMetaClient) PatchManagedMetadata(_ context.Context, _ string, _, annos map[string]string) error {
	r.patches++
	if r.annos == nil {
		r.annos = make(map[string]string)
	}
	for k, v := range annos {
		r.annos[k] = v
	}
	return nil
}

func (r *recordingMetaClient) RemoveManagedMetadata(_ context.Context, _ string, _, _ []string) error {
	return nil
}

// ============================================================================
// R01-R03: Auto HAMiCodecFactory, Startup Node Reg, Secondary Resources, Unified L2 Wiring
// (Codex P0-01, P0-03, P0-04)
// ============================================================================
func TestPhase2Codex_P0_01_03_04_RuntimeWiringAndSecondaryResources(t *testing.T) {
	base := shortDir(t)

	// 1. MetaX sGPU Profile: auto-registers ALL 3 resources (sgpu, vcore, vmemory) AND syncs HAMi node registration on Start()!
	mxProf, err := v1alpha1.LoadProfile("../../profiles/metax-sgpu-l1b.yaml")
	if err != nil {
		t.Fatalf("load metax profile: %v", err)
	}
	metaRec := &recordingMetaClient{}
	naMX, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-mx-r02",
		RunRoot:         filepath.Join(base, "mx-run"),
		StateRoot:       filepath.Join(base, "mx-state"),
		DevicePluginDir: filepath.Join(base, "mx-dp"),
		Profile:         mxProf,
		MetadataClient:  metaRec,
		ClusterStore:    ledger.NewMemoryClusterStore(),
		NodeProbe:       p2NodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent MetaX: %v", err)
	}
	defer func() { _, _ = naMX.Uninstall(context.Background()) }()
	if err := naMX.Start(context.Background()); err != nil {
		t.Fatalf("Start MetaX: %v", err)
	}
	activeMX := naMX.DevicePluginManager().ActiveResources()
	wantMX := map[string]bool{
		metax.DefaultSGPUResource: false,
		metax.ResourceSGPUVCore:   false,
		metax.ResourceSGPUVMemory: false,
	}
	for _, r := range activeMX {
		wantMX[r] = true
	}
	for k, seen := range wantMX {
		if !seen {
			t.Fatalf("P0-04 FAILED: MetaX sGPU secondary resource %q not registered (active=%v)", k, activeMX)
		}
	}
	if metaRec.annos[metax.AnnoNodeGPUDevices] == "" {
		t.Fatalf("P0-03 FAILED: Start() did not auto-sync MetaX HAMi node registration annotation")
	}

	// 2. KunlunXin vXPU Profile: auto-registers BOTH vxpu & vxpu-memory AND syncs node registration on Start()!
	klProf, err := v1alpha1.LoadProfile("../../profiles/kunlun-vxpu-l1b.yaml")
	if err != nil {
		t.Fatalf("load kunlun profile: %v", err)
	}
	klMeta := &recordingMetaClient{}
	naKL, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-kl-r03",
		RunRoot:         filepath.Join(base, "kl-run"),
		StateRoot:       filepath.Join(base, "kl-state"),
		DevicePluginDir: filepath.Join(base, "kl-dp"),
		Profile:         klProf,
		MetadataClient:  klMeta,
		ClusterStore:    ledger.NewMemoryClusterStore(),
		NodeProbe:       p2NodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent Kunlun: %v", err)
	}
	defer func() { _, _ = naKL.Uninstall(context.Background()) }()
	if err := naKL.Start(context.Background()); err != nil {
		t.Fatalf("Start Kunlun: %v", err)
	}
	activeKL := naKL.DevicePluginManager().ActiveResources()
	if len(activeKL) != 2 {
		t.Fatalf("P0-04 FAILED: expected 2 Kunlun resources (vxpu + vxpu-memory), got %v", activeKL)
	}
	if klMeta.annos[kunlun.AnnoNodeRegister] == "" {
		t.Fatalf("P0-03 FAILED: Start() did not auto-sync KunlunXin HAMi node registration annotation")
	}

	// 3. Ascend L2 Profile: NodeAgent.Start() automatically stages UnifiedHardwareRenderer + signed CDI!
	ascProf, err := v1alpha1.LoadProfile("../../profiles/ascend-l2-dcmi.yaml")
	if err != nil {
		t.Fatalf("load ascend-l2 profile: %v", err)
	}
	naAsc, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-asc-r01",
		RunRoot:         filepath.Join(base, "asc-run"),
		StateRoot:       filepath.Join(base, "asc-state"),
		HardwareRoot:    filepath.Join(base, "asc-hw"),
		CDISpecDir:      filepath.Join(base, "asc-cdi"),
		DevicePluginDir: filepath.Join(base, "asc-dp"),
		Profile:         ascProf,
		NodeProbe:       p2NodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent Ascend L2: %v", err)
	}
	defer func() { _, _ = naAsc.Uninstall(context.Background()) }()
	if err := naAsc.Start(context.Background()); err != nil {
		t.Fatalf("Start Ascend L2: %v", err)
	}
	if naAsc.HardwareTree() == nil || len(naAsc.HardwareTree().PCIDevices) != 4 {
		t.Fatalf("P0-01 FAILED: NodeAgent.Start() did not automatically render UnifiedHardwareRenderer tree for Ascend L2")
	}
	if naAsc.CDIManager() == nil {
		t.Fatalf("P0-01 FAILED: NodeAgent.Start() did not wire signed CDI manager")
	}
	if _, err := naAsc.CDIManager().VerifySpec(model.VendorAscend, naAsc.UDSServer().AgentEpoch(), naAsc.HardwareTree().ManifestDigest, time.Now().UTC()); err != nil {
		t.Fatalf("P0-01/P0-09 FAILED: auto-generated Ascend CDI spec failed verification: %v", err)
	}
}

// ============================================================================
// R04-R06: PodUID-less Allocate ContainerName Recovery, Out-of-Order Multi-Container,
// Ticket TTL Reaping, & Pre-Commit Health Validation (Codex P0-05, P0-07, P1-08)
// ============================================================================
func TestPhase2Codex_P0_05_07_P1_08_TicketReapAndOutOfOrderMultiContainer(t *testing.T) {
	base := shortDir(t)
	prof, err := v1alpha1.LoadProfile("../../profiles/metax-sgpu-l1b.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	store := ledger.NewMemoryClusterStore()
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-tx",
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		Profile:         prof,
		ClusterStore:    store,
		TicketTTL:       50 * time.Millisecond,
		NodeProbe:       p2NodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	devs := na.CurrentView().Groups["metax-c500-sgpu-pool"].Devices

	// 1. P0-07: Inject fault on Card 0 BEFORE allocation -> pre-commit validator MUST reject BEFORE consuming Pod annotations!
	if _, err := na.InjectFault(context.Background(), devs[0].Identity.UID, fault.FaultDeviceLost); err != nil {
		t.Fatalf("InjectFault: %v", err)
	}
	pendingRaw := fmt.Sprintf("%s,METAX-SGPU,8192,30:;", devs[0].Identity.VendorUUID)
	store.PutPod(&ledger.PodState{
		UID:            "pod-unhealthy-check",
		Namespace:      "default",
		Name:           "p-bad",
		NodeName:       "node-tx",
		Phase:          "Pending",
		ContainerNames: []string{"main"},
		Annotations: map[string]string{
			"hami.io/vgpu-node":      "node-tx",
			metax.AnnoSGPUToAllocate: pendingRaw,
		},
	})
	if _, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID:        "pod-unhealthy-check",
		ContainerName: "main",
		ResourceName:  metax.DefaultSGPUResource,
		DeviceIDs:     []string{"sgpu-0-0"},
	}); err == nil {
		t.Fatalf("P0-07 FAILED: allocation on unhealthy card should have been rejected before consuming annotation")
	}
	pAfterFail, _ := store.GetPod("pod-unhealthy-check")
	if pAfterFail.Annotations[metax.AnnoSGPUToAllocate] != pendingRaw {
		t.Fatalf("P0-07 FAILED: Pod annotation was consumed despite pre-commit health failure!")
	}

	// 2. P1-08: Out-of-order multi-container allocation (ctr-b arrives BEFORE ctr-a!) must consume ctr-b's exact 8GiB segment!
	store.PutPod(&ledger.PodState{
		UID:            "pod-reverse",
		Namespace:      "default",
		Name:           "p-rev",
		NodeName:       "node-tx",
		Phase:          "Pending",
		ContainerNames: []string{"ctr-a", "ctr-b"},
		Annotations: map[string]string{
			"hami.io/vgpu-node":      "node-tx",
			metax.AnnoSGPUQoSPolicy:  "fixed-share",
			metax.AnnoSGPUToAllocate: fmt.Sprintf("%s,METAX-SGPU,16384,40:;%s,METAX-SGPU,8192,20:;", devs[1].Identity.VendorUUID, devs[1].Identity.VendorUUID),
		},
	})
	respB, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		PodUID:        "pod-reverse",
		Namespace:     "default",
		PodName:       "p-rev",
		ContainerName: "ctr-b",
		ResourceName:  metax.DefaultSGPUResource,
		DeviceIDs:     []string{"sgpu-1-0"},
	})
	if err != nil {
		t.Fatalf("Allocate ctr-b first failed: %v", err)
	}
	if setB := na.CurrentView().AllocationSets[respB.AllocationSetUID]; setB == nil || setB.Entries[0].MemoryBytes != 8*model.GiB {
		t.Fatalf("P1-08 FAILED: ctr-b arriving first got wrong segment (expected 8GiB, got %+v)", setB)
	}

	// 3. P0-05: Real PodUID-less kubelet Allocate() recovers ContainerName from PodSpec limits!
	store.PutPod(&ledger.PodState{
		UID:            "pod-nopoduid",
		Namespace:      "default",
		Name:           "p-real-kubelet",
		NodeName:       "node-tx",
		Phase:          "Pending",
		ContainerNames: []string{"sidecar", "gpu-worker"},
		ContainerLimits: map[string]map[string]string{
			"sidecar":    {"cpu": "100m"},
			"gpu-worker": {metax.DefaultSGPUResource: "1"},
		},
		Annotations: map[string]string{
			"hami.io/vgpu-node":      "node-tx",
			metax.AnnoSGPUToAllocate: fmt.Sprintf("%s,METAX-SGPU,4096,25:;", devs[2].Identity.VendorUUID),
		},
	})
	// Clear earlier test pods' pending annotations so pod-nopoduid is the unique pending pod on the node.
	_ = store.PatchPodAnnotations("pod-unhealthy-check", nil, []string{metax.AnnoSGPUToAllocate})
	_ = store.PatchPodAnnotations("pod-reverse", nil, []string{metax.AnnoSGPUToAllocate})
	respKubelet, err := na.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		ResourceName: metax.DefaultSGPUResource,
		DeviceIDs:    []string{"sgpu-2-0"},
	})
	if err != nil {
		t.Fatalf("P0-05 FAILED: PodUID-less kubelet Allocate failed to resolve ContainerName: %v", err)
	}
	expectedUID := model.ComputeAllocationSetUID("pod-nopoduid", "gpu-worker", 1)
	if respKubelet.AllocationSetUID != expectedUID {
		t.Fatalf("P0-05 FAILED: expected recovered AllocationSetUID=%s (gpu-worker), got %s", expectedUID, respKubelet.AllocationSetUID)
	}

	// 4. P0-05: Ticket TTL reaper reclaims expired unconsumed L1-A tickets!
	l1Prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	naL1, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "node-tkt",
		RunRoot:         filepath.Join(base, "tkt-run"),
		StateRoot:       filepath.Join(base, "tkt-state"),
		DevicePluginDir: filepath.Join(base, "tkt-dp"),
		Profile:         l1Prof,
		TicketTTL:       20 * time.Millisecond,
		NodeProbe:       p2NodeProbe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent L1: %v", err)
	}
	defer func() { _, _ = naL1.Uninstall(context.Background()) }()
	_ = naL1.Start(context.Background())
	gpu0 := naL1.CurrentView().Groups["nvidia-a100-pool"].Devices[0]
	if _, err := naL1.DevicePluginManager().Allocate(context.Background(), l1.RawAllocateRequest{
		ResourceName: "nvidia.com/gpu",
		DeviceIDs:    []string{gpu0.Identity.UID},
	}); err != nil {
		t.Fatalf("mint ticket: %v", err)
	}
	if naL1.FaultEngine().Summary().HealthyAllocatedMemoryBytes == 0 {
		t.Fatalf("expected ticket reservation to deduct memory")
	}
	reaped := naL1.ReapExpiredTickets(time.Now().UTC().Add(time.Minute))
	if reaped != 1 || naL1.FaultEngine().Summary().HealthyAllocatedMemoryBytes != 0 {
		t.Fatalf("P0-05 FAILED: expired ticket was not reaped cleanly (reaped=%d summary=%+v)", reaped, naL1.FaultEngine().Summary())
	}
}

// ============================================================================
// P0-06: KubeClusterStore uses ONLY `patch` RBAC verb (ZERO `update`/PUT calls!)
// ============================================================================
func TestPhase2Codex_P0_06_KubeClusterStorePatchOnlyVerb(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-p06", ResourceVersion: "10"},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "gpu-pod",
			Namespace:       "default",
			UID:             types.UID("uid-p06"),
			ResourceVersion: "20",
			Annotations:     map[string]string{"hami.io/vgpu-devices-to-allocate": "GPU-0,NVIDIA,4096,20:;"},
		},
		Spec: corev1.PodSpec{NodeName: "node-p06", ServiceAccountName: "trainer-sa"},
	}
	cs := fake.NewSimpleClientset(node, pod)
	// Reject ANY `update` verb to simulate Helm least-privilege RBAC (patch-only)!
	cs.PrependReactor("update", "*", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, fmt.Errorf("RBAC FORBIDDEN: verb 'update' on %s is not granted by Helm least-privilege RBAC", action.GetResource().Resource)
	})

	store := kube.NewKubeClusterStore(cs, "node-p06", nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := store.Start(ctx); err != nil {
		t.Fatalf("Start store: %v", err)
	}

	lock, err := store.AcquireNodeLock("node-p06", "uid-p06")
	if err != nil {
		t.Fatalf("P0-06 FAILED: AcquireNodeLock must use PATCH verb only: %v", err)
	}
	if err := store.PatchPodAnnotations("uid-p06", map[string]string{"hami.io/vgpu-devices-allocated": "GPU-0,NVIDIA,4096,20:;"}, []string{"hami.io/vgpu-devices-to-allocate"}); err != nil {
		t.Fatalf("P0-06 FAILED: PatchPodAnnotations must use PATCH verb only: %v", err)
	}
	if err := store.ReleaseNodeLock(lock); err != nil {
		t.Fatalf("P0-06 FAILED: ReleaseNodeLock must use PATCH verb only: %v", err)
	}
}

// ============================================================================
// R09-R13: C Shim Security (Env-Locked Prod Build, Malformed/Dup-Key/+08:00 JSON,
// Mixed-Vendor E11 Isolation) & AllocWatch Tombstone (Codex P0-08, P1-01, P1-02, P1-03, P1-14)
// ============================================================================
func TestPhase2Codex_P0_08_P1_01_02_03_14_CShimSecurityAndAllocWatch(t *testing.T) {
	shimsDir, _ := filepath.Abs("../../shims")
	if out, err := exec.Command("make", "-C", shimsDir, "all").CombinedOutput(); err != nil {
		t.Fatalf("make -C shims all: %v\n%s", err, string(out))
	}
	ext := "so"
	if runtime.GOOS == "darwin" {
		ext = "dylib"
	}
	prodLib := filepath.Join(shimsDir, "build", "libdcmi."+ext)
	testLib := filepath.Join(shimsDir, "build", "libdcmi_test."+ext)
	abiBin := filepath.Join(shimsDir, "build", "dcmi_abi_test")

	base := shortDir(t)
	future := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339Nano)
	pastPlus8 := time.Now().UTC().Add(-1 * time.Hour).In(time.FixedZone("UTC+8", 8*3600)).Format(time.RFC3339)

	// 1. R10 (P0-08): Production libdcmi MUST ignore forged KMOCKGPU_SNAPSHOT_PATH env var and return 0 cards!
	forgedSnap := filepath.Join(base, "forged.json")
	validPayload := fmt.Sprintf(`{
		"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1",
		"scope":"allocation",
		"allocationSetUID":"aset-forged",
		"agentEpoch":1,
		"revision":1,
		"expiresAt":"%s",
		"visibleDevices":[{"vendor":"ascend","deviceUID":"dev-1","vendorUUID":"NPU-1","memoryBytes":17179869184,"computeBasisPoints":5000}],
		"deviceHealth":{"dev-1":{"healthy":true,"busPresent":true,"physicalCardID":2,"cardLocalID":0,"logicalIndex":2,"model":"Ascend910B4"}}
	}`, future)
	_ = os.WriteFile(forgedSnap, []byte(validPayload), 0o644)

	cmdProd := exec.Command(abiBin, prodLib, "empty")
	cmdProd.Env = append(os.Environ(), "KMOCKGPU_SCOPE=allocation", "KMOCKGPU_SNAPSHOT_PATH="+forgedSnap, "KMOCKGPU_STATE_SOCK=")
	if out, err := cmdProd.CombinedOutput(); err != nil {
		t.Fatalf("P0-08 FAILED: production libdcmi trusted forged KMOCKGPU_SNAPSHOT_PATH env var!\n%s", string(out))
	}

	// 2. R11 & R12 (P1-02, P1-03): Reject missing expiresAt, malformed expiresAt, +08:00 expired time, duplicate keys, missing deviceHealth!
	badCases := map[string]string{
		"missing_expires": `{"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1","scope":"allocation","allocationSetUID":"a","agentEpoch":1,"visibleDevices":[{"vendor":"ascend","deviceUID":"d1"}],"deviceHealth":{"d1":{"healthy":true,"busPresent":true}}}`,
		"bad_expires":     `{"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1","scope":"allocation","allocationSetUID":"a","agentEpoch":1,"expiresAt":"not-a-date","visibleDevices":[{"vendor":"ascend","deviceUID":"d1"}],"deviceHealth":{"d1":{"healthy":true,"busPresent":true}}}`,
		"expired_plus08":  fmt.Sprintf(`{"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1","scope":"allocation","allocationSetUID":"a","agentEpoch":1,"expiresAt":"%s","visibleDevices":[{"vendor":"ascend","deviceUID":"d1"}],"deviceHealth":{"d1":{"healthy":true,"busPresent":true}}}`, pastPlus8),
		"duplicate_key":   fmt.Sprintf(`{"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1","scope":"allocation","scope":"management","allocationSetUID":"a","agentEpoch":1,"expiresAt":"%s","visibleDevices":[],"deviceHealth":{}}`, future),
		"missing_health":  fmt.Sprintf(`{"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1","scope":"allocation","allocationSetUID":"a","agentEpoch":1,"expiresAt":"%s","visibleDevices":[{"vendor":"ascend","deviceUID":"d1"}],"deviceHealth":{}}`, future),
	}
	for name, body := range badCases {
		p := filepath.Join(base, name+".json")
		_ = os.WriteFile(p, []byte(body), 0o644)
		cmd := exec.Command(abiBin, testLib, "expect_error")
		cmd.Env = append(os.Environ(), "KMOCKGPU_SCOPE=allocation", "KMOCKGPU_SNAPSHOT_PATH="+p, "KMOCKGPU_STATE_SOCK=")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("P1-02/P1-03 FAILED: bad snapshot %q was NOT rejected!\n%s", name, string(out))
		}
	}

	// 3. R13 (P1-01): Mixed-vendor E11 isolation: faulted NVIDIA card MUST NOT break healthy Ascend dcmi_init()!
	mixedSnap := filepath.Join(base, "mixed-e11.json")
	mixedBody := fmt.Sprintf(`{
		"schemaVersion":"kmockgpu.io/state-snapshot/v1alpha1",
		"scope":"management",
		"agentEpoch":2,
		"revision":3,
		"expiresAt":"%s",
		"driverInitFailed":true,
		"visibleDevices":[
			{"vendor":"nvidia","deviceUID":"nv-0","vendorUUID":"GPU-0","memoryBytes":85899345920,"computeBasisPoints":10000},
			{"vendor":"ascend","deviceUID":"asc-2","vendorUUID":"NPU-2","memoryBytes":17179869184,"computeBasisPoints":5000}
		],
		"deviceHealth":{
			"nv-0":{"healthy":false,"busPresent":true,"driverInitFailed":true,"physicalCardID":0,"cardLocalID":0,"logicalIndex":0},
			"asc-2":{"healthy":true,"busPresent":true,"driverInitFailed":false,"physicalCardID":2,"cardLocalID":0,"logicalIndex":2,"model":"Ascend910B4"}
		}
	}`, future)
	_ = os.WriteFile(mixedSnap, []byte(mixedBody), 0o644)
	cmdMixed := exec.Command(abiBin, testLib, "healthy")
	cmdMixed.Env = append(os.Environ(), "KMOCKGPU_SCOPE=management", "KMOCKGPU_SNAPSHOT_PATH="+mixedSnap, "KMOCKGPU_STATE_SOCK=", "KMOCKGPU_EXPECT_MEM_MB=16384")
	if out, err := cmdMixed.CombinedOutput(); err != nil {
		t.Fatalf("P1-01 FAILED: faulted NVIDIA card broke healthy Ascend dcmi_init()!\n%s", string(out))
	}

	// 4. R09 (P1-14): AllocWatch tombstone prevents revoked Ledger allocation from resurrecting via lagging PodResources!
	aw := ledger.NewMultiSourceAllocWatch("node-aw", &simpleUIDResolver{"default/p1": "uid-1"}, &simpleDevLookup{
		"dev-1": model.DeviceSpec{Identity: model.DeviceIdentity{UID: "dev-1", Vendor: model.VendorAscend}, AllocatableMemBytes: 32 * model.GiB},
	})
	aw.UpdateFromLedger(&model.AllocationSet{
		UID: "aset-1", PodUID: "uid-1", ContainerName: "app", Phase: model.AllocationPhaseRunning,
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: "dev-1"}},
	})
	aw.IngestPodResources([]ledger.AllocationObservation{{
		Namespace: "default", PodName: "p1", ContainerName: "app",
		ResourceName: "huawei.com/Ascend910B4", DeviceIDs: []string{"dev-1"}, ObservedAt: time.Now().UTC(),
	}})
	aw.UpdateFromLedger(&model.AllocationSet{
		UID: "aset-1", PodUID: "uid-1", ContainerName: "app", Phase: model.AllocationPhaseRevoked,
	})
	if set, ok := aw.ResolveContainer("uid-1", "app"); ok || set != nil {
		t.Fatalf("P1-14 FAILED: revoked Ledger allocation resurrected via stale PodResources: %+v", set)
	}
}

// ============================================================================
// R16-R17: CDI HMAC Freshness Tamper & HardwareTree Revision Drift (Codex P0-09, P1-15)
// ============================================================================
func TestPhase2Codex_P0_09_P1_15_CDIHMACAndHardwareBDFValidation(t *testing.T) {
	base := shortDir(t)
	renderer, _ := hw.NewUnifiedHardwareRenderer(filepath.Join(base, "hw"))

	// P1-15: Path-traversal BDF MUST be rejected BEFORE writing anything to disk!
	if _, err := renderer.Render([]model.DeviceSpec{{
		Identity:   model.DeviceIdentity{UID: "d-bad", Vendor: model.VendorAscend, EffectiveBDF: "../../etc/passwd"},
		BusPresent: true, Healthy: true,
	}}); err == nil {
		t.Fatalf("P1-15 FAILED: path-traversal BDF must be rejected")
	}

	// P1-15: Two groups of same vendor both starting PhysicalIndex=0 get distinct node-wide minors (/dev/davinci0 & /dev/davinci1)!
	tree, err := renderer.Render([]model.DeviceSpec{
		{Identity: model.DeviceIdentity{UID: "d-g1", Vendor: model.VendorAscend, GroupName: "g1", PhysicalIndex: 0, EffectiveBDF: "0000:81:00.0"}, BusPresent: true, Healthy: true},
		{Identity: model.DeviceIdentity{UID: "d-g2", Vendor: model.VendorAscend, GroupName: "g2", PhysicalIndex: 0, EffectiveBDF: "0000:82:00.0"}, BusPresent: true, Healthy: true},
	})
	if err != nil {
		t.Fatalf("Render multi-group: %v", err)
	}
	seenDevPath := make(map[string]bool)
	for _, cd := range tree.CharDevices {
		if !cd.IsControl {
			if seenDevPath[cd.ContainerPath] {
				t.Fatalf("P1-15 FAILED: duplicate device node path %s across two groups", cd.ContainerPath)
			}
			seenDevPath[cd.ContainerPath] = true
		}
	}

	// P0-09 (R16): Modifying ONLY expiresAt annotation in CDI file MUST break Agent HMAC!
	cdiMgr, err := cdi.NewManagerWithKeyFile(filepath.Join(base, "cdi"), filepath.Join(base, "cdi.key"), 30*time.Second)
	if err != nil {
		t.Fatalf("NewManagerWithKeyFile: %v", err)
	}
	now := time.Now().UTC()
	specPath, err := cdiMgr.WriteVendorSpec(model.VendorAscend, 5, 1, now, tree, nil, filepath.Join(base, "mgmt"))
	if err != nil {
		t.Fatalf("WriteVendorSpec: %v", err)
	}
	raw, _ := os.ReadFile(specPath)
	var doc map[string]any
	_ = json.Unmarshal(raw, &doc)
	annos := doc["annotations"].(map[string]any)
	annos[cdi.AnnoExpiresAt] = now.Add(24 * time.Hour).Format(time.RFC3339Nano) // Attacker extends TTL!
	tampered, _ := json.MarshalIndent(doc, "", "  ")
	_ = os.WriteFile(specPath, tampered, 0o644)

	if _, err := cdiMgr.VerifySpec(model.VendorAscend, 5, tree.ManifestDigest, now.Add(time.Second)); !errors.Is(err, cdi.ErrCDICorrupt) {
		t.Fatalf("P0-09 FAILED: extending expiresAt annotation was NOT caught by HMAC (got %v)", err)
	}

	// P0-09 (R17): Fresh valid CDI vs newer HardwareTree revision/digest MUST fail closed with ErrCDIStaleRevision!
	_, _ = cdiMgr.WriteVendorSpec(model.VendorAscend, 5, 1, now, tree, nil, filepath.Join(base, "mgmt"))
	newerTree, _ := renderer.Render([]model.DeviceSpec{
		{Identity: model.DeviceIdentity{UID: "d-g1", Vendor: model.VendorAscend, GroupName: "g1", PhysicalIndex: 0, EffectiveBDF: "0000:81:00.0"}, BusPresent: true, Healthy: true},
	})
	nriEng := inject.NewMultiVendorNRIEngine(inject.MultiVendorNRIConfig{
		RunRoot: base, HardwareTree: newerTree, CDIManager: cdiMgr, RequireCDI: true, AgentEpoch: 5,
	})
	allocSet := &model.AllocationSet{
		UID: "aset-r17", PodUID: "pod-r17", ContainerName: "app", Phase: model.AllocationPhaseRunning,
		Entries: []model.AllocationEntry{{Vendor: model.VendorAscend, DeviceUID: "d-g1"}},
	}
	if _, err := nriEng.Decide(model.VendorAscend, inject.ContainerCreateRequest{PodUID: "pod-r17", ContainerName: "app"}, allocSet, now.Add(time.Second)); !errors.Is(err, cdi.ErrCDIStaleRevision) {
		t.Fatalf("P0-09 FAILED: CDI vs HardwareTree digest drift must fail closed with ErrCDIStaleRevision, got %v", err)
	}
}

type simpleUIDResolver map[string]string

func (r *simpleUIDResolver) ResolvePodUID(ns, name string) (string, bool) {
	u, ok := (*r)[ns+"/"+name]
	return u, ok
}

type simpleDevLookup map[string]model.DeviceSpec

func (l *simpleDevLookup) LookupDevice(id string) (model.DeviceSpec, bool) {
	d, ok := (*l)[id]
	return d, ok
}

func init() {
	_ = strings.TrimSpace("")
}
