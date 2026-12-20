package remediation_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/scale"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	drav1 "k8s.io/kubelet/pkg/apis/dra/v1"
)

type p3Probe struct{}

func (p3Probe) RuntimeKind() string           { return "containerd" }
func (p3Probe) ContainerdVersion() string     { return "2.4.3" }
func (p3Probe) NRISocketAvailable() bool      { return false }
func (p3Probe) KubeletSockAvailable() bool    { return true }
func (p3Probe) KernelVersion() string         { return "6.8.0" }
func (p3Probe) OverlayFSAvailable() bool      { return true }
func (p3Probe) HasCapMknod() bool             { return true }
func (p3Probe) SELinuxMode() string           { return "disabled" }
func (p3Probe) TopologyManagerPolicy() string { return "best-effort" }
func (p3Probe) CPUManagerPolicy() string      { return "static" }

type p3Registrar struct{}

func (p3Registrar) Register(_ context.Context, _ l1.KubeletRegistration) error { return nil }

func p3ShortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "km3r-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type mockFaultDispatcher struct {
	mu           sync.Mutex
	injected     map[string]int
	cleared      map[string]int
	failClearFor map[string]error
}

func newMockFaultDispatcher() *mockFaultDispatcher {
	return &mockFaultDispatcher{
		injected:     make(map[string]int),
		cleared:      make(map[string]int),
		failClearFor: make(map[string]error),
	}
}

func (m *mockFaultDispatcher) InjectFault(_ context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := nodeName + "|" + deviceUID + "|" + string(ft)
	m.injected[k]++
	return uint64(m.injected[k]), nil
}

func (m *mockFaultDispatcher) ClearFault(_ context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := nodeName + "|" + deviceUID + "|" + string(ft)
	if err := m.failClearFor[k]; err != nil {
		return 0, err
	}
	m.cleared[k]++
	return uint64(m.cleared[k]), nil
}

// TestCodexP3_P0_01_P0_02_AgentFaultIntentReconcileAndAcks verifies multi-device fault intent reconciliation
// and real agent acknowledgement with AgentEpoch, FaultID, and FaultEvent.Sequence.
func TestCodexP3_P0_01_P0_02_AgentFaultIntentReconcileAndAcks(t *testing.T) {
	ctx := context.Background()
	base := p3ShortTempDir(t)
	prof, err := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	if err != nil {
		t.Fatalf("load profile: %v", err)
	}
	nodeName := "ctrl-node-1"
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		Profile:         prof,
		Registrar:       p3Registrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       p3Probe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	nv0 := model.ComputeDeviceUID(nodeName, "nvidia-a100-pool", "nv-0", 0)
	nv1 := model.ComputeDeviceUID(nodeName, "nvidia-a100-pool", "nv-1", 0)
	doc := agent.NodeFaultDoc{
		NodeName: nodeName,
		Intents: map[string]agent.FaultIntentEntry{
			nv0 + "|device_lost": {DeviceUID: nv0, FaultType: fault.FaultDeviceLost},
			nv1 + "|device_lost": {DeviceUID: nv1, FaultType: fault.FaultDeviceLost},
		},
	}

	ack, err := na.ReconcileNodeFaultIntents(ctx, doc)
	if err != nil {
		t.Fatalf("ReconcileNodeFaultIntents: %v", err)
	}
	if len(ack.Acks) != 2 || !ack.Acks[nv0+"|device_lost"].Active || !ack.Acks[nv1+"|device_lost"].Active {
		t.Fatalf("expected 2 confirmed active fault acks, got %+v", ack.Acks)
	}
	if ack.Acks[nv0+"|device_lost"].Sequence == 0 || ack.Acks[nv1+"|device_lost"].Sequence == 0 {
		t.Fatalf("expected non-zero real FaultEvent sequences in acks: %+v", ack.Acks)
	}
	if d0, _ := na.LookupDevice(nv0); d0.Healthy {
		t.Fatal("nv0 must be Unhealthy after fault-intent reconciliation")
	}
	if d1, _ := na.LookupDevice(nv1); d1.Healthy {
		t.Fatal("nv1 must be Unhealthy after fault-intent reconciliation")
	}

	// Remove nv0 from intents -> nv0 cleared while nv1 stays faulted!
	delete(doc.Intents, nv0+"|device_lost")
	ack2, err := na.ReconcileNodeFaultIntents(ctx, doc)
	if err != nil {
		t.Fatalf("ReconcileNodeFaultIntents clear: %v", err)
	}
	if ack2.Acks[nv0+"|device_lost"].Active {
		t.Fatal("expected nv0 ack Active=false after removal from intents")
	}
	if d0, _ := na.LookupDevice(nv0); !d0.Healthy {
		t.Fatal("nv0 should recover to Healthy after intent removal")
	}
	if d1, _ := na.LookupDevice(nv1); d1.Healthy {
		t.Fatal("nv1 must remain Unhealthy")
	}
}

// TestCodexP3_P0_03_P1_01_DurationExpiryTerminalAcrossRestartAndReconciles locks P0-03 & P1-01:
// an expired duration policy MUST NOT reactivate on subsequent reconciles OR after controller restart,
// until its Generation/UID explicitly changes!
func TestCodexP3_P0_03_P1_01_DurationExpiryTerminalAcrossRestartAndReconciles(t *testing.T) {
	ctx := context.Background()
	store := controller.NewMemoryStore()
	disp := newMockFaultDispatcher()

	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")
	store.Nodes = []controller.NodeRecord{{Name: "n1", Labels: map[string]string{"pool": "gpu"}}}
	store.Profiles["p1"] = &v1alpha1.MockAcceleratorProfile{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAcceleratorProfile,
		Metadata: v1alpha1.ObjectMeta{Name: "p1"}, Spec: prof.Spec,
	}
	store.NodePools["pool1"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindNodePool,
		Metadata: v1alpha1.ObjectMeta{Name: "pool1", UID: "pool-uid-1"}, Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{NodeSelector: map[string]string{"pool": "gpu"}, ProfileRef: "p1"},
	}
	store.FaultPols["fp1"] = &v1alpha1.MockFaultPolicy{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindFaultPolicy,
		Metadata: v1alpha1.ObjectMeta{Name: "fp1", UID: "fp-uid-1"}, Generation: 1,
		Spec: v1alpha1.MockFaultPolicySpec{
			Enabled: true, NodeNames: []string{"n1"},
			DeviceSelector: v1alpha1.FaultDeviceSelector{Vendor: model.VendorNVIDIA, SlotKeys: []string{"nv-0"}},
			FaultType:      fault.FaultDeviceLost, Duration: "1m",
		},
	}

	rec1 := controller.NewReconciler(store, disp, "kmockgpu-system")
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	// 1. Activate at t0 -> 1 inject.
	s1, err := rec1.ReconcileOnce(ctx, t0)
	if err != nil || s1.FaultsInjected != 1 {
		t.Fatalf("t0 reconcile: %+v err=%v", s1, err)
	}
	// 2. Expire at t0+61s -> 1 clear, phase=Expired.
	s2, err := rec1.ReconcileOnce(ctx, t0.Add(61*time.Second))
	if err != nil || s2.FaultsCleared != 1 || store.FaultPols["fp1"].Status.Phase != "Expired" {
		t.Fatalf("t0+61s expire: %+v phase=%s err=%v", s2, store.FaultPols["fp1"].Status.Phase, err)
	}
	// 3. P0-03: Subsequent reconciles at t0+70s and t0+120s MUST NOT reactivate!
	s3, err := rec1.ReconcileOnce(ctx, t0.Add(70*time.Second))
	if err != nil || s3.FaultsInjected != 0 || store.FaultPols["fp1"].Status.Phase != "Expired" {
		t.Fatalf("P0-03 REGRESSION: expired duration policy reactivated at t0+70s: %+v phase=%s", s3, store.FaultPols["fp1"].Status.Phase)
	}
	// 4. P1-01: Simulate controller RESTART (brand-new Reconciler loading durable checkpoint) -> MUST stay Expired!
	rec2 := controller.NewReconciler(store, disp, "kmockgpu-system")
	s4, err := rec2.ReconcileOnce(ctx, t0.Add(120*time.Second))
	if err != nil || s4.FaultsInjected != 0 || store.FaultPols["fp1"].Status.Phase != "Expired" {
		t.Fatalf("P1-01 REGRESSION: expired policy reactivated after controller restart: %+v phase=%s", s4, store.FaultPols["fp1"].Status.Phase)
	}
	// 5. Explicit reactivation via Generation bump -> injects cleanly!
	store.FaultPols["fp1"].Generation = 2
	s5, err := rec2.ReconcileOnce(ctx, t0.Add(130*time.Second))
	if err != nil || s5.FaultsInjected != 1 || store.FaultPols["fp1"].Status.Phase != "Active" {
		t.Fatalf("expected reactivation on generation bump: %+v phase=%s err=%v", s5, store.FaultPols["fp1"].Status.Phase, err)
	}
}

// TestCodexP3_P0_04_P0_05_P1_08_TransientErrorPauseOverlapAndUnmanagedCMSafety locks P0-04, P0-05, P1-08.
func TestCodexP3_P0_04_P0_05_P1_08_TransientErrorPauseOverlapAndUnmanagedCMSafety(t *testing.T) {
	ctx := context.Background()
	store := controller.NewMemoryStore()
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")

	store.Nodes = []controller.NodeRecord{
		{Name: "n1", Labels: map[string]string{"pool": "a"}},
		{Name: "n2", Labels: map[string]string{"pool": "a"}},
	}
	store.Profiles["p1"] = &v1alpha1.MockAcceleratorProfile{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAcceleratorProfile,
		Metadata: v1alpha1.ObjectMeta{Name: "p1"}, Spec: prof.Spec,
	}
	store.NodePools["pool-a"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindNodePool,
		Metadata: v1alpha1.ObjectMeta{Name: "pool-a", UID: "uid-a"}, Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{NodeSelector: map[string]string{"pool": "a"}, ProfileRef: "p1"},
	}

	rec := controller.NewReconciler(store, nil, "kmockgpu-system")
	now := time.Now().UTC()

	// Initial clean sync -> both n1 and n2 synced.
	if _, err := rec.ReconcileOnce(ctx, now); err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	if _, ok := store.ConfigMaps["n1"]; !ok {
		t.Fatal("n1 should be synced")
	}

	// P0-04: Transient upsert error on n1 MUST NOT cause GC to delete n1's existing ConfigMap, and MUST report Ready=False!
	store.FailUpsert["n1"] = errors.New("transient API timeout")
	sum, _ := rec.ReconcileOnce(ctx, now.Add(time.Second))
	if sum.ProfilesDeleted != 0 {
		t.Fatalf("P0-04 REGRESSION: transient upsert failure caused GC deletion (%+v)", sum)
	}
	if _, stillExists := store.ConfigMaps["n1"]; !stillExists {
		t.Fatal("P0-04 REGRESSION: existing valid ConfigMap for n1 was deleted on transient failure!")
	}
	if store.NodePools["pool-a"].Status.Conditions[0].Status != "False" || store.NodePools["pool-a"].Status.Conditions[0].Reason != "SyncError" {
		t.Fatalf("expected Ready=False SyncError, got %+v", store.NodePools["pool-a"].Status.Conditions)
	}
	delete(store.FailUpsert, "n1")

	// P1-08: Pausing pool-a MUST freeze (preserve) existing ConfigMaps rather than deleting them!
	store.NodePools["pool-a"].Spec.Paused = true
	sumPause, err := rec.ReconcileOnce(ctx, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("paused reconcile: %v", err)
	}
	if sumPause.ProfilesDeleted != 0 || len(store.ConfigMaps) != 2 {
		t.Fatalf("P1-08 REGRESSION: pausing pool deleted existing ConfigMaps (deleted=%d remaining=%d)", sumPause.ProfilesDeleted, len(store.ConfigMaps))
	}
	store.NodePools["pool-a"].Spec.Paused = false

	// P0-05: Unmanaged ConfigMap collision must be rejected without overwriting!
	store.Nodes = append(store.Nodes, controller.NodeRecord{Name: "n3", Labels: map[string]string{"pool": "a"}})
	store.UnmanagedCMs["n3"] = true
	if _, err := rec.ReconcileOnce(ctx, now.Add(3*time.Second)); err == nil {
		t.Fatal("P0-05 REGRESSION: expected error when colliding with pre-existing unmanaged ConfigMap on n3")
	}
	if _, adopted := store.ConfigMaps["n3"]; adopted {
		t.Fatal("P0-05 REGRESSION: controller adopted unmanaged ConfigMap on n3!")
	}
}

// TestCodexP3_P1_02_P1_03_SharedTargetRefcountFailedClearRetryAndExplicitClear locks P1-02 & P1-03.
func TestCodexP3_P1_02_P1_03_SharedTargetRefcountFailedClearRetryAndExplicitClear(t *testing.T) {
	ctx := context.Background()
	store := controller.NewMemoryStore()
	disp := newMockFaultDispatcher()
	prof, _ := v1alpha1.LoadProfile("../../profiles/four-vendor-l1-node.yaml")

	store.Nodes = []controller.NodeRecord{{Name: "n1", Labels: map[string]string{"pool": "gpu"}}}
	store.Profiles["p1"] = &v1alpha1.MockAcceleratorProfile{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindAcceleratorProfile,
		Metadata: v1alpha1.ObjectMeta{Name: "p1"}, Spec: prof.Spec,
	}
	store.NodePools["pool1"] = &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindNodePool,
		Metadata: v1alpha1.ObjectMeta{Name: "pool1"}, Generation: 1,
		Spec: v1alpha1.MockNodePoolSpec{NodeSelector: map[string]string{"pool": "gpu"}, ProfileRef: "p1"},
	}

	makePol := func(name, uid string) *v1alpha1.MockFaultPolicy {
		return &v1alpha1.MockFaultPolicy{
			APIVersion: v1alpha1.APIVersion, Kind: v1alpha1.KindFaultPolicy,
			Metadata: v1alpha1.ObjectMeta{Name: name, UID: uid}, Generation: 1,
			Spec: v1alpha1.MockFaultPolicySpec{
				Enabled: true, NodeNames: []string{"n1"},
				DeviceSelector: v1alpha1.FaultDeviceSelector{Vendor: model.VendorNVIDIA, SlotKeys: []string{"nv-0"}},
				FaultType:      fault.FaultDeviceLost,
			},
		}
	}
	store.FaultPols["fp-a"] = makePol("fp-a", "uid-a")
	store.FaultPols["fp-b"] = makePol("fp-b", "uid-b")

	rec := controller.NewReconciler(store, disp, "kmockgpu-system")
	now := time.Now().UTC()
	if _, err := rec.ReconcileOnce(ctx, now); err != nil {
		t.Fatalf("reconcile both active: %v", err)
	}

	// P1-03: Disabling fp-a MUST NOT clear the fault because fp-b still owns the exact same target!
	store.FaultPols["fp-a"].Spec.Enabled = false
	s1, err := rec.ReconcileOnce(ctx, now.Add(time.Second))
	if err != nil {
		t.Fatalf("disable fp-a: %v", err)
	}
	if s1.FaultsCleared != 0 {
		t.Fatalf("P1-03 REGRESSION: disabling fp-a prematurely cleared fault still owned by fp-b (cleared=%d)", s1.FaultsCleared)
	}

	// P1-02: Now disable fp-b while ClearFault fails -> MUST enter ClearPending and retry on next reconcile!
	nv0 := model.ComputeDeviceUID("n1", "nvidia-a100-pool", "nv-0", 0)
	targetKey := "n1|" + nv0 + "|device_lost"
	disp.failClearFor[targetKey] = errors.New("agent unreachable")
	store.FaultPols["fp-b"].Spec.Enabled = false
	s2, _ := rec.ReconcileOnce(ctx, now.Add(2*time.Second))
	if s2.CleanupPending != 1 || store.FaultPols["fp-b"].Status.Phase != "ClearPending" {
		t.Fatalf("P1-02 REGRESSION: expected ClearPending on clear failure, got sum=%+v phase=%s", s2, store.FaultPols["fp-b"].Status.Phase)
	}

	// Restore dispatcher -> retry succeeds and clears the fault!
	delete(disp.failClearFor, targetKey)
	s3, err := rec.ReconcileOnce(ctx, now.Add(3*time.Second))
	if err != nil || s3.FaultsCleared != 1 || store.FaultPols["fp-b"].Status.Phase != "Disabled" {
		t.Fatalf("P1-02 REGRESSION: pending clear was not retried: sum=%+v phase=%s err=%v", s3, store.FaultPols["fp-b"].Status.Phase, err)
	}

	// P1-03: Brand-new explicit action=clear policy resolves and dispatches clear on declared target!
	clearPol := makePol("fp-explicit-clear", "uid-clear")
	clearPol.Spec.Action = v1alpha1.FaultPolicyActionClear
	store.FaultPols["fp-explicit-clear"] = clearPol
	s4, err := rec.ReconcileOnce(ctx, now.Add(4*time.Second))
	if err != nil || s4.FaultsCleared != 1 {
		t.Fatalf("P1-03 REGRESSION: explicit action=clear did not clear declared target: %+v err=%v", s4, err)
	}
}

// TestCodexP3_P0_06_EmptyValueSelectorDoesNotMatchMissingLabel locks P0-06.
func TestCodexP3_P0_06_EmptyValueSelectorDoesNotMatchMissingLabel(t *testing.T) {
	pool := &v1alpha1.MockNodePool{
		Spec: v1alpha1.MockNodePoolSpec{NodeSelector: map[string]string{"gpu-pool": ""}},
	}
	if pool.MatchesNode(map[string]string{"other": "val"}) {
		t.Fatal("P0-06 REGRESSION: empty-valued selector matched a node missing the label key!")
	}
	if pool.MatchesNode(nil) {
		t.Fatal("P0-06 REGRESSION: empty-valued selector matched nil labels!")
	}
	if !pool.MatchesNode(map[string]string{"gpu-pool": ""}) {
		t.Fatal("expected selector to match node explicitly carrying empty-valued label key")
	}

	pol := &v1alpha1.MockFaultPolicy{
		Spec: v1alpha1.MockFaultPolicySpec{NodeSelector: map[string]string{"gpu-pool": ""}},
	}
	if pol.MatchesNode("n1", map[string]string{"other": "val"}) {
		t.Fatal("P0-06 REGRESSION: fault policy empty-valued selector matched a node missing the label key!")
	}
}

// TestCodexP3_P0_07_P1_16_P1_19_P1_21_OmittedEngineE16_CaseBDF_AutoBDF_DRAAttrs locks P0-07, P1-16, P1-19, P1-21.
func TestCodexP3_P0_07_P1_16_P1_19_P1_21_OmittedEngineE16_CaseBDF_AutoBDF_DRAAttrs(t *testing.T) {
	// P0-07 exact Codex reproduction: omitted allocationEngine alongside allocationEngine=dra MUST be rejected!
	omittedEng := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: p0-07-omitted-engine
spec:
  acceleratorGroups:
    - name: nv-pool
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 2
      ownershipPlan:
        resources:
          - resourceName: "gpu.nvidia.kmockgpu.io"
            publisher: kmockgpu
            allocationEngine: dra
          - resourceName: "nvidia.com/gpu"
            publisher: kmockgpu
      resources:
        physical:
          memoryBytes: 85899345920
`)
	if _, err := v1alpha1.ParseProfile(omittedEng); err == nil {
		t.Fatal("P0-07 REGRESSION: omitting allocationEngine alongside DRA bypassed E16!")
	}

	// P1-21 exact Codex reproduction: case-aliased BDF (0000:0A:00.0 vs 0000:0a:00.0) MUST be rejected!
	caseBDF := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: p1-21-case-bdf
spec:
  acceleratorGroups:
    - name: nv-dra
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      slots:
        - { slotKey: "g0", pciBDF: "0000:0A:00.0", numaNode: 0 }
      ownershipPlan:
        resources:
          - { resourceName: "gpu.nvidia.kmockgpu.io", publisher: kmockgpu, allocationEngine: dra }
      resources:
        physical: { memoryBytes: 85899345920 }
    - name: asc-dp
      vendor: ascend
      fidelity: l1
      model: "Ascend910B4"
      count: 1
      slots:
        - { slotKey: "n0", pciBDF: "0000:0a:00.0", numaNode: 0 }
      ownershipPlan:
        resources:
          - { resourceName: "huawei.com/Ascend910B4", publisher: kmockgpu, allocationEngine: device-plugin }
      resources:
        physical: { memoryBytes: 34359738368 }
`)
	if _, err := v1alpha1.ParseProfile(caseBDF); err == nil {
		t.Fatal("P1-21 REGRESSION: case-aliased BDF 0000:0A:00.0 vs 0000:0a:00.0 was accepted!")
	}

	// P1-16 exact Codex reproduction: invalid driverName ("invalid name") & reserved attribute overwrite MUST fail!
	badDriver := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: p1-16-bad-driver
spec:
  acceleratorGroups:
    - name: nv-dra
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      ownershipPlan:
        resources:
          - { resourceName: "gpu.nvidia.kmockgpu.io", publisher: kmockgpu, allocationEngine: dra }
      dra:
        driverName: "invalid name"
        extraAttributes:
          vendor: "spoofed"
      resources:
        physical: { memoryBytes: 85899345920 }
`)
	if _, err := v1alpha1.ParseProfile(badDriver); err == nil {
		t.Fatal("P1-16 REGRESSION: invalid dra.driverName / reserved attribute override was accepted!")
	}

	// P1-19: Observable external NVIDIA DP plugin MUST conflict with kmockgpu NVIDIA DRA group!
	prof, err := v1alpha1.LoadProfile("../../profiles/dra-mixed-nvidia-ascend.yaml")
	if err != nil {
		t.Fatalf("load dra profile: %v", err)
	}
	err = ownership.ValidateNodeOwnership(
		prof.OwnershipConfigs("node-1"),
		[]ownership.ObservedExternalPlugin{{ResourceName: "nvidia.com/gpu", SocketName: "nvidia.sock", Source: "external-dp"}},
		nil,
	)
	if err == nil {
		t.Fatal("P1-19 REGRESSION: external nvidia.com/gpu plugin did not conflict with kmockgpu NVIDIA DRA group!")
	}
}

// TestCodexP3_DRA_Hardening_P0_08_to_P0_14_and_P1_12_to_P1_14 locks all critical DRA protocol,
// isolation, concurrency, claim reuse, E15 replay, prioritized request, and renewal invariants.
func TestCodexP3_DRA_Hardening_P0_08_to_P0_14_and_P1_12_to_P1_14(t *testing.T) {
	ctx := context.Background()
	base := p3ShortTempDir(t)

	// Two DRA drivers on one node (NVIDIA + Ascend) + 1 DP-only MetaX pool to test P0-08/P0-09/P0-10/P0-11/P0-13/P0-14!
	profYAML := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: multi-dra-hardening
spec:
  acceleratorGroups:
    - name: nv-dra
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 2
      slots:
        - { slotKey: "g0", pciBDF: "0000:01:00.0", numaNode: 0 }
        - { slotKey: "g1", pciBDF: "0000:02:00.0", numaNode: 0 }
      ownershipPlan:
        resources:
          - { resourceName: "gpu.nvidia.kmockgpu.io", publisher: kmockgpu, allocationEngine: dra }
      resources:
        physical: { memoryBytes: 85899345920 }
    - name: asc-dra
      vendor: ascend
      fidelity: l1
      model: "Ascend910B4"
      count: 1
      slots:
        - { slotKey: "a0", pciBDF: "0000:81:00.0", numaNode: 1 }
      ownershipPlan:
        resources:
          - { resourceName: "npu.ascend.kmockgpu.io", publisher: kmockgpu, allocationEngine: dra }
      resources:
        physical: { memoryBytes: 34359738368 }
    - name: mx-dp
      vendor: metax
      fidelity: l1
      model: "MetaX C500"
      count: 1
      slots:
        - { slotKey: "m0", pciBDF: "0000:91:00.0", numaNode: 1 }
      ownershipPlan:
        resources:
          - { resourceName: "metax-tech.com/gpu", publisher: kmockgpu, allocationEngine: device-plugin }
      resources:
        physical: { memoryBytes: 68719476736 }
`)
	prof, err := v1alpha1.ParseProfile(profYAML)
	if err != nil {
		t.Fatalf("parse multi-dra profile: %v", err)
	}

	nodeName := "dra-hardened-node"
	sliceStore := dra.NewMemorySliceStore()
	claimStore := dra.NewMemoryClaimStore()
	cdiDir := filepath.Join(base, "cdi")
	draOn := true

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		CDISpecDir:      cdiDir,
		DRAPluginRoot:   filepath.Join(base, "dra-p"),
		DRARegDir:       filepath.Join(base, "dra-r"),
		DRASliceStore:   sliceStore,
		DRAClaimStore:   claimStore,
		DRAEnabled:      &draOn,
		Profile:         prof,
		Registrar:       p3Registrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       p3Probe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	nvDrv := "gpu.nvidia.kmockgpu.io"
	ascDrv := "npu.ascend.kmockgpu.io"
	nvSrv := na.DRAPlugin(nvDrv)
	ascSrv := na.DRAPlugin(ascDrv)

	nv0Name := strings.ToLower(model.ComputeDeviceUID(nodeName, "nv-dra", "g0", 0))
	nv1Name := strings.ToLower(model.ComputeDeviceUID(nodeName, "nv-dra", "g1", 0))
	asc0Name := strings.ToLower(model.ComputeDeviceUID(nodeName, "asc-dra", "a0", 0))
	mx0Name := strings.ToLower(model.ComputeDeviceUID(nodeName, "mx-dp", "m0", 0))

	// P0-08a: Stale Claim UID mismatch MUST be rejected!
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "recreated", UID: "new-uid"},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{Request: "r0", Driver: nvDrv, Pool: nodeName, Device: nv0Name}},
				},
			},
		},
	})
	respUID, _ := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "recreated", Uid: "old-uid"}},
	})
	if respUID.Claims["old-uid"].Error == "" {
		t.Fatal("P0-08 REGRESSION: stale claim UID mismatch was accepted!")
	}

	// P0-08b: DP-owned MetaX device requested through NVIDIA DRA driver MUST be rejected!
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "cross-dp", UID: "uid-cross"},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{Request: "r0", Driver: nvDrv, Pool: nodeName, Device: mx0Name}},
				},
			},
		},
	})
	respCross, _ := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "cross-dp", Uid: "uid-cross"}},
	})
	if respCross.Claims["uid-cross"].Error == "" {
		t.Fatal("P0-08 REGRESSION: DP-owned MetaX device was authorized via NVIDIA DRA driver!")
	}

	// P1-13: AdminAccess=true MUST be rejected!
	adminTrue := true
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "admin-claim", UID: "uid-admin"},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{{
						Request: "adm", Driver: nvDrv, Pool: nodeName, Device: nv0Name, AdminAccess: &adminTrue,
					}},
				},
			},
		},
	})
	respAdmin, _ := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "admin-claim", Uid: "uid-admin"}},
	})
	if respAdmin.Claims["uid-admin"].Error == "" {
		t.Fatal("P1-13 REGRESSION: AdminAccess claim was charged as ordinary workload allocation!")
	}

	// P0-09 + P0-10 + P1-13 + P1-14: Multi-driver + multi-request (including prioritized subrequest "training/h100"
	// + explicit zero consumed memory on monitoring) in ONE ResourceClaim!
	sharedClaimUID := "uid-multi-01"
	zeroQty := *resource.NewQuantity(0, resource.BinarySI)
	claimStore.Put(&resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "multi-claim", UID: types.UID(sharedClaimUID)},
		Status: resourcev1.ResourceClaimStatus{
			Allocation: &resourcev1.AllocationResult{
				Devices: resourcev1.DeviceAllocationResult{
					Results: []resourcev1.DeviceRequestAllocationResult{
						{Request: "training/h100", Driver: nvDrv, Pool: nodeName, Device: nv0Name},
						{Request: "monitoring", Driver: nvDrv, Pool: nodeName, Device: nv1Name, ConsumedCapacity: map[resourcev1.QualifiedName]resource.Quantity{"memory": zeroQty}},
						{Request: "npu", Driver: ascDrv, Pool: nodeName, Device: asc0Name},
					},
				},
			},
		},
	})

	// P0-11: Concurrent Prepare calls for the same claim MUST serialize cleanly without error or double deduction!
	var wg sync.WaitGroup
	errsCh := make(chan error, 6)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
				Claims: []*drav1.Claim{{Namespace: "default", Name: "multi-claim", Uid: sharedClaimUID}},
			})
			if err != nil {
				errsCh <- err
				return
			}
			if r.Claims[sharedClaimUID].Error != "" {
				errsCh <- errors.New(r.Claims[sharedClaimUID].Error)
			}
		}()
	}
	wg.Wait()
	close(errsCh)
	for err := range errsCh {
		t.Fatalf("P0-11 concurrent Prepare error: %v", err)
	}

	// Verify P1-14 base request normalization ("training/h100" -> "training") & P1-13 explicit 0 consumed memory!
	nvPrep, _ := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "multi-claim", Uid: sharedClaimUID}},
	})
	if len(nvPrep.Claims[sharedClaimUID].Devices) != 2 {
		t.Fatalf("expected 2 prepared NVIDIA devices, got %+v", nvPrep.Claims[sharedClaimUID].Devices)
	}
	if nvPrep.Claims[sharedClaimUID].Devices[0].RequestNames[0] != "training" {
		t.Fatalf("P1-14 REGRESSION: expected normalized base request 'training', got %q", nvPrep.Claims[sharedClaimUID].Devices[0].RequestNames[0])
	}
	// nv0 charged full 80 GiB, nv1 charged explicit 0 GiB -> total == 80 GiB!
	if gotMem := na.CurrentView().Summaries["nv-dra"].HealthyAllocatedMemoryBytes; gotMem != 80*model.GiB {
		t.Fatalf("P1-13/P0-11 REGRESSION: expected exact 80 GiB allocated (nv1 explicit 0), got %d", gotMem)
	}

	// P0-09: Prepare Ascend driver for the SAME sharedClaimUID -> MUST succeed independently!
	ascPrep, _ := ascSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "multi-claim", Uid: sharedClaimUID}},
	})
	if ascPrep.Claims[sharedClaimUID].Error != "" {
		t.Fatalf("P0-09 REGRESSION: second DRA driver failed on same claim: %s", ascPrep.Claims[sharedClaimUID].Error)
	}
	if gotAsc := na.CurrentView().Summaries["asc-dra"].HealthyAllocatedMemoryBytes; gotAsc != 32*model.GiB {
		t.Fatalf("P0-09 REGRESSION: expected 32 GiB allocated on asc-dra, got %d", gotAsc)
	}

	// P0-10: Verify training and monitoring got DISTINCT per-request mount destinations in CDI spec!
	cdiMgr, err := dra.NewClaimCDIManager(cdiDir, filepath.Join(base, "state", "cdi-trust.key"), 5*time.Minute)
	if err != nil {
		t.Fatalf("open ClaimCDIManager: %v", err)
	}
	spec, err := cdiMgr.VerifyClaimSpec(nvDrv, sharedClaimUID, na.AgentEpoch(), time.Now().UTC())
	if err != nil {
		t.Fatalf("VerifyClaimSpec valid: %v", err)
	}
	m0 := spec.Devices[0].ContainerEdits.Mounts[0].ContainerPath
	m1 := spec.Devices[1].ContainerEdits.Mounts[0].ContainerPath
	if m0 == m1 || spec.Devices[0].ContainerEdits.Mounts[0].HostPath == spec.Devices[1].ContainerEdits.Mounts[0].HostPath {
		t.Fatalf("P0-10 REGRESSION: training & monitoring shared the same allocation mount! (%s vs %s)", m0, m1)
	}

	// P0-14: Cross-claim CDI replay (copy signed spec from sharedClaimUID to another claimUID path) MUST fail closed!
	replayPath := cdiMgr.SpecPath(nvDrv, "forged-claim-uid")
	origRaw, _ := os.ReadFile(cdiMgr.SpecPath(nvDrv, sharedClaimUID))
	_ = os.WriteFile(replayPath, origRaw, 0o644)
	if _, err := cdiMgr.VerifyClaimSpec(nvDrv, "forged-claim-uid", na.AgentEpoch(), time.Now().UTC()); !errors.Is(err, cdi.ErrCDICorrupt) {
		t.Fatalf("P0-14 REGRESSION: cross-claim CDI replay was not rejected (got %v)", err)
	}
	// P0-14: Verify consumption-time NRI guard rejects forged claim mount and accepts valid mount!
	if err := inject.VerifyContainerDRACDI(cdiDir, filepath.Join(base, "state", "cdi-trust.key"), na.AgentEpoch(), []string{m0}, time.Now().UTC()); err != nil {
		t.Fatalf("valid DRA mount rejected by NRI consumption guard: %v", err)
	}
	forgedMount := fmt.Sprintf("/run/kmockgpu/dra/%s/forged-claim-uid/training", nvDrv)
	if err := inject.VerifyContainerDRACDI(cdiDir, filepath.Join(base, "state", "cdi-trust.key"), na.AgentEpoch(), []string{forgedMount}, time.Now().UTC()); err == nil {
		t.Fatal("P0-14 REGRESSION: NRI consumption guard accepted replayed DRA CDI mount!")
	}
	_ = os.Remove(replayPath)

	// P1-12: RenewDRAClaimCDISpecs refreshes TTL cleanly!
	futureNow := time.Now().UTC().Add(4 * time.Minute)
	if err := na.RenewDRAClaimCDISpecs(futureNow); err != nil {
		t.Fatalf("P1-12 RenewDRAClaimCDISpecs: %v", err)
	}
	if _, err := cdiMgr.VerifyClaimSpec(nvDrv, sharedClaimUID, na.AgentEpoch(), futureNow.Add(3*time.Minute)); err != nil {
		t.Fatalf("P1-12 REGRESSION: renewed DRA CDI spec still expired early: %v", err)
	}

	// P0-09: Unpreparing NVIDIA driver MUST NOT revoke Ascend driver's allocation on the same claim!
	if _, err := nvSrv.NodeUnprepareResources(ctx, &drav1.NodeUnprepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "multi-claim", Uid: sharedClaimUID}},
	}); err != nil {
		t.Fatalf("nv Unprepare: %v", err)
	}
	if na.CurrentView().Summaries["nv-dra"].HealthyAllocatedMemoryBytes != 0 {
		t.Fatal("expected nv-dra quota freed after Unprepare")
	}
	if na.CurrentView().Summaries["asc-dra"].HealthyAllocatedMemoryBytes != 32*model.GiB {
		t.Fatal("P0-09 REGRESSION: unpreparing NVIDIA driver revoked Ascend driver's allocation!")
	}

	// P0-13: Re-preparing the SAME persistent claimUID MUST succeed (advances generation, never permanently tombstoned)!
	rePrep, _ := nvSrv.NodePrepareResources(ctx, &drav1.NodePrepareResourcesRequest{
		Claims: []*drav1.Claim{{Namespace: "default", Name: "multi-claim", Uid: sharedClaimUID}},
	})
	if rePrep.Claims[sharedClaimUID].Error != "" {
		t.Fatalf("P0-13 REGRESSION: persistent claim reuse failed (tombstone poisoned): %s", rePrep.Claims[sharedClaimUID].Error)
	}
}

// TestCodexP3_P1_20_PersistedOwnershipCheckpointBlocksReloadFlip locks P1-20:
// reloading a Profile that flips an active group from DP to DRA while WAL allocations exist MUST fail closed!
func TestCodexP3_P1_20_PersistedOwnershipCheckpointBlocksReloadFlip(t *testing.T) {
	ctx := context.Background()
	base := p3ShortTempDir(t)
	nodeName := "cp-node"

	dpProfYAML := []byte(`
apiVersion: kmockgpu.io/v1alpha1
kind: MockNodeProfile
metadata:
  name: dp-first
spec:
  acceleratorGroups:
    - name: nv-pool
      vendor: nvidia
      fidelity: l1
      model: "NVIDIA H100"
      count: 1
      slots:
        - { slotKey: "g0", pciBDF: "0000:01:00.0", numaNode: 0 }
      ownershipPlan:
        resources:
          - { resourceName: "nvidia.com/gpu", publisher: kmockgpu, allocationEngine: device-plugin }
      resources:
        physical: { memoryBytes: 85899345920 }
`)
	dpProf, err := v1alpha1.ParseProfile(dpProfYAML)
	if err != nil {
		t.Fatalf("parse dp profile: %v", err)
	}

	na1, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		Profile:         dpProf,
		Registrar:       p3Registrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       p3Probe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent 1: %v", err)
	}
	if err := na1.Start(ctx); err != nil {
		t.Fatalf("Start 1: %v", err)
	}
	devUID := model.ComputeDeviceUID(nodeName, "nv-pool", "g0", 0)
	if _, err := na1.DevicePluginManager().Allocate(ctx, l1.RawAllocateRequest{
		ResourceName: "nvidia.com/gpu", DeviceIDs: []string{devUID},
		PodUID: "pod-active-1", Namespace: "default", PodName: "app", ContainerName: "c0",
	}); err != nil {
		t.Fatalf("Allocate: %v", err)
	}
	// Stop without releasing pod (simulates restart with active WAL allocation!).
	_, _ = na1.Uninstall(ctx)

	// Reload with mutated ownershipPlan flipping nv-pool from device-plugin to dra!
	draProfYAML := strings.ReplaceAll(string(dpProfYAML), "allocationEngine: device-plugin", "allocationEngine: dra")
	draProfYAML = strings.ReplaceAll(draProfYAML, "nvidia.com/gpu", "gpu.nvidia.kmockgpu.io")
	draProf, err := v1alpha1.ParseProfile([]byte(draProfYAML))
	if err != nil {
		t.Fatalf("parse dra profile: %v", err)
	}

	if _, err := agent.NewNodeAgent(agent.Config{
		NodeName:        nodeName,
		RunRoot:         filepath.Join(base, "run"),
		StateRoot:       filepath.Join(base, "state"),
		DevicePluginDir: filepath.Join(base, "dp"),
		KubeletSockPath: filepath.Join(base, "dp", "kubelet.sock"),
		Profile:         draProf,
		Registrar:       p3Registrar{},
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		NodeProbe:       p3Probe{},
	}); err == nil {
		t.Fatal("P1-20 REGRESSION: reloading profile that flips active DP group to DRA was NOT rejected!")
	}
}

// TestCodexP3_P0_15_P1_22_P1_23_P2_08_CaptureScrubOverlappingIPs_InferredGate_EmptyGolden locks
// the exact Codex reproductions for P0-15, P1-22, P1-23, and P2-08!
func TestCodexP3_P0_15_P1_22_P1_23_P2_08_CaptureScrubOverlappingIPs_InferredGate_EmptyGolden(t *testing.T) {
	// P0-15 exact Codex reproduction: 10.0.0.1 vs 10.0.0.10 + metric-only IP 192.0.2.11 + metric-only serial PRIVATE-SN!
	b := &capture.CaptureBundle{
		SchemaVersion: capture.BundleSchemaVersion,
		Host: capture.HostMetadata{
			Hostname:    "prod-host-1",
			IPAddresses: []string{"10.0.0.1", "10.0.0.10"},
		},
		PCIDevices: []capture.PCIDeviceRecord{{
			BDF: "0000:01:00.0", Vendor: model.VendorNVIDIA, PCIVendorID: "0x10de", PCIDeviceID: "0x2330", PCIClass: "0x030200", NUMANode: 0,
		}},
		Metrics: []capture.CapturedMetric{{
			Name: "DCGM_FI_DEV_GPU_TEMP",
			Labels: map[string]string{
				"host_ip":    "10.0.0.10",
				"peer_ip":    "192.0.2.11",
				"serial":     "PRIVATE-SN",
				"other_host": "10.0.0.1",
			},
			Value: 40,
		}},
	}

	scrubbed, _, err := capture.Scrub(b, "codex-salt")
	if err != nil {
		t.Fatalf("Scrub: %v", err)
	}
	anonIP1 := scrubbed.Host.IPAddresses[0]
	anonIP10 := scrubbed.Host.IPAddresses[1]
	if scrubbed.Metrics[0].Labels["host_ip"] != anonIP10 {
		t.Fatalf("P0-15 REGRESSION: overlapping IP prefix corrupted 10.0.0.10 -> got %q, expected %q (ip1=%q)",
			scrubbed.Metrics[0].Labels["host_ip"], anonIP10, anonIP1)
	}
	if scrubbed.Metrics[0].Labels["other_host"] != anonIP1 {
		t.Fatalf("expected 10.0.0.1 -> %q, got %q", anonIP1, scrubbed.Metrics[0].Labels["other_host"])
	}
	raw, _ := json.Marshal(scrubbed)
	for _, secret := range []string{"192.0.2.11", "PRIVATE-SN", "10.0.0.1", "10.0.0.10", "prod-host-1"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("P0-15 REGRESSION: metric-only/host secret %q leaked into scrubbed output!", secret)
		}
	}

	// P0-15: CaptureFromAgentView MUST NOT falsely set Scrubbed=true!
	candView := capture.CaptureFromAgentView(model.ImmutableView{NodeName: "secret-node"}, "", nil, nil)
	if candView.Scrubbed {
		t.Fatal("P0-15 REGRESSION: CaptureFromAgentView marked unscrubbed bundle as Scrubbed=true!")
	}

	// P1-22: Generate() without SMI evidence MUST refuse fabricated model/32GiB unless AllowInferred=true!
	if _, _, _, err := capture.Generate(scrubbed, "no-smi"); err == nil {
		t.Fatal("P1-22 REGRESSION: Generate() silently fabricated model/32GiB without SMI evidence!")
	}

	// P1-23 exact Codex reproduction: empty `{}` golden MUST FAIL Diff()!
	emptyGolden := &capture.GoldenSnapshot{}
	rep := capture.Diff(emptyGolden, scrubbed)
	if rep.Passed || rep.Errors == 0 {
		t.Fatalf("P1-23 REGRESSION: empty golden `{}` passed Diff(): %+v", rep)
	}

	// P2-08: Prometheus parser must handle commas, braces, and escaped quotes inside label values!
	prom := `dcgm_temp{model="NVIDIA H100, {SXM5 \"rev2\"}",node="n1"} 42.5` + "\n" + `bad_line{a="1"} not_a_number` + "\n"
	parsed := capture.ParsePrometheusMetrics(prom)
	if len(parsed) != 1 || parsed[0].Labels["model"] != `NVIDIA H100, {SXM5 "rev2"}` || parsed[0].Value != 42.5 {
		t.Fatalf("P2-08 REGRESSION: Prometheus parser mishandled quoted label or bad float: %+v", parsed)
	}
}

// TestCodexP3_P2_10_DRAScaleBytesAndInputValidation locks the exact Codex P2-10 reproduction.
func TestCodexP3_P2_10_DRAScaleBytesAndInputValidation(t *testing.T) {
	est, err := scale.EstimateScale(scale.ScaleInput{
		Mode:           scale.ModeDaemonSetDRA,
		NodeCount:      1,
		DevicesPerNode: 256,
		PodsPerNode:    0,
	})
	if err != nil {
		t.Fatalf("EstimateScale: %v", err)
	}
	// 2 slices * 2048 header + 256 devices * 1200 = 4096 + 307200 = 311,296 bytes (NOT 618,496!).
	if est.EstimatedEtcdBytes != 311296 {
		t.Fatalf("P2-10 REGRESSION: expected 311296 DRA etcd bytes for 256 devices, got %d", est.EstimatedEtcdBytes)
	}
	if _, err := scale.EstimateScale(scale.ScaleInput{NodeCount: 1, DevicesPerNode: 8, PodsPerNode: -1}); err == nil {
		t.Fatal("P2-10 REGRESSION: accepted negative PodsPerNode")
	}
	if _, err := scale.EstimateScale(scale.ScaleInput{NodeCount: 1, DevicesPerNode: 8, SyncIntervalSeconds: math.NaN()}); err == nil {
		t.Fatal("P2-10 REGRESSION: accepted NaN SyncIntervalSeconds")
	}
}
