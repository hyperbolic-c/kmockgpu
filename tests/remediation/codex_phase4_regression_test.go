package remediation_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/console"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/presets"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

type stubReg struct{}

func (stubReg) Register(_ context.Context, _ l1.KubeletRegistration) error { return nil }

type stubProbe struct{}

func (stubProbe) RuntimeKind() string           { return "containerd" }
func (stubProbe) ContainerdVersion() string     { return "2.4.3" }
func (stubProbe) NRISocketAvailable() bool      { return false }
func (stubProbe) KubeletSockAvailable() bool    { return true }
func (stubProbe) KernelVersion() string         { return "6.8.0" }
func (stubProbe) OverlayFSAvailable() bool      { return true }
func (stubProbe) HasCapMknod() bool             { return true }
func (stubProbe) SELinuxMode() string           { return "disabled" }
func (stubProbe) TopologyManagerPolicy() string { return "none" }
func (stubProbe) CPUManagerPolicy() string      { return "none" }

func buildTestNVProfile(t *testing.T, name string, count int) *v1alpha1.MockNodeProfile {
	t.Helper()
	p := &v1alpha1.MockNodeProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindProfile,
		Metadata:   v1alpha1.ObjectMeta{Name: name},
		Spec: v1alpha1.NodeProfileSpec{
			AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{
				{
					Name:     "nv-pool",
					Vendor:   model.VendorNVIDIA,
					Fidelity: ownership.FidelityL1,
					Model:    "NVIDIA-A100-SXM4-80GB",
					Count:    count,
					OwnershipPlan: ownership.OwnershipPlan{
						Resources: []ownership.ResourceOwnership{
							{ResourceName: "nvidia.com/gpu", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
						},
						MetricsPublisher: ownership.PublisherKmockGPU,
						HardwareSurfaces: ownership.PublisherDisabled,
					},
					Resources: v1alpha1.GroupResourcesSpec{
						Physical: v1alpha1.PhysicalResourceSpec{MemoryBytes: 80 * 1024 * 1024 * 1024},
					},
				},
			},
		},
	}
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		t.Fatalf("profile invalid: %v", err)
	}
	return p
}

func newRemediationConsole(t *testing.T, cfgModifier func(*console.Config)) (*console.Server, *k8sfake.Clientset, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	cs := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		controller.GVRMockAcceleratorProfile: "MockAcceleratorProfileList",
		controller.GVRMockNodePool:           "MockNodePoolList",
		controller.GVRMockFaultPolicy:        "MockFaultPolicyList",
	})
	cfg := console.Config{
		Store:          console.NewKubeStore(cs, dyn, "kmockgpu-system", "rel-rem"),
		Namespace:      "kmockgpu-system",
		AuthMode:       console.AuthModeNone,
		AllowAnonymous: true,
		UIMode:         "disabled",
	}
	if cfgModifier != nil {
		cfgModifier(&cfg)
	}
	srv, err := console.NewServer(cfg)
	if err != nil {
		t.Fatalf("console.NewServer: %v", err)
	}
	return srv, cs, dyn
}

// P0-03: BeginDrainForReload atomically closes admission so concurrent HAMi/DRA commits are rejected with ErrAgentDraining.
func TestCodexPhase4_P0_03_AtomicDrainGateRejectsConcurrentAllocates(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km-p003-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-drain-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		Profile:         buildTestNVProfile(t, "nv-2x", 2),
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		Registrar:       stubReg{},
		NodeProbe:       stubProbe{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	blockers, ok := na.BeginDrainForReload()
	if !ok || len(blockers) != 0 {
		t.Fatalf("expected BeginDrainForReload to succeed with 0 blockers, got ok=%v blockers=%v", ok, blockers)
	}

	devUID := na.CurrentView().Groups["nv-pool"].Devices[0].Identity.UID
	_, err = na.CommitHAMiAllocationSet(ctx, &model.AllocationSet{
		UID:           "aset-late",
		NodeName:      "worker-drain-1",
		PodUID:        "pod-late",
		Namespace:     "default",
		PodName:       "late-pod",
		ContainerName: "c",
		Phase:         model.AllocationPhaseRunning,
		Entries:       []model.AllocationEntry{{Vendor: model.VendorNVIDIA, ResourceName: "nvidia.com/gpu", DeviceUID: devUID}},
	})
	if !errors.Is(err, agent.ErrAgentDraining) {
		t.Fatalf("expected ErrAgentDraining while draining, got %v", err)
	}

	_, err = na.CommitDRAAllocation(ctx, model.AllocationSet{UID: "dra-late"})
	if !errors.Is(err, agent.ErrAgentDraining) {
		t.Fatalf("expected ErrAgentDraining on CommitDRAAllocation, got %v", err)
	}
}

// P0-04: Collision-free hashed per-node names & strict ownership check against foreign/GitOps CRDs.
func TestCodexPhase4_P0_04_PerNodeHashNamingNoCollisionAndOwnershipGuard(t *testing.T) {
	if console.PerNodePoolName("worker.a") == console.PerNodePoolName("worker-a") {
		t.Fatalf("worker.a and worker-a collided: %s", console.PerNodePoolName("worker.a"))
	}
	longA := strings.Repeat("a", 50) + "-1"
	longB := strings.Repeat("a", 50) + "-2"
	if console.PerNodePoolName(longA) == console.PerNodePoolName(longB) {
		t.Fatalf("long prefix node names collided: %s", console.PerNodePoolName(longA))
	}
	if len(console.PerNodeProfileName(longA)) > 63 {
		t.Fatalf("per-node profile name exceeded 63 chars: %d (%s)", len(console.PerNodeProfileName(longA)), console.PerNodeProfileName(longA))
	}

	// Pre-seed a foreign/GitOps pool with the exact per-node pool name -> PUT & DELETE MUST return 409 Conflict!
	srv, cs, dyn := newRemediationConsole(t, nil)
	ctx := context.Background()
	_, _ = cs.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-x", Labels: map[string]string{"kubernetes.io/hostname": "worker-x"}},
	}, metav1.CreateOptions{})
	stRaw, _ := json.Marshal(agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-x",
		Phase:         agent.AgentPhaseIdle,
		UpdatedAt:     time.Now().UTC(),
		HeartbeatAt:   time.Now().UTC(),
		Capabilities:  agent.NodeCapabilitiesSnapshot{L1Supported: true},
	})
	_, _ = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-x"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   "worker-x",
			},
		},
		Data: map[string]string{"status.json": string(stRaw)},
	}, metav1.CreateOptions{})

	store := console.NewKubeStore(cs, dyn, "kmockgpu-system", "rel-rem")
	_, err := store.CreateNodePool(ctx, &v1alpha1.MockNodePool{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindNodePool,
		Metadata:   v1alpha1.ObjectMeta{Name: console.PerNodePoolName("worker-x"), Labels: map[string]string{"managed-by": "argocd"}},
		Spec:       v1alpha1.MockNodePoolSpec{ProfileRef: "ext-prof", NodeSelector: map[string]string{"env": "prod"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-x/gpu-config",
		strings.NewReader(`{"groups":[{"presetID":"nvidia-a100-80g","count":2,"mode":"whole-card","fidelity":"l1"}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict refusing to hijack GitOps pool, got %d", resp.StatusCode)
	}

	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/nodes/worker-x/gpu-config", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict refusing to delete GitOps pool, got %d", delResp.StatusCode)
	}
}

// P0-05: Safe Pod drain skips DRA synthetic claim names and mismatched UIDs, evicting ONLY verified live Pods.
func TestCodexPhase4_P0_05_SafeDrainVerifiesLiveUIDNodeAndSkipsDRAClaim(t *testing.T) {
	srv, cs, _ := newRemediationConsole(t, func(cfg *console.Config) { cfg.AllowPodDrain = true })
	ctx := context.Background()

	// Real Pod 1: matches UID & nodeName -> MUST be evicted.
	_, _ = cs.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-pod-real", Namespace: "default", UID: types.UID("uid-real-1")},
		Spec:       corev1.PodSpec{NodeName: "worker-drain"},
	}, metav1.CreateOptions{})
	// Recreated Pod 2: same name as stale allocation, DIFFERENT UID -> MUST be skipped!
	_, _ = cs.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "recreated-pod", Namespace: "default", UID: types.UID("uid-new-recreated")},
		Spec:       corev1.PodSpec{NodeName: "worker-drain"},
	}, metav1.CreateOptions{})
	// Unrelated Pod 3 sharing the name of a DRA ResourceClaim -> MUST be skipped!
	_, _ = cs.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "my-dra-claim", Namespace: "default", UID: types.UID("uid-unrelated-pod")},
		Spec:       corev1.PodSpec{NodeName: "worker-drain"},
	}, metav1.CreateOptions{})

	stRaw, _ := json.Marshal(agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-drain",
		Phase:         agent.AgentPhaseActive,
		UpdatedAt:     time.Now().UTC(),
		HeartbeatAt:   time.Now().UTC(),
		Allocations: []agent.AllocationStatusSnapshot{
			{SetUID: "s1", PodUID: "uid-real-1", Namespace: "default", PodName: "gpu-pod-real", ContainerName: "c", Source: model.AllocationSourceDevicePlugin, Phase: model.AllocationPhaseRunning},
			{SetUID: "s2", PodUID: "uid-old-deleted", Namespace: "default", PodName: "recreated-pod", ContainerName: "c", Source: model.AllocationSourceDevicePlugin, Phase: model.AllocationPhaseRunning},
			{SetUID: "s3", PodUID: "dra-claim-uid", Namespace: "default", PodName: "my-dra-claim", ContainerName: "c", Source: model.AllocationSourceDRA, Phase: model.AllocationPhaseRunning},
		},
	})
	_, _ = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-drain"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   "worker-drain",
			},
		},
		Data: map[string]string{"status.json": string(stRaw)},
	}, metav1.CreateOptions{})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/api/v1/nodes/worker-drain/drain-mock-pods", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Data struct {
			EvictedPods []string            `json:"evictedPods"`
			SkippedPods []map[string]string `json:"skippedPods"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 drain response, got %d", resp.StatusCode)
	}
	if len(out.Data.EvictedPods) != 1 || out.Data.EvictedPods[0] != "default/gpu-pod-real" {
		t.Fatalf("expected ONLY default/gpu-pod-real evicted, got %+v", out.Data.EvictedPods)
	}
	if len(out.Data.SkippedPods) != 2 {
		t.Fatalf("expected 2 skipped entries (DRA claim + UID-mismatched recreated Pod), got %+v", out.Data.SkippedPods)
	}
}

// P0-06 & P1-23: Reject spoofed status ConfigMap impersonating another node, and mark stale heartbeats Offline.
func TestCodexPhase4_P0_06_StatusImpersonationRejectedAndStaleHeartbeatOffline(t *testing.T) {
	srv, cs, _ := newRemediationConsole(t, func(cfg *console.Config) {
		cfg.StatusStaleThreshold = 60 * time.Second
	})
	ctx := context.Background()
	for _, n := range []string{"worker-victim", "worker-evil", "worker-stale"} {
		_, _ = cs.CoreV1().Nodes().Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: n, Labels: map[string]string{"kubernetes.io/hostname": n}},
		}, metav1.CreateOptions{})
	}
	// Evil node writes its own ConfigMap name, but JSON nodeName claims "worker-victim"!
	spoofRaw, _ := json.Marshal(agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-victim",
		Phase:         agent.AgentPhaseActive,
		UpdatedAt:     time.Now().UTC(),
		HeartbeatAt:   time.Now().UTC(),
	})
	_, _ = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-evil"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   "worker-evil",
			},
		},
		Data: map[string]string{"status.json": string(spoofRaw)},
	}, metav1.CreateOptions{})

	// Stale node has heartbeat 10 minutes in the past -> MUST be classified Offline!
	staleRaw, _ := json.Marshal(agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-stale",
		Phase:         agent.AgentPhaseActive,
		UpdatedAt:     time.Now().UTC().Add(-10 * time.Minute),
		HeartbeatAt:   time.Now().UTC().Add(-10 * time.Minute),
	})
	_, _ = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-stale"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   "worker-stale",
			},
		},
		Data: map[string]string{"status.json": string(staleRaw)},
	}, metav1.CreateOptions{})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/nodes")
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Data []console.NodeDetail `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&env)
	resp.Body.Close()

	for _, n := range env.Data {
		if n.Name == "worker-victim" && n.AgentOnline {
			t.Fatal("spoofed status from worker-evil MUST NOT mark worker-victim online!")
		}
		if n.Name == "worker-stale" && (n.AgentOnline || n.Phase != "Offline") {
			t.Fatalf("stale heartbeat node MUST be Offline, got online=%v phase=%q", n.AgentOnline, n.Phase)
		}
	}
}

// P0-07: Extreme memory size in HAMi profile fast-rejects without unbounded slice allocation or overflow.
func TestCodexPhase4_P0_07_PreflightCheckedOverflowFastRejectNoOOM(t *testing.T) {
	prof := &v1alpha1.MockNodeProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindProfile,
		Metadata:   v1alpha1.ObjectMeta{Name: "dos-profile"},
		Spec: v1alpha1.NodeProfileSpec{
			AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{
				{
					Name:     "huge-ascend",
					Vendor:   model.VendorAscend,
					Fidelity: ownership.FidelityL1,
					Model:    "Ascend910B4",
					Count:    1000,
					HAMi:     &v1alpha1.HAMiGroupSpec{Enabled: true, CompatibilityVersion: "v2.11.1", NodePartitionMode: "hami-vnpu-core"},
					OwnershipPlan: ownership.OwnershipPlan{
						Resources: []ownership.ResourceOwnership{
							{ResourceName: "huawei.com/Ascend910B4", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
							{ResourceName: "huawei.com/Ascend910B4-memory", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
						},
						MetricsPublisher: ownership.PublisherKmockGPU,
						HardwareSurfaces: ownership.PublisherDisabled,
					},
					Resources: v1alpha1.GroupResourcesSpec{
						Physical:     v1alpha1.PhysicalResourceSpec{MemoryBytes: 1 << 50}, // 1 PiB per card!
						Registration: v1alpha1.RegistrationResourceSpec{MemoryFactor: 1, MaxListAndWatchBytes: l1.DefaultSafeListAndWatchBudget},
					},
				},
			},
		},
	}
	start := time.Now()
	_, _, err := console.EstimateProfileWorstCaseProtoBytes(prof)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected extreme 1000x1PiB Ascend HAMi profile to fail budget fast-reject")
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected fast-reject without allocation (<200ms), took %s", elapsed)
	}
}

// P0-08: Dynamic external-plugin discovery must NOT suppress conflicting resources using the proposed profile.
func TestCodexPhase4_P0_08_ExternalPluginNotSuppressedByProposedProfile(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km-p008-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	lm, err := agent.NewLifecycleManager(agent.Config{
		NodeName:        "worker-ext-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		Registrar:       stubReg{},
		NodeProbe:       stubProbe{},
	}, agent.LifecycleOptions{
		AllowIdle: true,
		DiscoverExternal: func(_ context.Context, kmockOwned map[string]bool) []ownership.ObservedExternalPlugin {
			// Real node already has an external nvidia.com/gpu plugin!
			if kmockOwned["nvidia.com/gpu"] {
				return nil
			}
			return []ownership.ObservedExternalPlugin{{ResourceName: "nvidia.com/gpu", Source: "node-status-capacity"}}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	prof := buildTestNVProfile(t, "nv-conflict", 2)
	raw, _ := yaml.Marshal(prof)
	err = lm.ReconcileProfile(ctx, &agent.ProfileEnvelope{
		Name:        "nv-conflict",
		ProfileHash: agent.ComputeProfileHash(raw),
		Profile:     prof,
	})
	if err == nil || !strings.Contains(err.Error(), "ownership conflict") {
		t.Fatalf("expected E02 ownership conflict against pre-existing external nvidia.com/gpu plugin, got %v", err)
	}
}

// P0-09: Long Kind node name ("kmockgpu-phase4-e2e-control-plane") produces <= 63 char K8s Node label + full annotation!
func TestCodexPhase4_P0_09_LongKindNodeNameBoundedLabelUnder63Chars(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km-p009-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	longNode := "kmockgpu-phase4-e2e-control-plane"
	longRenderedName := "node-" + longNode + "-" + longNode // 72 chars!
	metaClient := agent.NewMemoryNodeMetadataClient(nil, nil)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        longNode,
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		Profile:         buildTestNVProfile(t, longRenderedName, 2),
		MetadataClient:  metaClient,
		Registrar:       stubReg{},
		NodeProbe:       stubProbe{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start with 72-char profile name failed: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	lbl := metaClient.Labels["kmockgpu.io/profile"]
	if len(lbl) == 0 || len(lbl) > 63 {
		t.Fatalf("kmockgpu.io/profile label must be in [1,63] chars, got len=%d (%q)", len(lbl), lbl)
	}
	if metaClient.Annotations["kmockgpu.io/profile-name"] != longRenderedName {
		t.Fatalf("expected full profile name in annotation, got %q", metaClient.Annotations["kmockgpu.io/profile-name"])
	}
}

type failingRevokeMetaClient struct {
	*agent.MemoryNodeMetadataClient
	failRemove atomic.Bool
}

func (f *failingRevokeMetaClient) RemoveManagedMetadata(ctx context.Context, nodeName string, lKeys, aKeys []string) error {
	if f.failRemove.Load() {
		return errors.New("simulated API error during metadata revoke")
	}
	return f.MemoryNodeMetadataClient.RemoveManagedMetadata(ctx, nodeName, lKeys, aKeys)
}

// P0-10: Failed revocation retains retiring agent handle and retries cleanup before allowing Idle!
func TestCodexPhase4_P0_10_FailedRevocationRetainsRetiringHandle(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km-p010-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	mc := &failingRevokeMetaClient{MemoryNodeMetadataClient: agent.NewMemoryNodeMetadataClient(nil, nil)}
	lm, err := agent.NewLifecycleManager(agent.Config{
		NodeName:        "worker-ret-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		MetadataClient:  mc,
		Registrar:       stubReg{},
		NodeProbe:       stubProbe{},
	}, agent.LifecycleOptions{AllowIdle: true})
	if err != nil {
		t.Fatal(err)
	}

	prof := buildTestNVProfile(t, "nv-ret-2x", 2)
	raw, _ := yaml.Marshal(prof)
	if err := lm.ReconcileProfile(ctx, &agent.ProfileEnvelope{Name: "nv-ret-2x", ProfileHash: agent.ComputeProfileHash(raw), Profile: prof}); err != nil {
		t.Fatal(err)
	}

	// Simulate Uninstall failure during Active -> Idle.
	mc.failRemove.Store(true)
	if err := lm.ReconcileProfile(ctx, nil); err == nil {
		t.Fatal("expected error when metadata revoke fails")
	}
	if lm.Phase() != agent.AgentPhaseError {
		t.Fatalf("expected Error phase while cleanup pending, got %q", lm.Phase())
	}
	// Second attempt while API still failing MUST NOT report Idle!
	if err := lm.ReconcileProfile(ctx, nil); err == nil || lm.Phase() == agent.AgentPhaseIdle {
		t.Fatalf("retiring agent MUST NOT transition to Idle before cleanup succeeds: err=%v phase=%q", err, lm.Phase())
	}

	// API recovers -> retry completes cleanup and cleanly enters Idle with 0 remaining labels!
	mc.failRemove.Store(false)
	if err := lm.ReconcileProfile(ctx, nil); err != nil {
		t.Fatalf("expected cleanup retry to succeed, got %v", err)
	}
	if lm.Phase() != agent.AgentPhaseIdle || len(mc.Labels) != 0 {
		t.Fatalf("expected clean Idle with 0 labels after retry, got phase=%q labels=%v", lm.Phase(), mc.Labels)
	}
}

// P1-06a (multi-replica cookie key), P1-06c (CSRF), P1-20 (external CRD protection), P1-12 (override persistence).
func TestCodexPhase4_P1_SharedCookieKey_CSRF_ExternalCRDProtection_AndOverridePersistence(t *testing.T) {
	// 1. Two independent Console instances with the same CookieSigningKey accept each other's session cookies!
	srvA, csA, dynA := newRemediationConsole(t, func(cfg *console.Config) {
		cfg.AuthMode = console.AuthModeToken
		cfg.AuthToken = "tok-shared"
		cfg.CookieSigningKey = "shared-hmac-key-01"
		cfg.AllowAnonymous = false
	})
	srvB, err := console.NewServer(console.Config{
		Store:            console.NewKubeStore(csA, dynA, "kmockgpu-system", "rel-rem"),
		Namespace:        "kmockgpu-system",
		AuthMode:         console.AuthModeToken,
		AuthToken:        "tok-shared",
		CookieSigningKey: "shared-hmac-key-01",
		UIMode:           "disabled",
	})
	if err != nil {
		t.Fatal(err)
	}
	tsA := httptest.NewServer(srvA.Handler())
	tsB := httptest.NewServer(srvB.Handler())
	defer tsA.Close()
	defer tsB.Close()

	loginResp, err := http.Post(tsA.URL+"/api/v1/auth/login", "application/json", strings.NewReader(`{"token":"tok-shared"}`))
	if err != nil {
		t.Fatal(err)
	}
	cookies := loginResp.Cookies()
	loginResp.Body.Close()
	if len(cookies) == 0 {
		t.Fatal("expected login cookie from replica A")
	}

	// Use replica A's cookie against replica B GET -> 200!
	reqB, _ := http.NewRequest(http.MethodGet, tsB.URL+"/api/v1/nodes", nil)
	reqB.AddCookie(cookies[0])
	respB, err := http.DefaultClient.Do(reqB)
	if err != nil {
		t.Fatal(err)
	}
	respB.Body.Close()
	if respB.StatusCode != http.StatusOK {
		t.Fatalf("expected replica B to accept shared-key session cookie, got %d", respB.StatusCode)
	}

	// Cookie-authenticated mutation WITHOUT X-Requested-With / Origin MUST be rejected with 403 CSRF!
	csrfReq, _ := http.NewRequest(http.MethodPost, tsB.URL+"/api/v1/fault-policies", strings.NewReader(`{}`))
	csrfReq.Header.Set("Content-Type", "application/json")
	csrfReq.AddCookie(cookies[0])
	csrfResp, err := http.DefaultClient.Do(csrfReq)
	if err != nil {
		t.Fatal(err)
	}
	csrfResp.Body.Close()
	if csrfResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 CSRF_REJECTED for cookie mutation without X-Requested-With/Origin, got %d", csrfResp.StatusCode)
	}

	// 2. External CRD protection (P1-20): kubectl-created FaultPolicy cannot be deleted without ?adopt=true!
	store := console.NewKubeStore(csA, dynA, "kmockgpu-system", "rel-rem")
	_, err = store.CreateFaultPolicy(context.Background(), &v1alpha1.MockFaultPolicy{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindFaultPolicy,
		Metadata:   v1alpha1.ObjectMeta{Name: "gitops-fault", Labels: map[string]string{"app": "external"}},
		Spec: v1alpha1.MockFaultPolicySpec{
			Enabled:        true,
			NodeNames:      []string{"w1"},
			DeviceSelector: v1alpha1.FaultDeviceSelector{Vendor: model.VendorNVIDIA},
			FaultType:      "device_lost",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	delExt, _ := http.NewRequest(http.MethodDelete, tsA.URL+"/api/v1/fault-policies/gitops-fault", nil)
	delExt.Header.Set("Authorization", "Bearer tok-shared")
	delExtResp, err := http.DefaultClient.Do(delExt)
	if err != nil {
		t.Fatal(err)
	}
	delExtResp.Body.Close()
	if delExtResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 EXTERNAL_RESOURCE_PROTECTED deleting external CRD without ?adopt=true, got %d", delExtResp.StatusCode)
	}

	// 3. P1-12: Persisted console override Source survives restart & never wipes manual override on SAME device UID!
	ovDir, err := os.MkdirTemp("/tmp", "km-p112-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(ovDir)
	ovStore, err := state.NewOverridesStore(filepath.Join(ovDir, "overrides.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	tempManual := int64(75000)
	_, err = ovStore.Upsert(state.DeviceTelemetryOverride{
		OperationID:       "manual-1",
		Source:            "manual",
		DeviceUID:         "dev-same",
		TemperatureMilliC: &tempManual,
	}, 0, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	deleted, _, err := ovStore.DeleteIfSource("dev-same", "console", time.Now().UTC())
	if err != nil || deleted {
		t.Fatalf("DeleteIfSource(console) MUST NOT delete manual override on same UID: deleted=%v err=%v", deleted, err)
	}
}

// Regression: Console runs with readOnlyRootFilesystem: true; preflight worst-case proto projection MUST
// perform zero disk I/O across ALL 4 vendors even when TMPDIR is unwritable / non-existent.
func TestPhase4_ReadOnlyRootFS_PreflightProjectionZeroDiskIO(t *testing.T) {
	t.Setenv("TMPDIR", "/nonexistent-readonly-fs/tmp")
	cases := []presets.GroupBuildRequest{
		{PresetID: "nvidia-a100-80g", Count: 2, Mode: presets.ModeWholeCard, Fidelity: ownership.FidelityL1},
		{PresetID: "ascend-910b4-32g", Count: 4, Mode: presets.ModeHAMi, Fidelity: ownership.FidelityL1},
		{PresetID: "metax-c500-64g", Count: 2, Mode: presets.ModeHAMi, Fidelity: ownership.FidelityL1},
		{PresetID: "kunlun-r200-32g", Count: 2, Mode: presets.ModeHAMi, Fidelity: ownership.FidelityL1},
	}
	for _, tc := range cases {
		grp, err := presets.BuildAcceleratorGroup(tc)
		if err != nil {
			t.Fatalf("BuildAcceleratorGroup(%s): %v", tc.PresetID, err)
		}
		prof := &v1alpha1.MockNodeProfile{
			APIVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindProfile,
			Metadata:   v1alpha1.ObjectMeta{Name: "ro-fs-" + tc.PresetID},
			Spec: v1alpha1.NodeProfileSpec{
				AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{grp},
			},
		}
		prof.ApplyDefaults()
		sz, limit, err := console.EstimateProfileWorstCaseProtoBytes(prof)
		if err != nil {
			t.Fatalf("EstimateProfileWorstCaseProtoBytes(%s) failed under unwritable TMPDIR: %v", tc.PresetID, err)
		}
		if sz <= 0 || sz > limit {
			t.Fatalf("unexpected projected size %d (limit %d) for %s", sz, limit, tc.PresetID)
		}
	}
}

// Codex P0-2: Adding duplicate preset groups on the same node MUST terminate immediately with unique group names.
func TestCodexPhase4_P0_02_DuplicatePresetGroupsNoHang(t *testing.T) {
	ctx := context.Background()
	cs := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "worker-dup",
			Labels: map[string]string{"kubernetes.io/hostname": "worker-dup"},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	})
	stRaw, _ := json.Marshal(agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-dup",
		Phase:         agent.AgentPhaseIdle,
		UpdatedAt:     time.Now().UTC(),
		HeartbeatAt:   time.Now().UTC(),
		Capabilities:  agent.NodeCapabilitiesSnapshot{L1Supported: true},
	})
	_, _ = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-dup"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   "worker-dup",
			},
		},
		Data: map[string]string{"status.json": string(stRaw)},
	}, metav1.CreateOptions{})

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		controller.GVRMockAcceleratorProfile: "MockAcceleratorProfileList",
		controller.GVRMockNodePool:           "MockNodePoolList",
		controller.GVRMockFaultPolicy:        "MockFaultPolicyList",
	})
	store := console.NewKubeStore(cs, dyn, "kmockgpu-system", "")
	srv, err := console.NewServer(console.Config{
		Namespace:      "kmockgpu-system",
		AuthMode:       console.AuthModeNone,
		AllowAnonymous: true,
		UIMode:         "disabled",
		Store:          store,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Submit 3 identical Ascend presets (triggers duplicate baseName deduplication).
	payload := `{"groups":[
		{"presetID":"ascend-910b4-32g","count":2,"mode":"whole-card","fidelity":"l1"},
		{"presetID":"ascend-910b4-32g","count":2,"mode":"whole-card","fidelity":"l1"},
		{"presetID":"ascend-910b4-32g","count":2,"mode":"whole-card","fidelity":"l1"}
	]}`
	client := &http.Client{Timeout: 3 * time.Second}
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-dup/gpu-config?dryRun=true", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("duplicate preset dryRun hung or failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for duplicate preset dryRun, got %d", resp.StatusCode)
	}
	var env struct {
		Data console.PreflightResult `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatal(err)
	}
	// Note: 3 groups publishing the same whole-card resource triggers ownership overlap in schema check (422),
	// or if distinct vendors/modes, passes — in ALL cases it MUST terminate promptly without infinite loop!
	if len(env.Data.Checks) == 0 {
		t.Fatal("expected preflight checks to be populated")
	}
}
