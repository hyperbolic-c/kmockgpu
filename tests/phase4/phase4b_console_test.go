package phase4_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/console"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/presets"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

func newTestConsoleServer(t *testing.T, authMode console.AuthMode, token string, allowAnon bool) (*console.Server, *k8sfake.Clientset, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	cs := k8sfake.NewSimpleClientset()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		controller.GVRMockAcceleratorProfile: "MockAcceleratorProfileList",
		controller.GVRMockNodePool:           "MockNodePoolList",
		controller.GVRMockFaultPolicy:        "MockFaultPolicyList",
	})

	store := console.NewKubeStore(cs, dyn, "kmockgpu-system", "rel-4b")
	srv, err := console.NewServer(console.Config{
		Store:          store,
		Namespace:      "kmockgpu-system",
		AuthMode:       authMode,
		AuthToken:      token,
		AllowAnonymous: allowAnon,
		AllowPodDrain:  false,
		UIMode:         "disabled",
		Version:        "v0.2.0-test",
	})
	if err != nil {
		t.Fatalf("console.NewServer: %v", err)
	}
	return srv, cs, dyn
}

func seedTestNodeAndStatus(t *testing.T, cs *k8sfake.Clientset, nodeName string, labels map[string]string, st agent.NodeStatusDoc) {
	t.Helper()
	ctx := context.Background()
	if labels == nil {
		labels = map[string]string{}
	}
	labels["kubernetes.io/hostname"] = nodeName
	_, err := cs.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   nodeName,
			Labels: labels,
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create node %s: %v", nodeName, err)
	}
	upsertTestNodeStatus(t, cs, nodeName, st)
}

func upsertTestNodeStatus(t *testing.T, cs *k8sfake.Clientset, nodeName string, st agent.NodeStatusDoc) {
	t.Helper()
	ctx := context.Background()
	st.NodeName = nodeName
	if st.SchemaVersion == "" {
		st.SchemaVersion = "v1alpha1"
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	if st.HeartbeatAt.IsZero() {
		st.HeartbeatAt = st.UpdatedAt
	}
	raw, _ := json.Marshal(st)
	cmName := controller.NodeStatusConfigMapName(nodeName)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cmName,
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-agent",
				"kmockgpu.io/resource-kind": controller.NodeStatusKindValue,
				"kmockgpu.io/target-node":   nodeName,
			},
		},
		Data: map[string]string{"status.json": string(raw)},
	}
	if _, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, cmName, metav1.GetOptions{}); err == nil {
		if _, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update status cm: %v", err)
		}
		return
	}
	if _, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create status cm: %v", err)
	}
}

func TestPhase4B_PresetCatalogAllPresetsValidAndWithinProtoBudget(t *testing.T) {
	all := presets.List()
	if len(all) < 7 {
		t.Fatalf("expected at least 7 built-in presets across 4 vendors, got %d", len(all))
	}

	vendorsSeen := make(map[model.VendorID]bool)
	for _, p := range all {
		vendorsSeen[p.Vendor] = true
		for _, mode := range []presets.AllocationMode{presets.ModeWholeCard, presets.ModeHAMi, presets.ModeDRA} {
			g, err := presets.BuildAcceleratorGroup(presets.GroupBuildRequest{
				PresetID: p.ID,
				Count:    4,
				Mode:     mode,
				Fidelity: ownership.FidelityL1,
			})
			if err != nil {
				t.Fatalf("BuildAcceleratorGroup(%s, %s) failed: %v", p.ID, mode, err)
			}
			prof := &v1alpha1.MockNodeProfile{
				APIVersion: v1alpha1.APIVersion,
				Kind:       v1alpha1.KindProfile,
				Metadata:   v1alpha1.ObjectMeta{Name: "test-" + p.ID + "-" + string(mode)},
				Spec: v1alpha1.NodeProfileSpec{
					AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{g},
				},
			}
			prof.ApplyDefaults()
			if err := prof.Validate(); err != nil {
				t.Fatalf("preset %s mode=%s failed strict Validate(): %v", p.ID, mode, err)
			}
			// Verify ACTUAL worst-case ListAndWatch proto.Size via runtime vendor projection stays <= 3 MiB (Codex P1-21, P1-22)!
			maxBytes, limitBytes, berr := console.EstimateProfileWorstCaseProtoBytes(prof)
			if berr != nil {
				t.Fatalf("preset %s mode=%s FAILED worst-case proto budget check (%d > %d): %v", p.ID, mode, maxBytes, limitBytes, berr)
			}
			if mode == presets.ModeHAMi && p.Vendor == model.VendorAscend {
				if g.Resources.Registration.MemoryFactor < 2 {
					t.Fatalf("expected Ascend 4x32GiB HAMi preset to auto-select memoryFactor >= 2, got %d", g.Resources.Registration.MemoryFactor)
				}
			}
		}
	}
	for _, v := range []model.VendorID{model.VendorNVIDIA, model.VendorAscend, model.VendorMetaX, model.VendorKunlunXin} {
		if !vendorsSeen[v] {
			t.Fatalf("missing preset for vendor %q", v)
		}
	}
}

func TestPhase4B_AuthTokenCookieAndFailClosedNone(t *testing.T) {
	// 1. AuthModeNone without explicit AllowAnonymous=true MUST fail closed!
	cs := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	_, err := console.NewServer(console.Config{
		Store:          console.NewKubeStore(cs, dyn, "kmockgpu-system", ""),
		Namespace:      "kmockgpu-system",
		AuthMode:       console.AuthModeNone,
		AllowAnonymous: false,
	})
	if err == nil {
		t.Fatal("expected NewServer to fail closed when authMode=none without AllowAnonymous=true")
	}

	// 2. Token mode enforces auth on /api/v1/* and supports Bearer + HttpOnly login cookie.
	srv, _, _ := newTestConsoleServer(t, console.AuthModeToken, "super-secret-token-4b", false)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Unauthenticated API call -> 401
	resp, err := http.Get(ts.URL + "/api/v1/nodes")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /api/v1/nodes, got %d", resp.StatusCode)
	}

	// Healthz remains unauthenticated -> 200
	resp, err = http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for /healthz, got %d", resp.StatusCode)
	}

	// Wrong Bearer token -> 401
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong bearer token, got %d", resp.StatusCode)
	}

	// Correct Bearer token -> 200
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/api/v1/nodes", nil)
	req.Header.Set("Authorization", "Bearer super-secret-token-4b")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for valid bearer token, got %d", resp.StatusCode)
	}

	// Login endpoint exchanges token for HttpOnly SameSite=Strict cookie.
	loginBody := `{"token":"super-secret-token-4b"}`
	resp, err = http.Post(ts.URL+"/api/v1/auth/login", "application/json", strings.NewReader(loginBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on login, got %d", resp.StatusCode)
	}
	cookies := resp.Cookies()
	if len(cookies) == 0 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode {
		t.Fatalf("expected HttpOnly SameSite=Strict session cookie, got %+v", cookies)
	}

	// Cookie grants access to protected API.
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/api/v1/overview", nil)
	req.AddCookie(cookies[0])
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with session cookie, got %d", resp.StatusCode)
	}
}

func TestPhase4B_NodeGPUConfigDryRunConflictBlockingAndDelete(t *testing.T) {
	srv, cs, _ := newTestConsoleServer(t, console.AuthModeNone, "", true)
	seedTestNodeAndStatus(t, cs, "worker-1", map[string]string{"role": "gpu-sim"}, agent.NodeStatusDoc{
		Phase: agent.AgentPhaseIdle,
		Capabilities: agent.NodeCapabilitiesSnapshot{
			RuntimeKind:    "k3s-containerd",
			NRIAvailable:   false,
			L1Supported:    true,
			L2Supported:    false,
			L2RejectReason: "NRI socket unavailable",
			DRAEnabled:     true,
		},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. DryRun with L2 on non-NRI node MUST fail capability preflight!
	l2Req := `{
		"groups": [{"presetID": "nvidia-a100-80g", "count": 2, "mode": "whole-card", "fidelity": "l2"}]
	}`
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-1/gpu-config?dryRun=true", strings.NewReader(l2Req))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var dryRes struct {
		Data console.PreflightResult `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&dryRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dryRun should return 200 with preflight report, got %d", resp.StatusCode)
	}
	if dryRes.Data.OK {
		t.Fatalf("expected dryRun preflight to fail for L2 on non-NRI node: %+v", dryRes.Data)
	}

	// 2. Apply valid 4x NVIDIA A100 L1 to worker-1 -> 200 OK, creates managed Profile + 1:1 Pool!
	l1Req := `{
		"groups": [{"presetID": "nvidia-a100-80g", "count": 4, "mode": "whole-card", "fidelity": "l1"}]
	}`
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-1/gpu-config", strings.NewReader(l1Req))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 applying valid L1 GPU config, got %d", resp.StatusCode)
	}

	// Verify GET /api/v1/nodes shows worker-1 bound to per-node pool.
	resp, err = http.Get(ts.URL + "/api/v1/nodes/worker-1")
	if err != nil {
		t.Fatal(err)
	}
	var nodeDetail struct {
		Data console.NodeDetail `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&nodeDetail)
	resp.Body.Close()
	if nodeDetail.Data.PoolName != console.PerNodePoolName("worker-1") || nodeDetail.Data.BindingMode != "per-node" {
		t.Fatalf("expected worker-1 bound to per-node pool %s, got pool=%q mode=%q",
			console.PerNodePoolName("worker-1"), nodeDetail.Data.PoolName, nodeDetail.Data.BindingMode)
	}

	// 3. Creating an overlapping MockNodePool matching role=gpu-sim MUST be rejected with 409 Conflict!
	overlapPool := `{
		"apiVersion": "kmockgpu.io/v1alpha1",
		"kind": "MockNodePool",
		"metadata": {"name": "overlapping-pool"},
		"spec": {"profileRef": "` + console.PerNodeProfileName("worker-1") + `", "nodeSelector": {"role": "gpu-sim"}}
	}`
	resp, err = http.Post(ts.URL+"/api/v1/node-pools", "application/json", strings.NewReader(overlapPool))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for overlapping MockNodePool, got %d", resp.StatusCode)
	}

	// 4. Simulate active GPU Pod allocation on worker-1 -> DELETE /gpu-config MUST return 409 with blockingPods!
	upsertTestNodeStatus(t, cs, "worker-1", agent.NodeStatusDoc{
		Phase:              agent.AgentPhaseActive,
		AppliedProfileName: "node-worker-1-profile",
		Capabilities:       agent.NodeCapabilitiesSnapshot{L1Supported: true, DRAEnabled: true},
		Allocations: []agent.AllocationStatusSnapshot{
			{
				SetUID:        "aset-1",
				PodUID:        "pod-1",
				Namespace:     "default",
				PodName:       "train-worker-0",
				ContainerName: "gpu-app",
				Phase:         model.AllocationPhaseRunning,
				Entries:       []agent.AllocationEntrySnapshot{{DeviceUID: "dev-0", ResourceName: "nvidia.com/gpu"}},
			},
		},
	})
	req, _ = http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/nodes/worker-1/gpu-config", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var errBody map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&errBody)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict deleting gpu-config with active Pod, got %d (body=%v)", resp.StatusCode, errBody)
	}

	// 5. Clear active Pod -> DELETE /gpu-config succeeds and removes per-node pool & profile!
	upsertTestNodeStatus(t, cs, "worker-1", agent.NodeStatusDoc{
		Phase:        agent.AgentPhaseActive,
		Capabilities: agent.NodeCapabilitiesSnapshot{L1Supported: true, DRAEnabled: true},
	})
	req, _ = http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/nodes/worker-1/gpu-config", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deleting gpu-config after Pod release, got %d", resp.StatusCode)
	}
}

func TestPhase4B_CRDsFaultPoliciesOverridesAndSSE(t *testing.T) {
	srv, cs, _ := newTestConsoleServer(t, console.AuthModeNone, "", true)
	seedTestNodeAndStatus(t, cs, "worker-2", map[string]string{"pool": "ascend"}, agent.NodeStatusDoc{
		Phase:        agent.AgentPhaseActive,
		Capabilities: agent.NodeCapabilitiesSnapshot{L1Supported: true},
		Devices: []agent.DeviceStatusSnapshot{
			{UID: "dev-ascend-0", Vendor: model.VendorAscend, Model: "Ascend910B4", Healthy: true},
		},
	})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Subscribe to SSE stream in background.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/v1/events/stream", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("connect SSE: %v", err)
	}
	defer sseResp.Body.Close()
	sseCh := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "data:") {
				sseCh <- line
			}
		}
	}()

	// 1. Validate & create a FaultPolicy via API.
	fpBody := `{
		"apiVersion": "kmockgpu.io/v1alpha1",
		"kind": "MockFaultPolicy",
		"metadata": {"name": "fault-worker2-card0"},
		"spec": {
			"enabled": true,
			"nodeNames": ["worker-2"],
			"deviceSelector": {"vendor": "ascend", "deviceUID": "dev-ascend-0"},
			"faultType": "device_lost",
			"duration": "10m"
		}
	}`
	resp, err := http.Post(ts.URL+"/api/v1/fault-policies", "application/json", strings.NewReader(fpBody))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 creating MockFaultPolicy, got %d", resp.StatusCode)
	}

	// 2. Apply telemetry override to dev-ascend-0 -> creates kmockgpu-node-overrides-worker-2 ConfigMap.
	ovBody := `{"temperatureMilliC": 85000, "powerUsageMilliWatts": 310000, "ttlSeconds": 300}`
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-2/devices/dev-ascend-0/override", strings.NewReader(ovBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 setting device override, got %d", resp.StatusCode)
	}

	cm, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(context.Background(), controller.NodeOverridesConfigMapName("worker-2"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected overrides ConfigMap created: %v", err)
	}
	if cm.Labels["kmockgpu.io/managed-by"] != "kmockgpu-console" {
		t.Fatalf("unexpected overrides managed-by label: %v", cm.Labels)
	}

	// 3. Delete override -> removes dev-ascend-0 entry cleanly.
	req, _ = http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/nodes/worker-2/devices/dev-ascend-0/override", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deleting device override, got %d", resp.StatusCode)
	}

	// 4. Verify SSE received at least one mutation event!
	receivedEvent := false
	deadline := time.After(2 * time.Second)
	for !receivedEvent {
		select {
		case line := <-sseCh:
			if strings.Contains(line, "fault.changed") || strings.Contains(line, "override.changed") {
				receivedEvent = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for SSE mutation event")
		}
	}

	// 5. Verify POST /api/v1/profiles/validate rejects invalid YAML cleanly.
	badYAML, _ := json.Marshal(map[string]string{"yaml": "apiVersion: kmockgpu.io/v1alpha1\nkind: MockAcceleratorProfile\nmetadata:\n  name: bad\nspec:\n  acceleratorGroups: []\n"})
	resp, err = http.Post(ts.URL+"/api/v1/profiles/validate", "application/json", bytes.NewReader(badYAML))
	if err != nil {
		t.Fatal(err)
	}
	var valRes struct {
		Data struct {
			Valid  bool     `json:"valid"`
			Errors []string `json:"errors"`
		} `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&valRes)
	resp.Body.Close()
	if valRes.Data.Valid || len(valRes.Data.Errors) == 0 {
		t.Fatalf("expected invalid profile to return valid=false with errors, got %+v", valRes.Data)
	}
}
