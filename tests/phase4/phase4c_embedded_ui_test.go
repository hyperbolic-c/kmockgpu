package phase4_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/console"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/ui"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPhase4C_UIHandlerEmbeddedAndDisabledModes(t *testing.T) {
	// 1. ModeDisabled returns 404 for root.
	hDisabled := ui.Handler(ui.ModeDisabled)
	rr := httptest.NewRecorder()
	hDisabled.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/", nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when ui mode=disabled, got %d", rr.Code)
	}

	// 2. ModeEmbedded serves HTML for root & SPA routes with Cache-Control: no-cache.
	hEmbedded := ui.Handler(ui.ModeEmbedded)
	for _, p := range []string{"/", "/nodes", "/fault-lab"} {
		rr = httptest.NewRecorder()
		hEmbedded.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, p, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200 for embedded UI path %q, got %d", p, rr.Code)
		}
		if ct := rr.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
			t.Fatalf("expected text/html for %q, got %q", p, ct)
		}
		if cc := rr.Header().Get("Cache-Control"); cc != "no-cache" {
			t.Fatalf("expected Cache-Control=no-cache for %q, got %q", p, cc)
		}
	}
}

// TestPhase4C_FullThreeComponentLoopConsoleControllerAgent exercises the complete closed-loop flow:
// Console API -> CRDs -> Controller Reconciler -> per-node ConfigMaps -> Agent Lifecycle -> Status -> Console API.
func TestPhase4C_FullThreeComponentLoopConsoleControllerAgent(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km4c-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	srv, cs, dyn := newTestConsoleServer(t, console.AuthModeNone, "", true)
	_, err = cs.CoreV1().Nodes().Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "worker-e2e-1",
			Labels: map[string]string{"role": "sim", "kubernetes.io/hostname": "worker-e2e-1"},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wire real Controller reconciler sharing the same fake Kubernetes API + dynamic client.
	ctrlStore := controller.NewKubeStore(cs, dyn, "rel-4b")
	faultDisp := controller.NewConfigMapFaultDispatcher(cs, "kmockgpu-system", "rel-4b")
	rec := controller.NewReconciler(ctrlStore, faultDisp, "kmockgpu-system")

	// Wire real Agent LifecycleManager starting in Idle (matching console release "rel-4b").
	reporter := agent.NewStatusReporter(cs, "kmockgpu-system", "worker-e2e-1", "rel-4b", 30*time.Second)
	lm, err := agent.NewLifecycleManager(agent.Config{
		NodeName:        "worker-e2e-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		Registrar:       &fakeRegistrar{},
		NodeProbe:       fakeNodeProbe{kubeletAvailable: true, containerdVersion: "2.4.3", kernelVersion: "6.8.0"},
	}, agent.LifecycleOptions{
		AllowIdle:      true,
		StatusReporter: reporter,
		AgentVersion:   "v0.2.0-e2e",
	})
	if err != nil {
		t.Fatalf("NewLifecycleManager: %v", err)
	}
	defer func() { _ = lm.Shutdown(ctx) }()
	if err := lm.ReportStatus(ctx, true); err != nil {
		t.Fatalf("initial status report: %v", err)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	syncAll := func() {
		t.Helper()
		if _, err := rec.ReconcileOnce(ctx, time.Now().UTC()); err != nil {
			t.Fatalf("controller ReconcileOnce: %v", err)
		}
		if err := lm.SyncProfileFromKube(ctx, cs, "kmockgpu-system"); err != nil {
			t.Fatalf("agent SyncProfileFromKube: %v", err)
		}
		if na := lm.ActiveAgent(); na != nil {
			if err := na.SyncFaultIntentsFromConfigMap(ctx, cs, "kmockgpu-system"); err != nil {
				t.Fatalf("agent SyncFaultIntentsFromConfigMap: %v", err)
			}
			if err := na.SyncOverridesFromConfigMap(ctx, cs, "kmockgpu-system"); err != nil {
				t.Fatalf("agent SyncOverridesFromConfigMap: %v", err)
			}
		}
		if err := lm.ReportStatus(ctx, true); err != nil {
			t.Fatalf("agent ReportStatus: %v", err)
		}
	}

	// Step 1: Assign 4x NVIDIA A100 L1 to worker-e2e-1 via Console API.
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-e2e-1/gpu-config", strings.NewReader(`{
		"groups": [{"presetID": "nvidia-a100-80g", "count": 4, "mode": "whole-card", "fidelity": "l1"}]
	}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("PUT gpu-config status=%d body=%s", resp.StatusCode, body)
	}
	resp.Body.Close()

	// Step 2: Reconcile Controller -> Agent -> Status, then query Console Overview & Node Detail.
	syncAll()

	resp, err = http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatal(err)
	}
	var ovEnv struct {
		Data console.OverviewSummary `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&ovEnv)
	resp.Body.Close()
	if ovEnv.Data.ActiveMockNodes != 1 || ovEnv.Data.TotalDevices != 4 || ovEnv.Data.HealthyDevices != 4 {
		t.Fatalf("unexpected overview after activation: %+v", ovEnv.Data)
	}
	if ovEnv.Data.ByVendor[model.VendorNVIDIA].Total != 4 {
		t.Fatalf("expected 4 NVIDIA devices in overview, got %+v", ovEnv.Data.ByVendor)
	}

	resp, err = http.Get(ts.URL + "/api/v1/nodes/worker-e2e-1")
	if err != nil {
		t.Fatal(err)
	}
	var nodeEnv struct {
		Data console.NodeDetail `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&nodeEnv)
	resp.Body.Close()
	if nodeEnv.Data.Phase != agent.AgentPhaseActive || nodeEnv.Data.Status == nil || len(nodeEnv.Data.Status.Devices) != 4 {
		t.Fatalf("expected Active node with 4 devices, got phase=%q status=%+v", nodeEnv.Data.Phase, nodeEnv.Data.Status)
	}
	targetUID := nodeEnv.Data.Status.Devices[0].UID

	// Step 3: Inject device_lost on card-0 via Console FaultPolicy API.
	fpJSON, _ := json.Marshal(map[string]any{
		"apiVersion": "kmockgpu.io/v1alpha1",
		"kind":       "MockFaultPolicy",
		"metadata":   map[string]any{"name": "e2e-card0-lost"},
		"spec": map[string]any{
			"enabled":        true,
			"nodeNames":      []string{"worker-e2e-1"},
			"deviceSelector": map[string]any{"vendor": "nvidia", "deviceUID": targetUID},
			"faultType":      "device_lost",
		},
	})
	resp, err = http.Post(ts.URL+"/api/v1/fault-policies", "application/json", strings.NewReader(string(fpJSON)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST fault-policy status=%d", resp.StatusCode)
	}

	// Step 4: Set telemetry override on card-1 via Console API.
	card1UID := nodeEnv.Data.Status.Devices[1].UID
	req, _ = http.NewRequest(http.MethodPut, ts.URL+"/api/v1/nodes/worker-e2e-1/devices/"+card1UID+"/override",
		strings.NewReader(`{"temperatureMilliC": 91000, "ttlSeconds": 300}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT override status=%d", resp.StatusCode)
	}

	syncAll()

	// Verify fault + override reflected back through Console API!
	resp, err = http.Get(ts.URL + "/api/v1/overview")
	if err != nil {
		t.Fatal(err)
	}
	ovEnv.Data = console.OverviewSummary{}
	_ = json.NewDecoder(resp.Body).Decode(&ovEnv)
	resp.Body.Close()
	if ovEnv.Data.HealthyDevices != 3 || ovEnv.Data.ActiveFaults == 0 {
		t.Fatalf("expected 3 healthy devices & active fault reflected in overview, got %+v", ovEnv.Data)
	}

	resp, err = http.Get(ts.URL + "/api/v1/nodes/worker-e2e-1")
	if err != nil {
		t.Fatal(err)
	}
	nodeEnv.Data = console.NodeDetail{}
	_ = json.NewDecoder(resp.Body).Decode(&nodeEnv)
	resp.Body.Close()
	foundOverride := false
	for _, d := range nodeEnv.Data.Status.Devices {
		if d.UID == card1UID && d.TemperatureMilliC == 91000 && d.HasOverride {
			foundOverride = true
		}
	}
	if !foundOverride {
		t.Fatalf("expected card-1 temperature override (91000mC, hasOverride=true) in node detail: %+v", nodeEnv.Data.Status.Devices)
	}

	// Step 5: Remove GPU config via Console API -> Controller GC -> Agent returns cleanly to Idle!
	req, _ = http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/nodes/worker-e2e-1/gpu-config", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE gpu-config status=%d", resp.StatusCode)
	}

	syncAll()

	if lm.Phase() != agent.AgentPhaseIdle || lm.ActiveAgent() != nil {
		t.Fatalf("expected worker-e2e-1 back in Idle with nil ActiveAgent, got phase=%q", lm.Phase())
	}
}
