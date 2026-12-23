package phase4_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func makeNVIDIAProfile(t *testing.T, name string, count int, fidelity ownership.FidelityLevel) *v1alpha1.MockNodeProfile {
	t.Helper()
	p := &v1alpha1.MockNodeProfile{
		APIVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindProfile,
		Metadata: v1alpha1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				"kmockgpu.io/profile": name,
			},
		},
		Spec: v1alpha1.NodeProfileSpec{
			RandomSeed: 42,
			AcceleratorGroups: []v1alpha1.AcceleratorGroupSpec{
				{
					Name:          "nvidia-pool",
					Vendor:        model.VendorNVIDIA,
					Fidelity:      fidelity,
					Model:         "NVIDIA-A100-SXM4-80GB",
					DriverVersion: "550.90.07",
					Count:         count,
					OwnershipPlan: ownership.OwnershipPlan{
						Resources: []ownership.ResourceOwnership{
							{
								ResourceName:     "nvidia.com/gpu",
								Publisher:        ownership.PublisherKmockGPU,
								AllocationEngine: ownership.EngineDevicePlugin,
							},
						},
						MetricsPublisher: ownership.PublisherKmockGPU,
						HardwareSurfaces: ownership.PublisherDisabled,
					},
					Resources: v1alpha1.GroupResourcesSpec{
						Physical: v1alpha1.PhysicalResourceSpec{
							MemoryBytes:          80 * 1024 * 1024 * 1024,
							PowerLimitMilliWatts: 400000,
						},
					},
				},
			},
		},
	}
	if fidelity == ownership.FidelityL2 {
		p.Spec.AcceleratorGroups[0].OwnershipPlan.HardwareSurfaces = ownership.PublisherKmockGPU
	}
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		t.Fatalf("makeNVIDIAProfile(%s) invalid: %v", name, err)
	}
	return p
}

func TestPhase4A_ControllerProfileHashAnnotationAndNoOpSkip(t *testing.T) {
	ctx := context.Background()
	cs := k8sfake.NewSimpleClientset()
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	store := controller.NewKubeStore(cs, dyn, "rel-4a")

	prof1 := makeNVIDIAProfile(t, "a100-2x", 2, ownership.FidelityL1)
	if err := store.UpsertNodeProfileConfigMap(ctx, "kmockgpu-system", "worker-1", "pool-a", "uid-pool-a", prof1); err != nil {
		t.Fatalf("first upsert failed: %v", err)
	}

	cm, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, controller.NodeProfileConfigMapName("worker-1"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get profile configmap: %v", err)
	}
	hash1 := cm.Annotations[controller.ProfileHashAnnotationKey]
	if !strings.HasPrefix(hash1, "sha256:") || len(hash1) != len("sha256:")+64 {
		t.Fatalf("expected valid sha256 profile-hash annotation, got %q", hash1)
	}
	if cm.Annotations[controller.SourcePoolAnnotationKey] != "pool-a" {
		t.Fatalf("expected source-pool annotation pool-a, got %q", cm.Annotations[controller.SourcePoolAnnotationKey])
	}
	if cm.Annotations[controller.SourceProfileAnnotationKey] != "a100-2x" {
		t.Fatalf("expected source-profile annotation a100-2x, got %q", cm.Annotations[controller.SourceProfileAnnotationKey])
	}

	// Count update actions; identical second upsert MUST be a no-op!
	updates := 0
	cs.PrependReactor("update", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		return false, nil, nil
	})
	if err := store.UpsertNodeProfileConfigMap(ctx, "kmockgpu-system", "worker-1", "pool-a", "uid-pool-a", prof1); err != nil {
		t.Fatalf("second identical upsert failed: %v", err)
	}
	if updates != 0 {
		t.Fatalf("expected 0 updates for identical profile upsert, got %d", updates)
	}

	// Mutating card count MUST update the ConfigMap and change profile-hash.
	prof2 := makeNVIDIAProfile(t, "a100-4x", 4, ownership.FidelityL1)
	if err := store.UpsertNodeProfileConfigMap(ctx, "kmockgpu-system", "worker-1", "pool-a", "uid-pool-a", prof2); err != nil {
		t.Fatalf("updated upsert failed: %v", err)
	}
	if updates != 1 {
		t.Fatalf("expected 1 update for modified profile, got %d", updates)
	}
	cm2, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, controller.NodeProfileConfigMapName("worker-1"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated configmap: %v", err)
	}
	hash2 := cm2.Annotations[controller.ProfileHashAnnotationKey]
	if hash2 == hash1 || !strings.HasPrefix(hash2, "sha256:") {
		t.Fatalf("expected distinct sha256 profile-hash after update, got %q vs %q", hash2, hash1)
	}
	if cm2.Annotations[controller.SourceProfileAnnotationKey] != "a100-4x" {
		t.Fatalf("expected updated source-profile a100-4x, got %q", cm2.Annotations[controller.SourceProfileAnnotationKey])
	}
}

type fakeRegistrar struct {
	regs []l1.KubeletRegistration
}

func (f *fakeRegistrar) Register(_ context.Context, reg l1.KubeletRegistration) error {
	f.regs = append(f.regs, reg)
	return nil
}

type fakeNodeProbe struct {
	nriAvailable      bool
	containerdVersion string
	kernelVersion     string
	kubeletAvailable  bool
}

func (p fakeNodeProbe) RuntimeKind() string           { return "containerd" }
func (p fakeNodeProbe) ContainerdVersion() string     { return p.containerdVersion }
func (p fakeNodeProbe) NRISocketAvailable() bool      { return p.nriAvailable }
func (p fakeNodeProbe) KubeletSockAvailable() bool    { return p.kubeletAvailable }
func (p fakeNodeProbe) KernelVersion() string         { return p.kernelVersion }
func (p fakeNodeProbe) OverlayFSAvailable() bool      { return true }
func (p fakeNodeProbe) HasCapMknod() bool             { return true }
func (p fakeNodeProbe) SELinuxMode() string           { return "disabled" }
func (p fakeNodeProbe) TopologyManagerPolicy() string { return "none" }
func (p fakeNodeProbe) CPUManagerPolicy() string      { return "none" }

func TestPhase4A_LifecycleIdleActiveReloadBlockedAndError(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km4a-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	cs := k8sfake.NewSimpleClientset()
	metaClient := agent.NewMemoryNodeMetadataClient(nil, nil)
	registrar := &fakeRegistrar{}
	probe := fakeNodeProbe{
		nriAvailable:      false,
		containerdVersion: "2.4.3",
		kernelVersion:     "6.8.0",
		kubeletAvailable:  true,
	}

	baseCfg := agent.Config{
		NodeName:        "worker-dyn-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		MetadataClient:  metaClient,
		Registrar:       registrar,
		NodeProbe:       probe,
	}
	reporter := agent.NewStatusReporter(cs, "kmockgpu-system", "worker-dyn-1", "rel-4a", 30*time.Second)

	lm, err := agent.NewLifecycleManager(baseCfg, agent.LifecycleOptions{
		AllowIdle:      true,
		StatusReporter: reporter,
		AgentVersion:   "v0.2.0-test",
	})
	if err != nil {
		t.Fatalf("NewLifecycleManager: %v", err)
	}

	// 1. Starts in Idle with 0 devices and valid capabilities report.
	st0 := lm.BuildStatus(time.Now().UTC())
	if st0.Phase != agent.AgentPhaseIdle {
		t.Fatalf("expected initial Idle phase, got %q", st0.Phase)
	}
	if lm.ActiveAgent() != nil {
		t.Fatal("expected nil ActiveAgent while Idle")
	}
	if st0.Capabilities.NRIAvailable || st0.Capabilities.L2Supported {
		t.Fatalf("expected NRI/L2 unavailable in Idle capabilities: %+v", st0.Capabilities)
	}
	if len(st0.Devices) != 0 {
		t.Fatalf("expected 0 devices in Idle, got %d", len(st0.Devices))
	}

	// 2. Idle -> Active (2x NVIDIA A100 L1).
	prof2 := makeNVIDIAProfile(t, "a100-2x", 2, ownership.FidelityL1)
	raw2, _ := yaml.Marshal(prof2)
	env2 := &agent.ProfileEnvelope{
		Name:        "a100-2x",
		ProfileHash: agent.ComputeProfileHash(raw2),
		Profile:     prof2,
	}
	if err := lm.ReconcileProfile(ctx, env2); err != nil {
		t.Fatalf("Idle -> Active failed: %v", err)
	}
	st1 := lm.BuildStatus(time.Now().UTC())
	if st1.Phase != agent.AgentPhaseActive {
		t.Fatalf("expected Active phase, got %q (lastError=%q)", st1.Phase, st1.LastError)
	}
	if len(st1.Devices) != 2 {
		t.Fatalf("expected 2 active devices, got %d", len(st1.Devices))
	}
	if st1.AppliedProfileHash != env2.ProfileHash || st1.DesiredProfileHash != env2.ProfileHash {
		t.Fatalf("profile hash mismatch: applied=%q desired=%q want=%q", st1.AppliedProfileHash, st1.DesiredProfileHash, env2.ProfileHash)
	}
	if lm.ActiveAgent() == nil {
		t.Fatal("expected non-nil ActiveAgent in Active phase")
	}

	// 3. Commit an active allocation on card-0 so reload MUST be blocked fail-closed!
	dev0 := st1.Devices[0]
	_, err = lm.ActiveAgent().CommitHAMiAllocationSet(ctx, &model.AllocationSet{
		UID:           "aset-active-1",
		NodeName:      "worker-dyn-1",
		PodUID:        "pod-uid-active-1",
		Namespace:     "default",
		PodName:       "gpu-train-0",
		ContainerName: "trainer",
		Phase:         model.AllocationPhaseRunning,
		Entries: []model.AllocationEntry{
			{
				Vendor:             model.VendorNVIDIA,
				ResourceName:       "nvidia.com/gpu",
				DeviceUID:          dev0.UID,
				MemoryBytes:        16 * 1024 * 1024 * 1024,
				ComputeBasisPoints: 5000,
				Source:             model.AllocationSourceHAMi,
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitHAMiAllocationSet: %v", err)
	}

	// 4. Attempt Active -> 4x NVIDIA while Pod is running -> MUST transition to Blocked!
	prof4 := makeNVIDIAProfile(t, "a100-4x", 4, ownership.FidelityL1)
	raw4, _ := yaml.Marshal(prof4)
	env4 := &agent.ProfileEnvelope{
		Name:        "a100-4x",
		ProfileHash: agent.ComputeProfileHash(raw4),
		Profile:     prof4,
	}
	if err := lm.ReconcileProfile(ctx, env4); err != nil {
		t.Fatalf("ReconcileProfile while blocked should not return fatal error, got: %v", err)
	}
	stBlocked := lm.BuildStatus(time.Now().UTC())
	if stBlocked.Phase != agent.AgentPhaseBlocked {
		t.Fatalf("expected Blocked phase during active allocation, got %q", stBlocked.Phase)
	}
	if stBlocked.AppliedProfileHash != env2.ProfileHash || stBlocked.DesiredProfileHash != env4.ProfileHash {
		t.Fatalf("unexpected hashes in Blocked state: applied=%q desired=%q", stBlocked.AppliedProfileHash, stBlocked.DesiredProfileHash)
	}
	if len(stBlocked.BlockingPods) != 1 || stBlocked.BlockingPods[0].PodName != "gpu-train-0" {
		t.Fatalf("expected BlockingPods=[gpu-train-0], got %+v", stBlocked.BlockingPods)
	}
	if len(stBlocked.Devices) != 2 {
		t.Fatalf("existing 2-device agent must remain undisturbed while Blocked, got %d", len(stBlocked.Devices))
	}

	// 5. Reverting target back to applied profile clears Blocked -> Active without reloading!
	if err := lm.ReconcileProfile(ctx, env2); err != nil {
		t.Fatalf("revert Blocked -> Active failed: %v", err)
	}
	if ph := lm.Phase(); ph != agent.AgentPhaseActive {
		t.Fatalf("expected Active after reverting to current profile, got %q", ph)
	}

	// 6. Re-request 4x profile (-> Blocked), then release Pod -> auto-unblock & reload to 4x!
	if err := lm.ReconcileProfile(ctx, env4); err != nil {
		t.Fatalf("re-request 4x failed: %v", err)
	}
	if lm.Phase() != agent.AgentPhaseBlocked {
		t.Fatalf("expected Blocked, got %q", lm.Phase())
	}
	if err := lm.ActiveAgent().ReleasePod("pod-uid-active-1"); err != nil {
		t.Fatalf("ReleasePod: %v", err)
	}
	if err := lm.OnPodReleased(ctx); err != nil {
		t.Fatalf("OnPodReleased: %v", err)
	}
	stReloaded := lm.BuildStatus(time.Now().UTC())
	if stReloaded.Phase != agent.AgentPhaseActive {
		t.Fatalf("expected Active after pod release & reload, got %q (lastError=%q)", stReloaded.Phase, stReloaded.LastError)
	}
	if len(stReloaded.Devices) != 4 {
		t.Fatalf("expected 4 devices after hot reload, got %d", len(stReloaded.Devices))
	}
	if stReloaded.AppliedProfileHash != env4.ProfileHash {
		t.Fatalf("expected AppliedProfileHash=%q, got %q", env4.ProfileHash, stReloaded.AppliedProfileHash)
	}

	// 7. Delete profile (nil target) with 0 active pods -> Active -> Idle with clean revoke.
	if err := lm.ReconcileProfile(ctx, nil); err != nil {
		t.Fatalf("Active -> Idle failed: %v", err)
	}
	stIdle := lm.BuildStatus(time.Now().UTC())
	if stIdle.Phase != agent.AgentPhaseIdle || lm.ActiveAgent() != nil {
		t.Fatalf("expected clean Idle phase and nil agent, got phase=%q agent=%v", stIdle.Phase, lm.ActiveAgent())
	}
	if len(metaClient.Labels) != 0 {
		t.Fatalf("expected kmockgpu node labels cleaned on Active -> Idle, remaining=%v", metaClient.Labels)
	}

	// 8. Apply L2 profile on non-NRI node -> Idle -> Error (fail-closed), then recover to valid L1.
	profL2 := makeNVIDIAProfile(t, "a100-l2", 2, ownership.FidelityL2)
	rawL2, _ := yaml.Marshal(profL2)
	envL2 := &agent.ProfileEnvelope{
		Name:        "a100-l2",
		ProfileHash: agent.ComputeProfileHash(rawL2),
		Profile:     profL2,
	}
	if err := lm.ReconcileProfile(ctx, envL2); err == nil {
		t.Fatal("expected error applying L2 profile on non-NRI node")
	}
	stErr := lm.BuildStatus(time.Now().UTC())
	if stErr.Phase != agent.AgentPhaseError || stErr.LastError == "" {
		t.Fatalf("expected Error phase with diagnostic LastError, got phase=%q err=%q", stErr.Phase, stErr.LastError)
	}
	if err := lm.ReconcileProfile(ctx, env2); err != nil {
		t.Fatalf("recovery Error -> Active failed: %v", err)
	}
	if lm.Phase() != agent.AgentPhaseActive {
		t.Fatalf("expected recovered Active phase, got %q", lm.Phase())
	}

	// 9. Shutdown cleans up active agent AND deletes status ConfigMap.
	if err := lm.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	_, err = cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, controller.NodeStatusConfigMapName("worker-dyn-1"), metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected node-status ConfigMap deleted on Shutdown, got err=%v", err)
	}
}

func TestPhase4A_StatusReporterThrottlingOwnershipAndCleanup(t *testing.T) {
	ctx := context.Background()
	cs := k8sfake.NewSimpleClientset()
	rep := agent.NewStatusReporter(cs, "kmockgpu-system", "worker-stat-1", "rel-4a", 30*time.Second)

	updates := 0
	cs.PrependReactor("update", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		return false, nil, nil
	})

	t0 := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	doc := agent.NodeStatusDoc{
		SchemaVersion: "v1alpha1",
		NodeName:      "worker-stat-1",
		Phase:         agent.AgentPhaseIdle,
		UpdatedAt:     t0,
		HeartbeatAt:   t0,
	}
	if err := rep.Report(ctx, doc, false); err != nil {
		t.Fatalf("first Report: %v", err)
	}

	// Same semantic content 5s later (within 30s heartbeat) -> MUST NOT trigger Update!
	doc2 := doc
	doc2.UpdatedAt = t0.Add(5 * time.Second)
	doc2.HeartbeatAt = t0.Add(5 * time.Second)
	if err := rep.Report(ctx, doc2, false); err != nil {
		t.Fatalf("throttled Report: %v", err)
	}
	if updates != 0 {
		t.Fatalf("expected 0 updates for semantically identical status within heartbeat, got %d", updates)
	}

	// After 31s (> heartbeatInterval) -> MUST update heartbeat.
	doc3 := doc
	doc3.HeartbeatAt = t0.Add(31 * time.Second)
	if err := rep.Report(ctx, doc3, false); err != nil {
		t.Fatalf("heartbeat Report: %v", err)
	}
	if updates != 1 {
		t.Fatalf("expected 1 update after heartbeat expiry, got %d", updates)
	}

	// Semantic change within 1s -> MUST update immediately.
	doc4 := doc3
	doc4.Phase = agent.AgentPhaseActive
	doc4.AppliedProfileName = "a100-2x"
	doc4.UpdatedAt = t0.Add(32 * time.Second)
	doc4.HeartbeatAt = t0.Add(32 * time.Second)
	if err := rep.Report(ctx, doc4, false); err != nil {
		t.Fatalf("semantic change Report: %v", err)
	}
	if updates != 2 {
		t.Fatalf("expected immediate update on phase change, got %d", updates)
	}

	// Verify stored JSON & ownership labels.
	cm, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, controller.NodeStatusConfigMapName("worker-stat-1"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get status cm: %v", err)
	}
	var parsed agent.NodeStatusDoc
	if err := json.Unmarshal([]byte(cm.Data["status.json"]), &parsed); err != nil {
		t.Fatalf("unmarshal status.json: %v", err)
	}
	if parsed.Phase != agent.AgentPhaseActive || parsed.AppliedProfileName != "a100-2x" {
		t.Fatalf("unexpected persisted status: %+v", parsed)
	}

	// Delete cleans up owned ConfigMap.
	if err := rep.Delete(ctx); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := cs.CoreV1().ConfigMaps("kmockgpu-system").Get(ctx, controller.NodeStatusConfigMapName("worker-stat-1"), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NotFound after Delete, got %v", err)
	}

	// Ownership safety: refuse to overwrite an unmanaged ConfigMap with same name!
	_, err = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeStatusConfigMapName("worker-stat-1"),
			Namespace: "kmockgpu-system",
			Labels:    map[string]string{"app": "foreign"},
		},
		Data: map[string]string{"status.json": "{}"},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("seed foreign cm: %v", err)
	}
	if err := rep.Report(ctx, doc4, true); err == nil {
		t.Fatal("expected StatusReporter to refuse overwriting unmanaged ConfigMap")
	}
}

func TestPhase4A_DeclarativeOverridesSyncProtectsManualOverrides(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "km4a-ov-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	prof := makeNVIDIAProfile(t, "a100-2x", 2, ownership.FidelityL1)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:        "worker-ov-1",
		RunRoot:         filepath.Join(tmpDir, "run"),
		StateRoot:       filepath.Join(tmpDir, "state"),
		DevicePluginDir: filepath.Join(tmpDir, "dp"),
		CDISpecDir:      filepath.Join(tmpDir, "cdi"),
		HardwareRoot:    filepath.Join(tmpDir, "hw"),
		Profile:         prof,
		MetadataClient:  agent.NewMemoryNodeMetadataClient(nil, nil),
		Registrar:       &fakeRegistrar{},
		NodeProbe:       fakeNodeProbe{kubeletAvailable: true, containerdVersion: "2.4.3", kernelVersion: "6.8.0"},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	if err := na.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _, _ = na.Uninstall(ctx) }()

	view0 := na.CurrentView()
	devs := view0.Groups["nvidia-pool"].Devices
	if len(devs) != 2 {
		t.Fatalf("expected 2 devices, got %d", len(devs))
	}
	uid0, uid1 := devs[0].Identity.UID, devs[1].Identity.UID

	// 1. Apply a MANUAL override on card-0 via local OverridesStore (simulating kmockctl).
	manualTemp := int64(77000)
	if _, err := na.OverridesStore().Upsert(state.DeviceTelemetryOverride{
		OperationID:       "manual-op-1",
		DeviceUID:         uid0,
		TemperatureMilliC: &manualTemp,
	}, 0, time.Now().UTC()); err != nil {
		t.Fatalf("manual upsert: %v", err)
	}
	if err := na.Publish(ctx); err != nil {
		t.Fatalf("publish manual: %v", err)
	}

	// 2. Sync console overrides ConfigMap setting card-1 temp=88000, power=310000.
	cs := k8sfake.NewSimpleClientset()
	consoleTemp := int64(88000)
	consolePower := int64(310000)
	ovDoc := agent.NodeOverridesDoc{
		NodeName:  "worker-ov-1",
		UpdatedAt: time.Now().UTC(),
		Overrides: map[string]state.DeviceTelemetryOverride{
			uid1: {
				OperationID:          "console-op-1",
				DeviceUID:            uid1,
				TemperatureMilliC:    &consoleTemp,
				PowerUsageMilliWatts: &consolePower,
			},
		},
	}
	rawDoc, _ := json.Marshal(ovDoc)
	_, err = cs.CoreV1().ConfigMaps("kmockgpu-system").Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.NodeOverridesConfigMapName("worker-ov-1"),
			Namespace: "kmockgpu-system",
			Labels: map[string]string{
				"kmockgpu.io/managed-by":    "kmockgpu-console",
				"kmockgpu.io/resource-kind": controller.NodeOverridesKindValue,
				"kmockgpu.io/target-node":   "worker-ov-1",
			},
		},
		Data: map[string]string{"overrides.json": string(rawDoc)},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create overrides cm: %v", err)
	}

	if err := na.SyncOverridesFromConfigMap(ctx, cs, "kmockgpu-system"); err != nil {
		t.Fatalf("SyncOverridesFromConfigMap: %v", err)
	}
	v1 := na.CurrentView()
	if v1.DevicesByUID[uid1].TemperatureMilliC != 88000 || v1.DevicesByUID[uid1].PowerUsageMilliWatts != 310000 {
		t.Fatalf("expected console override applied to card-1, got temp=%d power=%d",
			v1.DevicesByUID[uid1].TemperatureMilliC, v1.DevicesByUID[uid1].PowerUsageMilliWatts)
	}
	if v1.DevicesByUID[uid0].TemperatureMilliC != 77000 {
		t.Fatalf("manual override on card-0 must be preserved, got temp=%d", v1.DevicesByUID[uid0].TemperatureMilliC)
	}
	revAfterSync := v1.Revision

	// 3. Re-syncing identical ConfigMap MUST be a no-op (no revision churn).
	if err := na.SyncOverridesFromConfigMap(ctx, cs, "kmockgpu-system"); err != nil {
		t.Fatalf("idempotent re-sync: %v", err)
	}
	if na.CurrentView().Revision != revAfterSync {
		t.Fatalf("expected no revision churn on identical override re-sync: %d -> %d", revAfterSync, na.CurrentView().Revision)
	}

	// 4. Delete overrides ConfigMap -> removes ONLY console-owned card-1 override; preserves manual card-0!
	if err := cs.CoreV1().ConfigMaps("kmockgpu-system").Delete(ctx, controller.NodeOverridesConfigMapName("worker-ov-1"), metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete overrides cm: %v", err)
	}
	if err := na.SyncOverridesFromConfigMap(ctx, cs, "kmockgpu-system"); err != nil {
		t.Fatalf("sync after delete: %v", err)
	}
	v2 := na.CurrentView()
	if v2.DevicesByUID[uid1].TemperatureMilliC == 88000 {
		t.Fatal("expected console override on card-1 to be cleared after ConfigMap deletion")
	}
	if v2.DevicesByUID[uid0].TemperatureMilliC != 77000 {
		t.Fatalf("manual override on card-0 MUST still survive console clear, got temp=%d", v2.DevicesByUID[uid0].TemperatureMilliC)
	}
}
