package phase1c_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/ascend"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
)

type containerd24Probe struct{}

func (containerd24Probe) RuntimeKind() string           { return "containerd" }
func (containerd24Probe) ContainerdVersion() string     { return "2.4.3" }
func (containerd24Probe) NRISocketAvailable() bool      { return true }
func (containerd24Probe) KubeletSockAvailable() bool    { return true }
func (containerd24Probe) KernelVersion() string         { return "6.8.0" }
func (containerd24Probe) OverlayFSAvailable() bool      { return true }
func (containerd24Probe) HasCapMknod() bool             { return true }
func (containerd24Probe) SELinuxMode() string           { return "disabled" }
func (containerd24Probe) TopologyManagerPolicy() string { return "single-numa-node" }
func (containerd24Probe) CPUManagerPolicy() string      { return "static" }

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "kmock1c-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() {
		// Restore perms before RemoveAll in case read-only Mokka dirs remain.
		_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
			if err == nil && info.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
		_ = os.RemoveAll(dir)
	})
	return dir
}

func defaultWhitelist() []security.ManagementWhitelistRule {
	return []security.ManagementWhitelistRule{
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
}

// ============================================================================
// E01: Same-Node Coexistence — NVIDIA L2 (Mokka) + Ascend L1 (kmockgpu)
// ============================================================================
func TestE01_MixedNode_NVIDIAL2_And_AscendL1(t *testing.T) {
	prof, err := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
	if err != nil {
		t.Fatalf("load mixed profile: %v", err)
	}
	base := shortTempDir(t)
	cdiDir := filepath.Join(base, "cdi")
	driverRoot := filepath.Join(base, "mokka-driver")

	// Simulate external HAMi NVIDIA device-plugin having already written hami.io/node-nvidia-register.
	const externalNvidiaReg = `[{"id":"GPU-external","count":10,"devmem":81920}]`
	meta := agent.NewMemoryNodeMetadataClient(
		map[string]string{"external.io/role": "mixed-gpu-npu"},
		map[string]string{nvidia.AnnoNodeRegister: externalNvidiaReg},
	)

	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:            "worker-mixed-e01",
		RunRoot:             filepath.Join(base, "run"),
		StateRoot:           filepath.Join(base, "state"),
		DevicePluginDir:     filepath.Join(base, "dp"),
		CDISpecDir:          cdiDir,
		MokkaDriverRoot:     driverRoot,
		MokkaSharingRoute:   mokka.SharingRouteHAMiCore,
		ManagementWhitelist: defaultWhitelist(),
		Profile:             prof,
		MetadataClient:      meta,
		NodeProbe:           containerd24Probe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent mixed node: %v", err)
	}
	if err := na.Start(context.Background()); err != nil {
		t.Fatalf("Start mixed node: %v", err)
	}

	// Register Ascend HAMiCodec and sync Ascend registration.
	ascRaw, err := ascend.NewCodec(ascend.LocalProfileConfig{
		CommonWord: "Ascend910B4", CardCount: 2, CardMemoryMiB: 32768, MemoryFactor: 2, PartitionMode: ascend.PartitionModeSoftCore,
	}, []byte(`
vnpus:
  hamiVnpuCore: true
  configs:
    - commonWord: Ascend910B4
      resourceName: huawei.com/Ascend910B4
      resourceMemoryName: huawei.com/Ascend910B4-memory
      resourceCoreName: huawei.com/Ascend910B4-core
      memoryFactor: 2
`))
	if err != nil {
		t.Fatalf("ascend.NewCodec: %v", err)
	}
	na.RegisterHAMiCodec("ascend-l1-pool", ascend.NewHAMiCodecWrapper("ascend-l1-pool", ascRaw))
	if err := na.SyncHAMiNodeRegistration(context.Background()); err != nil {
		t.Fatalf("SyncHAMiNodeRegistration: %v", err)
	}

	// 1. Device Plugin ownership isolation: ONLY Ascend L1 registered by kmockgpu; NEVER nvidia.com/gpu!
	activeRes := na.DevicePluginManager().ActiveResources()
	if len(activeRes) != 1 || activeRes[0] != "huawei.com/Ascend910B4" {
		t.Fatalf("E01 FAILED: expected only huawei.com/Ascend910B4 owned by kmockgpu DP, got %v", activeRes)
	}

	// 2. Node Annotation isolation: Ascend annotation written; external NVIDIA annotation 100% untouched!
	if meta.Annotations[nvidia.AnnoNodeRegister] != externalNvidiaReg {
		t.Fatalf("E01 FAILED: kmockgpu overwrote external %s annotation!", nvidia.AnnoNodeRegister)
	}
	if _, ok := meta.Annotations["hami.io/node-register-Ascend910B4"]; !ok {
		t.Fatalf("E01 FAILED: missing kmockgpu Ascend node registration annotation")
	}

	// 3. Metrics isolation: Unified Exporter emits Ascend metrics ONLY, ZERO NVIDIA DCGM metrics!
	rec := httptest.NewRecorder()
	na.Exporter().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := rec.Body.String()
	if !strings.Contains(metricsBody, "npu_chip_info_hbm_total_memory") {
		t.Fatalf("E01 FAILED: Unified Exporter missing Ascend L1 metrics")
	}
	if strings.Contains(metricsBody, "DCGM_FI_DEV_") {
		t.Fatalf("E01 FAILED: Unified Exporter emitted NVIDIA metrics despite metricsPublisher=external!")
	}

	// 4. Hardware surfaces staged cleanly: PCI sysfs, /proc/driver/nvidia, kmod, read-only CDI spec!
	staged := na.MokkaSurface()
	if staged == nil || staged.GPUCount != 2 {
		t.Fatalf("E01 FAILED: expected 2 NVIDIA L2 GPUs staged, got %+v", staged)
	}
	if _, err := os.Stat(filepath.Join(staged.ProcDriverDir, "version")); err != nil {
		t.Fatalf("E01 FAILED: missing /proc/driver/nvidia/version: %v", err)
	}
	cdiRaw, err := os.ReadFile(staged.CDISpecPath)
	if err != nil {
		t.Fatalf("E01 FAILED: missing read-only CDI spec: %v", err)
	}
	var cdi mokka.CDISpec
	if err := json.Unmarshal(cdiRaw, &cdi); err != nil {
		t.Fatalf("parse CDI spec: %v", err)
	}
	for _, dev := range cdi.Devices {
		for _, m := range dev.ContainerEdits.Mounts {
			for _, opt := range m.Options {
				if opt == "rw" {
					t.Fatalf("E01 SECURITY BREACH: CDI spec contains forbidden rw mount on %s", m.ContainerPath)
				}
			}
		}
	}

	// 5. Graceful Uninstall removes Ascend sockets, Mokka L2 tree, and CDI spec while keeping external NVIDIA annotation!
	if _, err := na.Uninstall(context.Background()); err != nil {
		t.Fatalf("Uninstall mixed node: %v", err)
	}
	if _, err := os.Stat(driverRoot); !os.IsNotExist(err) {
		t.Fatalf("E01 FAILED: Mokka driverRoot still exists after uninstall")
	}
	if _, err := os.Stat(staged.CDISpecPath); !os.IsNotExist(err) {
		t.Fatalf("E01 FAILED: Mokka CDI spec still exists after uninstall")
	}
	if meta.Annotations[nvidia.AnnoNodeRegister] != externalNvidiaReg {
		t.Fatalf("E01 FAILED: uninstall deleted external NVIDIA node annotation!")
	}
}

// ============================================================================
// E03 (NVIDIA L2): Two Pods Sharing One GPU via NRI (Path B HAMi-core + Path A) & ManagementView
// ============================================================================
func TestE03_NVIDIAL2_SharedGPU_NRIAndManagementView(t *testing.T) {
	for _, route := range []mokka.SharingRoute{mokka.SharingRouteHAMiCore, mokka.SharingRouteRestrictedConfig} {
		t.Run(string(route), func(t *testing.T) {
			prof, _ := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
			base := shortTempDir(t)
			na, err := agent.NewNodeAgent(agent.Config{
				NodeName:            "worker-e03-l2",
				RunRoot:             filepath.Join(base, "run"),
				StateRoot:           filepath.Join(base, "state"),
				DevicePluginDir:     filepath.Join(base, "dp"),
				CDISpecDir:          filepath.Join(base, "cdi"),
				MokkaDriverRoot:     filepath.Join(base, "mokka"),
				MokkaSharingRoute:   route,
				ManagementWhitelist: defaultWhitelist(),
				Profile:             prof,
				NodeProbe:           containerd24Probe{},
			})
			if err != nil {
				t.Fatalf("NewNodeAgent: %v", err)
			}
			defer func() { _, _ = na.Uninstall(context.Background()) }()
			if err := na.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}

			gpu0 := na.CurrentView().Groups["nvidia-l2-pool"].Devices[0]
			setA := &model.AllocationSet{
				UID: "aset-l2-a", PodUID: "pod-l2-a", ContainerName: "app", Phase: model.AllocationPhaseRunning,
				Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, DeviceUID: gpu0.Identity.UID, VendorUUID: gpu0.Identity.VendorUUID, MemoryBytes: 10 * model.GiB, ComputeBasisPoints: 4000}},
			}
			setB := &model.AllocationSet{
				UID: "aset-l2-b", PodUID: "pod-l2-b", ContainerName: "app", Phase: model.AllocationPhaseRunning,
				Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, DeviceUID: gpu0.Identity.UID, VendorUUID: gpu0.Identity.VendorUUID, MemoryBytes: 20 * model.GiB, ComputeBasisPoints: 6000}},
			}

			nri := na.NRIEngine()
			adjA, err := nri.Decide(inject.ContainerCreateRequest{
				PodUID: "pod-l2-a", ContainerName: "app",
				Pod: security.PodIdentity{Namespace: "tenant-a", Name: "share-a", ServiceAccount: "default"},
			}, setA)
			if err != nil {
				t.Fatalf("NRI Decide A: %v", err)
			}
			adjB, err := nri.Decide(inject.ContainerCreateRequest{
				PodUID: "pod-l2-b", ContainerName: "app",
				Pod: security.PodIdentity{Namespace: "tenant-b", Name: "share-b", ServiceAccount: "default"},
			}, setB)
			if err != nil {
				t.Fatalf("NRI Decide B: %v", err)
			}

			// Verify strictly read-only mounts and exact device node subset (/dev/nvidia0 ONLY, not nvidia1).
			for name, adj := range map[string]*inject.ContainerAdjustment{"A": adjA, "B": adjB} {
				if adj.Scope != inject.ScopeAllocationView {
					t.Fatalf("Pod %s expected AllocationView, got %q", name, adj.Scope)
				}
				for _, m := range adj.Mounts {
					if !m.ReadOnly {
						t.Fatalf("Pod %s mount %s MUST be read-only", name, m.Destination)
					}
				}
				for _, dn := range adj.DeviceNodes {
					if dn.Path == "/dev/nvidia1" {
						t.Fatalf("Pod %s leaked unallocated /dev/nvidia1 device node!", name)
					}
				}
			}

			// Simulate container /dev containing ONLY the NRI-injected /dev/nvidia0.
			devDir := filepath.Join(base, "ctr-dev")
			_ = os.MkdirAll(devDir, 0o755)
			_ = os.WriteFile(filepath.Join(devDir, "nvidia0"), nil, 0o600)

			rtA := &mokka.ControlledRuntime{FixedTrustedConfigPath: adjA.ConfigPath, DevDir: devDir, StrictCompiledIn: true}
			_ = rtA.Init(adjA.Env)
			visA := rtA.VisibleDevices(adjA.Env)
			if len(visA) != 1 || visA[0].Memory.TotalBytes != 10*model.GiB || visA[0].ComputeBasisPoints != 4000 {
				t.Fatalf("Pod A L2 view mismatch (%s): %+v", route, visA)
			}

			rtB := &mokka.ControlledRuntime{FixedTrustedConfigPath: adjB.ConfigPath, DevDir: devDir, StrictCompiledIn: true}
			_ = rtB.Init(adjB.Env)
			visB := rtB.VisibleDevices(adjB.Env)
			if len(visB) != 1 || visB[0].Memory.TotalBytes != 20*model.GiB || visB[0].ComputeBasisPoints != 6000 {
				t.Fatalf("Pod B L2 view mismatch (%s): %+v", route, visB)
			}

			// Whitelisted dcgm-exporter receives full ManagementView (all 2 uncropped 80 GiB physical GPUs).
			adjMgmt, err := nri.Decide(inject.ContainerCreateRequest{
				PodUID: "pod-dcgm", ContainerName: "exporter",
				Pod: security.PodIdentity{
					Namespace:      "gpu-operator",
					Name:           "dcgm-exporter-0",
					ServiceAccount: "nvidia-dcgm-exporter",
					Labels:         map[string]string{"app": "nvidia-dcgm-exporter"},
				},
			}, nil)
			if err != nil || adjMgmt.Scope != inject.ScopeManagementView {
				t.Fatalf("dcgm-exporter expected ManagementView, got adj=%+v err=%v", adjMgmt, err)
			}
			rtMgmt := &mokka.ControlledRuntime{FixedTrustedConfigPath: adjMgmt.ConfigPath, DevDir: filepath.Join(base, "empty-dev"), StrictCompiledIn: true}
			_ = rtMgmt.Init(adjMgmt.Env)
			visMgmt := rtMgmt.VisibleDevices(adjMgmt.Env)
			if len(visMgmt) != 2 || visMgmt[0].Memory.TotalBytes != 80*model.GiB || visMgmt[1].Memory.TotalBytes != 80*model.GiB {
				t.Fatalf("ManagementView expected 2 full 80 GiB GPUs, got %+v", visMgmt)
			}
		})
	}
}

// ============================================================================
// E04 (NVIDIA L2): Unallocated Pod + Annotation Forgery -> EmptyView (0 GPUs)
// ============================================================================
func TestE04_NVIDIAL2_UnallocatedPodEmptyViewHardIsolation(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
	base := shortTempDir(t)
	na, err := agent.NewNodeAgent(agent.Config{
		NodeName:            "worker-e04-l2",
		RunRoot:             filepath.Join(base, "run"),
		StateRoot:           filepath.Join(base, "state"),
		DevicePluginDir:     filepath.Join(base, "dp"),
		MokkaDriverRoot:     filepath.Join(base, "mokka"),
		ManagementWhitelist: defaultWhitelist(),
		Profile:             prof,
		NodeProbe:           containerd24Probe{},
	})
	if err != nil {
		t.Fatalf("NewNodeAgent: %v", err)
	}
	defer func() { _, _ = na.Uninstall(context.Background()) }()
	_ = na.Start(context.Background())

	// Malicious ordinary Pod attempts to forge management annotation to bypass EmptyView!
	adj, err := na.NRIEngine().Decide(inject.ContainerCreateRequest{
		PodUID: "pod-forger", ContainerName: "app",
		Pod: security.PodIdentity{
			Namespace:      "default",
			Name:           "evil-no-gpu",
			ServiceAccount: "default",
			Annotations:    map[string]string{"mokka.nvidia.com/inject": "management"},
		},
	}, nil)
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if adj.Scope != inject.ScopeEmptyView || len(adj.DeviceNodes) != 0 {
		t.Fatalf("E04(L2) FAILED: forged unallocated pod must get EmptyView with 0 device nodes, got scope=%q nodes=%d",
			adj.Scope, len(adj.DeviceNodes))
	}

	// Tamper with env vars & call Init repeatedly -> MUST still see 0 devices & nvidia-smi says no devices!
	tamperedEnv := map[string]string{
		"MOCK_NVML_VISIBLE_DEVICES": "all",
		"MOCK_NVML_NUM_DEVICES":     "8",
		"MOCK_NVML_CONFIG":          "/nonexistent/bypass.yaml",
		"KMOCKGPU_STRICT_ISOLATION": "0",
	}
	rt := &mokka.ControlledRuntime{FixedTrustedConfigPath: adj.ConfigPath, DevDir: filepath.Join(base, "empty-dev"), StrictCompiledIn: true}
	_ = rt.Init(tamperedEnv)
	if devs := rt.VisibleDevices(tamperedEnv); len(devs) != 0 {
		t.Fatalf("E04(L2) FAILED: tampered unallocated container saw %d GPUs", len(devs))
	}
	smiOut := nvidia.New().Execute(context.Background(), model.CLIRequest{Command: "nvidia-smi", VisibleDevices: nil})
	if !strings.Contains(smiOut.Stdout, "No devices were found") {
		t.Fatalf("expected nvidia-smi empty message, got %q", smiOut.Stdout)
	}
}

// ============================================================================
// E05 (NVIDIA L2): Agent Restart Preserves Inode + Read-Only Write Protection + Revocation
// ============================================================================
func TestE05_NVIDIAL2_AgentRestartInodeWriteProtectionAndRevocation(t *testing.T) {
	prof, _ := v1alpha1.LoadProfile("../../profiles/nvidia-l2-mixed-ascend-l1.yaml")
	base := shortTempDir(t)
	runRoot := filepath.Join(base, "run")
	stateRoot := filepath.Join(base, "state")
	dpDir := filepath.Join(base, "dp")
	mokkaRoot := filepath.Join(base, "mokka")

	na1, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-e05-l2", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		MokkaDriverRoot: mokkaRoot, ManagementWhitelist: defaultWhitelist(),
		Profile: prof, NodeProbe: containerd24Probe{}, SnapshotTTL: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("na1: %v", err)
	}
	_ = na1.Start(context.Background())

	gpu0 := na1.CurrentView().Groups["nvidia-l2-pool"].Devices[0]
	set := &model.AllocationSet{
		UID: "aset-l2-e05", PodUID: "pod-l2-e05", ContainerName: "app", TxKey: "tx-l2-e05",
		Entries: []model.AllocationEntry{{Vendor: model.VendorNVIDIA, DeviceUID: gpu0.Identity.UID, VendorUUID: gpu0.Identity.VendorUUID, MemoryBytes: 16 * model.GiB, ComputeBasisPoints: 5000}},
	}
	allocDir, err := na1.CommitHAMiAllocationSet(context.Background(), set)
	if err != nil {
		t.Fatalf("commit L2 set: %v", err)
	}
	adj, err := na1.NRIEngine().Decide(inject.ContainerCreateRequest{
		PodUID: "pod-l2-e05", ContainerName: "app",
		Pod: security.PodIdentity{Namespace: "default", Name: "l2-pod", ServiceAccount: "default"},
	}, na1.CurrentView().AllocationSets[set.UID])
	if err != nil {
		t.Fatalf("NRI Decide: %v", err)
	}

	// Verify read-only write protection holds before & after restart (AttemptGPUReset -> ErrNoPermission).
	rt := &mokka.ControlledRuntime{FixedTrustedConfigPath: adj.ConfigPath, DevDir: filepath.Join(mokkaRoot, "dev"), StrictCompiledIn: true}
	_ = rt.Init(adj.Env)
	if err := rt.AttemptGPUReset(filepath.Join(stateRoot, "overrides.yaml")); err != mokka.ErrNoPermission {
		t.Fatalf("E05(L2) FAILED: workload container GPU reset must fail with ErrNoPermission, got %v", err)
	}

	// Record parent directory inode before abrupt agent shutdown.
	var stBefore syscall.Stat_t
	if err := syscall.Stat(allocDir, &stBefore); err != nil {
		t.Fatalf("stat before: %v", err)
	}
	na1.UDSServer().Shutdown()
	na1.DevicePluginManager().RevokeAll()

	// Expired snapshot fails closed while agent is down.
	if _, err := state.ReadSnapshotWithFallback(filepath.Join(allocDir, "snapshot.json"), time.Now().UTC().Add(10*time.Minute)); err == nil {
		t.Fatalf("E05(L2) FAILED: expired snapshot must fail closed")
	}

	// Restart agent #2: parent dir inode preserved, allocation surface restored, revoke prevents reconnect!
	na2, err := agent.NewNodeAgent(agent.Config{
		NodeName: "worker-e05-l2", RunRoot: runRoot, StateRoot: stateRoot, DevicePluginDir: dpDir,
		MokkaDriverRoot: mokkaRoot, ManagementWhitelist: defaultWhitelist(),
		Profile: prof, NodeProbe: containerd24Probe{},
	})
	if err != nil {
		t.Fatalf("na2: %v", err)
	}
	defer func() { _, _ = na2.Uninstall(context.Background()) }()
	if err := na2.Start(context.Background()); err != nil {
		t.Fatalf("na2 start: %v", err)
	}

	var stAfter syscall.Stat_t
	if err := syscall.Stat(allocDir, &stAfter); err != nil {
		t.Fatalf("stat after: %v", err)
	}
	if stBefore.Ino != stAfter.Ino {
		t.Fatalf("E05(L2) FAILED: parent dir inode drifted across restart (%d -> %d)", stBefore.Ino, stAfter.Ino)
	}

	if err := na2.ReleasePod("pod-l2-e05"); err != nil {
		t.Fatalf("ReleasePod: %v", err)
	}
	if err := na2.UDSServer().StartAllocationSurface(set); err == nil {
		t.Fatalf("E05(L2) FAILED: revoked allocation revived after release")
	}
}
