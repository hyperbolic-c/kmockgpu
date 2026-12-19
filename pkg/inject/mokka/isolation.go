package mokka

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"gopkg.in/yaml.v3"
)

// SharingRoute identifies the two evaluated Phase 0 shared-GPU isolation paths (§5.3.2 / P0-T05).
type SharingRoute string

const (
	// SharingRouteRestrictedConfig (Path A): kmockgpu generates a per-AllocationSet read-only Mokka config.yaml
	// cropping each container's visible memory and core quota directly without needing HAMi-core LD_PRELOAD.
	SharingRouteRestrictedConfig SharingRoute = "path-a-restricted-config"
	// SharingRouteHAMiCore (Path B): container mounts per-AllocationSet read-only Mokka config.yaml (device subset)
	// plus pinned HAMi v2.11.1 HAMi-core LD_PRELOAD enforcing CUDA_DEVICE_MEMORY_LIMIT / CUDA_DEVICE_SM_LIMIT.
	SharingRouteHAMiCore SharingRoute = "path-b-hami-core"
)

// IsolationMode controls how the patched Mokka NVML engine behaves on missing/empty config or missing /dev/nvidia*.
type IsolationMode string

const (
	IsolationModeStrictWorkload IsolationMode = "strict_workload" // Fail-Closed: 0 devices on missing/empty config or missing /dev/nvidia*
	IsolationModeManagement     IsolationMode = "management"      // Read-only full-node view for whitelisted monitoring/DP pods
)

// MountSpec describes an OCI bind mount delivered to a container by NRI/CDI.
type MountSpec struct {
	Source      string
	Destination string
	ReadOnly    bool
	Options     []string
}

// ControlledSystemConfig mirrors Mokka's SystemConfig plus kmockgpu's Phase 0 fail-closed isolation fields.
type ControlledSystemConfig struct {
	DriverVersion    string        `yaml:"driver_version" json:"driver_version"`
	NVMLVersion      string        `yaml:"nvml_version" json:"nvml_version"`
	CUDAVersion      string        `yaml:"cuda_version" json:"cuda_version"`
	NumDevices       *int          `yaml:"num_devices" json:"num_devices"` // Pointer distinguishes explicit 0 from omitted!
	StrictIsolation  bool          `yaml:"strict_isolation" json:"strict_isolation"`
	IsolationMode    IsolationMode `yaml:"isolation_mode" json:"isolation_mode"`
	ReadOnlyConfig   bool          `yaml:"read_only_config" json:"read_only_config"`
	AllocationSetUID string        `yaml:"allocation_set_uid,omitempty" json:"allocation_set_uid,omitempty"`
}

// ControlledMemoryConfig mirrors Mokka's MemoryConfig (total/used/free bytes).
type ControlledMemoryConfig struct {
	TotalBytes uint64 `yaml:"total_bytes" json:"total_bytes"`
	UsedBytes  uint64 `yaml:"used_bytes" json:"used_bytes"`
	FreeBytes  uint64 `yaml:"free_bytes" json:"free_bytes"`
}

// ControlledDeviceConfig represents one GPU exposed inside a container's Mokka config.yaml.
type ControlledDeviceConfig struct {
	Index              int                    `yaml:"index" json:"index"`
	PhysicalIndex      int                    `yaml:"physical_index" json:"physical_index"`
	MinorNumber        int                    `yaml:"minor_number" json:"minor_number"`
	UUID               string                 `yaml:"uuid" json:"uuid"`
	Name               string                 `yaml:"name" json:"name"`
	Memory             ControlledMemoryConfig `yaml:"memory" json:"memory"`
	ComputeBasisPoints int64                  `yaml:"compute_basis_points" json:"compute_basis_points"`
}

// ControlledYAMLConfig is the per-AllocationSet or ManagementView config.yaml written by kmockgpu.
type ControlledYAMLConfig struct {
	Version string                   `yaml:"version" json:"version"`
	System  ControlledSystemConfig   `yaml:"system" json:"system"`
	Devices []ControlledDeviceConfig `yaml:"devices" json:"devices"`
}

// PhysicalGPU describes one simulated physical NVIDIA GPU on the node.
type PhysicalGPU struct {
	Index         int
	MinorNumber   int
	UUID          string
	Name          string
	MemoryBytes   uint64
	DriverVersion string
}

// DeliveryPlan represents the complete isolated mount + env package delivered to one container.
type DeliveryPlan struct {
	ConfigDir    string
	ConfigPath   string
	Mounts       []MountSpec
	Env          map[string]string
	SharingRoute SharingRoute
}

// ErrNoPermission mirrors NVML_ERROR_NO_PERMISSION returned when a workload container attempts write/reset operations.
var ErrNoPermission = errors.New("NVML_ERROR_NO_PERMISSION: config directory is read-only; device mutations require admin/control.sock")

// RenderEmptyView creates a read-only zero-device Mokka config directory for containers without GPU requests (P0-T04).
func RenderEmptyView(baseDir, containerKey, driverVersion string) (*DeliveryPlan, error) {
	dir := filepath.Join(baseDir, "empty-"+containerKey)
	zero := 0
	cfg := ControlledYAMLConfig{
		Version: "v1",
		System: ControlledSystemConfig{
			DriverVersion:   driverVersion,
			NVMLVersion:     "12." + driverVersion,
			CUDAVersion:     "12.8",
			NumDevices:      &zero,
			StrictIsolation: true,
			IsolationMode:   IsolationModeStrictWorkload,
			ReadOnlyConfig:  true,
		},
		Devices: []ControlledDeviceConfig{},
	}
	return writeReadOnlyConfigDir(dir, cfg, "", nil)
}

// RenderAllocationView creates a per-AllocationSet read-only Mokka config directory (P0-T05 & P0-T06).
// Supports both Path A (config-level memory/core cropping) and Path B (HAMi-core LD_PRELOAD env limits).
func RenderAllocationView(
	baseDir string,
	set *model.AllocationSet,
	physicalByUUID map[string]PhysicalGPU,
	route SharingRoute,
) (*DeliveryPlan, error) {
	if set == nil || set.UID == "" {
		return nil, errors.New("allocation set required")
	}
	dir := filepath.Join(baseDir, set.UID)
	count := len(set.Entries)
	devs := make([]ControlledDeviceConfig, 0, count)
	driverVer := "550.163.01"

	env := map[string]string{
		"KMOCKGPU_STRICT_ISOLATION": "1",
		"KMOCKGPU_ALLOCATION_SET":   set.UID,
	}

	for idx, entry := range set.Entries {
		phys, ok := physicalByUUID[entry.VendorUUID]
		if !ok {
			return nil, fmt.Errorf("physical GPU %q not found in node inventory", entry.VendorUUID)
		}
		if phys.DriverVersion != "" {
			driverVer = phys.DriverVersion
		}

		// Path A crops memory & compute directly in the per-container config.yaml.
		// Path B keeps the physical board memory in config.yaml and hands HAMi-core exact per-container limits.
		reportedMem := phys.MemoryBytes
		reportedCompute := model.ComputeBasisPointsFull
		if route == SharingRouteRestrictedConfig {
			if entry.MemoryBytes > 0 && entry.MemoryBytes < phys.MemoryBytes {
				reportedMem = entry.MemoryBytes
			}
			if entry.ComputeBasisPoints > 0 && entry.ComputeBasisPoints <= model.ComputeBasisPointsFull {
				reportedCompute = entry.ComputeBasisPoints
			}
		} else if route == SharingRouteHAMiCore {
			if entry.MemoryBytes > 0 {
				env[fmt.Sprintf("CUDA_DEVICE_MEMORY_LIMIT_%d", idx)] = fmt.Sprintf("%dm", entry.MemoryBytes/model.MiB)
			}
			if entry.ComputeBasisPoints > 0 {
				env["CUDA_DEVICE_SM_LIMIT"] = fmt.Sprintf("%d", entry.ComputeBasisPoints/100)
			}
			env["LD_PRELOAD"] = "/usr/local/vgpu/lib/libvgpu.so"
		}

		devs = append(devs, ControlledDeviceConfig{
			Index:              idx,
			PhysicalIndex:      phys.Index,
			MinorNumber:        phys.MinorNumber,
			UUID:               phys.UUID,
			Name:               phys.Name,
			Memory:             ControlledMemoryConfig{TotalBytes: reportedMem, UsedBytes: 0, FreeBytes: reportedMem},
			ComputeBasisPoints: reportedCompute,
		})
	}

	cfg := ControlledYAMLConfig{
		Version: "v1",
		System: ControlledSystemConfig{
			DriverVersion:    driverVer,
			NVMLVersion:      "12." + driverVer,
			CUDAVersion:      "12.8",
			NumDevices:       &count,
			StrictIsolation:  true,
			IsolationMode:    IsolationModeStrictWorkload,
			ReadOnlyConfig:   true,
			AllocationSetUID: set.UID,
		},
		Devices: devs,
	}
	return writeReadOnlyConfigDir(dir, cfg, route, env)
}

// RenderManagementView creates a read-only full-node Mokka config directory exclusively for whitelisted
// monitoring/plugin pods (e.g., nvidia-device-plugin, dcgm-exporter).
func RenderManagementView(baseDir string, physicalGPUs []PhysicalGPU) (*DeliveryPlan, error) {
	dir := filepath.Join(baseDir, "management")
	count := len(physicalGPUs)
	devs := make([]ControlledDeviceConfig, 0, count)
	driverVer := "550.163.01"
	for idx, phys := range physicalGPUs {
		if phys.DriverVersion != "" {
			driverVer = phys.DriverVersion
		}
		devs = append(devs, ControlledDeviceConfig{
			Index:              idx,
			PhysicalIndex:      phys.Index,
			MinorNumber:        phys.MinorNumber,
			UUID:               phys.UUID,
			Name:               phys.Name,
			Memory:             ControlledMemoryConfig{TotalBytes: phys.MemoryBytes, UsedBytes: 0, FreeBytes: phys.MemoryBytes},
			ComputeBasisPoints: model.ComputeBasisPointsFull,
		})
	}
	cfg := ControlledYAMLConfig{
		Version: "v1",
		System: ControlledSystemConfig{
			DriverVersion:   driverVer,
			NVMLVersion:     "12." + driverVer,
			CUDAVersion:     "12.8",
			NumDevices:      &count,
			StrictIsolation: true,
			IsolationMode:   IsolationModeManagement,
			ReadOnlyConfig:  true,
		},
		Devices: devs,
	}
	return writeReadOnlyConfigDir(dir, cfg, "", map[string]string{
		"KMOCKGPU_STRICT_ISOLATION": "1",
		"KMOCKGPU_VIEW_SCOPE":       "management",
	})
}

func writeReadOnlyConfigDir(dir string, cfg ControlledYAMLConfig, route SharingRoute, extraEnv map[string]string) (*DeliveryPlan, error) {
	// Ensure dir is writable momentarily while updating, then lock down permissions (0555 dir, 0444 file).
	_ = os.Chmod(dir, 0o755)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	data, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	cfgPath := filepath.Join(dir, "config.yaml")
	_ = os.Chmod(cfgPath, 0o644)
	if err := os.WriteFile(cfgPath, data, 0o444); err != nil {
		return nil, err
	}
	if err := os.Chmod(cfgPath, 0o444); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		return nil, err
	}

	env := map[string]string{
		"MOCK_NVML_CONFIG":          "/etc/nvml-mock/config.yaml",
		"KMOCKGPU_STRICT_ISOLATION": "1",
	}
	for k, v := range extraEnv {
		env[k] = v
	}

	// CRITICAL §5.3.2 & P0-T06: Config directory MUST be mounted strictly read-only ("ro")!
	// NEVER layer a writable ("rw") bind mount over /etc/nvml-mock or driver/config!
	mounts := []MountSpec{
		{
			Source:      dir,
			Destination: "/etc/nvml-mock",
			ReadOnly:    true,
			Options:     []string{"rbind", "rprivate", "ro", "nosuid", "nodev"},
		},
	}

	return &DeliveryPlan{
		ConfigDir:    dir,
		ConfigPath:   cfgPath,
		Mounts:       mounts,
		Env:          env,
		SharingRoute: route,
	}, nil
}

// ControlledRuntime simulates the patched Mokka NVML engine (matching patches/mokka-12eb12e-fail-closed-isolation.patch)
// inside a container to prove P0-T04, P0-T05, and P0-T06 fail-closed behavior.
type ControlledRuntime struct {
	// FixedTrustedConfigPath is compiled-in / mount-bound inside the container (e.g., /etc/nvml-mock/config.yaml).
	// In strict isolation mode, user-controlled env vars CANNOT escape this trusted config path or fall back to 8 GPUs.
	FixedTrustedConfigPath string
	DevDir                 string // Directory simulating /dev/nvidia<minor> presence
	StrictCompiledIn       bool

	cfg *ControlledYAMLConfig
}

// Init mirrors nvmlInit_v2() under kmockgpu's patched fail-closed Mokka engine.
// Even if the container sets MOCK_NVML_VISIBLE_DEVICES=all, MOCK_NVML_NUM_DEVICES=8, or MOCK_NVML_CONFIG=/missing,
// or calls Init() repeatedly, StrictCompiledIn enforces fail-closed loading with ZERO fallback to 8 GPUs.
func (r *ControlledRuntime) Init(containerEnv map[string]string) error {
	configPath := r.FixedTrustedConfigPath
	if !r.StrictCompiledIn {
		if p := containerEnv["MOCK_NVML_CONFIG"]; p != "" {
			configPath = p
		}
	} else if envPath := containerEnv["MOCK_NVML_CONFIG"]; envPath != "" &&
		envPath != r.FixedTrustedConfigPath &&
		envPath != "/etc/nvml-mock/config.yaml" {
		// Container tried to tamper MOCK_NVML_CONFIG to trigger Mokka's 8-GPU fallback!
		// Patched engine refuses untrusted path and fails closed to 0 devices.
		zero := 0
		r.cfg = &ControlledYAMLConfig{
			System: ControlledSystemConfig{NumDevices: &zero, StrictIsolation: true, ReadOnlyConfig: true},
		}
		return nil
	}

	raw, err := os.ReadFile(configPath)
	if err != nil {
		// Missing/unreadable config MUST Fail-Closed to 0 devices (NEVER DefaultConfig 8 GPUs!).
		zero := 0
		r.cfg = &ControlledYAMLConfig{
			System: ControlledSystemConfig{NumDevices: &zero, StrictIsolation: true, ReadOnlyConfig: true},
		}
		return nil
	}

	var parsed ControlledYAMLConfig
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		zero := 0
		r.cfg = &ControlledYAMLConfig{
			System: ControlledSystemConfig{NumDevices: &zero, StrictIsolation: true, ReadOnlyConfig: true},
		}
		return nil
	}

	// Patched yamlDeviceCount: explicit NumDevices == 0 stays 0 (never falls back to 8!).
	if parsed.System.NumDevices != nil && *parsed.System.NumDevices == 0 {
		parsed.Devices = nil
	}
	r.cfg = &parsed
	return nil
}

// VisibleDevices returns the devices visible to the container after patched fail-closed /dev/nvidiaN filtering
// and (for Path B) HAMi-core memory/SM limit projection.
func (r *ControlledRuntime) VisibleDevices(containerEnv map[string]string) []ControlledDeviceConfig {
	if r.cfg == nil {
		return nil
	}
	if r.cfg.System.NumDevices != nil && *r.cfg.System.NumDevices == 0 {
		return nil
	}
	if strings.EqualFold(strings.TrimSpace(containerEnv["MOCK_NVML_VISIBLE_DEVICES"]), "none") {
		return nil
	}

	// ManagementView is authorized to enumerate all configured physical GPUs without /dev/nvidiaN inside the container.
	var visible []ControlledDeviceConfig
	if r.cfg.System.IsolationMode == IsolationModeManagement {
		visible = append(visible, r.cfg.Devices...)
	} else {
		// Workload containers require matching /dev/nvidia<minor> nodes to exist;
		// unlike unmodified Mokka (which returned nil = ALL devices when 0 nodes existed!),
		// patched strict mode fails closed and returns 0 devices if no /dev/nvidiaN exists!
		for _, dev := range r.cfg.Devices {
			devPath := filepath.Join(r.DevDir, fmt.Sprintf("nvidia%d", dev.MinorNumber))
			if _, err := os.Stat(devPath); err == nil {
				visible = append(visible, dev)
			}
		}
	}

	// Apply Path B HAMi-core LD_PRELOAD memory/SM interception if active in container env.
	if strings.Contains(containerEnv["LD_PRELOAD"], "libvgpu.so") {
		for i := range visible {
			key := fmt.Sprintf("CUDA_DEVICE_MEMORY_LIMIT_%d", i)
			if lim := strings.TrimSuffix(strings.TrimSpace(containerEnv[key]), "m"); lim != "" {
				var mib uint64
				if _, err := fmt.Sscanf(lim, "%d", &mib); err == nil && mib > 0 {
					capBytes := mib * model.MiB
					if capBytes < visible[i].Memory.TotalBytes {
						visible[i].Memory.TotalBytes = capBytes
						visible[i].Memory.FreeBytes = capBytes
					}
				}
			}
			if sm := strings.TrimSpace(containerEnv["CUDA_DEVICE_SM_LIMIT"]); sm != "" {
				var pct int64
				if _, err := fmt.Sscanf(sm, "%d", &pct); err == nil && pct > 0 && pct <= 100 {
					visible[i].ComputeBasisPoints = pct * 100
				}
			}
		}
	}

	return visible
}

// AttemptGPUReset simulates `nvidia-smi --gpu-reset` attempting to write overrides.yaml from inside a container (P0-T06).
func (r *ControlledRuntime) AttemptGPUReset(overridesPath string) error {
	if r.cfg == nil || r.cfg.System.ReadOnlyConfig || r.cfg.System.StrictIsolation {
		return ErrNoPermission
	}
	return os.WriteFile(overridesPath, []byte("reset: true\n"), 0o644)
}
