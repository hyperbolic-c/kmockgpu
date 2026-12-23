package mokka

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// CDISpec mirrors the Container Device Interface (CDI) v0.6.0 specification
// generated strictly with read-only ("ro") config directory mounts (§5.3.2).
type CDISpec struct {
	CDIVersion     string      `json:"cdiVersion"`
	Kind           string      `json:"kind"`
	Devices        []CDIDevice `json:"devices"`
	ContainerEdits CDIEdits    `json:"containerEdits"`
}

type CDIDevice struct {
	Name           string   `json:"name"`
	ContainerEdits CDIEdits `json:"containerEdits"`
}

type CDIEdits struct {
	Env         []string        `json:"env,omitempty"`
	DeviceNodes []CDIDeviceNode `json:"deviceNodes,omitempty"`
	Mounts      []CDIMount      `json:"mounts,omitempty"`
}

type CDIDeviceNode struct {
	Path     string `json:"path"`
	HostPath string `json:"hostPath"`
}

type CDIMount struct {
	HostPath      string   `json:"hostPath"`
	ContainerPath string   `json:"containerPath"`
	Options       []string `json:"options"`
}

// StagedNodeSurface records all paths staged by the NVIDIA L2 Mokka bridge on a node.
type StagedNodeSurface struct {
	DriverRoot       string
	PCISysfsDir      string
	ProcDriverDir    string
	KmodFile         string
	ManagementDir    string
	ManagementConfig string
	CDISpecPath      string
	GPUCount         int
}

// StageNodeDriverTree stages node-level NVIDIA L2 surfaces (PCI sysfs, /proc/driver/nvidia, kmod,
// read-only ManagementView config, and optional CDI spec) strictly isolated from L1 surfaces of other vendors (E01).
func StageNodeDriverTree(driverRoot, cdiDir string, gpus []model.DeviceSpec, enableCDI bool) (*StagedNodeSurface, error) {
	if driverRoot == "" {
		return nil, fmt.Errorf("mokka driverRoot must not be empty")
	}

	pciDir := filepath.Join(driverRoot, "pci-sysfs")
	procDir := filepath.Join(driverRoot, "proc", "driver", "nvidia")
	devDir := filepath.Join(driverRoot, "dev")
	kmodDir := filepath.Join(driverRoot, "kmod")
	for _, d := range []string{pciDir, filepath.Join(procDir, "gpus"), devDir, kmodDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("create mokka dir %s: %w", d, err)
		}
	}

	driverVer := "550.163.01"
	physList := make([]PhysicalGPU, 0, len(gpus))

	for _, d := range gpus {
		if !d.BusPresent {
			continue
		}
		if d.DriverVersion != "" {
			driverVer = d.DriverVersion
		}
		physList = append(physList, PhysicalGPU{
			Index:         d.Identity.PhysicalIndex,
			MinorNumber:   d.Identity.PhysicalIndex,
			UUID:          d.Identity.VendorUUID,
			Name:          d.Model,
			MemoryBytes:   d.PhysicalMemoryBytes,
			DriverVersion: driverVer,
		})

		// 1. Stage PCI sysfs entry for this NVIDIA GPU (Vendor 0x10de, Class 0x030200).
		bdf := d.Identity.EffectiveBDF
		if bdf == "" {
			bdf = fmt.Sprintf("0000:%02x:00.0", d.Identity.PhysicalIndex+1)
		}
		devSysDir := filepath.Join(pciDir, bdf)
		if err := os.MkdirAll(devSysDir, 0o755); err != nil {
			return nil, err
		}
		sysFiles := map[string]string{
			"vendor":    "0x10de\n",
			"device":    pciDeviceIDForModel(d.Model) + "\n",
			"class":     "0x030200\n",
			"numa_node": fmt.Sprintf("%d\n", d.Identity.NUMANode),
		}
		for name, content := range sysFiles {
			if err := writeReadOnlyFile(filepath.Join(devSysDir, name), []byte(content)); err != nil {
				return nil, err
			}
		}

		// 2. Stage /proc/driver/nvidia/gpus/<bdf>/information.
		procGPUDir := filepath.Join(procDir, "gpus", bdf)
		if err := os.MkdirAll(procGPUDir, 0o755); err != nil {
			return nil, err
		}
		info := fmt.Sprintf("Model: \t\t %s\nIRQ:   \t\t 128\nGPU UUID: \t %s\nDevice Minor: \t %d\n",
			d.Model, d.Identity.VendorUUID, d.Identity.PhysicalIndex)
		if err := writeReadOnlyFile(filepath.Join(procGPUDir, "information"), []byte(info)); err != nil {
			return nil, err
		}

		// 3. Stage simulated /dev/nvidia<minor> marker.
		devNode := filepath.Join(devDir, fmt.Sprintf("nvidia%d", d.Identity.PhysicalIndex))
		if err := os.WriteFile(devNode, nil, 0o660); err != nil {
			return nil, err
		}
	}

	// Control device markers.
	for _, ctrl := range []string{"nvidiactl", "nvidia-uvm", "nvidia-uvm-tools"} {
		if err := os.WriteFile(filepath.Join(devDir, ctrl), nil, 0o660); err != nil {
			return nil, err
		}
	}

	// Stage /proc/driver/nvidia/version & params.
	versionTxt := fmt.Sprintf("NVRM version: NVIDIA UNIX x86_64 Kernel Module  %s  (kmockgpu-mokka-12eb12e)\n", driverVer)
	if err := writeReadOnlyFile(filepath.Join(procDir, "version"), []byte(versionTxt)); err != nil {
		return nil, err
	}
	if err := writeReadOnlyFile(filepath.Join(procDir, "params"), []byte("ModifyDeviceFiles: 1\nDeviceFileUID: 0\nDeviceFileGID: 0\nDeviceFileMode: 438\n")); err != nil {
		return nil, err
	}

	// Stage kernel module entries.
	kmodFile := filepath.Join(kmodDir, "modules")
	kmodContent := "nvidia 57180160 0 - Live 0x0000000000000000 (OE)\nnvidia_uvm 3481600 0 - Live 0x0000000000000000 (OE)\nnvidia_modeset 1605632 0 - Live 0x0000000000000000 (OE)\n"
	if err := writeReadOnlyFile(kmodFile, []byte(kmodContent)); err != nil {
		return nil, err
	}

	// Stage read-only ManagementView config (for whitelisted nvidia-device-plugin / dcgm-exporter / hami DP).
	mgmtPlan, err := RenderManagementView(driverRoot, physList)
	if err != nil {
		return nil, fmt.Errorf("render mokka management view: %w", err)
	}

	surf := &StagedNodeSurface{
		DriverRoot:       driverRoot,
		PCISysfsDir:      pciDir,
		ProcDriverDir:    procDir,
		KmodFile:         kmodFile,
		ManagementDir:    mgmtPlan.ConfigDir,
		ManagementConfig: mgmtPlan.ConfigPath,
		GPUCount:         len(physList),
	}

	// Optionally generate read-only CDI Spec (ONLY on containerd >= 2.1 raw/cdi mode, NEVER rw mounts!).
	if enableCDI && cdiDir != "" {
		cdiPath, err := writeReadOnlyCDISpec(cdiDir, driverRoot, physList)
		if err != nil {
			return nil, fmt.Errorf("write mokka CDI spec: %w", err)
		}
		surf.CDISpecPath = cdiPath
	}

	return surf, nil
}

func writeReadOnlyCDISpec(cdiDir, driverRoot string, gpus []PhysicalGPU) (string, error) {
	if err := os.MkdirAll(cdiDir, 0o755); err != nil {
		return "", err
	}
	roOpts := []string{"ro", "nosuid", "nodev", "bind"}
	devRoot := filepath.Join(driverRoot, "dev")

	spec := CDISpec{
		CDIVersion: "0.6.0",
		Kind:       "nvidia.com/gpu",
		ContainerEdits: CDIEdits{
			Env: []string{
				"NVIDIA_VISIBLE_DEVICES=void",
				"KMOCKGPU_STRICT_ISOLATION=1",
				"MOCK_NVML_CONFIG=/etc/nvml-mock/config.yaml",
			},
			DeviceNodes: []CDIDeviceNode{
				{Path: "/dev/nvidiactl", HostPath: filepath.Join(devRoot, "nvidiactl")},
				{Path: "/dev/nvidia-uvm", HostPath: filepath.Join(devRoot, "nvidia-uvm")},
				{Path: "/dev/nvidia-uvm-tools", HostPath: filepath.Join(devRoot, "nvidia-uvm-tools")},
			},
			Mounts: []CDIMount{
				{
					HostPath:      filepath.Join(driverRoot, "usr", "lib64", "libnvidia-ml.so.1"),
					ContainerPath: "/usr/lib64/libnvidia-ml.so.1",
					Options:       roOpts,
				},
				{
					HostPath:      filepath.Join(driverRoot, "usr", "bin", "nvidia-smi"),
					ContainerPath: "/usr/bin/nvidia-smi",
					Options:       roOpts,
				},
			},
		},
	}

	allNodes := make([]CDIDeviceNode, 0, len(gpus))
	for _, g := range gpus {
		node := CDIDeviceNode{
			Path:     fmt.Sprintf("/dev/nvidia%d", g.MinorNumber),
			HostPath: filepath.Join(devRoot, fmt.Sprintf("nvidia%d", g.MinorNumber)),
		}
		allNodes = append(allNodes, node)
		spec.Devices = append(spec.Devices, CDIDevice{
			Name: fmt.Sprintf("%d", g.Index),
			ContainerEdits: CDIEdits{
				DeviceNodes: []CDIDeviceNode{node},
			},
		})
	}
	// Management CDI entry uses strictly READ-ONLY management config directory!
	spec.Devices = append(spec.Devices, CDIDevice{
		Name: "management",
		ContainerEdits: CDIEdits{
			DeviceNodes: allNodes,
			Mounts: []CDIMount{
				{
					HostPath:      filepath.Join(driverRoot, "management"),
					ContainerPath: "/etc/nvml-mock",
					Options:       roOpts,
				},
			},
		},
	})

	raw, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return "", err
	}
	cdiPath := filepath.Join(cdiDir, "kmockgpu-nvidia.json")
	if err := os.WriteFile(cdiPath, raw, 0o644); err != nil {
		return "", err
	}
	return cdiPath, nil
}

// CleanupDriverTree restores writable directory bits on read-only staged dirs and removes child L2 Mokka artifacts
// while keeping the mounted driverRoot directory itself intact to avoid hostPath EBUSY errors (E01/E17, Codex P1-10a).
func CleanupDriverTree(driverRoot, cdiDir string) error {
	if driverRoot != "" {
		entries, err := os.ReadDir(driverRoot)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			_ = filepath.Walk(driverRoot, func(p string, info os.FileInfo, walkErr error) error {
				if walkErr != nil {
					return nil
				}
				if info.IsDir() {
					_ = os.Chmod(p, 0o755)
				} else {
					_ = os.Chmod(p, 0o644)
				}
				return nil
			})
			for _, entry := range entries {
				if rerr := os.RemoveAll(filepath.Join(driverRoot, entry.Name())); rerr != nil {
					return rerr
				}
			}
			// Remove empty dir when not a mount point; ignore EBUSY on active hostPath mount roots (Codex P1-10a).
			if rerr := os.Remove(driverRoot); rerr != nil && !os.IsNotExist(rerr) && !errors.Is(rerr, syscall.EBUSY) {
				return rerr
			}
		}
	}
	if cdiDir != "" {
		_ = os.Remove(filepath.Join(cdiDir, "kmockgpu-nvidia.json"))
	}
	return nil
}

func writeReadOnlyFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func pciDeviceIDForModel(modelName string) string {
	m := strings.ToUpper(modelName)
	switch {
	case strings.Contains(m, "A100") && strings.Contains(m, "40"):
		return "0x20b0"
	case strings.Contains(m, "A100"):
		return "0x20b2"
	case strings.Contains(m, "H100"):
		return "0x2330"
	case strings.Contains(m, "L40S"):
		return "0x26b9"
	default:
		return "0x20b2"
	}
}
