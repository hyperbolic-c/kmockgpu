package inject

import (
	"fmt"
	"path/filepath"

	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
)

// InjectionScope records which strictly isolated view the NRI engine granted to a container.
type InjectionScope string

const (
	ScopeEmptyView      InjectionScope = "empty"
	ScopeAllocationView InjectionScope = "allocation"
	ScopeManagementView InjectionScope = "management"
)

// ContainerCreateRequest models an incoming containerd NRI CreateContainer hook request.
type ContainerCreateRequest struct {
	Pod           security.PodIdentity
	PodUID        string
	ContainerName string
}

// ContainerAdjustment represents the OCI mounts, device nodes, and env vars returned by NRI.
type ContainerAdjustment struct {
	Scope         InjectionScope
	ConfigDir     string
	ConfigPath    string
	Mounts        []mokka.MountSpec
	DeviceNodes   []mokka.CDIDeviceNode
	Env           map[string]string
	SharingRoute  mokka.SharingRoute
	AllocationUID string
}

// NRIEngineConfig configures kmockgpu's Phase 1C NVIDIA L2 NRI injection engine (§5.3.2).
type NRIEngineConfig struct {
	DriverRoot      string
	AllocConfigRoot string
	DriverVersion   string
	SharingRoute    mokka.SharingRoute
	Whitelist       []security.ManagementWhitelistRule
	PhysicalGPUs    []mokka.PhysicalGPU
}

// NRIEngine evaluates container creation requests and produces strictly isolated, read-only OCI adjustments.
type NRIEngine struct {
	cfg        NRIEngineConfig
	physByUUID map[string]mokka.PhysicalGPU
}

// NewNRIEngine builds an NRIEngine for NVIDIA L2 container delivery.
func NewNRIEngine(cfg NRIEngineConfig) *NRIEngine {
	if cfg.DriverVersion == "" {
		cfg.DriverVersion = "550.163.01"
	}
	if cfg.SharingRoute == "" {
		cfg.SharingRoute = mokka.SharingRouteHAMiCore
	}
	byUUID := make(map[string]mokka.PhysicalGPU, len(cfg.PhysicalGPUs))
	for _, p := range cfg.PhysicalGPUs {
		byUUID[p.UUID] = p
	}
	return &NRIEngine{
		cfg:        cfg,
		physByUUID: byUUID,
	}
}

// Decide evaluates a container creation request against the cluster-admin ManagementView whitelist
// and the container's authoritative AllocationSet (nil if no NVIDIA GPU was allocated).
func (e *NRIEngine) Decide(req ContainerCreateRequest, allocSet *model.AllocationSet) (*ContainerAdjustment, error) {
	devRoot := filepath.Join(e.cfg.DriverRoot, "dev")
	roOpts := []string{"rbind", "rprivate", "ro", "nosuid", "nodev"}

	driverOverlayMounts := []mokka.MountSpec{
		{
			Source:      filepath.Join(e.cfg.DriverRoot, "usr", "lib64", "libnvidia-ml.so.1"),
			Destination: "/usr/lib64/libnvidia-ml.so.1",
			ReadOnly:    true,
			Options:     roOpts,
		},
		{
			Source:      filepath.Join(e.cfg.DriverRoot, "usr", "bin", "nvidia-smi"),
			Destination: "/usr/bin/nvidia-smi",
			ReadOnly:    true,
			Options:     roOpts,
		},
	}

	// 1. Whitelisted management/monitoring Pod (e.g., nvidia-device-plugin, dcgm-exporter, hami DP).
	//    Self-declared Pod annotations are NEVER trusted (enforced by security.AuthorizeManagementView).
	if security.AuthorizeManagementView(req.Pod, e.cfg.Whitelist) {
		mgmtPlan, err := mokka.RenderManagementView(e.cfg.DriverRoot, e.cfg.PhysicalGPUs)
		if err != nil {
			return nil, fmt.Errorf("render management view: %w", err)
		}
		nodes := []mokka.CDIDeviceNode{
			{Path: "/dev/nvidiactl", HostPath: filepath.Join(devRoot, "nvidiactl")},
			{Path: "/dev/nvidia-uvm", HostPath: filepath.Join(devRoot, "nvidia-uvm")},
			{Path: "/dev/nvidia-uvm-tools", HostPath: filepath.Join(devRoot, "nvidia-uvm-tools")},
		}
		for _, p := range e.cfg.PhysicalGPUs {
			nodes = append(nodes, mokka.CDIDeviceNode{
				Path:     fmt.Sprintf("/dev/nvidia%d", p.MinorNumber),
				HostPath: filepath.Join(devRoot, fmt.Sprintf("nvidia%d", p.MinorNumber)),
			})
		}
		return &ContainerAdjustment{
			Scope:       ScopeManagementView,
			ConfigDir:   mgmtPlan.ConfigDir,
			ConfigPath:  mgmtPlan.ConfigPath,
			Mounts:      append(driverOverlayMounts, mgmtPlan.Mounts...),
			DeviceNodes: nodes,
			Env:         mgmtPlan.Env,
		}, nil
	}

	// 2. Allocated workload container: MUST strictly verify req.PodUID == allocSet.PodUID AND
	//    req.ContainerName == allocSet.ContainerName (P1-10)! Never accept mismatched/foreign AllocationSet!
	nvidiaEntries := filterNVIDIAEntries(allocSet)
	if allocSet != nil &&
		req.PodUID != "" &&
		req.ContainerName != "" &&
		allocSet.PodUID == req.PodUID &&
		allocSet.ContainerName == req.ContainerName &&
		len(nvidiaEntries) > 0 &&
		(allocSet.Phase == model.AllocationPhaseBound || allocSet.Phase == model.AllocationPhaseRunning) {
		filteredSet := *allocSet
		filteredSet.Entries = nvidiaEntries
		allocPlan, err := mokka.RenderAllocationView(e.cfg.AllocConfigRoot, &filteredSet, e.physByUUID, e.cfg.SharingRoute)
		if err != nil {
			return nil, fmt.Errorf("render allocation view for %s: %w", allocSet.UID, err)
		}
		nodes := []mokka.CDIDeviceNode{
			{Path: "/dev/nvidiactl", HostPath: filepath.Join(devRoot, "nvidiactl")},
			{Path: "/dev/nvidia-uvm", HostPath: filepath.Join(devRoot, "nvidia-uvm")},
			{Path: "/dev/nvidia-uvm-tools", HostPath: filepath.Join(devRoot, "nvidia-uvm-tools")},
		}
		seenMinor := make(map[int]bool)
		for _, entry := range nvidiaEntries {
			if phys, ok := e.physByUUID[entry.VendorUUID]; ok && !seenMinor[phys.MinorNumber] {
				seenMinor[phys.MinorNumber] = true
				nodes = append(nodes, mokka.CDIDeviceNode{
					Path:     fmt.Sprintf("/dev/nvidia%d", phys.MinorNumber),
					HostPath: filepath.Join(devRoot, fmt.Sprintf("nvidia%d", phys.MinorNumber)),
				})
			}
		}
		return &ContainerAdjustment{
			Scope:         ScopeAllocationView,
			ConfigDir:     allocPlan.ConfigDir,
			ConfigPath:    allocPlan.ConfigPath,
			Mounts:        append(driverOverlayMounts, allocPlan.Mounts...),
			DeviceNodes:   nodes,
			Env:           allocPlan.Env,
			SharingRoute:  e.cfg.SharingRoute,
			AllocationUID: allocSet.UID,
		}, nil
	}

	// 3. Unallocated workload container (EmptyView): zero /dev/nvidia* nodes, read-only num_devices=0 config!
	key := req.PodUID + "-" + req.ContainerName
	if key == "-" {
		key = "unallocated"
	}
	emptyPlan, err := mokka.RenderEmptyView(e.cfg.AllocConfigRoot, key, e.cfg.DriverVersion)
	if err != nil {
		return nil, fmt.Errorf("render empty view: %w", err)
	}
	emptyPlan.Env["MOCK_NVML_VISIBLE_DEVICES"] = "none"
	return &ContainerAdjustment{
		Scope:       ScopeEmptyView,
		ConfigDir:   emptyPlan.ConfigDir,
		ConfigPath:  emptyPlan.ConfigPath,
		Mounts:      append(driverOverlayMounts, emptyPlan.Mounts...),
		DeviceNodes: nil, // ZERO /dev/nvidia* nodes for unallocated containers!
		Env:         emptyPlan.Env,
	}, nil
}

func filterNVIDIAEntries(set *model.AllocationSet) []model.AllocationEntry {
	if set == nil {
		return nil
	}
	var out []model.AllocationEntry
	for _, e := range set.Entries {
		if e.Vendor == model.VendorNVIDIA {
			out = append(out, e)
		}
	}
	return out
}
