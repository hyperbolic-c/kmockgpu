package nvidia

import (
	"context"
	"fmt"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
)

const (
	DefaultResourceName  = "nvidia.com/gpu"
	DefaultDriverVersion = "550.163.01"
)

// Plugin implements NVIDIA whole-card L1-A, Unified Exporter metrics, and built-in nvidia-smi CLI.
type Plugin struct {
	groups map[string]v1alpha1.AcceleratorGroupSpec
}

// New creates a new NVIDIA vendor plugin.
func New(groups ...v1alpha1.AcceleratorGroupSpec) *Plugin {
	m := make(map[string]v1alpha1.AcceleratorGroupSpec, len(groups))
	for _, g := range groups {
		m[g.Name] = g
	}
	return &Plugin{groups: m}
}

func (p *Plugin) ID() model.VendorID { return model.VendorNVIDIA }

func (p *Plugin) Capabilities() vendors.Capabilities {
	return vendors.Capabilities{
		L1WholeCard: true,
		L1HAMi:      true,
		L2Hardware:  true, // via pinned Mokka bridge in Phase 1C
		UnifiedCLI:  true,
		Metrics:     true,
	}
}

func (p *Plugin) DefaultWholeCardResource(_ v1alpha1.AcceleratorGroupSpec) string {
	return DefaultResourceName
}

func (p *Plugin) ValidateProfile(group v1alpha1.AcceleratorGroupSpec) error {
	if group.Vendor != model.VendorNVIDIA {
		return fmt.Errorf("nvidia plugin received vendor %q", group.Vendor)
	}
	if group.Model == "" {
		return fmt.Errorf("group %q: nvidia model must not be empty", group.Name)
	}
	return nil
}

func (p *Plugin) BuildInventory(node model.NodeMeta, group v1alpha1.AcceleratorGroupSpec, idStore *model.InventoryIDStore) (model.Inventory, error) {
	if err := p.ValidateProfile(group); err != nil {
		return model.Inventory{}, err
	}
	p.groups[group.Name] = group
	return vendors.BuildWholeCardInventory(node, group, idStore, DefaultDriverVersion, formatNVIDIAUUID)
}

const (
	MaxHAMiDeviceSplit    = v1alpha1.MaxHAMiSplitCount
	MaxHAMiVirtualDevices = 4096
)

// EffectiveHAMiDeviceSplit returns the bounded per-GPU virtual slice slot count advertised to kubelet
// and HAMi scheduler when HAMi L1-B/C sharing is enabled on an NVIDIA group (default 10, max 64; Codex P0-05).
func EffectiveHAMiDeviceSplit(group v1alpha1.AcceleratorGroupSpec) int32 {
	if group.Resources.Sharing.MaxInstances > 0 {
		if group.Resources.Sharing.MaxInstances > MaxHAMiDeviceSplit {
			return MaxHAMiDeviceSplit
		}
		return int32(group.Resources.Sharing.MaxInstances)
	}
	return 10
}

func (p *Plugin) BuildResources(view model.ImmutableView) ([]model.ResourceSpec, error) {
	var specs []model.ResourceSpec
	for name, group := range p.groups {
		inv, ok := view.Groups[name]
		if !ok {
			continue
		}
		resName, owned := vendors.KmockOwnedWholeCardResource(group, DefaultResourceName)
		if !owned {
			continue
		}
		if group.HAMi != nil && group.HAMi.Enabled {
			if group.Resources.Sharing.MaxInstances < 0 || group.Resources.Sharing.MaxInstances > MaxHAMiDeviceSplit {
				return nil, fmt.Errorf("group %q invalid sharing.maxInstances=%d (must be 0..%d)",
					group.Name, group.Resources.Sharing.MaxInstances, MaxHAMiDeviceSplit)
			}
			split := int(EffectiveHAMiDeviceSplit(group))
			presentCards := 0
			for _, d := range inv.Devices {
				if d.BusPresent {
					presentCards++
				}
			}
			if presentCards > 0 && presentCards > MaxHAMiVirtualDevices/split {
				return nil, fmt.Errorf("group %q projected virtual NVIDIA device count (%d*%d) exceeds safety limit %d",
					group.Name, presentCards, split, MaxHAMiVirtualDevices)
			}
			devs := make([]model.ResourceDevice, 0, presentCards*split)
			for _, d := range inv.Devices {
				if !d.BusPresent {
					continue
				}
				var numa []int64
				if group.Resources.Registration.IncludeTopology {
					numa = []int64{int64(d.Identity.NUMANode)}
				}
				for s := range split {
					devs = append(devs, model.ResourceDevice{
						KubeletDevID:   fmt.Sprintf("%s-vgpu-%d", d.Identity.UID, s),
						OwnerDeviceUID: d.Identity.UID,
						Healthy:        d.Healthy,
						NUMANodes:      numa,
					})
				}
			}
			specs = append(specs, model.ResourceSpec{
				Vendor:               group.Vendor,
				GroupName:            group.Name,
				ResourceName:         resName,
				Devices:              devs,
				MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
				IncludeTopology:      group.Resources.Registration.IncludeTopology,
			})
			continue
		}
		specs = append(specs, vendors.BuildWholeCardResourceSpec(view, group, resName))
	}
	return specs, nil
}

func (p *Plugin) Collect(view model.ImmutableView) ([]model.MetricSample, error) {
	var samples []model.MetricSample
	for name, group := range p.groups {
		if group.OwnershipPlan.MetricsPublisher != ownership.PublisherKmockGPU {
			continue
		}
		inv, ok := view.Groups[name]
		if !ok {
			continue
		}
		for _, d := range inv.Devices {
			if !d.BusPresent {
				continue
			}
			labels := map[string]string{
				"gpu":       fmt.Sprintf("%d", d.Identity.PhysicalIndex),
				"UUID":      d.Identity.VendorUUID,
				"modelName": d.Model,
				"pci_bdf":   d.Identity.EffectiveBDF,
				"node":      view.NodeName,
				"vendor":    string(model.VendorNVIDIA),
			}
			usedMiB := float64(d.AllocatedMemoryBytes) / float64(model.MiB)
			freeMiB := float64(0)
			if d.AllocatableMemBytes > d.AllocatedMemoryBytes {
				freeMiB = float64(d.AllocatableMemBytes-d.AllocatedMemoryBytes) / float64(model.MiB)
			}
			healthVal := 0.0
			if d.Healthy {
				healthVal = 1.0
			}
			samples = append(samples,
				model.MetricSample{Name: "DCGM_FI_DEV_GPU_TEMP", Help: "GPU temperature in C", Type: "gauge", Labels: labels, Value: float64(d.TemperatureMilliC) / 1000.0},
				model.MetricSample{Name: "DCGM_FI_DEV_POWER_USAGE", Help: "Power draw in W", Type: "gauge", Labels: labels, Value: float64(d.PowerUsageMilliWatts) / 1000.0},
				model.MetricSample{Name: "DCGM_FI_DEV_FB_USED", Help: "Framebuffer memory used in MiB", Type: "gauge", Labels: labels, Value: usedMiB},
				model.MetricSample{Name: "DCGM_FI_DEV_FB_FREE", Help: "Framebuffer memory free in MiB", Type: "gauge", Labels: labels, Value: freeMiB},
				model.MetricSample{Name: "DCGM_FI_DEV_GPU_UTIL", Help: "GPU utilization percentage", Type: "gauge", Labels: labels, Value: float64(d.AllocatedComputeBP) / 100.0},
				model.MetricSample{Name: "kmockgpu_device_healthy", Help: "Device health status (1=healthy, 0=unhealthy)", Type: "gauge", Labels: labels, Value: healthVal},
			)
		}
	}
	return samples, nil
}

func (p *Plugin) Execute(_ context.Context, req model.CLIRequest) model.CLIResult {
	if len(req.VisibleDevices) == 0 {
		return model.CLIResult{Stdout: "No devices were found\n", ExitCode: 0}
	}
	if hasArg(req.Args, "-L") {
		var sb strings.Builder
		for i, d := range req.VisibleDevices {
			fmt.Fprintf(&sb, "GPU %d: %s (UUID: %s)\n", i, d.Model, d.Identity.VendorUUID)
		}
		return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
	}
	if query := queryArg(req.Args, "--query-gpu="); query != "" {
		fields := strings.Split(query, ",")
		var sb strings.Builder
		for _, d := range req.VisibleDevices {
			vals := make([]string, 0, len(fields))
			for _, f := range fields {
				switch strings.TrimSpace(f) {
				case "uuid":
					vals = append(vals, d.Identity.VendorUUID)
				case "name":
					vals = append(vals, d.Model)
				case "memory.total":
					vals = append(vals, fmt.Sprintf("%d MiB", d.AllocatableMemBytes/model.MiB))
				case "memory.used":
					vals = append(vals, fmt.Sprintf("%d MiB", d.AllocatedMemoryBytes/model.MiB))
				case "pci.bus_id":
					vals = append(vals, d.Identity.EffectiveBDF)
				default:
					vals = append(vals, "N/A")
				}
			}
			sb.WriteString(strings.Join(vals, ", ") + "\n")
		}
		return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
	}

	driver := req.DriverVersion
	if driver == "" {
		driver = req.VisibleDevices[0].DriverVersion
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "+-----------------------------------------------------------------------------------------+\n")
	fmt.Fprintf(&sb, "| NVIDIA-SMI %-12s Driver Version: %-12s CUDA Version: 12.8   (kmockgpu) |\n", driver, driver)
	fmt.Fprintf(&sb, "+-----------------------------------------+------------------------+----------------------+\n")
	fmt.Fprintf(&sb, "| GPU  Name                 Bus-Id        | Memory-Usage           | Util    Health       |\n")
	fmt.Fprintf(&sb, "+=========================================+========================+======================+\n")
	for i, d := range req.VisibleDevices {
		health := "OK"
		if !d.Healthy {
			health = "UNHEALTHY"
		}
		fmt.Fprintf(&sb, "| %3d  %-20.20s %-13s | %6dMiB / %6dMiB  | %3d%%    %-12s |\n",
			i, d.Model, d.Identity.EffectiveBDF,
			d.AllocatedMemoryBytes/model.MiB, d.AllocatableMemBytes/model.MiB,
			d.AllocatedComputeBP/100, health)
	}
	fmt.Fprintf(&sb, "+-----------------------------------------+------------------------+----------------------+\n")
	return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
}

func formatNVIDIAUUID(uid string) string {
	hex := strings.TrimPrefix(uid, "dev-")
	for len(hex) < 32 {
		hex += "0"
	}
	return fmt.Sprintf("GPU-%s-%s-%s-%s-%s", hex[0:8], hex[8:12], hex[12:16], hex[16:20], hex[20:32])
}

func hasArg(args []string, target string) bool {
	for _, a := range args {
		if a == target {
			return true
		}
	}
	return false
}

func queryArg(args []string, prefix string) string {
	for _, a := range args {
		if strings.HasPrefix(a, prefix) {
			return strings.TrimPrefix(a, prefix)
		}
	}
	return ""
}
