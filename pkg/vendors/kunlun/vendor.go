package kunlun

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
	DefaultWholeCardResource = "kunlunxin.com/xpu"
	LegacyWholeCardResource  = "baidu.com/xpu"
	VXPUResource             = "kunlunxin.com/vxpu"
	DefaultDriverVersion     = "4.0.21"
)

// Plugin implements KunlunXin XPU whole-card L1-A (`kunlunxin.com/xpu` / `baidu.com/xpu`,
// strictly separated from `vxpu` and SR-IOV VF per §3.3), metrics, and built-in `xpu-smi` CLI.
type Plugin struct {
	groups map[string]v1alpha1.AcceleratorGroupSpec
}

// New creates a new KunlunXin XPU vendor plugin.
func New(groups ...v1alpha1.AcceleratorGroupSpec) *Plugin {
	m := make(map[string]v1alpha1.AcceleratorGroupSpec, len(groups))
	for _, g := range groups {
		m[g.Name] = g
	}
	return &Plugin{groups: m}
}

func (p *Plugin) ID() model.VendorID { return model.VendorKunlunXin }

func (p *Plugin) Capabilities() vendors.Capabilities {
	return vendors.Capabilities{
		L1WholeCard: true,
		L1HAMi:      true,  // Phase 2 full whole-card & vXPU HAMi v2.11.1 closure
		L2Hardware:  false, // Gated on official xpuml.h SDK acquisition (Grade D -> B)
		UnifiedCLI:  true,
		Metrics:     true,
	}
}

func (p *Plugin) DefaultWholeCardResource(_ v1alpha1.AcceleratorGroupSpec) string {
	return DefaultWholeCardResource
}

func (p *Plugin) ValidateProfile(group v1alpha1.AcceleratorGroupSpec) error {
	if group.Vendor != model.VendorKunlunXin {
		return fmt.Errorf("kunlunxin plugin received vendor %q", group.Vendor)
	}
	if group.Model == "" {
		return fmt.Errorf("group %q: kunlunxin model must not be empty", group.Name)
	}
	hasWhole, hasVXPU := false, false
	for _, r := range group.OwnershipPlan.Resources {
		if r.Publisher == ownership.PublisherDisabled {
			continue
		}
		if r.ResourceName == DefaultWholeCardResource || r.ResourceName == LegacyWholeCardResource {
			hasWhole = true
		}
		if r.ResourceName == VXPUResource {
			hasVXPU = true
		}
	}
	if hasWhole && hasVXPU {
		return fmt.Errorf("group %q: kunlunxin whole-card xpu and vxpu must be modeled in separate groups/codecs", group.Name)
	}
	return nil
}

func (p *Plugin) BuildInventory(node model.NodeMeta, group v1alpha1.AcceleratorGroupSpec, idStore *model.InventoryIDStore) (model.Inventory, error) {
	if err := p.ValidateProfile(group); err != nil {
		return model.Inventory{}, err
	}
	p.groups[group.Name] = group
	return vendors.BuildWholeCardInventory(node, group, idStore, DefaultDriverVersion, func(uid string) string {
		return "XPU-" + strings.ToUpper(strings.TrimPrefix(uid, "dev-"))
	})
}

func (p *Plugin) BuildResources(view model.ImmutableView) ([]model.ResourceSpec, error) {
	var specs []model.ResourceSpec
	for name, group := range p.groups {
		inv, ok := view.Groups[name]
		if !ok {
			continue
		}
		ownedRes := make(map[string]bool)
		for _, r := range group.OwnershipPlan.Resources {
			if r.Publisher == ownership.PublisherKmockGPU {
				ownedRes[r.ResourceName] = true
			}
		}

		// Whole-card mode (kunlunxin.com/xpu or baidu.com/xpu)
		if ownedRes[DefaultWholeCardResource] || len(group.OwnershipPlan.Resources) == 0 {
			specs = append(specs, vendors.BuildWholeCardResourceSpec(view, group, DefaultWholeCardResource))
			continue
		}
		if ownedRes[LegacyWholeCardResource] {
			specs = append(specs, vendors.BuildWholeCardResourceSpec(view, group, LegacyWholeCardResource))
			continue
		}

		// P0-04: Full KunlunXin vXPU resource registration (primary vxpu + secondary vxpu-memory)!
		if ownedRes[VXPUResource] {
			const defaultPartitions = 4
			var vxpuDevs []model.ResourceDevice
			for _, d := range inv.Devices {
				if !d.BusPresent {
					continue
				}
				var numa []int64
				if group.Resources.Registration.IncludeTopology {
					numa = []int64{int64(d.Identity.NUMANode)}
				}
				for s := range defaultPartitions {
					vxpuDevs = append(vxpuDevs, model.ResourceDevice{
						KubeletDevID:   fmt.Sprintf("vx-%d-%d", d.Identity.PhysicalIndex, s),
						OwnerDeviceUID: d.Identity.UID,
						Healthy:        d.Healthy,
						NUMANodes:      numa,
					})
				}
			}
			specs = append(specs, model.ResourceSpec{
				Vendor:               model.VendorKunlunXin,
				GroupName:            group.Name,
				ResourceName:         VXPUResource,
				Devices:              vxpuDevs,
				MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
				IncludeTopology:      group.Resources.Registration.IncludeTopology,
			})
		}

		if ownedRes[ResourceVXPUMemory] {
			// Partition granularity step (default 1024 MiB = 1 GiB) keeps proto.Size() compact & aligned.
			stepMiB := uint64(1024)
			if group.Resources.Registration.MemoryFactor > 1 {
				stepMiB = uint64(group.Resources.Registration.MemoryFactor)
			}
			var vmemDevs []model.ResourceDevice
			seq := 0
			for _, d := range inv.Devices {
				if !d.BusPresent {
					continue
				}
				var numa []int64
				if group.Resources.Registration.IncludeTopology {
					numa = []int64{int64(d.Identity.NUMANode)}
				}
				units := int((d.AllocatableMemBytes / model.MiB) / stepMiB)
				if units < 1 {
					units = 1
				}
				for range units {
					vmemDevs = append(vmemDevs, model.ResourceDevice{
						KubeletDevID:   fmt.Sprintf("xm-%x", seq),
						OwnerDeviceUID: d.Identity.UID,
						Healthy:        d.Healthy,
						NUMANodes:      numa,
					})
					seq++
				}
			}
			specs = append(specs, model.ResourceSpec{
				Vendor:               model.VendorKunlunXin,
				GroupName:            group.Name,
				ResourceName:         ResourceVXPUMemory,
				Devices:              vmemDevs,
				MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
				IncludeTopology:      group.Resources.Registration.IncludeTopology,
			})
		}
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
				"xpu":     fmt.Sprintf("%d", d.Identity.PhysicalIndex),
				"uuid":    d.Identity.VendorUUID,
				"model":   d.Model,
				"pci_bdf": d.Identity.EffectiveBDF,
				"node":    view.NodeName,
				"vendor":  string(model.VendorKunlunXin),
			}
			health := 0.0
			if d.Healthy {
				health = 1.0
			}
			samples = append(samples,
				model.MetricSample{Name: "xpu_memory_used_bytes", Help: "KunlunXin XPU used memory in bytes", Type: "gauge", Labels: labels, Value: float64(d.AllocatedMemoryBytes)},
				model.MetricSample{Name: "xpu_memory_total_bytes", Help: "KunlunXin XPU total memory in bytes", Type: "gauge", Labels: labels, Value: float64(d.AllocatableMemBytes)},
				model.MetricSample{Name: "xpu_temperature_celsius", Help: "KunlunXin XPU temperature in C", Type: "gauge", Labels: labels, Value: float64(d.TemperatureMilliC) / 1000.0},
				model.MetricSample{Name: "xpu_power_watts", Help: "KunlunXin XPU power in W", Type: "gauge", Labels: labels, Value: float64(d.PowerUsageMilliWatts) / 1000.0},
				model.MetricSample{Name: "xpu_health_status", Help: "KunlunXin XPU health status (1=healthy, 0=unhealthy)", Type: "gauge", Labels: labels, Value: health},
			)
		}
	}
	return samples, nil
}

func (p *Plugin) Execute(_ context.Context, req model.CLIRequest) model.CLIResult {
	if len(req.VisibleDevices) == 0 {
		return model.CLIResult{Stdout: "No XPU devices found.\n", ExitCode: 0}
	}
	for _, a := range req.Args {
		if a == "-L" {
			var sb strings.Builder
			for i, d := range req.VisibleDevices {
				fmt.Fprintf(&sb, "XPU %d: %s (UUID: %s, PCI: %s)\n", i, d.Model, d.Identity.VendorUUID, d.Identity.EffectiveBDF)
			}
			return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
		}
	}

	driver := req.DriverVersion
	if driver == "" {
		driver = req.VisibleDevices[0].DriverVersion
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "xpu-smi version: %s (kmockgpu)\n", driver)
	fmt.Fprintf(&sb, "+-----+------------------+---------------+-----------------------+--------+-----------+\n")
	fmt.Fprintf(&sb, "| XPU | Model            | Bus-Id        | Memory-Usage          | Temp   | Health    |\n")
	fmt.Fprintf(&sb, "+=====+==================+===============+=======================+========+===========+\n")
	for i, d := range req.VisibleDevices {
		health := "OK"
		if !d.Healthy {
			health = "FAULT"
		}
		fmt.Fprintf(&sb, "| %3d | %-16.16s | %-13s | %6dMiB / %6dMiB | %3dC   | %-9s |\n",
			i, d.Model, d.Identity.EffectiveBDF,
			d.AllocatedMemoryBytes/model.MiB, d.AllocatableMemBytes/model.MiB,
			d.TemperatureMilliC/1000, health)
	}
	fmt.Fprintf(&sb, "+-----+------------------+---------------+-----------------------+--------+-----------+\n")
	return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
}
