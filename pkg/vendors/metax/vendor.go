package metax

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
	DefaultWholeCardResource = "metax-tech.com/gpu"
	DefaultSGPUResource      = "metax-tech.com/sgpu"
	DefaultDriverVersion     = "2.27.0"
)

// Plugin implements MetaX whole-card L1-A (`metax-tech.com/gpu`, split from `sgpu`),
// L1 Prometheus metrics, and built-in `mx-smi` CLI.
type Plugin struct {
	groups map[string]v1alpha1.AcceleratorGroupSpec
}

// New creates a new MetaX vendor plugin.
func New(groups ...v1alpha1.AcceleratorGroupSpec) *Plugin {
	m := make(map[string]v1alpha1.AcceleratorGroupSpec, len(groups))
	for _, g := range groups {
		m[g.Name] = g
	}
	return &Plugin{groups: m}
}

func (p *Plugin) ID() model.VendorID { return model.VendorMetaX }

func (p *Plugin) Capabilities() vendors.Capabilities {
	return vendors.Capabilities{
		L1WholeCard: true,
		L1HAMi:      true,  // Phase 2 full whole-card & sGPU HAMi v2.11.1 closure
		L2Hardware:  false, // Gated on official mxsml.h SDK acquisition (Grade D -> B)
		UnifiedCLI:  true,
		Metrics:     true,
	}
}

func (p *Plugin) DefaultWholeCardResource(_ v1alpha1.AcceleratorGroupSpec) string {
	return DefaultWholeCardResource
}

func (p *Plugin) ValidateProfile(group v1alpha1.AcceleratorGroupSpec) error {
	if group.Vendor != model.VendorMetaX {
		return fmt.Errorf("metax plugin received vendor %q", group.Vendor)
	}
	if group.Model == "" {
		return fmt.Errorf("group %q: metax model must not be empty", group.Name)
	}
	// Enforce separation of whole-card (gpu) and sGPU (sgpu) protocols (§3.3).
	hasGPU, hasSGPU := false, false
	for _, r := range group.OwnershipPlan.Resources {
		if r.Publisher == ownership.PublisherDisabled {
			continue
		}
		if r.ResourceName == DefaultWholeCardResource {
			hasGPU = true
		}
		if r.ResourceName == DefaultSGPUResource {
			hasSGPU = true
		}
	}
	if hasGPU && hasSGPU {
		return fmt.Errorf("group %q: metax whole-card (%s) and sGPU (%s) must be modeled in separate groups/codecs",
			group.Name, DefaultWholeCardResource, DefaultSGPUResource)
	}
	return nil
}

func (p *Plugin) BuildInventory(node model.NodeMeta, group v1alpha1.AcceleratorGroupSpec, idStore *model.InventoryIDStore) (model.Inventory, error) {
	if err := p.ValidateProfile(group); err != nil {
		return model.Inventory{}, err
	}
	p.groups[group.Name] = group
	return vendors.BuildWholeCardInventory(node, group, idStore, DefaultDriverVersion, func(uid string) string {
		return "GPU-MX-" + strings.ToUpper(strings.TrimPrefix(uid, "dev-"))
	})
}

func (p *Plugin) BuildResources(view model.ImmutableView) ([]model.ResourceSpec, error) {
	var specs []model.ResourceSpec
	for name, group := range p.groups {
		if _, ok := view.Groups[name]; !ok {
			continue
		}
		resName, owned := vendors.KmockOwnedWholeCardResource(group, DefaultWholeCardResource)
		if !owned {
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
				"gpu":     fmt.Sprintf("%d", d.Identity.PhysicalIndex),
				"uuid":    d.Identity.VendorUUID,
				"model":   d.Model,
				"pci_bdf": d.Identity.EffectiveBDF,
				"node":    view.NodeName,
				"vendor":  string(model.VendorMetaX),
			}
			health := 0.0
			if d.Healthy {
				health = 1.0
			}
			samples = append(samples,
				model.MetricSample{Name: "mx_gpu_memory_used_bytes", Help: "MetaX GPU used memory in bytes", Type: "gauge", Labels: labels, Value: float64(d.AllocatedMemoryBytes)},
				model.MetricSample{Name: "mx_gpu_memory_total_bytes", Help: "MetaX GPU total memory in bytes", Type: "gauge", Labels: labels, Value: float64(d.AllocatableMemBytes)},
				model.MetricSample{Name: "mx_gpu_temperature_celsius", Help: "MetaX GPU temperature in C", Type: "gauge", Labels: labels, Value: float64(d.TemperatureMilliC) / 1000.0},
				model.MetricSample{Name: "mx_gpu_power_watts", Help: "MetaX GPU power in W", Type: "gauge", Labels: labels, Value: float64(d.PowerUsageMilliWatts) / 1000.0},
				model.MetricSample{Name: "mx_gpu_health_status", Help: "MetaX GPU health status (1=healthy, 0=unhealthy)", Type: "gauge", Labels: labels, Value: health},
			)
		}
	}
	return samples, nil
}

func (p *Plugin) Execute(_ context.Context, req model.CLIRequest) model.CLIResult {
	if len(req.VisibleDevices) == 0 {
		return model.CLIResult{Stdout: "No MetaX GPU devices found.\n", ExitCode: 0}
	}
	for _, a := range req.Args {
		if a == "-L" {
			var sb strings.Builder
			for i, d := range req.VisibleDevices {
				fmt.Fprintf(&sb, "GPU#%d %s (UUID: %s, Bus-Id: %s)\n", i, d.Model, d.Identity.VendorUUID, d.Identity.EffectiveBDF)
			}
			return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
		}
	}

	driver := req.DriverVersion
	if driver == "" {
		driver = req.VisibleDevices[0].DriverVersion
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "mx-smi version: %s (kmockgpu)\n", driver)
	fmt.Fprintf(&sb, "+-----+------------------+---------------+-----------------------+--------+-----------+\n")
	fmt.Fprintf(&sb, "| GPU | Name             | Bus-Id        | Memory-Usage          | Temp   | Health    |\n")
	fmt.Fprintf(&sb, "+=====+==================+===============+=======================+========+===========+\n")
	for i, d := range req.VisibleDevices {
		health := "Healthy"
		if !d.Healthy {
			health = "Unhealthy"
		}
		fmt.Fprintf(&sb, "| %3d | %-16.16s | %-13s | %6dMiB / %6dMiB | %3dC   | %-9s |\n",
			i, d.Model, d.Identity.EffectiveBDF,
			d.AllocatedMemoryBytes/model.MiB, d.AllocatableMemBytes/model.MiB,
			d.TemperatureMilliC/1000, health)
	}
	fmt.Fprintf(&sb, "+-----+------------------+---------------+-----------------------+--------+-----------+\n")
	return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
}
