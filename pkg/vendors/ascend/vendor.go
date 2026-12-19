package ascend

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
	DefaultModel         = "Ascend910B4"
	DefaultDriverVersion = "24.1.rc2"
)

// Plugin implements Huawei Ascend L1-A (whole-card + budget-checked virtual resources),
// npu-exporter-compatible metrics, and built-in npu-smi CLI.
type Plugin struct {
	groups map[string]v1alpha1.AcceleratorGroupSpec
}

// New creates a new Huawei Ascend vendor plugin.
func New(groups ...v1alpha1.AcceleratorGroupSpec) *Plugin {
	m := make(map[string]v1alpha1.AcceleratorGroupSpec, len(groups))
	for _, g := range groups {
		m[g.Name] = g
	}
	return &Plugin{groups: m}
}

func (p *Plugin) ID() model.VendorID { return model.VendorAscend }

func (p *Plugin) Capabilities() vendors.Capabilities {
	return vendors.Capabilities{
		L1WholeCard: true,
		L1HAMi:      true,
		L2Hardware:  false, // Gated on Phase 2 SDK evidence (docs/vendors/acquisition-checklist.md)
		UnifiedCLI:  true,
		Metrics:     true,
	}
}

func (p *Plugin) DefaultWholeCardResource(group v1alpha1.AcceleratorGroupSpec) string {
	m := group.Model
	if m == "" {
		m = DefaultModel
	}
	return "huawei.com/" + m
}

func (p *Plugin) ValidateProfile(group v1alpha1.AcceleratorGroupSpec) error {
	if group.Vendor != model.VendorAscend {
		return fmt.Errorf("ascend plugin received vendor %q", group.Vendor)
	}
	if group.Model == "" {
		return fmt.Errorf("group %q: ascend model must not be empty", group.Name)
	}
	if group.HAMi != nil && group.HAMi.Enabled {
		if group.HAMi.NodePartitionMode == string(PartitionModeTemplate) {
			for _, res := range group.OwnershipPlan.Resources {
				if strings.HasSuffix(res.ResourceName, "-core") && res.Publisher != ownership.PublisherDisabled {
					return fmt.Errorf("group %q: template hard-slice mode forbids registering -core resource %q",
						group.Name, res.ResourceName)
				}
			}
		}
	}
	return nil
}

func (p *Plugin) BuildInventory(node model.NodeMeta, group v1alpha1.AcceleratorGroupSpec, idStore *model.InventoryIDStore) (model.Inventory, error) {
	if err := p.ValidateProfile(group); err != nil {
		return model.Inventory{}, err
	}
	p.groups[group.Name] = group
	return vendors.BuildWholeCardInventory(node, group, idStore, DefaultDriverVersion, func(uid string) string {
		return fmt.Sprintf("%s-%s", group.Model, strings.ToUpper(strings.TrimPrefix(uid, "dev-")))
	})
}

func (p *Plugin) BuildResources(view model.ImmutableView) ([]model.ResourceSpec, error) {
	var specs []model.ResourceSpec
	for name, group := range p.groups {
		inv, ok := view.Groups[name]
		if !ok {
			continue
		}
		// Whole-card resource
		if resName, owned := vendors.KmockOwnedWholeCardResource(group, p.DefaultWholeCardResource(group)); owned {
			specs = append(specs, vendors.BuildWholeCardResourceSpec(view, group, resName))
		}
		// Optional virtual memory & core resources owned by kmockgpu (for E13 high-memory budget testing & HAMi L1-A/B)
		factor := int64(group.Resources.Registration.MemoryFactor)
		if factor <= 0 {
			factor = 1
		}
		for _, r := range group.OwnershipPlan.Resources {
			if r.Publisher != ownership.PublisherKmockGPU {
				continue
			}
			switch {
			case strings.HasSuffix(r.ResourceName, "-memory"):
				// P1-04: Bind every virtual memory unit strictly to its physical card's OwnerDeviceUID,
				// real Healthy state, and real NUMANode (never i < healthyUnits or i % 2!).
				var devs []model.ResourceDevice
				idx := 0
				for _, d := range inv.Devices {
					if !d.BusPresent {
						continue
					}
					cardUnits := int((int64(d.AllocatableMemBytes / model.MiB)) / factor)
					for range cardUnits {
						rd := model.ResourceDevice{
							KubeletDevID:   fmt.Sprintf("m-%x", idx), // Compact deterministic hex ID frozen in Phase 0 (P0-T07)
							OwnerDeviceUID: d.Identity.UID,
							Healthy:        d.Healthy,
						}
						if group.Resources.Registration.IncludeTopology {
							rd.NUMANodes = []int64{int64(d.Identity.NUMANode)}
						}
						devs = append(devs, rd)
						idx++
					}
				}
				specs = append(specs, model.ResourceSpec{
					Vendor:               model.VendorAscend,
					GroupName:            group.Name,
					ResourceName:         r.ResourceName,
					Devices:              devs,
					MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
					IncludeTopology:      group.Resources.Registration.IncludeTopology,
				})
			case strings.HasSuffix(r.ResourceName, "-core"):
				if group.HAMi != nil && group.HAMi.NodePartitionMode == string(PartitionModeTemplate) {
					continue
				}
				var devs []model.ResourceDevice
				idx := 0
				for _, d := range inv.Devices {
					if !d.BusPresent {
						continue
					}
					for range SoftCorePerCard {
						rd := model.ResourceDevice{
							KubeletDevID:   fmt.Sprintf("c-%x", idx),
							OwnerDeviceUID: d.Identity.UID,
							Healthy:        d.Healthy,
						}
						if group.Resources.Registration.IncludeTopology {
							rd.NUMANodes = []int64{int64(d.Identity.NUMANode)}
						}
						devs = append(devs, rd)
						idx++
					}
				}
				specs = append(specs, model.ResourceSpec{
					Vendor:               model.VendorAscend,
					GroupName:            group.Name,
					ResourceName:         r.ResourceName,
					Devices:              devs,
					MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
					IncludeTopology:      group.Resources.Registration.IncludeTopology,
				})
			}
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
				"id":         fmt.Sprintf("%d", d.Identity.PhysicalCardID),
				"vdie_id":    d.Identity.VendorUUID,
				"model_name": d.Model,
				"pci_bdf":    d.Identity.EffectiveBDF,
				"node":       view.NodeName,
				"vendor":     string(model.VendorAscend),
			}
			health := 0.0
			if d.Healthy {
				health = 1.0
			}
			samples = append(samples,
				model.MetricSample{Name: "npu_chip_info_hbm_used_memory", Help: "Ascend HBM used memory in MiB", Type: "gauge", Labels: labels, Value: float64(d.AllocatedMemoryBytes) / float64(model.MiB)},
				model.MetricSample{Name: "npu_chip_info_hbm_total_memory", Help: "Ascend HBM total memory in MiB", Type: "gauge", Labels: labels, Value: float64(d.AllocatableMemBytes) / float64(model.MiB)},
				model.MetricSample{Name: "npu_chip_info_temperature", Help: "Ascend NPU temperature in C", Type: "gauge", Labels: labels, Value: float64(d.TemperatureMilliC) / 1000.0},
				model.MetricSample{Name: "npu_chip_info_power", Help: "Ascend NPU power in W", Type: "gauge", Labels: labels, Value: float64(d.PowerUsageMilliWatts) / 1000.0},
				model.MetricSample{Name: "npu_chip_info_health_status", Help: "Ascend NPU health status (1=healthy, 0=unhealthy)", Type: "gauge", Labels: labels, Value: health},
			)
		}
	}
	return samples, nil
}

func (p *Plugin) Execute(_ context.Context, req model.CLIRequest) model.CLIResult {
	if len(req.VisibleDevices) == 0 {
		return model.CLIResult{Stdout: "No NPU devices found.\n", ExitCode: 0}
	}
	for _, a := range req.Args {
		if a == "-l" {
			var sb strings.Builder
			fmt.Fprintf(&sb, "\tTotal Count                    : %d\n", len(req.VisibleDevices))
			for i, d := range req.VisibleDevices {
				fmt.Fprintf(&sb, "\tNPU ID                         : %d\n\tProduct Name                   : %s\n\tSerial Number                  : %s\n",
					i, d.Model, d.Identity.SerialNumber)
			}
			return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
		}
	}

	driver := req.DriverVersion
	if driver == "" {
		driver = req.VisibleDevices[0].DriverVersion
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "+-------------------------------------------------------------------------------------------+\n")
	fmt.Fprintf(&sb, "| npu-smi %-12s Version: %-14s                                  (kmockgpu) |\n", driver, driver)
	fmt.Fprintf(&sb, "+----------------------+-----------------+--------------------------------------------------+\n")
	fmt.Fprintf(&sb, "| NPU   Name           | Health          | Power(W)    Temp(C)   HBM-Usage(MB)   Bus-Id     |\n")
	fmt.Fprintf(&sb, "+======================+=================+==================================================+\n")
	for i, d := range req.VisibleDevices {
		health := "OK"
		if !d.Healthy {
			health = "Alarm"
		}
		fmt.Fprintf(&sb, "| %-5d %-14.14s | %-15s | %-11.1f %-9d %5d / %-5d   %-12s |\n",
			i, d.Model, health,
			float64(d.PowerUsageMilliWatts)/1000.0, d.TemperatureMilliC/1000,
			d.AllocatedMemoryBytes/model.MiB, d.AllocatableMemBytes/model.MiB,
			d.Identity.EffectiveBDF)
	}
	fmt.Fprintf(&sb, "+----------------------+-----------------+--------------------------------------------------+\n")
	return model.CLIResult{Stdout: sb.String(), ExitCode: 0}
}
