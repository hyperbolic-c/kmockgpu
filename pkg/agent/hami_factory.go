package agent

import (
	"context"
	"fmt"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/ascend"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/kunlun"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/metax"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
	"gopkg.in/yaml.v3"
)

// BuildHAMiCodecForGroup constructs the production HAMi v2.11.1 Codec for any AcceleratorGroup
// with `hami.enabled: true` (P0-03). Eliminates test-only manual RegisterHAMiCodec() wiring!
func BuildHAMiCodecForGroup(g v1alpha1.AcceleratorGroupSpec) (vendors.HAMiCodec, error) {
	if g.HAMi == nil || !g.HAMi.Enabled {
		return nil, nil
	}
	cardMiB := int64(g.Resources.Allocatable.MemoryBytes / model.MiB)
	if cardMiB <= 0 {
		cardMiB = int64(g.Resources.Physical.MemoryBytes / model.MiB)
	}
	memFactor := int32(g.Resources.Registration.MemoryFactor)
	if memFactor <= 0 {
		memFactor = 1
	}

	switch g.Vendor {
	case model.VendorNVIDIA:
		return nvidia.NewHAMiCodec(nvidia.HAMiCodecConfig{
			GroupName:     g.Name,
			DeviceSplit:   nvidia.EffectiveHAMiDeviceSplit(g),
			MemoryFactor:  memFactor,
			CardMemoryMiB: cardMiB,
		}), nil

	case model.VendorAscend:
		mode := ascend.PartitionModeSoftCore
		if strings.EqualFold(g.HAMi.NodePartitionMode, string(ascend.PartitionModeTemplate)) {
			mode = ascend.PartitionModeTemplate
		}
		chipModel := g.Model
		if chipModel == "" {
			chipModel = ascend.DefaultModel
		}
		resPrimary := "huawei.com/" + chipModel
		resMem := resPrimary + "-memory"
		resCore := resPrimary + "-core"
		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher == ownership.PublisherDisabled {
				continue
			}
			switch {
			case strings.HasSuffix(r.ResourceName, "-memory"):
				resMem = r.ResourceName
			case strings.HasSuffix(r.ResourceName, "-core"):
				resCore = r.ResourceName
			case strings.HasPrefix(r.ResourceName, "huawei.com/"):
				resPrimary = r.ResourceName
			}
		}
		if mode == ascend.PartitionModeTemplate {
			resCore = ""
		}
		scCfg := ascend.SchedulerDeviceConfig{
			VNPUs: ascend.VNPUs{
				HamiVnpuCore: mode == ascend.PartitionModeSoftCore,
				Configs: []ascend.VNPUConfig{{
					CommonWord:         chipModel,
					ChipName:           chipModel,
					ResourceName:       resPrimary,
					ResourceMemoryName: resMem,
					ResourceCoreName:   resCore,
					MemoryAllocatable:  cardMiB,
					MemoryCapacity:     cardMiB,
					MemoryFactor:       memFactor,
					AICore:             20,
					AICPU:              7,
				}},
			},
		}
		scYAML, err := yaml.Marshal(scCfg)
		if err != nil {
			return nil, fmt.Errorf("marshal ascend scheduler config for group %q: %w", g.Name, err)
		}
		codec, err := ascend.NewCodec(
			ascend.LocalProfileConfig{
				CommonWord:           chipModel,
				CardCount:            g.Count,
				CardMemoryMiB:        cardMiB,
				MemoryFactor:         memFactor,
				PartitionMode:        mode,
				MaxListAndWatchBytes: g.Resources.Registration.MaxListAndWatchBytes,
				IncludeTopology:      g.Resources.Registration.IncludeTopology,
			},
			scYAML,
		)
		if err != nil {
			return nil, fmt.Errorf("build ascend HAMi codec for group %q: %w", g.Name, err)
		}
		return ascend.NewHAMiCodecWrapper(g.Name, codec), nil

	case model.VendorMetaX:
		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher != ownership.PublisherDisabled && r.ResourceName == metax.DefaultSGPUResource {
				return metax.NewSGPUHAMiCodec(metax.SGPUCodecConfig{
					GroupName:     g.Name,
					CardMemoryMiB: cardMiB,
					MaxSplitCount: 16,
				}), nil
			}
		}
		return metax.NewWholeGPUHAMiCodec(metax.WholeGPUCodecConfig{
			GroupName:     g.Name,
			CardMemoryMiB: cardMiB,
		}), nil

	case model.VendorKunlunXin:
		wholeRes := kunlun.DefaultWholeCardResource
		for _, r := range g.OwnershipPlan.Resources {
			if r.Publisher == ownership.PublisherDisabled {
				continue
			}
			if r.ResourceName == kunlun.VXPUResource {
				gran := int64(1024)
				if memFactor > 1 {
					gran = int64(memFactor)
				}
				return kunlun.NewVXPUHAMiCodec(kunlun.VXPUCodecConfig{
					GroupName:            g.Name,
					CardMemoryMiB:        cardMiB,
					MaxPartitionsPerCard: 4,
					MemoryGranularityMiB: gran,
				}), nil
			}
			if r.ResourceName == kunlun.LegacyWholeCardResource {
				wholeRes = r.ResourceName
			}
		}
		return kunlun.NewWholeXPUHAMiCodec(kunlun.WholeXPUCodecConfig{
			GroupName:     g.Name,
			ResourceName:  wholeRes,
			CardMemoryMiB: cardMiB,
		}), nil

	default:
		return nil, fmt.Errorf("no HAMi codec available for vendor %q (group %q)", g.Vendor, g.Name)
	}
}

// hamiNodeRegSurface is a StagePublish Reconciler surface ensuring HAMi node registration & handshake
// annotations are automatically published on Start(), every Publish(), and fault transitions (P0-03)!
type hamiNodeRegSurface struct {
	agent *NodeAgent
}

func (h *hamiNodeRegSurface) Name() string        { return "hami_node_registration" }
func (h *hamiNodeRegSurface) Stage() SurfaceStage { return StagePublish }

func (h *hamiNodeRegSurface) Apply(ctx context.Context, _ model.ImmutableView) error {
	return h.agent.SyncHAMiNodeRegistration(ctx)
}

func (h *hamiNodeRegSurface) Revoke(_ context.Context) error {
	// Managed HAMi node annotations are tracked in a.managedAnnos and removed by metadataSurface.Revoke().
	return nil
}
