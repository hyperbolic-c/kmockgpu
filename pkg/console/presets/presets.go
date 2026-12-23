package presets

import (
	"fmt"
	"math"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// AllocationMode controls how a simulated accelerator group is exposed to Kubernetes schedulers.
type AllocationMode string

const (
	ModeWholeCard AllocationMode = "whole-card"
	ModeHAMi      AllocationMode = "hami"
	ModeDRA       AllocationMode = "dra"
)

// Preset describes one curated accelerator hardware template in the Console catalog.
type Preset struct {
	ID                   string            `json:"id"`
	DisplayName          string            `json:"displayName"`
	Vendor               model.VendorID    `json:"vendor"`
	Model                string            `json:"model"`
	DriverVersion        string            `json:"driverVersion"`
	MemoryGiB            int               `json:"memoryGiB"`
	MemoryBytes          uint64            `json:"memoryBytes"`
	PowerLimitMilliWatts int64             `json:"powerLimitMilliWatts"`
	SMCount              int32             `json:"smCount,omitempty"`
	AICores              int32             `json:"aiCores,omitempty"`
	AICPUs               int32             `json:"aiCPUs,omitempty"`
	L2Supported          bool              `json:"l2Supported"`
	L2Note               string            `json:"l2Note,omitempty"`
	SupportedModes       []AllocationMode  `json:"supportedModes"`
	DefaultCount         int               `json:"defaultCount"`
	MaxRecommendedCount  int               `json:"maxRecommendedCount"`
	CommonWord           string            `json:"commonWord,omitempty"`
	DRADriverName        string            `json:"draDriverName"`
	DRADeviceClass       string            `json:"draDeviceClass"`
	WholeCardResource    string            `json:"wholeCardResource"`
	DefaultHAMiVersion   string            `json:"defaultHAMiVersion"`
	ExtraAttributes      map[string]string `json:"extraAttributes,omitempty"`
}

// GroupBuildRequest specifies user parameters to compile a Preset into an AcceleratorGroupSpec.
type GroupBuildRequest struct {
	PresetID          string                  `json:"presetID"`
	GroupName         string                  `json:"groupName,omitempty"`
	Count             int                     `json:"count"`
	Mode              AllocationMode          `json:"mode,omitempty"`              // whole-card | hami | dra
	Fidelity          ownership.FidelityLevel `json:"fidelity,omitempty"`          // l1 | l2
	MemoryFactor      int32                   `json:"memoryFactor,omitempty"`      // 0 = auto-safe
	NodePartitionMode string                  `json:"nodePartitionMode,omitempty"` // Ascend: hami-vnpu-core | template
	MaxInstances      int                     `json:"maxInstances,omitempty"`      // HAMi per-card split cap
}

var catalog = []Preset{
	{
		ID:                   "nvidia-a100-40g",
		DisplayName:          "NVIDIA A100 SXM4 40GB",
		Vendor:               model.VendorNVIDIA,
		Model:                "NVIDIA-A100-SXM4-40GB",
		DriverVersion:        "550.90.07",
		MemoryGiB:            40,
		MemoryBytes:          40 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 400000,
		SMCount:              108,
		L2Supported:          true,
		L2Note:               "Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		DRADriverName:        "gpu.nvidia.kmockgpu.io",
		DRADeviceClass:       "nvidia-a100",
		WholeCardResource:    "nvidia.com/gpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"architecture": "ampere", "interconnect": "nvlink3"},
	},
	{
		ID:                   "nvidia-a100-80g",
		DisplayName:          "NVIDIA A100 SXM4 80GB",
		Vendor:               model.VendorNVIDIA,
		Model:                "NVIDIA-A100-SXM4-80GB",
		DriverVersion:        "550.90.07",
		MemoryGiB:            80,
		MemoryBytes:          80 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 400000,
		SMCount:              108,
		L2Supported:          true,
		L2Note:               "Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		DRADriverName:        "gpu.nvidia.kmockgpu.io",
		DRADeviceClass:       "nvidia-a100",
		WholeCardResource:    "nvidia.com/gpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"architecture": "ampere", "interconnect": "nvlink3"},
	},
	{
		ID:                   "nvidia-h100-80g",
		DisplayName:          "NVIDIA H100 80GB HBM3",
		Vendor:               model.VendorNVIDIA,
		Model:                "NVIDIA H100 80GB HBM3",
		DriverVersion:        "550.163.01",
		MemoryGiB:            80,
		MemoryBytes:          80 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 700000,
		SMCount:              132,
		L2Supported:          true,
		L2Note:               "Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         8,
		MaxRecommendedCount:  8,
		DRADriverName:        "gpu.nvidia.kmockgpu.io",
		DRADeviceClass:       "nvidia-h100",
		WholeCardResource:    "nvidia.com/gpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"architecture": "hopper", "interconnect": "nvlink4"},
	},
	{
		ID:                   "nvidia-l40s-48g",
		DisplayName:          "NVIDIA L40S 48GB",
		Vendor:               model.VendorNVIDIA,
		Model:                "NVIDIA-L40S",
		DriverVersion:        "550.90.07",
		MemoryGiB:            48,
		MemoryBytes:          48 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 350000,
		SMCount:              142,
		L2Supported:          true,
		L2Note:               "Supported via pinned Mokka strict-isolation bridge when NRI & host Mokka driver are staged",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		DRADriverName:        "gpu.nvidia.kmockgpu.io",
		DRADeviceClass:       "nvidia-l40s",
		WholeCardResource:    "nvidia.com/gpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"architecture": "ada-lovelace", "interconnect": "pcie4"},
	},
	{
		ID:                   "ascend-910b4-32g",
		DisplayName:          "Huawei Ascend 910B4 32GB",
		Vendor:               model.VendorAscend,
		Model:                "Ascend910B4",
		DriverVersion:        "24.1.rc2",
		MemoryGiB:            32,
		MemoryBytes:          32 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 350000,
		AICores:              20,
		AICPUs:               7,
		L2Supported:          true,
		L2Note:               "Supported via thin C libdcmi.so shim when NRI is enabled",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		CommonWord:           "Ascend910B4",
		DRADriverName:        "npu.ascend.kmockgpu.io",
		DRADeviceClass:       "ascend-910b4",
		WholeCardResource:    "huawei.com/Ascend910B4",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"architecture": "davinci", "interconnect": "hccs"},
	},
	{
		ID:                   "metax-c500-64g",
		DisplayName:          "MetaX C500 64GB",
		Vendor:               model.VendorMetaX,
		Model:                "MetaX-C500",
		DriverVersion:        "2.27.0",
		MemoryGiB:            64,
		MemoryBytes:          64 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 350000,
		L2Supported:          false,
		L2Note:               "L2 schema-gated pending Grade-B official mxsml.h SDK header",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		DRADriverName:        "gpu.metax.kmockgpu.io",
		DRADeviceClass:       "metax-c500",
		WholeCardResource:    "metax-tech.com/gpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"interconnect": "metaxlink"},
	},
	{
		ID:                   "kunlun-r200-32g",
		DisplayName:          "KunlunXin R200/R300 32GB",
		Vendor:               model.VendorKunlunXin,
		Model:                "KunlunXin-R300",
		DriverVersion:        "4.0.21",
		MemoryGiB:            32,
		MemoryBytes:          32 * 1024 * 1024 * 1024,
		PowerLimitMilliWatts: 300000,
		L2Supported:          false,
		L2Note:               "L2 schema-gated pending Grade-B official xpuml.h SDK header",
		SupportedModes:       []AllocationMode{ModeWholeCard, ModeHAMi, ModeDRA},
		DefaultCount:         4,
		MaxRecommendedCount:  8,
		DRADriverName:        "xpu.kunlunxin.kmockgpu.io",
		DRADeviceClass:       "kunlun-r300",
		WholeCardResource:    "kunlunxin.com/xpu",
		DefaultHAMiVersion:   "v2.11.1",
		ExtraAttributes:      map[string]string{"interconnect": "xpulink"},
	},
}

// List returns a copy of all built-in accelerator presets.
func List() []Preset {
	out := make([]Preset, len(catalog))
	copy(out, catalog)
	return out
}

// Get looks up a built-in preset by ID.
func Get(id string) (Preset, bool) {
	for _, p := range catalog {
		if p.ID == id {
			return p, true
		}
	}
	return Preset{}, false
}

// BuildAcceleratorGroup compiles a high-level preset request into a strictly valid AcceleratorGroupSpec.
// Rejects negative counts, negative memory factors, and invalid enums fail-closed (Codex P2-02).
func BuildAcceleratorGroup(req GroupBuildRequest) (v1alpha1.AcceleratorGroupSpec, error) {
	p, ok := Get(req.PresetID)
	if !ok {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("unknown preset %q", req.PresetID)
	}
	if req.Count < 0 {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("count must be >= 0 (0 uses preset default), got %d", req.Count)
	}
	count := req.Count
	if count == 0 {
		count = p.DefaultCount
	}
	if count > v1alpha1.MaxGroupCardCount {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("count %d exceeds maximum %d", count, v1alpha1.MaxGroupCardCount)
	}
	if req.MemoryFactor < 0 {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("memoryFactor must be >= 0, got %d", req.MemoryFactor)
	}
	if req.MaxInstances < 0 || req.MaxInstances > v1alpha1.MaxHAMiSplitCount {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("maxInstances must be in [0, %d], got %d", v1alpha1.MaxHAMiSplitCount, req.MaxInstances)
	}

	mode := req.Mode
	if mode == "" {
		mode = ModeWholeCard
	}
	fidelity := req.Fidelity
	if fidelity == "" {
		fidelity = ownership.FidelityL1
	}
	if fidelity != ownership.FidelityL1 && fidelity != ownership.FidelityL2 {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("invalid fidelity %q (allowed: l1|l2)", fidelity)
	}
	if fidelity == ownership.FidelityL2 && !p.L2Supported {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("preset %q does not support L2 fidelity: %s", p.ID, p.L2Note)
	}
	if req.NodePartitionMode != "" && req.NodePartitionMode != "hami-vnpu-core" && req.NodePartitionMode != "template" {
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("invalid nodePartitionMode %q (allowed: hami-vnpu-core|template)", req.NodePartitionMode)
	}

	groupName := strings.TrimSpace(req.GroupName)
	if groupName == "" {
		groupName = fmt.Sprintf("%s-%s-pool", p.ID, mode)
	}

	slots := make([]v1alpha1.SlotSpec, count)
	for i := range count {
		numa := 0
		if count > 1 && i >= count/2 {
			numa = 1
		}
		slots[i] = v1alpha1.SlotSpec{
			SlotKey:   fmt.Sprintf("card-%d", i),
			NUMANode:  numa,
			NetworkID: i,
		}
	}

	hwSurface := ownership.PublisherDisabled
	if fidelity == ownership.FidelityL2 {
		hwSurface = ownership.PublisherKmockGPU
	}

	maxInst := req.MaxInstances
	if maxInst == 0 {
		maxInst = 4
	}
	memFactor := req.MemoryFactor
	if memFactor == 0 {
		memFactor = computeSafeMemoryFactor(p.Vendor, mode, count, p.MemoryBytes)
	}

	spec := v1alpha1.AcceleratorGroupSpec{
		Name:          groupName,
		Vendor:        p.Vendor,
		Fidelity:      fidelity,
		Model:         p.Model,
		DriverVersion: p.DriverVersion,
		Count:         count,
		Slots:         slots,
		Resources: v1alpha1.GroupResourcesSpec{
			Physical: v1alpha1.PhysicalResourceSpec{
				MemoryBytes:          p.MemoryBytes,
				SMCount:              p.SMCount,
				AICores:              p.AICores,
				AICPUs:               p.AICPUs,
				PowerLimitMilliWatts: p.PowerLimitMilliWatts,
			},
			Allocatable: v1alpha1.AllocatableResourceSpec{
				MemoryBytes:        p.MemoryBytes,
				ComputeBasisPoints: model.ComputeBasisPointsFull,
			},
			Sharing: v1alpha1.SharingResourceSpec{
				MaxInstances: maxInst,
			},
			Registration: v1alpha1.RegistrationResourceSpec{
				MemoryUnit:           "MiB",
				MemoryFactor:         memFactor,
				RoundingPolicy:       "ceil",
				MaxListAndWatchBytes: l1.DefaultSafeListAndWatchBudget,
				IncludeTopology:      true,
			},
		},
	}

	switch mode {
	case ModeWholeCard:
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: []ownership.ResourceOwnership{
				{
					ResourceName:     p.WholeCardResource,
					Publisher:        ownership.PublisherKmockGPU,
					AllocationEngine: ownership.EngineDevicePlugin,
				},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
	case ModeDRA:
		extra := make(map[string]string, len(p.ExtraAttributes))
		for k, v := range p.ExtraAttributes {
			extra[k] = v
		}
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: []ownership.ResourceOwnership{
				{
					ResourceName:     p.DRADriverName,
					Publisher:        ownership.PublisherKmockGPU,
					AllocationEngine: ownership.EngineDRA,
				},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
		spec.DRA = &v1alpha1.DRAGroupSpec{
			DriverName:         p.DRADriverName,
			DeviceClass:        p.DRADeviceClass,
			MaxDevicesPerSlice: 128,
			ExtraAttributes:    extra,
		}
	case ModeHAMi:
		applyHAMiPreset(&spec, p, req.NodePartitionMode, hwSurface)
	default:
		return v1alpha1.AcceleratorGroupSpec{}, fmt.Errorf("unsupported allocation mode %q", mode)
	}

	return spec, nil
}

func applyHAMiPreset(spec *v1alpha1.AcceleratorGroupSpec, p Preset, partitionMode string, hwSurface ownership.PublisherMode) {
	switch p.Vendor {
	case model.VendorNVIDIA:
		spec.HAMi = &v1alpha1.HAMiGroupSpec{
			Enabled:              true,
			CompatibilityVersion: p.DefaultHAMiVersion,
			AllocationProtocol:   "nvidia-vgpu",
		}
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: []ownership.ResourceOwnership{
				{ResourceName: "nvidia.com/gpu", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
			},
			Annotations: []ownership.AnnotationOwnership{
				{Key: "hami.io/node-nvidia-register", Role: ownership.RoleSinglePublisher},
				{Key: "hami.io/node-handshake", Role: ownership.RoleProtocolCoordinator},
				{Key: "hami.io/mutex.lock", Role: ownership.RoleProtocolCoordinator},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
	case model.VendorAscend:
		if partitionMode == "" {
			partitionMode = "hami-vnpu-core"
		}
		cw := p.CommonWord
		if cw == "" {
			cw = "Ascend910B4"
		}
		res := []ownership.ResourceOwnership{
			{ResourceName: "huawei.com/" + cw, Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
			{ResourceName: "huawei.com/" + cw + "-memory", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
		}
		if partitionMode == "hami-vnpu-core" {
			res = append(res, ownership.ResourceOwnership{
				ResourceName: "huawei.com/" + cw + "-core", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin,
			})
		}
		spec.HAMi = &v1alpha1.HAMiGroupSpec{
			Enabled:              true,
			CompatibilityVersion: p.DefaultHAMiVersion,
			ConfigSource:         &v1alpha1.ConfigSourceRef{Namespace: "kube-system", Name: "hami-scheduler-device"},
			AllocationProtocol:   "ascend-vnpu",
			NodePartitionMode:    partitionMode,
		}
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: res,
			Annotations: []ownership.AnnotationOwnership{
				{Key: "hami.io/node-register-" + cw, Role: ownership.RoleSinglePublisher},
				{Key: "hami.io/node-handshake-" + cw, Role: ownership.RoleProtocolCoordinator},
				{Key: "hami.io/mutex.lock", Role: ownership.RoleProtocolCoordinator},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
	case model.VendorMetaX:
		spec.HAMi = &v1alpha1.HAMiGroupSpec{
			Enabled:              true,
			CompatibilityVersion: p.DefaultHAMiVersion,
			AllocationProtocol:   "metax-sgpu",
		}
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: []ownership.ResourceOwnership{
				{ResourceName: "metax-tech.com/sgpu", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
				{ResourceName: "metax-tech.com/vcore", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
				{ResourceName: "metax-tech.com/vmemory", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
			},
			Annotations: []ownership.AnnotationOwnership{
				{Key: "metax-tech.com/node-gpu-devices", Role: ownership.RoleSinglePublisher},
				{Key: "hami.io/metax-sgpu-devices-allocated", Role: ownership.RoleProtocolCoordinator},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
	case model.VendorKunlunXin:
		spec.HAMi = &v1alpha1.HAMiGroupSpec{
			Enabled:              true,
			CompatibilityVersion: p.DefaultHAMiVersion,
			AllocationProtocol:   "kunlun-vxpu",
		}
		spec.OwnershipPlan = ownership.OwnershipPlan{
			Resources: []ownership.ResourceOwnership{
				{ResourceName: "kunlunxin.com/vxpu", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
				{ResourceName: "kunlunxin.com/vxpu-memory", Publisher: ownership.PublisherKmockGPU, AllocationEngine: ownership.EngineDevicePlugin},
			},
			Annotations: []ownership.AnnotationOwnership{
				{Key: "hami.io/node-register-xpu", Role: ownership.RoleSinglePublisher},
				{Key: "hami.io/xpu-devices-allocated", Role: ownership.RoleProtocolCoordinator},
			},
			MetricsPublisher: ownership.PublisherKmockGPU,
			HardwareSurfaces: hwSurface,
		}
	}
}

// computeSafeMemoryFactor selects the smallest integer memoryFactor >= 1 keeping actual vendor
// ListAndWatch worst-case protobuf payload safely under 3 MiB (Codex P1-21, P1-22).
func computeSafeMemoryFactor(vendor model.VendorID, mode AllocationMode, count int, memBytes uint64) int32 {
	if mode != ModeHAMi {
		return 1
	}
	switch vendor {
	case model.VendorAscend:
		// Ascend memory virtual IDs are "am-%d" (~10 bytes + 21 proto bytes = ~32 bytes worst-case with topology).
		// Target <= 80,000 units (< ~2.6 MiB, strictly below 3 MiB default budget).
		totalMiB := float64(count) * float64(memBytes) / (1024 * 1024)
		const safeMaxAscendUnits = 75000.0
		if totalMiB <= safeMaxAscendUnits {
			return 1
		}
		f := int32(math.Ceil(totalMiB / safeMaxAscendUnits))
		if f < 2 {
			f = 2
		}
		return f
	case model.VendorKunlunXin:
		// Kunlun vXPU memory registers per-MiB virtual units; cap safely below 3 MiB.
		totalMiB := float64(count) * float64(memBytes) / (1024 * 1024)
		const safeMaxKunlunUnits = 65000.0
		if totalMiB <= safeMaxKunlunUnits {
			return 1
		}
		f := int32(math.Ceil(totalMiB / safeMaxKunlunUnits))
		if f < 2 {
			f = 2
		}
		return f
	default:
		// NVIDIA vGPU (maxInstances slots) & MetaX sGPU (GiB units) never exceed MiB unit limits at factor=1.
		return 1
	}
}
