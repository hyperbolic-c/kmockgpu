package ascend

import (
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"gopkg.in/yaml.v3"
)

const (
	// HAMiCompatibilityVersion locks the latest stable HAMi release verified in Phase 0.
	HAMiCompatibilityVersion = "v2.11.1"
	// SoftCorePerCard is the fixed core capacity per physical Ascend card in hami-vnpu-core mode (100%).
	SoftCorePerCard = 100
)

// PartitionMode enforces mutual exclusion between soft-partition (hami-vnpu-core) and template hard-slicing (§4.2).
type PartitionMode string

const (
	PartitionModeSoftCore PartitionMode = "hami-vnpu-core"
	PartitionModeTemplate PartitionMode = "template"
)

// RoundingPolicy controls how non-divisible memory requests are converted when memoryFactor > 1.
type RoundingPolicy string

const (
	RoundingCeil               RoundingPolicy = "ceil"
	RoundingFloor              RoundingPolicy = "floor"
	RoundingRejectNonDivisible RoundingPolicy = "reject-non-divisible"
)

// Template defines an Ascend hard-slicing vNPU template (e.g. vir05_1c_8g, vir10_3c_16g).
type Template struct {
	Name   string `yaml:"name"`
	Memory int64  `yaml:"memory"` // MiB
	AICore int32  `yaml:"aiCore,omitempty"`
	AICPU  int32  `yaml:"aiCPU,omitempty"`
}

// VNPUConfig mirrors HAMi's hami-scheduler-device ConfigMap Ascend chip config.
type VNPUConfig struct {
	CommonWord         string     `yaml:"commonWord"`
	ChipName           string     `yaml:"chipName"`
	ResourceName       string     `yaml:"resourceName"`
	ResourceMemoryName string     `yaml:"resourceMemoryName"`
	ResourceCoreName   string     `yaml:"resourceCoreName"`
	MemoryAllocatable  int64      `yaml:"memoryAllocatable"` // MiB per physical card
	MemoryCapacity     int64      `yaml:"memoryCapacity"`    // MiB per physical card
	MemoryFactor       int32      `yaml:"memoryFactor"`
	AICore             int32      `yaml:"aiCore"`
	AICPU              int32      `yaml:"aiCPU"`
	Templates          []Template `yaml:"templates"`
}

// VNPUs supports dual-format YAML unmarshaling matching HAMi v2.11.1 ({hamiVnpuCore, configs} or legacy flat list).
type VNPUs struct {
	HamiVnpuCore bool         `yaml:"hamiVnpuCore"`
	Configs      []VNPUConfig `yaml:"configs"`
}

// UnmarshalYAML decodes both nested {hamiVnpuCore, configs} and legacy []VNPUConfig formats.
func (v *VNPUs) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.SequenceNode {
		var flat []VNPUConfig
		if err := value.Decode(&flat); err != nil {
			return err
		}
		v.HamiVnpuCore = false
		v.Configs = flat
		return nil
	}
	type alias VNPUs
	var nested alias
	if err := value.Decode(&nested); err != nil {
		return err
	}
	*v = VNPUs(nested)
	return nil
}

// SchedulerDeviceConfig represents the relevant Ascend section of the hami-scheduler-device ConfigMap.
type SchedulerDeviceConfig struct {
	VNPUs VNPUs `yaml:"vnpus"`
}

// LocalProfileConfig captures kmockgpu's local Ascend pool settings to validate against HAMi's ConfigMap.
type LocalProfileConfig struct {
	CommonWord           string
	CardCount            int
	CardMemoryMiB        int64
	MemoryFactor         int32
	PartitionMode        PartitionMode
	RoundingPolicy       RoundingPolicy
	MaxListAndWatchBytes int
	IncludeTopology      bool
}

// PodRequest models an incoming Ascend Pod resource request before/after HAMi MutateAdmission.
type PodRequest struct {
	CardCount    int64  // huawei.com/<chip>
	MemoryUnits  *int64 // huawei.com/<chip>-memory (scaled by memoryFactor; nil if omitted)
	CoreUnits    *int64 // huawei.com/<chip>-core (0..100 in soft mode; nil if omitted)
	VNPUModeAnno string // Optional Pod annotation huawei.com/vnpu-mode
}

// NormalizedAscendRequest is the exact bidirectional canonical representation of an Ascend request.
type NormalizedAscendRequest struct {
	Mode               PartitionMode
	Cards              int64
	EffectiveMemoryMiB int64
	RegisteredMemUnits int64 // kubelet/HAMi unit count = EffectiveMemoryMiB / MemoryFactor (per rounding policy)
	ComputeBasisPoints int64 // 10000 = 100.00%
	CoreUnits          int64 // 0..100 in soft mode
	MatchedTemplate    string
	DefaultMemoryUsed  bool
}

// RegistrationPlan describes exact kubelet extended resource counts and worst-case protobuf sizes.
type RegistrationPlan struct {
	ResourceName         string
	MemoryResourceName   string
	CoreResourceName     string
	CardCount            int
	MemoryDeviceUnits    int
	CoreDeviceUnits      int
	MemoryWorstCaseBytes int
	CoreWorstCaseBytes   int
}

// Codec implements HAMi v2.11.1 Ascend protocol validation, bidirectional memoryFactor conversion,
// and worst-case protobuf message budgeting (P0-T07).
type Codec struct {
	local  LocalProfileConfig
	remote VNPUConfig
}

// NewCodec parses hami-scheduler-device YAML and performs Fail-Closed startup validation (§4.2):
// any mismatch in memoryFactor, invalid factor <= 0, or mode conflict causes immediate refusal.
func NewCodec(local LocalProfileConfig, schedulerConfigYAML []byte) (*Codec, error) {
	if local.MemoryFactor <= 0 {
		return nil, fmt.Errorf("local memoryFactor must be > 0, got %d", local.MemoryFactor)
	}
	if local.CardCount <= 0 || local.CardMemoryMiB <= 0 {
		return nil, errors.New("cardCount and cardMemoryMiB must be positive")
	}

	var sc SchedulerDeviceConfig
	if err := yaml.Unmarshal(schedulerConfigYAML, &sc); err != nil {
		return nil, fmt.Errorf("parse hami-scheduler-device yaml: %w", err)
	}

	var matched *VNPUConfig
	for i := range sc.VNPUs.Configs {
		if sc.VNPUs.Configs[i].CommonWord == local.CommonWord {
			cp := sc.VNPUs.Configs[i]
			matched = &cp
			break
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("ascend commonWord %q not found in hami-scheduler-device ConfigMap", local.CommonWord)
	}

	remoteFactor := matched.MemoryFactor
	if remoteFactor <= 0 {
		remoteFactor = 1 // HAMi default memoryFactor is 1 when omitted.
	}
	if remoteFactor != local.MemoryFactor {
		return nil, fmt.Errorf("fail-closed memoryFactor mismatch for %s: local=%d != hami-scheduler-device=%d",
			local.CommonWord, local.MemoryFactor, remoteFactor)
	}
	matched.MemoryFactor = remoteFactor

	// Sort templates ascending by memory to match HAMi scheduler template selection semantics.
	sort.Slice(matched.Templates, func(i, j int) bool {
		return matched.Templates[i].Memory < matched.Templates[j].Memory
	})

	if local.RoundingPolicy == "" {
		local.RoundingPolicy = RoundingCeil
	}
	if local.MaxListAndWatchBytes <= 0 {
		local.MaxListAndWatchBytes = l1.DefaultSafeListAndWatchBudget
	}

	return &Codec{
		local:  local,
		remote: *matched,
	}, nil
}

// BuildRegistrationPlan computes kubelet resource counts and enforces worst-case proto.Size() budget.
func (c *Codec) BuildRegistrationPlan() (*RegistrationPlan, error) {
	totalMiB := int64(c.local.CardCount) * c.local.CardMemoryMiB
	memUnits := int(totalMiB / int64(c.local.MemoryFactor))

	memIDs := make([]string, memUnits)
	for i := range memUnits {
		// Compact deterministic hex ID ("m-<hex>") keeps 65,536 units well under the 3 MiB worst-case
		// ListAndWatch budget even with "Unhealthy" health strings and full TopologyInfo.
		memIDs[i] = fmt.Sprintf("m-%x", i)
	}
	memWorstBytes := l1.WorstCaseProtoSize(memIDs, c.local.IncludeTopology)
	if err := l1.ValidateBudget(memWorstBytes, c.local.MaxListAndWatchBytes); err != nil {
		return nil, fmt.Errorf("memory resource %q exceeds ListAndWatch budget (cards=%d, cardMiB=%d, memoryFactor=%d, units=%d): %w",
			c.remote.ResourceMemoryName, c.local.CardCount, c.local.CardMemoryMiB, c.local.MemoryFactor, memUnits, err)
	}

	plan := &RegistrationPlan{
		ResourceName:         c.remote.ResourceName,
		MemoryResourceName:   c.remote.ResourceMemoryName,
		CardCount:            c.local.CardCount,
		MemoryDeviceUnits:    memUnits,
		MemoryWorstCaseBytes: memWorstBytes,
	}

	// Hard-slice template mode MUST NOT register -core resource (§4.2).
	if c.local.PartitionMode == PartitionModeSoftCore && c.remote.ResourceCoreName != "" {
		coreUnits := c.local.CardCount * SoftCorePerCard
		coreIDs := make([]string, coreUnits)
		for i := range coreUnits {
			coreIDs[i] = fmt.Sprintf("c-%x", i)
		}
		coreWorstBytes := l1.WorstCaseProtoSize(coreIDs, c.local.IncludeTopology)
		if err := l1.ValidateBudget(coreWorstBytes, c.local.MaxListAndWatchBytes); err != nil {
			return nil, fmt.Errorf("core resource %q exceeds ListAndWatch budget: %w", c.remote.ResourceCoreName, err)
		}
		plan.CoreResourceName = c.remote.ResourceCoreName
		plan.CoreDeviceUnits = coreUnits
		plan.CoreWorstCaseBytes = coreWorstBytes
	}

	return plan, nil
}

// ConvertPodRequest translates a Pod request using HAMi v2.11.1 Ascend rules:
//   - Whole-card (no -memory and no -core) -> full card memory & 100% compute
//   - Soft-slice (hami-vnpu-core) -> explicit or MutateAdmission default memory scaled by memoryFactor, core capped at 100
//   - Hard-slice (template) -> rejects -core requests; matches smallest template >= requested MiB
func (c *Codec) ConvertPodRequest(req PodRequest) (*NormalizedAscendRequest, error) {
	if req.CardCount <= 0 {
		return nil, errors.New("card request must be >= 1")
	}

	factor := int64(c.local.MemoryFactor)

	// Case 1: Whole-card request (neither -memory nor -core requested).
	if req.MemoryUnits == nil && req.CoreUnits == nil {
		effMiB := c.local.CardMemoryMiB
		units, err := c.mibToUnits(effMiB)
		if err != nil {
			return nil, err
		}
		return &NormalizedAscendRequest{
			Mode:               c.local.PartitionMode,
			Cards:              req.CardCount,
			EffectiveMemoryMiB: effMiB,
			RegisteredMemUnits: units,
			ComputeBasisPoints: model.ComputeBasisPointsFull,
			CoreUnits:          SoftCorePerCard,
		}, nil
	}

	// Case 2: Template hard-slicing mode.
	if c.local.PartitionMode == PartitionModeTemplate {
		if req.CoreUnits != nil {
			return nil, errors.New("ModeNotFit: -core resource is forbidden on template hard-slice node")
		}
		var reqMiB int64
		defaultUsed := false
		if req.MemoryUnits == nil || *req.MemoryUnits <= 0 {
			// Default to full card memory if omitted.
			reqMiB = c.local.CardMemoryMiB
			defaultUsed = true
		} else {
			reqMiB = (*req.MemoryUnits) * factor
		}
		if reqMiB > c.local.CardMemoryMiB {
			return nil, fmt.Errorf("requested memory %d MiB exceeds physical card memory %d MiB", reqMiB, c.local.CardMemoryMiB)
		}
		// Match smallest template >= reqMiB; if larger than largest template, grant whole card.
		matchedTpl := ""
		effMiB := c.local.CardMemoryMiB
		computeBP := model.ComputeBasisPointsFull
		for _, tpl := range c.remote.Templates {
			if tpl.Memory >= reqMiB {
				matchedTpl = tpl.Name
				effMiB = tpl.Memory
				if c.remote.AICore > 0 && tpl.AICore > 0 {
					computeBP = int64(tpl.AICore) * model.ComputeBasisPointsFull / int64(c.remote.AICore)
				}
				break
			}
		}
		units, err := c.mibToUnits(effMiB)
		if err != nil {
			return nil, err
		}
		return &NormalizedAscendRequest{
			Mode:               PartitionModeTemplate,
			Cards:              req.CardCount,
			EffectiveMemoryMiB: effMiB,
			RegisteredMemUnits: units,
			ComputeBasisPoints: computeBP,
			MatchedTemplate:    matchedTpl,
			DefaultMemoryUsed:  defaultUsed,
		}, nil
	}

	// Case 3: Soft-slicing (hami-vnpu-core) mode.
	var effMiB int64
	defaultUsed := false
	if req.MemoryUnits == nil {
		// Mirror HAMi MutateAdmission: fill full card default memory when -core is specified without -memory.
		effMiB = c.local.CardMemoryMiB
		defaultUsed = true
	} else {
		if *req.MemoryUnits <= 0 {
			return nil, fmt.Errorf("invalid memory units %d", *req.MemoryUnits)
		}
		effMiB = (*req.MemoryUnits) * factor
	}
	if effMiB > c.local.CardMemoryMiB {
		return nil, fmt.Errorf("requested memory %d MiB (units=%d * factor=%d) exceeds card memory %d MiB",
			effMiB, *req.MemoryUnits, factor, c.local.CardMemoryMiB)
	}

	units, err := c.mibToUnits(effMiB)
	if err != nil {
		return nil, err
	}

	var coreUnits int64 = SoftCorePerCard
	if req.CoreUnits != nil {
		if *req.CoreUnits <= 0 {
			return nil, fmt.Errorf("invalid core units %d", *req.CoreUnits)
		}
		coreUnits = *req.CoreUnits
		if coreUnits > SoftCorePerCard {
			// HAMi caps single-card core request at 100 in soft mode.
			coreUnits = SoftCorePerCard
		}
	}

	return &NormalizedAscendRequest{
		Mode:               PartitionModeSoftCore,
		Cards:              req.CardCount,
		EffectiveMemoryMiB: effMiB,
		RegisteredMemUnits: units,
		ComputeBasisPoints: coreUnits * 100, // 1 core unit (1%) = 100 basis points
		CoreUnits:          coreUnits,
		DefaultMemoryUsed:  defaultUsed,
	}, nil
}

// MiBToRequestUnits converts desired MiB into Kubernetes extended resource units according to memoryFactor & roundingPolicy.
func (c *Codec) MiBToRequestUnits(mib int64) (int64, error) {
	return c.mibToUnits(mib)
}

func (c *Codec) mibToUnits(mib int64) (int64, error) {
	factor := int64(c.local.MemoryFactor)
	if mib%factor == 0 {
		return mib / factor, nil
	}
	switch c.local.RoundingPolicy {
	case RoundingCeil:
		return int64(math.Ceil(float64(mib) / float64(factor))), nil
	case RoundingFloor:
		return mib / factor, nil
	case RoundingRejectNonDivisible:
		return 0, fmt.Errorf("memory %d MiB is not divisible by memoryFactor %d", mib, factor)
	default:
		return 0, fmt.Errorf("unknown roundingPolicy %q", c.local.RoundingPolicy)
	}
}
