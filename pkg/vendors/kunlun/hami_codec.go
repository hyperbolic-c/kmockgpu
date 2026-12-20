package kunlun

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
)

const (
	HAMiVersion = "v2.11.1"

	// KunlunXin whole-card annotations & env keys (§3.3).
	AnnoUseXPUUUID       = "baidu.com/use-gpuuuid"
	AnnoNoUseXPUUUID     = "baidu.com/nouse-gpuuuid"
	AnnoKunlunAllocated  = "hami.io/kunlun-allocated"
	AnnoKunlunToAllocate = "hami.io/kunlun-to-allocate"
	EnvBaiduDeviceIdx    = "BAIDU_COM_DEVICE_IDX"

	// KunlunXin vXPU partition semantics guard (§3.3): strictly distinguish vXPU from SR-IOV VF & logical slices.
	AnnoVXPUPartitionMode = "kunlunxin.com/partition-mode"
	PartitionModeVXPU     = "vxpu"
	PartitionModeSRIOVVF  = "sriov-vf"
)

// ============================================================================
// 1. KunlunXin Whole-Card HAMi Codec (kunlunxin.com/xpu or baidu.com/xpu)
// ============================================================================

// WholeXPUCodecConfig configures KunlunXin whole-card scheduling & BAIDU_COM_DEVICE_IDX encoding.
type WholeXPUCodecConfig struct {
	GroupName     string
	ResourceName  string // Defaults to kunlunxin.com/xpu; may be baidu.com/xpu
	CardMemoryMiB int64
}

// WholeXPUHAMiCodec implements the production KunlunXin whole-card HAMi v2.11.1 Codec (L1-B/C).
type WholeXPUHAMiCodec struct {
	cfg WholeXPUCodecConfig
}

// NewWholeXPUHAMiCodec creates a production KunlunXin whole-card Codec.
func NewWholeXPUHAMiCodec(cfg WholeXPUCodecConfig) *WholeXPUHAMiCodec {
	if cfg.ResourceName == "" {
		cfg.ResourceName = DefaultWholeCardResource
	}
	return &WholeXPUHAMiCodec{cfg: cfg}
}

func (c *WholeXPUHAMiCodec) CompatibilityVersion() string     { return HAMiVersion }
func (c *WholeXPUHAMiCodec) IsPrototype() bool                { return false }
func (c *WholeXPUHAMiCodec) PrimaryResourceName() string      { return c.cfg.ResourceName }
func (c *WholeXPUHAMiCodec) SecondaryResourceNames() []string { return nil }

func (c *WholeXPUHAMiCodec) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[c.cfg.GroupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("kunlun whole-card group %q not found", c.cfg.GroupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   1,
			Devmem:  int32(d.AllocatableMemBytes / model.MiB),
			Devcore: 100,
			Type:    "KunlunXin-" + d.Model,
			Numa:    d.Identity.NUMANode,
			Health:  d.Healthy,
		})
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return vendors.MetadataPatch{}, err
	}
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"hami.io/node-register-kunlun": string(raw),
		},
	}, nil
}

func (c *WholeXPUHAMiCodec) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"hami.io/node-handshake-kunlun": "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

// ConvertPodRequest validates whole-card XPU request & baidu.com/use-gpuuuid / nouse-gpuuuid conflict checks.
func (c *WholeXPUHAMiCodec) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	ctr, err := findKunlunContainer(pod, containerName)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	if strings.TrimSpace(ctr.Limits[VXPUResource]) != "" || strings.TrimSpace(ctr.Limits[ResourceVXPUMemory]) != "" {
		return vendors.NormalizedHAMiRequest{}, errors.New("cannot mix kunlun vxpu resources in whole-card xpu codec")
	}
	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[c.cfg.ResourceName]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request %q", c.cfg.ResourceName, ctr.Limits[c.cfg.ResourceName])
	}
	if err := ValidateUUIDFilters(pod.Annotations[AnnoUseXPUUUID], pod.Annotations[AnnoNoUseXPUUUID]); err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorKunlunXin,
		PrimaryResource:    c.cfg.ResourceName,
		CardCount:          cards,
		MemoryBytes:        uint64(c.cfg.CardMemoryMiB) * model.MiB,
		ComputeBasisPoints: model.ComputeBasisPointsFull,
	}, nil
}

// ValidateUUIDFilters checks baidu.com/use-gpuuuid & baidu.com/nouse-gpuuuid for contradictions.
func ValidateUUIDFilters(useRaw, noUseRaw string) error {
	useSet := parseCSVSet(useRaw)
	noUseSet := parseCSVSet(noUseRaw)
	for id := range useSet {
		if noUseSet[id] {
			return fmt.Errorf("contradictory kunlun UUID filter: %q appears in both %s and %s", id, AnnoUseXPUUUID, AnnoNoUseXPUUUID)
		}
	}
	return nil
}

// FilterDevicesByUUIDFilters filters candidate XPU devices honoring baidu.com/use-gpuuuid & baidu.com/nouse-gpuuuid.
func FilterDevicesByUUIDFilters(devs []model.DeviceSpec, useRaw, noUseRaw string) ([]model.DeviceSpec, error) {
	if err := ValidateUUIDFilters(useRaw, noUseRaw); err != nil {
		return nil, err
	}
	useSet := parseCSVSet(useRaw)
	noUseSet := parseCSVSet(noUseRaw)
	var out []model.DeviceSpec
	for _, d := range devs {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		if len(useSet) > 0 && !useSet[d.Identity.VendorUUID] {
			continue
		}
		if noUseSet[d.Identity.VendorUUID] {
			continue
		}
		out = append(out, d)
	}
	return out, nil
}

// EncodeBaiduDeviceIdx builds the multi-container BAIDU_COM_DEVICE_IDX value (comma-separated indices per container).
func EncodeBaiduDeviceIdx(indices []int) string {
	parts := make([]string, len(indices))
	for i, idx := range indices {
		parts[i] = strconv.Itoa(idx)
	}
	return strings.Join(parts, ",")
}

func (c *WholeXPUHAMiCodec) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	return consumeKunlunSegments(pod, containerName, c.cfg.ResourceName, AnnoKunlunToAllocate, AnnoKunlunAllocated)
}

func (c *WholeXPUHAMiCodec) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoKunlunAllocated: encodeKunlunEntries(set.Entries, "KUNLUN-XPU"),
		},
	}, nil
}

func (c *WholeXPUHAMiCodec) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

func (c *WholeXPUHAMiCodec) ParsePending(pod *ledger.PodState, containerName string) (*ledger.PendingSpec, string, error) {
	spec, raw, err := parseKunlunPending(pod, containerName, c.cfg.ResourceName, AnnoKunlunToAllocate, AnnoKunlunAllocated, false, 0)
	if err != nil {
		return nil, "", err
	}
	// P1-11: Enforce baidu.com/use-gpuuuid & nouse-gpuuuid directly against pending entries!
	if err := ValidateUUIDFilters(pod.Annotations[AnnoUseXPUUUID], pod.Annotations[AnnoNoUseXPUUUID]); err != nil {
		return nil, "", err
	}
	useSet := parseCSVSet(pod.Annotations[AnnoUseXPUUUID])
	noUseSet := parseCSVSet(pod.Annotations[AnnoNoUseXPUUUID])
	indices := make([]int, 0, len(spec.Entries))
	for i, e := range spec.Entries {
		if len(useSet) > 0 && !useSet[e.VendorUUID] {
			return nil, "", fmt.Errorf("pending XPU %q rejected by %s allowlist", e.VendorUUID, AnnoUseXPUUUID)
		}
		if noUseSet[e.VendorUUID] {
			return nil, "", fmt.Errorf("pending XPU %q rejected by %s denylist", e.VendorUUID, AnnoNoUseXPUUUID)
		}
		indices = append(indices, i)
	}
	// P1-11: Deliver BAIDU_COM_DEVICE_IDX into container AllocateResponse env!
	spec.ExtraEnv = map[string]string{
		EnvBaiduDeviceIdx: EncodeBaiduDeviceIdx(indices),
	}
	return spec, raw, nil
}

func (c *WholeXPUHAMiCodec) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeKunlunEntries(spec.Entries, "KUNLUN-XPU")
}

// ============================================================================
// 2. KunlunXin vXPU HAMi Codec (kunlunxin.com/vxpu) — Production Phase 2 Closure (§3.3)
// ============================================================================

// VXPUCodecConfig configures KunlunXin vXPU HAMi v2.11.1 partitioning & granularity constraints.
type VXPUCodecConfig struct {
	GroupName             string
	CardMemoryMiB         int64
	MaxPartitionsPerCard  int32 // Default 4 vXPU partitions per physical card
	MemoryGranularityMiB  int64 // Partition memory step in MiB (default 1024 MiB = 1 GiB)
	EnforceSameNUMADomain bool  // Optional multi-vXPU NUMA locality constraint
}

// VXPUHAMiCodec implements the full production KunlunXin vXPU HAMi v2.11.1 Codec (L1-B/C).
// Strictly enforces separation between vXPU, whole-card XPU, and SR-IOV VF (§3.3).
type VXPUHAMiCodec struct {
	cfg VXPUCodecConfig
}

// NewVXPUHAMiCodec creates a production KunlunXin vXPU HAMi Codec.
func NewVXPUHAMiCodec(cfg VXPUCodecConfig) *VXPUHAMiCodec {
	if cfg.MaxPartitionsPerCard <= 0 {
		cfg.MaxPartitionsPerCard = 4
	}
	if cfg.MemoryGranularityMiB <= 0 {
		cfg.MemoryGranularityMiB = 1024
	}
	return &VXPUHAMiCodec{cfg: cfg}
}

func (c *VXPUHAMiCodec) CompatibilityVersion() string { return HAMiVersion }
func (c *VXPUHAMiCodec) IsPrototype() bool            { return false }
func (c *VXPUHAMiCodec) PrimaryResourceName() string  { return VXPUResource }
func (c *VXPUHAMiCodec) SecondaryResourceNames() []string {
	return []string{ResourceVXPUMemory}
}

func (c *VXPUHAMiCodec) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[c.cfg.GroupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("kunlun vxpu group %q not found", c.cfg.GroupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   c.cfg.MaxPartitionsPerCard,
			Devmem:  int32(d.AllocatableMemBytes / model.MiB),
			Devcore: 100,
			Type:    "XPU-" + d.Model,
			Numa:    d.Identity.NUMANode,
			Health:  d.Healthy,
			CustomInfo: map[string]any{
				"PartitionMode":        PartitionModeVXPU,
				"MemoryGranularityMiB": c.cfg.MemoryGranularityMiB,
			},
		})
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return vendors.MetadataPatch{}, err
	}
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeRegister: string(raw),
		},
	}, nil
}

func (c *VXPUHAMiCodec) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeHandshake: "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

// ConvertPodRequest enforces KunlunXin vXPU rules (§3.3):
//   - Rejects SR-IOV VF conflation (kunlunxin.com/partition-mode=sriov-vf rejected on vXPU codec)
//   - Rejects mixing whole-card xpu resources
//   - Validates kunlunxin.com/vxpu-memory as positive integer MiB aligned to MemoryGranularityMiB and <= CardMemoryMiB
func (c *VXPUHAMiCodec) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	ctr, err := findKunlunContainer(pod, containerName)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	if mode := strings.ToLower(strings.TrimSpace(pod.Annotations[AnnoVXPUPartitionMode])); mode != "" && mode != PartitionModeVXPU {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("kunlun vxpu codec rejects partition-mode=%q (must never conflate SR-IOV VF with vXPU)", mode)
	}
	if strings.TrimSpace(ctr.Limits[DefaultWholeCardResource]) != "" || strings.TrimSpace(ctr.Limits[LegacyWholeCardResource]) != "" {
		return vendors.NormalizedHAMiRequest{}, errors.New("cannot mix whole-card kunlun xpu resources in vxpu codec")
	}
	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[VXPUResource]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request %q", VXPUResource, ctr.Limits[VXPUResource])
	}
	memMiB := c.cfg.CardMemoryMiB
	if rawMem := strings.TrimSpace(ctr.Limits[ResourceVXPUMemory]); rawMem != "" {
		v, perr := strconv.ParseInt(rawMem, 10, 64)
		if perr != nil || v <= 0 || v > c.cfg.CardMemoryMiB {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (must be 1..%d MiB)", ResourceVXPUMemory, rawMem, c.cfg.CardMemoryMiB)
		}
		if c.cfg.MemoryGranularityMiB > 1 && v%c.cfg.MemoryGranularityMiB != 0 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%d MiB: must be a multiple of vXPU partition granularity %d MiB",
				ResourceVXPUMemory, v, c.cfg.MemoryGranularityMiB)
		}
		memMiB = v
	}
	// Proportional compute share derived from partition memory fraction when partial card requested.
	computeBP := model.ComputeBasisPointsFull
	if c.cfg.CardMemoryMiB > 0 && memMiB < c.cfg.CardMemoryMiB {
		computeBP = (memMiB * model.ComputeBasisPointsFull) / c.cfg.CardMemoryMiB
		if computeBP < 100 {
			computeBP = 100
		}
	}
	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorKunlunXin,
		PrimaryResource:    VXPUResource,
		CardCount:          cards,
		MemoryBytes:        uint64(memMiB) * model.MiB,
		ComputeBasisPoints: computeBP,
	}, nil
}

func (c *VXPUHAMiCodec) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	return consumeKunlunSegments(pod, containerName, VXPUResource, AnnoXPUToAllocate, AnnoXPUAllocated)
}

func (c *VXPUHAMiCodec) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoXPUAllocated: encodeKunlunEntries(set.Entries, "XPU"),
		},
	}, nil
}

func (c *VXPUHAMiCodec) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

func (c *VXPUHAMiCodec) ParsePending(pod *ledger.PodState, containerName string) (*ledger.PendingSpec, string, error) {
	// P1-12: Enforce vXPU vs SR-IOV VF isolation AND memory granularity directly in transaction path!
	if mode := strings.ToLower(strings.TrimSpace(pod.Annotations[AnnoVXPUPartitionMode])); mode != "" && mode != PartitionModeVXPU {
		return nil, "", fmt.Errorf("kunlun vxpu transaction rejects partition-mode=%q (never conflate SR-IOV VF with vXPU)", mode)
	}
	return parseKunlunPending(pod, containerName, VXPUResource, AnnoXPUToAllocate, AnnoXPUAllocated, true, c.cfg.MemoryGranularityMiB)
}

func (c *VXPUHAMiCodec) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeKunlunEntries(spec.Entries, "XPU")
}

// --- Shared KunlunXin HAMi helpers ---

func findKunlunContainer(pod vendors.PodView, containerName string) (*vendors.PodContainerResources, error) {
	for i := range pod.Containers {
		if pod.Containers[i].ContainerName == containerName {
			return &pod.Containers[i], nil
		}
	}
	return nil, fmt.Errorf("container %q not found in pod %s", containerName, pod.UID)
}

func parseCSVSet(raw string) map[string]bool {
	out := make(map[string]bool)
	for _, s := range strings.Split(raw, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out[s] = true
		}
	}
	return out
}

func consumeKunlunSegments(pod vendors.PodView, containerName, resName, toAllocKey, allocKey string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	if targetNode := strings.TrimSpace(pod.Annotations["hami.io/vgpu-node"]); targetNode != "" && pod.NodeName != "" && targetNode != pod.NodeName {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("pod %s hami.io/vgpu-node=%q does not match node %q", pod.UID, targetNode, pod.NodeName)
	}
	raw := strings.TrimSpace(pod.Annotations[toAllocKey])
	if raw == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing on pod %s", toAllocKey, pod.UID)
	}
	segments := splitNonEmptyKunlunSegments(raw)
	if len(segments) == 0 {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("empty pending segments in %q", toAllocKey)
	}
	consumed := segments[0]
	remaining := segments[1:]
	entries, err := parseKunlunHAMiSegment(resName, consumed, resName == VXPUResource, 0)
	if err != nil {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, err
	}
	prevAlloc := strings.TrimSpace(pod.Annotations[allocKey])
	patch := vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			allocKey: prevAlloc + consumed + ";",
		},
	}
	if len(remaining) == 0 {
		patch.RemoveAnnotations = []string{toAllocKey}
	} else {
		patch.SetAnnotations[toAllocKey] = strings.Join(remaining, ";") + ";"
	}
	return vendors.PendingAllocation{
		PodUID:        pod.UID,
		ContainerName: containerName,
		ToAllocateKey: toAllocKey,
		AllocatedKey:  allocKey,
		Entries:       entries,
	}, patch, nil
}

func selectKunlunPositionalSegment(segments []string, containerNames []string, containerName string) (consumed string, remaining []string) {
	idx := 0
	if containerName != "" && len(containerNames) == len(segments) {
		for i, cname := range containerNames {
			if cname == containerName {
				idx = i
				break
			}
		}
	}
	consumed = segments[idx]
	remaining = make([]string, 0, len(segments)-1)
	remaining = append(remaining, segments[:idx]...)
	remaining = append(remaining, segments[idx+1:]...)
	return consumed, remaining
}

func parseKunlunPending(pod *ledger.PodState, containerName, resName, toAllocKey, allocKey string, isVXPU bool, granularityMiB int64) (*ledger.PendingSpec, string, error) {
	if targetNode := strings.TrimSpace(pod.Annotations["hami.io/vgpu-node"]); targetNode != "" && pod.NodeName != "" && targetNode != pod.NodeName {
		return nil, "", fmt.Errorf("pod %s hami.io/vgpu-node=%q does not match node %q", pod.UID, targetNode, pod.NodeName)
	}
	raw := strings.TrimSpace(pod.Annotations[toAllocKey])
	if raw == "" {
		return nil, "", fmt.Errorf("annotation %q missing on pod %s", toAllocKey, pod.UID)
	}
	segments := splitNonEmptyKunlunSegments(raw)
	if len(segments) == 0 {
		return nil, "", fmt.Errorf("empty pending segments in %q", toAllocKey)
	}
	// P1-08: Positional container segment lookup prevents out-of-order multi-container swap!
	consumed, remList := selectKunlunPositionalSegment(segments, pod.ContainerNames, containerName)
	remaining := ""
	if len(remList) > 0 {
		remaining = strings.Join(remList, ";") + ";"
	}
	entries, err := parseKunlunHAMiSegment(resName, consumed, isVXPU, granularityMiB)
	if err != nil {
		return nil, "", err
	}
	return &ledger.PendingSpec{
		ToAllocateKey:       toAllocKey,
		AllocatedKey:        allocKey,
		Vendor:              model.VendorKunlunXin,
		Entries:             entries,
		ConsumedSegment:     consumed,
		RemainingToAllocate: remaining,
	}, consumed, nil
}

func splitNonEmptyKunlunSegments(raw string) []string {
	var out []string
	for _, s := range strings.Split(raw, ";") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseKunlunHAMiSegment(resName, seg string, isVXPU bool, granularityMiB int64) ([]model.AllocationEntry, error) {
	const maxSafeMiB = uint64(1 << 40)
	var entries []model.AllocationEntry
	for _, item := range strings.Split(seg, ":") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		fields := strings.Split(item, ",")
		if len(fields) != 4 {
			return nil, fmt.Errorf("malformed KunlunXin HAMi entry %q (expected exactly 4 fields)", item)
		}
		devID := strings.TrimSpace(fields[0])
		if devID == "" {
			return nil, fmt.Errorf("empty device ID in KunlunXin HAMi entry %q", item)
		}
		// P1-13: Exact vendor tag validation (no loose strings.Contains!).
		vendorTag := strings.ToUpper(strings.TrimSpace(fields[1]))
		if vendorTag != "XPU" && vendorTag != "KUNLUN-XPU" && vendorTag != "KUNLUNXIN" {
			return nil, fmt.Errorf("vendor mismatch in KunlunXin HAMi entry %q (got %q)", item, fields[1])
		}
		memMiB, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || memMiB == 0 || memMiB > maxSafeMiB {
			return nil, fmt.Errorf("invalid KunlunXin HAMi memory %q", fields[2])
		}
		if isVXPU && granularityMiB > 1 && int64(memMiB)%granularityMiB != 0 {
			return nil, fmt.Errorf("vXPU memory %d MiB violates partition granularity %d MiB", memMiB, granularityMiB)
		}
		corePct, err := strconv.ParseInt(strings.TrimSpace(fields[3]), 10, 64)
		if err != nil || corePct <= 0 || corePct > 100 {
			return nil, fmt.Errorf("invalid KunlunXin HAMi core %q (must be 1..100)", fields[3])
		}
		entries = append(entries, model.AllocationEntry{
			Vendor:             model.VendorKunlunXin,
			ResourceName:       resName,
			DeviceUID:          devID,
			VendorUUID:         devID,
			MemoryBytes:        memMiB * model.MiB,
			ComputeBasisPoints: corePct * 100,
			Source:             model.AllocationSourceHAMi,
		})
	}
	if len(entries) == 0 {
		return nil, errors.New("no valid device entries in KunlunXin HAMi segment")
	}
	return entries, nil
}

func encodeKunlunEntries(entries []model.AllocationEntry, tag string) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, fmt.Sprintf("%s,%s,%d,%d", e.VendorUUID, tag, e.MemoryBytes/model.MiB, e.ComputeBasisPoints/100))
	}
	return strings.Join(parts, ":") + ":;"
}
