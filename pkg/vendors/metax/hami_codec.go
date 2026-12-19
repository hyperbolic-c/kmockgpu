package metax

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

	// MetaX whole-card & sGPU topology and app-class annotations (§3.3).
	AnnoWholeTopologyLosses = "metax-tech.com/gpu.topology.losses"
	AnnoWholeTopologyScores = "metax-tech.com/gpu.topology.scores"
	AnnoSGPUAppClass        = "metax-tech.com/sgpu-app-class"
	AnnoSGPUTopology        = "metax-tech.com/sgpu-topology"
	AnnoSGPUNativeAllocated = "metax-tech.com/sgpu-allocated"
	AnnoSGPUTimestamp       = "metax-tech.com/sgpu-timestamp"
	AnnoNodeHandshakeWhole  = "hami.io/node-handshake-metax-gpu"
	AnnoNodeHandshakeSGPU   = "hami.io/node-handshake-metax-sgpu"
	AnnoNodeRegisterWhole   = "hami.io/node-register-metax-gpu"

	AppClassOnline  = "online"
	AppClassOffline = "offline"
)

// ============================================================================
// 1. MetaX Whole-Card HAMi Codec (metax-tech.com/gpu) — strictly separated from sGPU (§3.3)
// ============================================================================

// WholeGPUCodecConfig configures MetaX whole-card HAMi v2.11.1 topology scheduling.
type WholeGPUCodecConfig struct {
	GroupName     string
	CardMemoryMiB int64
}

// WholeGPUHAMiCodec implements the production MetaX whole-card HAMi v2.11.1 Codec (L1-B/C).
type WholeGPUHAMiCodec struct {
	cfg WholeGPUCodecConfig
}

// NewWholeGPUHAMiCodec creates a production MetaX whole-card HAMi Codec.
func NewWholeGPUHAMiCodec(cfg WholeGPUCodecConfig) *WholeGPUHAMiCodec {
	return &WholeGPUHAMiCodec{cfg: cfg}
}

func (c *WholeGPUHAMiCodec) CompatibilityVersion() string     { return HAMiVersion }
func (c *WholeGPUHAMiCodec) IsPrototype() bool                { return false }
func (c *WholeGPUHAMiCodec) PrimaryResourceName() string      { return DefaultWholeCardResource }
func (c *WholeGPUHAMiCodec) SecondaryResourceNames() []string { return nil }

// EncodeNodeRegistration publishes healthy whole-card MetaX devices + topology losses/scores matrices.
func (c *WholeGPUHAMiCodec) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[c.cfg.GroupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("metax whole-card group %q not found", c.cfg.GroupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	healthyDevs := make([]model.DeviceSpec, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		healthyDevs = append(healthyDevs, d)
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   1,
			Devmem:  int32(d.AllocatableMemBytes / model.MiB),
			Devcore: 100,
			Type:    "MetaX-" + d.Model,
			Numa:    d.Identity.NUMANode,
			Health:  d.Healthy,
		})
	}
	regRaw, err := json.Marshal(list)
	if err != nil {
		return vendors.MetadataPatch{}, err
	}
	losses, scores := buildMetaXTopologyMatrices(healthyDevs)
	lossesRaw, _ := json.Marshal(losses)
	scoresRaw, _ := json.Marshal(scores)

	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeRegisterWhole:   string(regRaw),
			AnnoWholeTopologyLosses: string(lossesRaw),
			AnnoWholeTopologyScores: string(scoresRaw),
		},
	}, nil
}

func (c *WholeGPUHAMiCodec) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeHandshakeWhole: "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

func (c *WholeGPUHAMiCodec) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	ctr, err := findContainer(pod, containerName)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	// Reject sGPU secondary requests on whole-card codec to prevent protocol conflation (§3.3).
	if strings.TrimSpace(ctr.Limits[DefaultSGPUResource]) != "" ||
		strings.TrimSpace(ctr.Limits[ResourceSGPUVMemory]) != "" ||
		strings.TrimSpace(ctr.Limits[ResourceSGPUVCore]) != "" {
		return vendors.NormalizedHAMiRequest{}, errors.New("cannot mix metax sgpu resources in whole-card metax-tech.com/gpu codec")
	}
	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[DefaultWholeCardResource]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request %q", DefaultWholeCardResource, ctr.Limits[DefaultWholeCardResource])
	}
	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorMetaX,
		PrimaryResource:    DefaultWholeCardResource,
		CardCount:          cards,
		MemoryBytes:        uint64(c.cfg.CardMemoryMiB) * model.MiB,
		ComputeBasisPoints: model.ComputeBasisPointsFull,
	}, nil
}

func (c *WholeGPUHAMiCodec) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	return consumeMetaXSegments(pod, containerName, DefaultWholeCardResource, AnnoWholeGPUToAllocate, AnnoWholeGPUAllocated, false)
}

func (c *WholeGPUHAMiCodec) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoWholeGPUAllocated: encodeMetaXEntries(set.Entries, "METAX-GPU"),
		},
	}, nil
}

func (c *WholeGPUHAMiCodec) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

func (c *WholeGPUHAMiCodec) ParsePending(pod *ledger.PodState, _ string) (*ledger.PendingSpec, string, error) {
	return parseMetaXPending(pod, DefaultWholeCardResource, AnnoWholeGPUToAllocate, AnnoWholeGPUAllocated, false)
}

func (c *WholeGPUHAMiCodec) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeMetaXEntries(spec.Entries, "METAX-GPU")
}

// ============================================================================
// 2. MetaX sGPU HAMi Codec (metax-tech.com/sgpu) — Production Phase 2 Closure (§3.3)
// ============================================================================

// SGPUCodecConfig configures MetaX sGPU HAMi v2.11.1 partitioning & QoS enforcement.
type SGPUCodecConfig struct {
	GroupName     string
	CardMemoryMiB int64
	MaxSplitCount int32 // Default 16 sGPU instances per physical card
}

// SGPUHAMiCodec implements the full production MetaX sGPU HAMi v2.11.1 Codec (L1-B/C).
type SGPUHAMiCodec struct {
	cfg SGPUCodecConfig
}

// NewSGPUHAMiCodec creates a production MetaX sGPU HAMi Codec.
func NewSGPUHAMiCodec(cfg SGPUCodecConfig) *SGPUHAMiCodec {
	if cfg.MaxSplitCount <= 0 {
		cfg.MaxSplitCount = 16
	}
	return &SGPUHAMiCodec{cfg: cfg}
}

func (c *SGPUHAMiCodec) CompatibilityVersion() string { return HAMiVersion }
func (c *SGPUHAMiCodec) IsPrototype() bool            { return false }
func (c *SGPUHAMiCodec) PrimaryResourceName() string  { return DefaultSGPUResource }
func (c *SGPUHAMiCodec) SecondaryResourceNames() []string {
	return []string{ResourceSGPUVCore, ResourceSGPUVMemory}
}

// EncodeNodeRegistration emits metax-tech.com/node-gpu-devices + sGPU topology matrix.
func (c *SGPUHAMiCodec) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[c.cfg.GroupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("metax sgpu group %q not found", c.cfg.GroupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	healthyDevs := make([]model.DeviceSpec, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		healthyDevs = append(healthyDevs, d)
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   c.cfg.MaxSplitCount,
			Devmem:  int32(d.AllocatableMemBytes / model.MiB),
			Devcore: 100,
			Type:    "MetaX-" + d.Model,
			Numa:    d.Identity.NUMANode,
			Health:  d.Healthy,
		})
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return vendors.MetadataPatch{}, err
	}
	_, scores := buildMetaXTopologyMatrices(healthyDevs)
	topoRaw, _ := json.Marshal(scores)

	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeGPUDevices: string(raw),
			AnnoSGPUTopology:   string(topoRaw),
		},
	}, nil
}

func (c *SGPUHAMiCodec) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeHandshakeSGPU: "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

// ConvertPodRequest enforces all §3.3 MetaX sGPU rules:
//   - vmemory: bare integer => GiB; Quantity Mi/Gi/Ki/M/G => MiB with deterministic integer truncation; <=0 rejected.
//   - vcore: 1..100 (%)
//   - QoS enum: BestEffort | FixedShare | BurstShare
//   - sgpu-app-class & online/offline QoS policy:
//   - app-class="offline" MUST use BestEffort (cannot claim FixedShare or BurstShare)
//   - app-class="online" supports FixedShare / BurstShare / BestEffort (defaults to FixedShare when QoS omitted)
func (c *SGPUHAMiCodec) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	ctr, err := findContainer(pod, containerName)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	if strings.TrimSpace(ctr.Limits[DefaultWholeCardResource]) != "" {
		return vendors.NormalizedHAMiRequest{}, errors.New("cannot mix whole-card metax-tech.com/gpu resource in sGPU codec")
	}

	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[DefaultSGPUResource]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request %q", DefaultSGPUResource, ctr.Limits[DefaultSGPUResource])
	}

	appClass := strings.ToLower(strings.TrimSpace(pod.Annotations[AnnoSGPUAppClass]))
	if appClass != "" && appClass != AppClassOnline && appClass != AppClassOffline {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (allowed: online|offline)", AnnoSGPUAppClass, appClass)
	}

	qos := strings.TrimSpace(pod.Annotations[AnnoSGPUQoS])
	if qos == "" {
		if appClass == AppClassOnline {
			qos = QoSFixedShare
		} else {
			qos = QoSBestEffort
		}
	}
	switch qos {
	case QoSBestEffort, QoSFixedShare, QoSBurstShare:
	default:
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid MetaX sGPU QoS %q (allowed: %s|%s|%s)",
			qos, QoSBestEffort, QoSFixedShare, QoSBurstShare)
	}

	// Enforce online/offline special QoS policy (§3.3): offline workloads cannot reserve FixedShare/BurstShare.
	if appClass == AppClassOffline && qos != QoSBestEffort {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("metax sGPU app-class=%q forbids QoS=%q (only %s allowed for offline)",
			appClass, qos, QoSBestEffort)
	}

	memMiB, err := ParseMetaXVMemoryQuantityMiB(ctr.Limits[ResourceSGPUVMemory], c.cfg.CardMemoryMiB)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	if c.cfg.CardMemoryMiB > 0 && memMiB > c.cfg.CardMemoryMiB {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("requested vmemory %d MiB exceeds physical card memory %d MiB", memMiB, c.cfg.CardMemoryMiB)
	}

	var corePct int64 = 100
	if rawCore := strings.TrimSpace(ctr.Limits[ResourceSGPUVCore]); rawCore != "" {
		v, perr := strconv.ParseInt(rawCore, 10, 64)
		if perr != nil || v <= 0 || v > 100 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (must be 1..100)", ResourceSGPUVCore, rawCore)
		}
		corePct = v
	}

	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorMetaX,
		PrimaryResource:    DefaultSGPUResource,
		CardCount:          cards,
		MemoryBytes:        uint64(memMiB) * model.MiB,
		ComputeBasisPoints: corePct * 100,
		QoS:                qos,
	}, nil
}

// ParseMetaXVMemoryQuantityMiB parses MetaX sGPU vmemory with explicit integer-truncation & zero-value rules (§3.3):
//   - empty => defaultCardMiB
//   - bare integer => GiB (* 1024 MiB)
//   - "Ki" => integer-truncated floor(Ki / 1024) MiB (rejects if truncated value <= 0!)
//   - "Mi" => MiB
//   - "Gi" => GiB (* 1024 MiB)
//   - "M"  => decimal MB floor(M * 1_000_000 / 1_048_576) MiB (rejects <= 0)
//   - "G"  => decimal GB floor(G * 1_000_000_000 / 1_048_576) MiB (rejects <= 0)
func ParseMetaXVMemoryQuantityMiB(raw string, defaultCardMiB int64) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		if defaultCardMiB <= 0 {
			return 0, errors.New("vmemory omitted and no default card memory configured")
		}
		return defaultCardMiB, nil
	}
	const maxSafeGiB = int64(1 << 20)
	switch {
	case strings.HasSuffix(s, "Ki"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "Ki"), 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid KiB vmemory %q", raw)
		}
		mib := v / 1024 // Deterministic integer truncation
		if mib <= 0 {
			return 0, fmt.Errorf("vmemory %q truncates to 0 MiB (minimum 1 MiB required)", raw)
		}
		return mib, nil
	case strings.HasSuffix(s, "Mi"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "Mi"), 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid MiB vmemory %q", raw)
		}
		return v, nil
	case strings.HasSuffix(s, "Gi"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "Gi"), 10, 64)
		if err != nil || v <= 0 || v > maxSafeGiB {
			return 0, fmt.Errorf("invalid GiB vmemory %q", raw)
		}
		return v * 1024, nil
	case strings.HasSuffix(s, "M"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "M"), 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid decimal MB vmemory %q", raw)
		}
		mib := (v * 1_000_000) / int64(model.MiB)
		if mib <= 0 {
			return 0, fmt.Errorf("vmemory %q truncates to 0 MiB", raw)
		}
		return mib, nil
	case strings.HasSuffix(s, "G"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "G"), 10, 64)
		if err != nil || v <= 0 || v > maxSafeGiB {
			return 0, fmt.Errorf("invalid decimal GB vmemory %q", raw)
		}
		return (v * 1_000_000_000) / int64(model.MiB), nil
	default:
		// Bare integer is GiB per HAMi MetaX sGPU spec (§3.3).
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v <= 0 || v > maxSafeGiB {
			return 0, fmt.Errorf("invalid bare-integer GiB vmemory %q", raw)
		}
		return v * 1024, nil
	}
}

// MetaXNativeAllocatedDevice mirrors the vendor-native JSON written on MetaX sGPU allocation (§3.3).
type MetaXNativeAllocatedDevice struct {
	UUID   string `json:"uuid"`
	VCore  int64  `json:"vcore"`
	VMemMB int64  `json:"vmemoryMiB"`
	QoS    string `json:"qos"`
}

func encodeMetaXNativeJSON(entries []model.AllocationEntry, qos string) string {
	if qos == "" {
		qos = QoSBestEffort
	}
	list := make([]MetaXNativeAllocatedDevice, 0, len(entries))
	for _, e := range entries {
		list = append(list, MetaXNativeAllocatedDevice{
			UUID:   e.VendorUUID,
			VCore:  e.ComputeBasisPoints / 100,
			VMemMB: int64(e.MemoryBytes / model.MiB),
			QoS:    qos,
		})
	}
	raw, _ := json.Marshal(list)
	return string(raw)
}

func (c *SGPUHAMiCodec) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	return consumeMetaXSegments(pod, containerName, DefaultSGPUResource, AnnoSGPUToAllocate, AnnoSGPUAllocated, true)
}

func (c *SGPUHAMiCodec) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoSGPUAllocated:       encodeMetaXEntries(set.Entries, "METAX-SGPU"),
			AnnoSGPUNativeAllocated: encodeMetaXNativeJSON(set.Entries, QoSBestEffort),
			AnnoSGPUTimestamp:       strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}, nil
}

func (c *SGPUHAMiCodec) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

func (c *SGPUHAMiCodec) ParsePending(pod *ledger.PodState, _ string) (*ledger.PendingSpec, string, error) {
	return parseMetaXPending(pod, DefaultSGPUResource, AnnoSGPUToAllocate, AnnoSGPUAllocated, true)
}

func (c *SGPUHAMiCodec) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeMetaXEntries(spec.Entries, "METAX-SGPU")
}

// --- Shared MetaX HAMi helpers ---

func findContainer(pod vendors.PodView, containerName string) (*vendors.PodContainerResources, error) {
	for i := range pod.Containers {
		if pod.Containers[i].ContainerName == containerName {
			return &pod.Containers[i], nil
		}
	}
	return nil, fmt.Errorf("container %q not found in pod %s", containerName, pod.UID)
}

func consumeMetaXSegments(pod vendors.PodView, containerName, resName, toAllocKey, allocKey string, isSGPU bool) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	if targetNode := strings.TrimSpace(pod.Annotations["hami.io/vgpu-node"]); targetNode != "" && pod.NodeName != "" && targetNode != pod.NodeName {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("pod %s hami.io/vgpu-node=%q does not match node %q", pod.UID, targetNode, pod.NodeName)
	}
	raw := strings.TrimSpace(pod.Annotations[toAllocKey])
	if raw == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing on pod %s", toAllocKey, pod.UID)
	}
	segments := splitNonEmptyMetaXSegments(raw)
	if len(segments) == 0 {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("empty pending segments in %q", toAllocKey)
	}
	consumed := segments[0]
	remaining := segments[1:]
	entries, err := parseMetaXHAMiSegment(resName, consumed)
	if err != nil {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, err
	}
	prevAlloc := strings.TrimSpace(pod.Annotations[allocKey])
	patch := vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			allocKey: prevAlloc + consumed + ";",
		},
	}
	if isSGPU {
		qos := strings.TrimSpace(pod.Annotations[AnnoSGPUQoS])
		patch.SetAnnotations[AnnoSGPUNativeAllocated] = encodeMetaXNativeJSON(entries, qos)
		patch.SetAnnotations[AnnoSGPUTimestamp] = strconv.FormatInt(time.Now().UTC().Unix(), 10)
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

func parseMetaXPending(pod *ledger.PodState, resName, toAllocKey, allocKey string, isSGPU bool) (*ledger.PendingSpec, string, error) {
	if targetNode := strings.TrimSpace(pod.Annotations["hami.io/vgpu-node"]); targetNode != "" && pod.NodeName != "" && targetNode != pod.NodeName {
		return nil, "", fmt.Errorf("pod %s hami.io/vgpu-node=%q does not match node %q", pod.UID, targetNode, pod.NodeName)
	}
	raw := strings.TrimSpace(pod.Annotations[toAllocKey])
	if raw == "" {
		return nil, "", fmt.Errorf("annotation %q missing on pod %s", toAllocKey, pod.UID)
	}
	segments := splitNonEmptyMetaXSegments(raw)
	if len(segments) == 0 {
		return nil, "", fmt.Errorf("empty pending segments in %q", toAllocKey)
	}
	consumed := segments[0]
	remaining := ""
	if len(segments) > 1 {
		remaining = strings.Join(segments[1:], ";") + ";"
	}
	entries, err := parseMetaXHAMiSegment(resName, consumed)
	if err != nil {
		return nil, "", err
	}
	extra := map[string]string{}
	if isSGPU {
		extra[AnnoSGPUNativeAllocated] = encodeMetaXNativeJSON(entries, pod.Annotations[AnnoSGPUQoS])
		extra[AnnoSGPUTimestamp] = strconv.FormatInt(time.Now().UTC().Unix(), 10)
	}
	return &ledger.PendingSpec{
		ToAllocateKey:       toAllocKey,
		AllocatedKey:        allocKey,
		Vendor:              model.VendorMetaX,
		Entries:             entries,
		ConsumedSegment:     consumed,
		RemainingToAllocate: remaining,
		ExtraSetAnnotations: extra,
	}, consumed, nil
}

func splitNonEmptyMetaXSegments(raw string) []string {
	var out []string
	for _, s := range strings.Split(raw, ";") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseMetaXHAMiSegment(resName, seg string) ([]model.AllocationEntry, error) {
	const maxSafeMiB = uint64(1 << 40)
	var entries []model.AllocationEntry
	for _, item := range strings.Split(seg, ":") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		fields := strings.Split(item, ",")
		if len(fields) < 4 {
			return nil, fmt.Errorf("malformed MetaX HAMi entry %q", item)
		}
		vendorTag := strings.ToUpper(strings.TrimSpace(fields[1]))
		if !strings.Contains(vendorTag, "METAX") && !strings.Contains(vendorTag, "SGPU") {
			return nil, fmt.Errorf("vendor mismatch in MetaX HAMi entry %q (got %q)", item, fields[1])
		}
		memMiB, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || memMiB == 0 || memMiB > maxSafeMiB {
			return nil, fmt.Errorf("invalid MetaX HAMi memory %q", fields[2])
		}
		corePct, err := strconv.ParseInt(strings.TrimSpace(fields[3]), 10, 64)
		if err != nil || corePct < 0 || corePct > 100 {
			return nil, fmt.Errorf("invalid MetaX HAMi core %q (must be 0..100)", fields[3])
		}
		entries = append(entries, model.AllocationEntry{
			Vendor:             model.VendorMetaX,
			ResourceName:       resName,
			DeviceUID:          strings.TrimSpace(fields[0]),
			VendorUUID:         strings.TrimSpace(fields[0]),
			MemoryBytes:        memMiB * model.MiB,
			ComputeBasisPoints: corePct * 100,
			Source:             model.AllocationSourceHAMi,
		})
	}
	if len(entries) == 0 {
		return nil, errors.New("no valid device entries in MetaX HAMi segment")
	}
	return entries, nil
}

func encodeMetaXEntries(entries []model.AllocationEntry, tag string) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, fmt.Sprintf("%s,%s,%d,%d", e.VendorUUID, tag, e.MemoryBytes/model.MiB, e.ComputeBasisPoints/100))
	}
	return strings.Join(parts, ":") + ":;"
}

// buildMetaXTopologyMatrices computes deterministic MetaXLink/NUMA topology loss and score matrices.
func buildMetaXTopologyMatrices(devs []model.DeviceSpec) (losses map[string]int, scores map[string]int) {
	losses = make(map[string]int, len(devs))
	scores = make(map[string]int, len(devs))
	for i, a := range devs {
		sameNUMA := 0
		for j, b := range devs {
			if i != j && a.Identity.NUMANode == b.Identity.NUMANode {
				sameNUMA++
			}
		}
		key := fmt.Sprintf("GPU-%d", a.Identity.PhysicalIndex)
		scores[key] = 100 + sameNUMA*20
		losses[key] = max(0, (len(devs)-1-sameNUMA)*10)
	}
	return losses, scores
}
