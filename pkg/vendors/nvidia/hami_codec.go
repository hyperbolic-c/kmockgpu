package nvidia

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

	ResourceGPUMem      = "nvidia.com/gpumem"
	ResourceGPUCores    = "nvidia.com/gpucores"
	ResourceGPUMemPct   = "nvidia.com/gpumem-percentage"
	AnnoNodeRegister    = "hami.io/node-nvidia-register"
	AnnoNodeHandshake   = "hami.io/node-handshake"
	AnnoVGPUSToAllocate = "hami.io/vgpu-devices-to-allocate"
	AnnoVGPUSAllocated  = "hami.io/vgpu-devices-allocated"
	AnnoVGPUTime        = "hami.io/vgpu-time"
	AnnoVGPUFailure     = "kmockgpu.io/last-allocation-error"
)

// HAMiCodecConfig configures NVIDIA HAMi v2.11.1 protocol encoding for one accelerator group.
type HAMiCodecConfig struct {
	GroupName     string
	DeviceSplit   int32 // Max instances per GPU (default 10 in HAMi)
	MemoryFactor  int32 // Default 1 (1 unit = 1 MiB)
	DefaultMemory int64 // Optional default MiB when gpumem omitted (0 = full card)
	DefaultCores  int64 // Optional default core percentage (0 = 100%)
	CardMemoryMiB int64 // Physical card memory in MiB for percentage conversion
}

// HAMiCodec implements the full NVIDIA vGPU four-phase HAMi v2.11.1 protocol (L1-B/C).
type HAMiCodec struct {
	cfg HAMiCodecConfig
}

// NewHAMiCodec creates an NVIDIA HAMi v2.11.1 Codec.
func NewHAMiCodec(cfg HAMiCodecConfig) *HAMiCodec {
	if cfg.DeviceSplit <= 0 {
		cfg.DeviceSplit = 10
	}
	if cfg.MemoryFactor <= 0 {
		cfg.MemoryFactor = 1
	}
	return &HAMiCodec{cfg: cfg}
}

func (c *HAMiCodec) CompatibilityVersion() string { return HAMiVersion }
func (c *HAMiCodec) IsPrototype() bool            { return false }
func (c *HAMiCodec) PrimaryResourceName() string  { return DefaultResourceName }
func (c *HAMiCodec) SecondaryResourceNames() []string {
	return []string{ResourceGPUMem, ResourceGPUCores, ResourceGPUMemPct}
}

// EncodeNodeRegistration emits hami.io/node-nvidia-register JSON containing ONLY healthy, bus-present GPUs.
// Faulted cards are excluded from the schedulable registration view immediately (§5.5 / E10).
func (c *HAMiCodec) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[c.cfg.GroupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("nvidia group %q not found in view", c.cfg.GroupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   c.cfg.DeviceSplit,
			Devmem:  int32(d.AllocatableMemBytes / model.MiB),
			Devcore: 100,
			Type:    "NVIDIA-" + d.Model,
			Numa:    d.Identity.NUMANode,
			Mode:    "hami-core",
			Health:  d.Healthy,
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

// EncodeHandshake emits hami.io/node-handshake coordinated timestamp.
func (c *HAMiCodec) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeHandshake: "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

// ConvertPodRequest translates nvidia.com/gpu + gpumem / gpumem-percentage / gpucores into canonical units.
func (c *HAMiCodec) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	var ctr *vendors.PodContainerResources
	for i := range pod.Containers {
		if pod.Containers[i].ContainerName == containerName {
			ctr = &pod.Containers[i]
			break
		}
	}
	if ctr == nil {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("container %q not found in pod %s", containerName, pod.UID)
	}

	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[DefaultResourceName]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request %q", DefaultResourceName, ctr.Limits[DefaultResourceName])
	}

	var memMiB int64
	if rawMem, ok := ctr.Limits[ResourceGPUMem]; ok && strings.TrimSpace(rawMem) != "" {
		v, perr := strconv.ParseInt(strings.TrimSpace(rawMem), 10, 64)
		if perr != nil || v <= 0 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q", ResourceGPUMem, rawMem)
		}
		memMiB = v * int64(c.cfg.MemoryFactor)
	} else if rawPct, ok := ctr.Limits[ResourceGPUMemPct]; ok && strings.TrimSpace(rawPct) != "" {
		pct, perr := strconv.ParseInt(strings.TrimSpace(rawPct), 10, 64)
		if perr != nil || pct <= 0 || pct > 100 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (must be 1..100)", ResourceGPUMemPct, rawPct)
		}
		memMiB = (c.cfg.CardMemoryMiB * pct) / 100
	} else if c.cfg.DefaultMemory > 0 {
		memMiB = c.cfg.DefaultMemory
	} else {
		memMiB = c.cfg.CardMemoryMiB
	}

	var corePct int64 = 100
	if rawCore, ok := ctr.Limits[ResourceGPUCores]; ok && strings.TrimSpace(rawCore) != "" {
		v, perr := strconv.ParseInt(strings.TrimSpace(rawCore), 10, 64)
		if perr != nil || v < 0 || v > 100 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (must be 0..100)", ResourceGPUCores, rawCore)
		}
		corePct = v
	} else if c.cfg.DefaultCores > 0 {
		corePct = c.cfg.DefaultCores
	}

	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorNVIDIA,
		PrimaryResource:    DefaultResourceName,
		CardCount:          cards,
		MemoryBytes:        uint64(memMiB) * model.MiB,
		ComputeBasisPoints: corePct * 100,
	}, nil
}

// ConsumePendingAllocation pops ONE container segment from `;`-delimited hami.io/vgpu-devices-to-allocate
// and appends it to hami.io/vgpu-devices-allocated (multi-container safe!).
func (c *HAMiCodec) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	raw, ok := pod.Annotations[AnnoVGPUSToAllocate]
	if !ok || strings.TrimSpace(raw) == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing on pod %s", AnnoVGPUSToAllocate, pod.UID)
	}

	segments := splitNonEmptySegments(raw)
	if len(segments) == 0 {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q has no device segments", AnnoVGPUSToAllocate)
	}

	// Pop the first pending container segment (matching HAMi device-plugin FIFO container consumption).
	consumed := segments[0]
	remaining := segments[1:]

	entries, err := parseNVIDIAHAMiSegment(consumed)
	if err != nil {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, err
	}

	prevAlloc := strings.TrimSpace(pod.Annotations[AnnoVGPUSAllocated])
	newAlloc := prevAlloc + consumed + ";"

	patch := vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoVGPUSAllocated: newAlloc,
			AnnoVGPUTime:       strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}
	if len(remaining) == 0 {
		patch.RemoveAnnotations = []string{AnnoVGPUSToAllocate}
	} else {
		patch.SetAnnotations[AnnoVGPUSToAllocate] = strings.Join(remaining, ";") + ";"
	}

	return vendors.PendingAllocation{
		PodUID:        pod.UID,
		ContainerName: containerName,
		ToAllocateKey: AnnoVGPUSToAllocate,
		AllocatedKey:  AnnoVGPUSAllocated,
		Entries:       entries,
	}, patch, nil
}

func (c *HAMiCodec) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoVGPUSAllocated: encodeNVIDIAEntries(set.Entries),
			AnnoVGPUTime:       strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}, nil
}

func (c *HAMiCodec) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoVGPUFailure: fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

// --- Implement ledger.PendingParser so TxCoordinator directly drives NVIDIA HAMi transactions ---

func (c *HAMiCodec) ParsePending(pod *ledger.PodState, _ string) (*ledger.PendingSpec, string, error) {
	// P0-06: verify hami.io/vgpu-node target if present on Pod annotations.
	if targetNode := strings.TrimSpace(pod.Annotations["hami.io/vgpu-node"]); targetNode != "" && pod.NodeName != "" && targetNode != pod.NodeName {
		return nil, "", fmt.Errorf("pod %s hami.io/vgpu-node=%q does not match node %q", pod.UID, targetNode, pod.NodeName)
	}
	raw, ok := pod.Annotations[AnnoVGPUSToAllocate]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, "", fmt.Errorf("annotation %q missing on pod %s", AnnoVGPUSToAllocate, pod.UID)
	}
	segments := splitNonEmptySegments(raw)
	if len(segments) == 0 {
		return nil, "", fmt.Errorf("empty pending segments on pod %s", pod.UID)
	}
	consumed := segments[0]
	remaining := ""
	if len(segments) > 1 {
		remaining = strings.Join(segments[1:], ";") + ";"
	}
	entries, err := parseNVIDIAHAMiSegment(consumed)
	if err != nil {
		return nil, "", err
	}
	return &ledger.PendingSpec{
		ToAllocateKey:       AnnoVGPUSToAllocate,
		AllocatedKey:        AnnoVGPUSAllocated,
		Vendor:              model.VendorNVIDIA,
		Entries:             entries,
		ConsumedSegment:     consumed,
		RemainingToAllocate: remaining,
		ExtraSetAnnotations: map[string]string{
			AnnoVGPUTime: strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}, consumed, nil
}

func (c *HAMiCodec) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeNVIDIAEntries(spec.Entries)
}

func splitNonEmptySegments(raw string) []string {
	parts := strings.Split(raw, ";")
	var out []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseNVIDIAHAMiSegment(seg string) ([]model.AllocationEntry, error) {
	const maxSafeMiB = uint64(1 << 40) // Overflow-safe upper bound (P1-05)
	var entries []model.AllocationEntry
	items := strings.Split(seg, ":")
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		fields := strings.Split(item, ",")
		if len(fields) < 4 {
			return nil, fmt.Errorf("malformed NVIDIA HAMi entry %q", item)
		}
		// P1-05: validate vendor field matches NVIDIA!
		vendorTag := strings.ToUpper(strings.TrimSpace(fields[1]))
		if !strings.HasPrefix(vendorTag, "NVIDIA") {
			return nil, fmt.Errorf("vendor mismatch in NVIDIA HAMi entry %q (got %q)", item, fields[1])
		}
		memMiB, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || memMiB == 0 || memMiB > maxSafeMiB {
			return nil, fmt.Errorf("invalid NVIDIA HAMi memory %q", fields[2])
		}
		corePct, err := strconv.ParseInt(strings.TrimSpace(fields[3]), 10, 64)
		if err != nil || corePct < 0 || corePct > 100 {
			return nil, fmt.Errorf("invalid NVIDIA HAMi core %q (must be 0..100)", fields[3])
		}
		// Note: HAMi v2.11 writes 0 when gpucores was unspecified; computeBP stays 0 (uncapped best-effort)
		// rather than fabricating 100% which would block co-scheduled pods sharing the card (P1-05)!
		entries = append(entries, model.AllocationEntry{
			Vendor:             model.VendorNVIDIA,
			ResourceName:       DefaultResourceName,
			DeviceUID:          strings.TrimSpace(fields[0]),
			VendorUUID:         strings.TrimSpace(fields[0]),
			MemoryBytes:        memMiB * model.MiB,
			ComputeBasisPoints: corePct * 100,
			Source:             model.AllocationSourceHAMi,
		})
	}
	if len(entries) == 0 {
		return nil, errors.New("no valid device entries in NVIDIA HAMi segment")
	}
	return entries, nil
}

func encodeNVIDIAEntries(entries []model.AllocationEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		memMiB := e.MemoryBytes / model.MiB
		corePct := e.ComputeBasisPoints / 100
		parts = append(parts, fmt.Sprintf("%s,NVIDIA,%d,%d", e.VendorUUID, memMiB, corePct))
	}
	return strings.Join(parts, ":") + ":;"
}
