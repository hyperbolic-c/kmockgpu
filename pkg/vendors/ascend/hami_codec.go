package ascend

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

// HAMiCodecWrapper implements the full four-phase Ascend HAMi v2.11.1 Codec (L1-B/C),
// bridging Codec's bidirectional memoryFactor math with Node registration/handshake & Pod annotation transactions.
type HAMiCodecWrapper struct {
	groupName string
	codec     *Codec
}

// NewHAMiCodecWrapper builds a full Ascend HAMiCodec for groupName.
func NewHAMiCodecWrapper(groupName string, codec *Codec) *HAMiCodecWrapper {
	return &HAMiCodecWrapper{
		groupName: groupName,
		codec:     codec,
	}
}

func (w *HAMiCodecWrapper) CompatibilityVersion() string { return HAMiCompatibilityVersion }
func (w *HAMiCodecWrapper) IsPrototype() bool            { return false }
func (w *HAMiCodecWrapper) PrimaryResourceName() string  { return w.codec.remote.ResourceName }
func (w *HAMiCodecWrapper) SecondaryResourceNames() []string {
	out := []string{w.codec.remote.ResourceMemoryName}
	if w.codec.local.PartitionMode == PartitionModeSoftCore && w.codec.remote.ResourceCoreName != "" {
		out = append(out, w.codec.remote.ResourceCoreName)
	}
	return out
}

func (w *HAMiCodecWrapper) nodeRegisterKey() string {
	return "hami.io/node-register-" + w.codec.local.CommonWord
}

func (w *HAMiCodecWrapper) nodeHandshakeKey() string {
	return "hami.io/node-handshake-" + w.codec.local.CommonWord
}

func (w *HAMiCodecWrapper) podToAllocateKey() string {
	return "hami.io/" + w.codec.local.CommonWord + "-devices-to-allocate"
}

func (w *HAMiCodecWrapper) podAllocatedKey() string {
	return "hami.io/" + w.codec.local.CommonWord + "-devices-allocated"
}

func (w *HAMiCodecWrapper) runtimeJSONKey() string {
	return "huawei.com/" + w.codec.local.CommonWord
}

// EncodeNodeRegistration emits hami.io/node-register-<commonWord> (including custominfo.NetworkID)
// and the node-level hami-vnpu-core signal, excluding unhealthy/bus-absent NPUs (§3.3 / E10).
func (w *HAMiCodecWrapper) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[w.groupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("ascend group %q not found in view", w.groupName)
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
			Devcore: SoftCorePerCard,
			Type:    w.codec.local.CommonWord,
			Numa:    d.Identity.NUMANode,
			Health:  d.Healthy,
			CustomInfo: map[string]any{
				"NetworkID": d.Identity.NetworkID,
			},
		})
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return vendors.MetadataPatch{}, err
	}
	vnpuCoreFlag := "false"
	if w.codec.local.PartitionMode == PartitionModeSoftCore {
		vnpuCoreFlag = "true"
	}
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			w.nodeRegisterKey(): string(raw),
			"hami-vnpu-core":    vnpuCoreFlag,
		},
	}, nil
}

func (w *HAMiCodecWrapper) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			w.nodeHandshakeKey(): "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

func (w *HAMiCodecWrapper) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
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

	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[w.codec.remote.ResourceName]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request", w.codec.remote.ResourceName)
	}
	req := PodRequest{
		CardCount:    cards,
		VNPUModeAnno: pod.Annotations["huawei.com/vnpu-mode"],
	}
	if rawMem, ok := ctr.Limits[w.codec.remote.ResourceMemoryName]; ok && strings.TrimSpace(rawMem) != "" {
		v, perr := strconv.ParseInt(strings.TrimSpace(rawMem), 10, 64)
		if perr != nil {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid memory request %q: %w", rawMem, perr)
		}
		req.MemoryUnits = &v
	}
	if w.codec.remote.ResourceCoreName != "" {
		if rawCore, ok := ctr.Limits[w.codec.remote.ResourceCoreName]; ok && strings.TrimSpace(rawCore) != "" {
			v, perr := strconv.ParseInt(strings.TrimSpace(rawCore), 10, 64)
			if perr != nil {
				return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid core request %q: %w", rawCore, perr)
			}
			req.CoreUnits = &v
		}
	}
	norm, err := w.codec.ConvertPodRequest(req)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}
	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorAscend,
		PrimaryResource:    w.codec.remote.ResourceName,
		CardCount:          norm.Cards,
		MemoryBytes:        uint64(norm.EffectiveMemoryMiB) * model.MiB,
		ComputeBasisPoints: norm.ComputeBasisPoints,
		MatchedTemplate:    norm.MatchedTemplate,
	}, nil
}

// AscendRuntimeDevice mirrors upstream HAMi Ascend runtime JSON written to huawei.com/<commonWord> (P0-06).
type AscendRuntimeDevice struct {
	UUID   string `json:"UUID"`
	Memory int64  `json:"Memory"`
	Core   int64  `json:"Core"`
}

func encodeAscendRuntimeJSON(entries []model.AllocationEntry) string {
	list := make([]AscendRuntimeDevice, 0, len(entries))
	for _, e := range entries {
		list = append(list, AscendRuntimeDevice{
			UUID:   e.VendorUUID,
			Memory: int64(e.MemoryBytes / model.MiB),
			Core:   e.ComputeBasisPoints / 100,
		})
	}
	raw, _ := json.Marshal(list)
	return string(raw)
}

func (w *HAMiCodecWrapper) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	raw, ok := pod.Annotations[w.podToAllocateKey()]
	if !ok || strings.TrimSpace(raw) == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing on pod %s", w.podToAllocateKey(), pod.UID)
	}
	var segments []string
	for _, s := range strings.Split(raw, ";") {
		if s = strings.TrimSpace(s); s != "" {
			segments = append(segments, s)
		}
	}
	if len(segments) == 0 {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, errors.New("no pending Ascend segments")
	}

	consumed := segments[0]
	remaining := segments[1:]
	entries, err := parseAscendSegment(w.codec.remote.ResourceName, consumed)
	if err != nil {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, err
	}

	patch := vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			w.podAllocatedKey(): strings.TrimSpace(pod.Annotations[w.podAllocatedKey()]) + consumed + ";",
			w.runtimeJSONKey():  encodeAscendRuntimeJSON(entries),
			// P0-06: upstream HAMi uses Unix seconds (not UnixNano) for predicate-time.
			"predicate-time": strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}
	if len(remaining) == 0 {
		patch.RemoveAnnotations = []string{w.podToAllocateKey()}
	} else {
		patch.SetAnnotations[w.podToAllocateKey()] = strings.Join(remaining, ";") + ";"
	}
	return vendors.PendingAllocation{
		PodUID:        pod.UID,
		ContainerName: containerName,
		ToAllocateKey: w.podToAllocateKey(),
		AllocatedKey:  w.podAllocatedKey(),
		Entries:       entries,
	}, patch, nil
}

func (w *HAMiCodecWrapper) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			w.podAllocatedKey(): encodeAscendEntries(w.codec.local.CommonWord, set.Entries),
			w.runtimeJSONKey():  encodeAscendRuntimeJSON(set.Entries),
			"predicate-time":    strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}, nil
}

func (w *HAMiCodecWrapper) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause),
		},
	}, nil
}

// --- Implement ledger.PendingParser ---

func (w *HAMiCodecWrapper) ParsePending(pod *ledger.PodState, _ string) (*ledger.PendingSpec, string, error) {
	raw, ok := pod.Annotations[w.podToAllocateKey()]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil, "", fmt.Errorf("annotation %q missing on pod %s", w.podToAllocateKey(), pod.UID)
	}
	var segments []string
	for _, s := range strings.Split(raw, ";") {
		if s = strings.TrimSpace(s); s != "" {
			segments = append(segments, s)
		}
	}
	if len(segments) == 0 {
		return nil, "", errors.New("empty pending Ascend segments")
	}
	consumed := segments[0]
	remaining := ""
	if len(segments) > 1 {
		remaining = strings.Join(segments[1:], ";") + ";"
	}
	entries, err := parseAscendSegment(w.codec.remote.ResourceName, consumed)
	if err != nil {
		return nil, "", err
	}
	return &ledger.PendingSpec{
		ToAllocateKey:       w.podToAllocateKey(),
		AllocatedKey:        w.podAllocatedKey(),
		Vendor:              model.VendorAscend,
		Entries:             entries,
		ConsumedSegment:     consumed,
		RemainingToAllocate: remaining,
		ExtraSetAnnotations: map[string]string{
			w.runtimeJSONKey(): encodeAscendRuntimeJSON(entries),
			"predicate-time":   strconv.FormatInt(time.Now().UTC().Unix(), 10),
		},
	}, consumed, nil
}

func (w *HAMiCodecWrapper) EncodeAllocated(spec *ledger.PendingSpec) string {
	return encodeAscendEntries(w.codec.local.CommonWord, spec.Entries)
}

func parseAscendSegment(resName, seg string) ([]model.AllocationEntry, error) {
	const maxSafeMiB = uint64(1 << 40) // Overflow-safe bound (P1-05)
	var entries []model.AllocationEntry
	for _, item := range strings.Split(seg, ":") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		fields := strings.Split(item, ",")
		if len(fields) < 4 {
			return nil, fmt.Errorf("malformed Ascend HAMi entry %q", item)
		}
		memMiB, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || memMiB == 0 || memMiB > maxSafeMiB {
			return nil, fmt.Errorf("invalid Ascend HAMi memory %q", fields[2])
		}
		corePct, err := strconv.ParseInt(strings.TrimSpace(fields[3]), 10, 64)
		if err != nil || corePct < 0 {
			return nil, fmt.Errorf("invalid Ascend HAMi core %q (must be >= 0)", fields[3])
		}
		if corePct > SoftCorePerCard {
			corePct = SoftCorePerCard
		}
		entries = append(entries, model.AllocationEntry{
			Vendor:             model.VendorAscend,
			ResourceName:       resName,
			DeviceUID:          strings.TrimSpace(fields[0]),
			VendorUUID:         strings.TrimSpace(fields[0]),
			MemoryBytes:        memMiB * model.MiB,
			ComputeBasisPoints: corePct * 100,
			Source:             model.AllocationSourceHAMi,
		})
	}
	if len(entries) == 0 {
		return nil, errors.New("no valid entries in Ascend HAMi segment")
	}
	return entries, nil
}

func encodeAscendEntries(commonWord string, entries []model.AllocationEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, fmt.Sprintf("%s,%s,%d,%d", e.VendorUUID, commonWord, e.MemoryBytes/model.MiB, e.ComputeBasisPoints/100))
	}
	return strings.Join(parts, ":") + ":;"
}
