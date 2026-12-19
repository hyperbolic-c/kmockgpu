package metax

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
)

const (
	// MetaX sGPU HAMi resource & annotation keys (§3.3).
	ResourceSGPUVCore      = "metax-tech.com/vcore"
	ResourceSGPUVMemory    = "metax-tech.com/vmemory"
	AnnoNodeGPUDevices     = "metax-tech.com/node-gpu-devices"
	AnnoSGPUQoS            = "metax-tech.com/sgpu-qos"
	AnnoSGPUToAllocate     = "hami.io/metax-sgpu-devices-to-allocate"
	AnnoSGPUAllocated      = "hami.io/metax-sgpu-devices-allocated"
	AnnoWholeGPUToAllocate = "hami.io/metax-gpu-devices-to-allocate"
	AnnoWholeGPUAllocated  = "hami.io/metax-gpu-devices-allocated"

	// Valid MetaX sGPU QoS enumeration (§3.3).
	QoSBestEffort = "BestEffort"
	QoSFixedShare = "FixedShare"
	QoSBurstShare = "BurstShare"
)

// SGPUHAMiPrototype implements the Phase 1B MetaX sGPU L1-B prototype (§3.3 & §7).
// NOTE: Explicitly marked IsPrototype() == true until full Phase 2 L1-B/C E2E validation completes.
type SGPUHAMiPrototype struct {
	groupName     string
	cardMemoryMiB int64
}

// NewSGPUHAMiPrototype builds a MetaX sGPU L1-B prototype codec.
func NewSGPUHAMiPrototype(groupName string, cardMemoryMiB int64) *SGPUHAMiPrototype {
	return &SGPUHAMiPrototype{groupName: groupName, cardMemoryMiB: cardMemoryMiB}
}

func (p *SGPUHAMiPrototype) CompatibilityVersion() string { return "v2.11.1-prototype" }
func (p *SGPUHAMiPrototype) IsPrototype() bool            { return true }
func (p *SGPUHAMiPrototype) PrimaryResourceName() string  { return DefaultSGPUResource }
func (p *SGPUHAMiPrototype) SecondaryResourceNames() []string {
	return []string{ResourceSGPUVCore, ResourceSGPUVMemory}
}

func (p *SGPUHAMiPrototype) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[p.groupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("metax group %q not found", p.groupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   16,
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
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{AnnoNodeGPUDevices: string(raw)},
	}, nil
}

func (p *SGPUHAMiPrototype) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			"hami.io/node-handshake-metax-sgpu": "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

// ConvertPodRequest enforces §3.3 MetaX sGPU conversion rules:
//   - vmemory: bare integer = GiB; Quantity with Mi/Gi suffix converts to MiB with integer truncation; <=0 rejected.
//   - QoS enum strictly validated against BestEffort | FixedShare | BurstShare.
func (p *SGPUHAMiPrototype) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
	var ctr *vendors.PodContainerResources
	for i := range pod.Containers {
		if pod.Containers[i].ContainerName == containerName {
			ctr = &pod.Containers[i]
			break
		}
	}
	if ctr == nil {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("container %q not found", containerName)
	}

	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[DefaultSGPUResource]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request", DefaultSGPUResource)
	}

	qos := strings.TrimSpace(pod.Annotations[AnnoSGPUQoS])
	if qos == "" {
		qos = QoSBestEffort
	}
	switch qos {
	case QoSBestEffort, QoSFixedShare, QoSBurstShare:
	default:
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid MetaX sGPU QoS %q (allowed: %s|%s|%s)",
			qos, QoSBestEffort, QoSFixedShare, QoSBurstShare)
	}

	memMiB, err := ParseMetaXVMemoryMiB(ctr.Limits[ResourceSGPUVMemory], p.cardMemoryMiB)
	if err != nil {
		return vendors.NormalizedHAMiRequest{}, err
	}

	var corePct int64 = 100
	if rawCore := strings.TrimSpace(ctr.Limits[ResourceSGPUVCore]); rawCore != "" {
		v, perr := strconv.ParseInt(rawCore, 10, 64)
		if perr != nil || v <= 0 || v > 100 {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q", ResourceSGPUVCore, rawCore)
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

// ParseMetaXVMemoryMiB parses MetaX sGPU vmemory per §3.3:
// bare integer => GiB (* 1024 MiB); "Mi" => MiB; "Gi" => GiB (* 1024 MiB); empty => defaultCardMiB; <=0 => error.
func ParseMetaXVMemoryMiB(raw string, defaultCardMiB int64) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		if defaultCardMiB <= 0 {
			return 0, errors.New("vmemory omitted and no default card memory configured")
		}
		return defaultCardMiB, nil
	}
	switch {
	case strings.HasSuffix(s, "Mi"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "Mi"), 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid MiB vmemory %q", raw)
		}
		return v, nil
	case strings.HasSuffix(s, "Gi"):
		v, err := strconv.ParseInt(strings.TrimSuffix(s, "Gi"), 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid GiB vmemory %q", raw)
		}
		return v * 1024, nil
	default:
		// Bare integer is treated as GiB per HAMi MetaX sGPU spec (§3.3).
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid bare-integer GiB vmemory %q", raw)
		}
		return v * 1024, nil
	}
}

func (p *SGPUHAMiPrototype) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	raw := strings.TrimSpace(pod.Annotations[AnnoSGPUToAllocate])
	if raw == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing", AnnoSGPUToAllocate)
	}
	return vendors.PendingAllocation{
		PodUID:        pod.UID,
		ContainerName: containerName,
		ToAllocateKey: AnnoSGPUToAllocate,
		AllocatedKey:  AnnoSGPUAllocated,
	}, vendors.MetadataPatch{
		SetAnnotations:    map[string]string{AnnoSGPUAllocated: raw},
		RemoveAnnotations: []string{AnnoSGPUToAllocate},
	}, nil
}

func (p *SGPUHAMiPrototype) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	raw, _ := json.Marshal(set.Entries)
	return vendors.MetadataPatch{SetAnnotations: map[string]string{AnnoSGPUAllocated: string(raw)}}, nil
}

func (p *SGPUHAMiPrototype) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause)},
	}, nil
}
