package kunlun

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
)

const (
	// KunlunXin vXPU HAMi resource & annotation keys (§3.3).
	ResourceVXPUMemory = "kunlunxin.com/vxpu-memory"
	AnnoNodeRegister   = "hami.io/node-register-xpu"
	AnnoNodeHandshake  = "hami.io/node-handshake-xpu"
	AnnoXPUToAllocate  = "hami.io/xpu-devices-to-allocate"
	AnnoXPUAllocated   = "hami.io/xpu-devices-allocated"
)

// VXPUHAMiPrototype implements the Phase 1B KunlunXin vXPU L1-B prototype (§3.3 & §7).
// Strictly separated from whole-card xpu and SR-IOV VF; explicitly marked IsPrototype() == true
// until Phase 2 full L1-B/C validation completes.
type VXPUHAMiPrototype struct {
	groupName     string
	cardMemoryMiB int64
}

// NewVXPUHAMiPrototype builds a KunlunXin vXPU L1-B prototype codec.
func NewVXPUHAMiPrototype(groupName string, cardMemoryMiB int64) *VXPUHAMiPrototype {
	return &VXPUHAMiPrototype{groupName: groupName, cardMemoryMiB: cardMemoryMiB}
}

func (p *VXPUHAMiPrototype) CompatibilityVersion() string { return "v2.11.1-prototype" }
func (p *VXPUHAMiPrototype) IsPrototype() bool            { return true }
func (p *VXPUHAMiPrototype) PrimaryResourceName() string  { return VXPUResource }
func (p *VXPUHAMiPrototype) SecondaryResourceNames() []string {
	return []string{ResourceVXPUMemory}
}

func (p *VXPUHAMiPrototype) EncodeNodeRegistration(view model.ImmutableView) (vendors.MetadataPatch, error) {
	inv, ok := view.Groups[p.groupName]
	if !ok {
		return vendors.MetadataPatch{}, fmt.Errorf("kunlun group %q not found", p.groupName)
	}
	list := make([]vendors.HAMiNodeDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent || !d.Healthy {
			continue
		}
		list = append(list, vendors.HAMiNodeDevice{
			ID:      d.Identity.VendorUUID,
			Index:   d.Identity.PhysicalIndex,
			Count:   4,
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
		SetAnnotations: map[string]string{AnnoNodeRegister: string(raw)},
	}, nil
}

func (p *VXPUHAMiPrototype) EncodeHandshake(_ model.ImmutableView, now time.Time) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{
			AnnoNodeHandshake: "Reported_" + now.UTC().Format("2006.01.02 15:04:05"),
		},
	}, nil
}

func (p *VXPUHAMiPrototype) ConvertPodRequest(pod vendors.PodView, containerName string) (vendors.NormalizedHAMiRequest, error) {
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
	cards, err := strconv.ParseInt(strings.TrimSpace(ctr.Limits[VXPUResource]), 10, 64)
	if err != nil || cards <= 0 {
		return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s request", VXPUResource)
	}
	memMiB := p.cardMemoryMiB
	if rawMem := strings.TrimSpace(ctr.Limits[ResourceVXPUMemory]); rawMem != "" {
		v, perr := strconv.ParseInt(rawMem, 10, 64)
		if perr != nil || v <= 0 || v > p.cardMemoryMiB {
			return vendors.NormalizedHAMiRequest{}, fmt.Errorf("invalid %s=%q (must be 1..%d MiB)", ResourceVXPUMemory, rawMem, p.cardMemoryMiB)
		}
		memMiB = v
	}
	return vendors.NormalizedHAMiRequest{
		Vendor:             model.VendorKunlunXin,
		PrimaryResource:    VXPUResource,
		CardCount:          cards,
		MemoryBytes:        uint64(memMiB) * model.MiB,
		ComputeBasisPoints: model.ComputeBasisPointsFull,
	}, nil
}

func (p *VXPUHAMiPrototype) ConsumePendingAllocation(pod vendors.PodView, containerName string) (vendors.PendingAllocation, vendors.MetadataPatch, error) {
	raw := strings.TrimSpace(pod.Annotations[AnnoXPUToAllocate])
	if raw == "" {
		return vendors.PendingAllocation{}, vendors.MetadataPatch{}, fmt.Errorf("annotation %q missing", AnnoXPUToAllocate)
	}
	return vendors.PendingAllocation{
		PodUID:        pod.UID,
		ContainerName: containerName,
		ToAllocateKey: AnnoXPUToAllocate,
		AllocatedKey:  AnnoXPUAllocated,
	}, vendors.MetadataPatch{
		SetAnnotations:    map[string]string{AnnoXPUAllocated: raw},
		RemoveAnnotations: []string{AnnoXPUToAllocate},
	}, nil
}

func (p *VXPUHAMiPrototype) EncodeAllocationResult(set model.AllocationSet) (vendors.MetadataPatch, error) {
	raw, _ := json.Marshal(set.Entries)
	return vendors.MetadataPatch{SetAnnotations: map[string]string{AnnoXPUAllocated: string(raw)}}, nil
}

func (p *VXPUHAMiPrototype) EncodeAllocationFailure(txKey string, cause error) (vendors.MetadataPatch, error) {
	return vendors.MetadataPatch{
		SetAnnotations: map[string]string{"kmockgpu.io/last-allocation-error": fmt.Sprintf("tx=%s err=%v", txKey, cause)},
	}, nil
}
