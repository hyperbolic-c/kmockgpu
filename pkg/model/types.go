package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// VendorID identifies an accelerator hardware vendor.
type VendorID string

const (
	VendorNVIDIA    VendorID = "nvidia"
	VendorAscend    VendorID = "ascend"
	VendorMetaX     VendorID = "metax"
	VendorKunlunXin VendorID = "kunlunxin"
)

// DeviceKind distinguishes physical hardware units from dynamic partitions.
type DeviceKind string

const (
	DeviceKindPhysicalCard DeviceKind = "physical_card"
	DeviceKindChip         DeviceKind = "chip"
	DeviceKindMIGGI        DeviceKind = "mig_gi"
	DeviceKindMIGCI        DeviceKind = "mig_ci"
	DeviceKindVNPU         DeviceKind = "vnpu"
	DeviceKindSGPUSlice    DeviceKind = "sgpu_slice"
	DeviceKindSRIOVVF      DeviceKind = "sriov_vf"
)

// EndpointKind classifies kernel/user-space device endpoints.
type EndpointKind string

const (
	EndpointKindCharDev    EndpointKind = "chardev"
	EndpointKindDRMCard    EndpointKind = "drm_card"
	EndpointKindDRMRender  EndpointKind = "drm_render"
	EndpointKindPCIFunc    EndpointKind = "pci_func"
	EndpointKindSysfsClass EndpointKind = "sysfs_class"
)

// Canonical unit constants (architecture v2.1 §4.2).
const (
	// ComputeBasisPointsFull represents 100.00% of a card's compute quota.
	ComputeBasisPointsFull int64 = 10000
	// MiB is 1024 * 1024 bytes.
	MiB uint64 = 1024 * 1024
	// GiB is 1024 * 1024 * 1024 bytes.
	GiB uint64 = 1024 * 1024 * 1024
)

// DeviceIdentity holds stable hardware and partition identity independent of Profile array ordering.
type DeviceIdentity struct {
	UID                 string     `json:"uid" yaml:"uid"`
	Vendor              VendorID   `json:"vendor" yaml:"vendor"`
	GroupName           string     `json:"groupName" yaml:"groupName"`
	SlotKey             string     `json:"slotKey" yaml:"slotKey"`
	ParentUID           string     `json:"parentUID,omitempty" yaml:"parentUID,omitempty"`
	Kind                DeviceKind `json:"kind" yaml:"kind"`
	PartitionGeneration uint64     `json:"partitionGeneration" yaml:"partitionGeneration"`

	PhysicalCardID int    `json:"physicalCardID" yaml:"physicalCardID"`
	CardLocalID    int    `json:"cardLocalID" yaml:"cardLocalID"`
	PhysicalIndex  int    `json:"physicalIndex" yaml:"physicalIndex"`
	LogicalIndex   int    `json:"logicalIndex" yaml:"logicalIndex"`
	VendorUUID     string `json:"vendorUUID" yaml:"vendorUUID"`
	SerialNumber   string `json:"serialNumber,omitempty" yaml:"serialNumber,omitempty"`

	OriginalBDF  string `json:"originalBDF" yaml:"originalBDF"`
	EffectiveBDF string `json:"effectiveBDF" yaml:"effectiveBDF"`
	NUMANode     int    `json:"numaNode" yaml:"numaNode"`
	NetworkID    int    `json:"networkID" yaml:"networkID"`
}

// ComputeDeviceUID deterministically derives DeviceIdentity.UID so array reordering
// never drifts identity and recreated partitions (incremented PartitionGeneration)
// never inherit a previous UID.
func ComputeDeviceUID(nodeName, groupName, slotKey string, partitionGen uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%d", nodeName, groupName, slotKey, partitionGen)))
	return "dev-" + hex.EncodeToString(sum[:12])
}

// ResourceUnitIdentity maps logical Kubernetes Device Plugin IDs to hardware identities.
type ResourceUnitIdentity struct {
	ResourceName   string `json:"resourceName"`
	KubeletDevID   string `json:"kubeletDevID"`
	OwnerDeviceUID string `json:"ownerDeviceUID,omitempty"`
	UnitScaleBytes uint64 `json:"unitScaleBytes,omitempty"`
}

// DeviceEndpoint maps a physical/partition DeviceUID to a concrete kernel/user-space path.
type DeviceEndpoint struct {
	DeviceUID string       `json:"deviceUID"`
	Kind      EndpointKind `json:"kind"`
	Path      string       `json:"path"`
	Major     uint32       `json:"major"`
	Minor     uint32       `json:"minor"`
}

// AllocationPhase tracks the authoritative lifecycle state of a container's AllocationSet.
type AllocationPhase string

const (
	AllocationPhaseReserved   AllocationPhase = "Reserved"
	AllocationPhaseAllocating AllocationPhase = "Allocating"
	AllocationPhaseBound      AllocationPhase = "Bound"
	AllocationPhaseRunning    AllocationPhase = "Running"
	AllocationPhaseReleasing  AllocationPhase = "Releasing"
	AllocationPhaseReleased   AllocationPhase = "Released"
	AllocationPhaseRevoked    AllocationPhase = "Revoked"
	AllocationPhaseFailed     AllocationPhase = "Failed"
	AllocationPhaseUnresolved AllocationPhase = "Unresolved"
)

// AllocationSource records how an allocation observation was obtained.
type AllocationSource string

const (
	AllocationSourceDevicePlugin AllocationSource = "device-plugin"
	AllocationSourceHAMi         AllocationSource = "hami-annotation"
	AllocationSourcePodResources AllocationSource = "pod-resources"
	AllocationSourceDRA          AllocationSource = "dra-claim"
)

// AllocationEntry represents one device or slice assigned to a container.
type AllocationEntry struct {
	Vendor             VendorID         `json:"vendor"`
	ResourceName       string           `json:"resourceName"`
	DeviceUID          string           `json:"deviceUID"`
	VendorUUID         string           `json:"vendorUUID,omitempty"`
	PartitionUID       string           `json:"partitionUID,omitempty"`
	MemoryBytes        uint64           `json:"memoryBytes"`
	ComputeBasisPoints int64            `json:"computeBasisPoints"` // 10000 = 100.00%
	Source             AllocationSource `json:"source"`
}

// AllocationSet is the 1:1 container-level authorization bundle bound to /run/kmockgpu/allocations/<UID>/.
type AllocationSet struct {
	UID           string            `json:"uid"`
	NodeName      string            `json:"nodeName"`
	PodUID        string            `json:"podUID"`
	Namespace     string            `json:"namespace"`
	PodName       string            `json:"podName"`
	ContainerName string            `json:"containerName"`
	Generation    uint64            `json:"generation"`
	TxKey         string            `json:"txKey"`
	Entries       []AllocationEntry `json:"entries"`
	Phase         AllocationPhase   `json:"phase"`
	Revision      uint64            `json:"revision"`
}

// ComputeAllocationSetUID deterministically binds an AllocationSet UID to (PodUID, ContainerName, Generation).
func ComputeAllocationSetUID(podUID, containerName string, generation uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d", podUID, containerName, generation)))
	return "aset-" + hex.EncodeToString(sum[:12])
}

// ComputeTxKey computes the idempotent HAMi allocation transaction key (architecture v2.1 §4.3).
func ComputeTxKey(podUID, containerName, pendingAnnotationHash string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s", podUID, containerName, pendingAnnotationHash)))
	return "tx-" + hex.EncodeToString(sum[:16])
}

// DeviceCapacity tracks per-card capacity and health state for exact per-healthy-card accounting.
type DeviceCapacity struct {
	DeviceUID              string `json:"deviceUID"`
	Healthy                bool   `json:"healthy"`
	BusPresent             bool   `json:"busPresent"`
	PhysicalMemoryBytes    uint64 `json:"physicalMemoryBytes"`
	SchedulableMemoryBytes uint64 `json:"schedulableMemoryBytes"`
	PhysicalComputeBP      int64  `json:"physicalComputeBP"`
	SchedulableComputeBP   int64  `json:"schedulableComputeBP"`
	AllocatedMemoryBytes   uint64 `json:"allocatedMemoryBytes"`
	ReservedMemoryBytes    uint64 `json:"reservedMemoryBytes"`
	AllocatedComputeBP     int64  `json:"allocatedComputeBP"`
	ReservedComputeBP      int64  `json:"reservedComputeBP"`
}

// CapacitySummary aggregates node/pool capacities per architecture v2.1 §4.2 without double-deduction.
type CapacitySummary struct {
	PhysicalMemoryBytes             uint64
	HealthyMemoryBytes              uint64
	SchedulableMemoryBytes          uint64
	HealthyAllocatedMemoryBytes     uint64
	UnavailableAllocatedMemoryBytes uint64
	ReservedMemoryBytes             uint64
	AvailableHealthyMemoryBytes     uint64

	PhysicalComputeBP             int64
	HealthyComputeBP              int64
	SchedulableComputeBP          int64
	HealthyAllocatedComputeBP     int64
	UnavailableAllocatedComputeBP int64
	ReservedComputeBP             int64
	AvailableHealthyComputeBP     int64

	TotalCards      int
	BusPresentCards int
	HealthyCards    int
	UnhealthyCards  int
}

// SummarizeCapacity computes strict per-healthy-card accounting (architecture v2.1 §4.2).
// Allocations on unhealthy cards stay in UnavailableAllocated* and NEVER deduct from healthy cards.
func SummarizeCapacity(devices []DeviceCapacity) CapacitySummary {
	var s CapacitySummary
	s.TotalCards = len(devices)
	for _, d := range devices {
		if d.BusPresent {
			s.BusPresentCards++
			s.PhysicalMemoryBytes += d.PhysicalMemoryBytes
			s.PhysicalComputeBP += d.PhysicalComputeBP
		}
		if d.Healthy && d.BusPresent {
			s.HealthyCards++
			s.HealthyMemoryBytes += d.PhysicalMemoryBytes
			s.SchedulableMemoryBytes += d.SchedulableMemoryBytes
			s.HealthyAllocatedMemoryBytes += d.AllocatedMemoryBytes
			s.ReservedMemoryBytes += d.ReservedMemoryBytes

			usedMem := d.AllocatedMemoryBytes + d.ReservedMemoryBytes
			if d.SchedulableMemoryBytes > usedMem {
				s.AvailableHealthyMemoryBytes += d.SchedulableMemoryBytes - usedMem
			}

			s.HealthyComputeBP += d.PhysicalComputeBP
			s.SchedulableComputeBP += d.SchedulableComputeBP
			s.HealthyAllocatedComputeBP += d.AllocatedComputeBP
			s.ReservedComputeBP += d.ReservedComputeBP

			usedCompute := d.AllocatedComputeBP + d.ReservedComputeBP
			if d.SchedulableComputeBP > usedCompute {
				s.AvailableHealthyComputeBP += d.SchedulableComputeBP - usedCompute
			}
		} else {
			s.UnhealthyCards++
			s.UnavailableAllocatedMemoryBytes += d.AllocatedMemoryBytes
			s.UnavailableAllocatedComputeBP += d.AllocatedComputeBP
		}
	}
	return s
}
