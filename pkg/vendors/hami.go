package vendors

import (
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// MetadataPatch describes controlled Node or Pod annotation/label mutations produced by a HAMiCodec.
// Never overwrites scheduler-owned fields outside the codec's explicitly authorized keys.
type MetadataPatch struct {
	SetAnnotations    map[string]string
	RemoveAnnotations []string
	SetLabels         map[string]string
}

// HAMiNodeDevice matches upstream HAMi v2.11.1 JSON node registration records
// written to hami.io/node-nvidia-register or hami.io/node-register-<commonWord>.
type HAMiNodeDevice struct {
	ID         string         `json:"id"`
	Index      int            `json:"index"`
	Count      int32          `json:"count"`
	Devmem     int32          `json:"devmem"`  // MiB
	Devcore    int32          `json:"devcore"` // Percentage (100 = full card)
	Type       string         `json:"type"`
	Numa       int            `json:"numa"`
	Mode       string         `json:"mode,omitempty"`
	Health     bool           `json:"health"`
	CustomInfo map[string]any `json:"custominfo,omitempty"`
}

// PodContainerResources models one container's Kubernetes extended resource limits for HAMi conversion.
type PodContainerResources struct {
	ContainerName string
	Limits        map[string]string // resourceName -> raw quantity string (e.g., "1", "8192", "2048Mi", "30")
}

// PodView is the read-only Pod projection consumed by HAMiCodec methods (§5.1).
type PodView struct {
	UID         string
	Namespace   string
	Name        string
	NodeName    string
	Annotations map[string]string
	Containers  []PodContainerResources
}

// NormalizedHAMiRequest is the canonical converted request for one container.
type NormalizedHAMiRequest struct {
	Vendor             model.VendorID
	PrimaryResource    string
	CardCount          int64
	MemoryBytes        uint64
	ComputeBasisPoints int64
	QoS                string // Optional vendor QoS (e.g., MetaX BestEffort|FixedShare|BurstShare)
	MatchedTemplate    string // Optional Ascend hard-slice template
}

// PendingAllocation is the decoded pending allocation for one container extracted from HAMi Pod annotations.
type PendingAllocation struct {
	PodUID        string
	ContainerName string
	ToAllocateKey string
	AllocatedKey  string
	Entries       []model.AllocationEntry
}

// HAMiCodec implements versioned four-phase HAMi protocol encoding/decoding (§3.3 & §5.1).
type HAMiCodec interface {
	CompatibilityVersion() string
	IsPrototype() bool
	PrimaryResourceName() string
	SecondaryResourceNames() []string
	EncodeNodeRegistration(view model.ImmutableView) (MetadataPatch, error)
	EncodeHandshake(view model.ImmutableView, now time.Time) (MetadataPatch, error)
	ConvertPodRequest(pod PodView, containerName string) (NormalizedHAMiRequest, error)
	ConsumePendingAllocation(pod PodView, containerName string) (PendingAllocation, MetadataPatch, error)
	EncodeAllocationResult(set model.AllocationSet) (MetadataPatch, error)
	EncodeAllocationFailure(txKey string, cause error) (MetadataPatch, error)
}
