package model

import (
	"context"
	"time"
)

// NodeMeta carries static identifying context for the local Kubernetes node.
type NodeMeta struct {
	NodeName string
	Arch     string
}

// DeviceSpec combines stable hardware identity with physical/schedulable specifications and health.
type DeviceSpec struct {
	Identity             DeviceIdentity `json:"identity"`
	Model                string         `json:"model"`
	DriverVersion        string         `json:"driverVersion"`
	PhysicalMemoryBytes  uint64         `json:"physicalMemoryBytes"`
	AllocatableMemBytes  uint64         `json:"allocatableMemoryBytes"`
	ComputeBasisPoints   int64          `json:"computeBasisPoints"`
	PowerLimitMilliWatts int64          `json:"powerLimitMilliWatts"`
	TemperatureMilliC    int64          `json:"temperatureMilliC"`
	PowerUsageMilliWatts int64          `json:"powerUsageMilliWatts"`
	Healthy              bool           `json:"healthy"`
	BusPresent           bool           `json:"busPresent"`
	DriverInitFailed     bool           `json:"driverInitFailed,omitempty"`
	ActiveFaultCodes     []string       `json:"activeFaultCodes,omitempty"`
	AllocatedMemoryBytes uint64         `json:"allocatedMemoryBytes"`
	AllocatedComputeBP   int64          `json:"allocatedComputeBP"`
}

// Inventory holds the canonical hardware inventory built for one accelerator group.
type Inventory struct {
	GroupName string       `json:"groupName"`
	Vendor    VendorID     `json:"vendor"`
	Devices   []DeviceSpec `json:"devices"`
}

// ImmutableView is the versioned read-only snapshot projected by all external planes (§5.1).
type ImmutableView struct {
	NodeName       string                     `json:"nodeName"`
	AgentEpoch     uint64                     `json:"agentEpoch"`
	Revision       uint64                     `json:"revision"`
	GeneratedAt    time.Time                  `json:"generatedAt"`
	Groups         map[string]Inventory       `json:"groups"`
	DevicesByUID   map[string]DeviceSpec      `json:"devicesByUID"`
	AllocationSets map[string]*AllocationSet  `json:"allocationSets"`
	Summaries      map[string]CapacitySummary `json:"summaries"`
}

// ResourceDevice represents one kubelet device entry produced by a vendor ResourceProvider.
type ResourceDevice struct {
	KubeletDevID   string
	OwnerDeviceUID string
	Healthy        bool
	NUMANodes      []int64
}

// ResourceSpec describes one Kubernetes extended resource managed by the Lifecycle-Aware Device Plugin.
type ResourceSpec struct {
	Vendor               VendorID
	GroupName            string
	ResourceName         string
	Devices              []ResourceDevice
	MaxListAndWatchBytes int
	IncludeTopology      bool
}

// MetricSample represents one Prometheus gauge/counter sample emitted by the Unified L1 Exporter.
type MetricSample struct {
	Name   string
	Help   string
	Type   string // "gauge" | "counter"
	Labels map[string]string
	Value  float64
}

// CLIRequest encapsulates an invocation of the built-in multi-vendor kmock-smi CLI (§5.1).
type CLIRequest struct {
	Command        string // e.g., "nvidia-smi", "npu-smi", "mx-smi", "xpu-smi"
	Args           []string
	VisibleDevices []DeviceSpec // Strictly scoped to the caller's AllocationSet or ManagementView!
	DriverVersion  string
}

// CLIResult is the structured output of a CLIProvider execution.
type CLIResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
	Err      error
}

// ResourceProvider projects Kubernetes Device Plugin resources from an ImmutableView (§5.1).
type ResourceProvider interface {
	BuildResources(view ImmutableView) ([]ResourceSpec, error)
}

// MetricsProvider projects Prometheus L1 metrics from an ImmutableView (§5.1).
type MetricsProvider interface {
	Collect(view ImmutableView) ([]MetricSample, error)
}

// CLIProvider renders vendor-native *-smi output from a strictly scoped device list (§5.1).
type CLIProvider interface {
	Execute(ctx context.Context, req CLIRequest) CLIResult
}
