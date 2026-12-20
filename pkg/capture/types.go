package capture

import (
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

const BundleSchemaVersion = "kmockgpu.capture/v1alpha1"

// EvidenceStatus honestly classifies how each evidence surface was obtained (Codex P1-22).
type EvidenceStatus string

const (
	EvidenceCollected   EvidenceStatus = "collected"
	EvidenceUnavailable EvidenceStatus = "unavailable"
	EvidenceInferred    EvidenceStatus = "inferred"
)

// CaptureBundle is the structured read-only hardware & runtime evidence bundle captured by `kmock-capture collect`.
type CaptureBundle struct {
	SchemaVersion   string                    `json:"schemaVersion"`
	CapturedAt      time.Time                 `json:"capturedAt"`
	Scrubbed        bool                      `json:"scrubbed"`
	EvidenceSources map[string]EvidenceStatus `json:"evidenceSources,omitempty"`
	Host            HostMetadata              `json:"host"`
	PCIDevices      []PCIDeviceRecord         `json:"pciDevices"`
	KernelModules   []string                  `json:"kernelModules,omitempty"`
	DevNodes        []DevNodeRecord           `json:"devNodes,omitempty"`
	ABISymbols      map[string][]string       `json:"abiSymbols,omitempty"` // library filename -> sorted exported symbol names
	SMIDevices      []SMIDeviceRecord         `json:"smiDevices,omitempty"`
	HAMiAnnotations map[string]string         `json:"hamiAnnotations,omitempty"`
	Metrics         []CapturedMetric          `json:"metrics,omitempty"`
}

type HostMetadata struct {
	Hostname      string   `json:"hostname"`
	KernelRelease string   `json:"kernelRelease,omitempty"`
	IPAddresses   []string `json:"ipAddresses,omitempty"`
	MACAddresses  []string `json:"macAddresses,omitempty"`
}

type PCIDeviceRecord struct {
	BDF         string         `json:"bdf"`
	Vendor      model.VendorID `json:"vendor"`
	PCIVendorID string         `json:"pciVendorID"` // e.g., 0x10de, 0x19e5, 0x9999, 0x1d22
	PCIDeviceID string         `json:"pciDeviceID"` // e.g., 0x2330, 0xd802
	PCIClass    string         `json:"pciClass"`    // e.g., 0x030200, 0x120000
	NUMANode    int            `json:"numaNode"`    // -1 indicates unknown NUMA locality (Codex P2-06)
}

type DevNodeRecord struct {
	Path  string `json:"path"`
	Major uint32 `json:"major"`
	Minor uint32 `json:"minor"`
}

type SMIDeviceRecord struct {
	Vendor        model.VendorID `json:"vendor"`
	Index         int            `json:"index"`
	Model         string         `json:"model"`
	DriverVersion string         `json:"driverVersion,omitempty"`
	UUID          string         `json:"uuid"`
	SerialNumber  string         `json:"serialNumber,omitempty"`
	PCIBDF        string         `json:"pciBDF"`
	MemoryBytes   uint64         `json:"memoryBytes"`
	NUMANode      int            `json:"numaNode"`
	NetworkID     int            `json:"networkID,omitempty"`
	Healthy       bool           `json:"healthy"`
}

type CapturedMetric struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Value  float64           `json:"value"`
}

// ScrubReport summarizes all relationship-preserving anonymization substitutions performed by `scrub`.
type ScrubReport struct {
	HostnamesRedacted int `json:"hostnamesRedacted"`
	IPsRedacted       int `json:"ipsRedacted"`
	MACsRedacted      int `json:"macsRedacted"`
	UUIDsRedacted     int `json:"uuidsRedacted"`
	SerialsRedacted   int `json:"serialsRedacted"`
}

// GoldenSnapshot is the normalized baseline emitted by `kmock-capture generate` for automated CI regression diffs.
type GoldenSnapshot struct {
	SchemaVersion      string               `json:"schemaVersion"`
	GeneratedAt        time.Time            `json:"generatedAt"`
	ProfileName        string               `json:"profileName"`
	InferredFallback   bool                 `json:"inferredFallback,omitempty"`
	ExpectedDevices    []GoldenDeviceExpect `json:"expectedDevices"`
	ExpectedMetrics    []string             `json:"expectedMetrics,omitempty"`
	ExpectedABISymbols map[string][]string  `json:"expectedABISymbols,omitempty"`
	ExpectedHAMiKeys   []string             `json:"expectedHAMiKeys,omitempty"`
}

type GoldenDeviceExpect struct {
	Vendor        model.VendorID `json:"vendor"`
	Model         string         `json:"model"`
	PCIBDF        string         `json:"pciBDF"`
	PCIVendorID   string         `json:"pciVendorID,omitempty"`
	PCIDeviceID   string         `json:"pciDeviceID,omitempty"`
	NUMANode      int            `json:"numaNode"`
	MemoryBytes   uint64         `json:"memoryBytes"`
	DriverVersion string         `json:"driverVersion,omitempty"`
}

type DiffSeverity string

const (
	SeverityError   DiffSeverity = "ERROR"
	SeverityWarning DiffSeverity = "WARNING"
)

type DiffCategory string

const (
	CatInvalidInput          DiffCategory = "INVALID_INPUT"
	CatMissingEvidence       DiffCategory = "MISSING_EVIDENCE"
	CatMissingDevice         DiffCategory = "MISSING_DEVICE"
	CatExtraDevice           DiffCategory = "EXTRA_DEVICE"
	CatPCIIDDrift            DiffCategory = "PCI_ID_DRIFT"
	CatMemoryMismatch        DiffCategory = "MEMORY_MISMATCH"
	CatNUMAMismatch          DiffCategory = "NUMA_MISMATCH"
	CatDriverVersionDrift    DiffCategory = "DRIVER_VERSION_DRIFT"
	CatMissingMetric         DiffCategory = "MISSING_METRIC"
	CatMissingABISymbol      DiffCategory = "MISSING_ABI_SYMBOL"
	CatAnnotationSchemaDrift DiffCategory = "ANNOTATION_SCHEMA_DRIFT"
	CatModelDrift            DiffCategory = "MODEL_DRIFT"
)

// DiffFinding classifies one structural deviation between a GoldenSnapshot and a kmockgpu capture.
type DiffFinding struct {
	Category DiffCategory `json:"category"`
	Severity DiffSeverity `json:"severity"`
	Path     string       `json:"path"`
	Expected string       `json:"expected"`
	Actual   string       `json:"actual"`
	Message  string       `json:"message"`
}

// DiffReport summarizes the fidelity regression check outcome.
type DiffReport struct {
	Passed   bool          `json:"passed"`
	Errors   int           `json:"errors"`
	Warnings int           `json:"warnings"`
	Findings []DiffFinding `json:"findings,omitempty"`
}
