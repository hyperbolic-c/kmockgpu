package v1alpha1

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"gopkg.in/yaml.v3"
)

const (
	APIVersion        = "kmockgpu.io/v1alpha1"
	KindProfile       = "MockNodeProfile"
	MaxGroupCardCount = 1024 // P1-06: bound validation loops against unbounded count DoS
	MaxHAMiSplitCount = 64   // Codex P0-05: bound per-card HAMi virtual split factor
)

var (
	dns1123SubdomainRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	draQualifiedAttrRe = regexp.MustCompile(`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)
	reservedDRAAttrs   = map[string]bool{
		"vendor": true, "model": true, "driverVersion": true, "groupName": true,
		"deviceUID": true, "vendorUUID": true, "pciBDF": true, "numaNode": true, "networkID": true,
	}
)

// MockNodeProfile is the declarative hardware + ownership + scheduling specification for a node (§4.2).
type MockNodeProfile struct {
	APIVersion string          `json:"apiVersion" yaml:"apiVersion"`
	Kind       string          `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta      `json:"metadata" yaml:"metadata"`
	Spec       NodeProfileSpec `json:"spec" yaml:"spec"`
}

// ObjectMeta carries standard Kubernetes-style metadata.
type ObjectMeta struct {
	Name            string            `json:"name" yaml:"name"`
	Namespace       string            `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	UID             string            `json:"uid,omitempty" yaml:"uid,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty" yaml:"resourceVersion,omitempty"`
	Labels          map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty" yaml:"annotations,omitempty"`
}

// NodeProfileSpec configures node topology, kernel log safety, and multi-vendor accelerator groups.
type NodeProfileSpec struct {
	RandomSeed        int64                  `json:"randomSeed,omitempty" yaml:"randomSeed,omitempty"`
	KernelLog         KernelLogSpec          `json:"kernelLog,omitempty" yaml:"kernelLog,omitempty"`
	NodeTopology      NodeTopologySpec       `json:"nodeTopology,omitempty" yaml:"nodeTopology,omitempty"`
	AcceleratorGroups []AcceleratorGroupSpec `json:"acceleratorGroups" yaml:"acceleratorGroups"`
}

// KernelLogSpec enforces the 3-state kernel log model (§4.2): disabled | simulated | host.
type KernelLogSpec struct {
	Mode                fault.KernelLogMode `json:"mode,omitempty" yaml:"mode,omitempty"`
	HostWriteAuthorized bool                `json:"hostWriteAuthorized,omitempty" yaml:"hostWriteAuthorized,omitempty"`
}

// NodeTopologySpec declares simulated NUMA nodes and PCI root complexes.
type NodeTopologySpec struct {
	NUMANodes        []NUMANodeSpec       `json:"numaNodes,omitempty" yaml:"numaNodes,omitempty"`
	PCIRootComplexes []PCIRootComplexSpec `json:"pciRootComplexes,omitempty" yaml:"pciRootComplexes,omitempty"`
}

type NUMANodeSpec struct {
	ID          int    `json:"id" yaml:"id"`
	CPUList     string `json:"cpuList,omitempty" yaml:"cpuList,omitempty"`
	MemoryBytes uint64 `json:"memoryBytes,omitempty" yaml:"memoryBytes,omitempty"`
}

type PCIRootComplexSpec struct {
	ID       string `json:"id" yaml:"id"`
	NUMANode int    `json:"numaNode" yaml:"numaNode"`
}

// AcceleratorGroupSpec declares one vendor's accelerator pool and its resource-level OwnershipPlan.
type AcceleratorGroupSpec struct {
	Name          string                  `json:"name" yaml:"name"`
	Vendor        model.VendorID          `json:"vendor" yaml:"vendor"`
	Fidelity      ownership.FidelityLevel `json:"fidelity" yaml:"fidelity"`
	OwnershipPlan ownership.OwnershipPlan `json:"ownershipPlan" yaml:"ownershipPlan"`
	Model         string                  `json:"model" yaml:"model"`
	DriverVersion string                  `json:"driverVersion,omitempty" yaml:"driverVersion,omitempty"`
	Count         int                     `json:"count" yaml:"count"`
	Slots         []SlotSpec              `json:"slots,omitempty" yaml:"slots,omitempty"`
	Resources     GroupResourcesSpec      `json:"resources" yaml:"resources"`
	HAMi          *HAMiGroupSpec          `json:"hami,omitempty" yaml:"hami,omitempty"`
	DRA           *DRAGroupSpec           `json:"dra,omitempty" yaml:"dra,omitempty"`
	Extensions    map[string]any          `json:"extensions,omitempty" yaml:"extensions,omitempty"`
}

// SlotSpec explicitly keys each physical slot so array reordering never drifts DeviceIdentity.UID.
type SlotSpec struct {
	SlotKey   string `json:"slotKey" yaml:"slotKey"`
	PCIBDF    string `json:"pciBDF,omitempty" yaml:"pciBDF,omitempty"`
	NUMANode  int    `json:"numaNode" yaml:"numaNode"`
	NetworkID int    `json:"networkID,omitempty" yaml:"networkID,omitempty"`
}

type GroupResourcesSpec struct {
	Physical     PhysicalResourceSpec     `json:"physical" yaml:"physical"`
	Allocatable  AllocatableResourceSpec  `json:"allocatable,omitempty" yaml:"allocatable,omitempty"`
	Sharing      SharingResourceSpec      `json:"sharing,omitempty" yaml:"sharing,omitempty"`
	Registration RegistrationResourceSpec `json:"registration,omitempty" yaml:"registration,omitempty"`
}

type PhysicalResourceSpec struct {
	MemoryBytes          uint64 `json:"memoryBytes" yaml:"memoryBytes"`
	AICores              int32  `json:"aiCores,omitempty" yaml:"aiCores,omitempty"`
	AICPUs               int32  `json:"aiCPUs,omitempty" yaml:"aiCPUs,omitempty"`
	SMCount              int32  `json:"smCount,omitempty" yaml:"smCount,omitempty"`
	PowerLimitMilliWatts int64  `json:"powerLimitMilliWatts,omitempty" yaml:"powerLimitMilliWatts,omitempty"`
}

type AllocatableResourceSpec struct {
	MemoryBytes        uint64 `json:"memoryBytes,omitempty" yaml:"memoryBytes,omitempty"`
	ComputeBasisPoints int64  `json:"computeBasisPoints,omitempty" yaml:"computeBasisPoints,omitempty"`
}

type SharingResourceSpec struct {
	MaxInstances int `json:"maxInstances,omitempty" yaml:"maxInstances,omitempty"`
}

type RegistrationResourceSpec struct {
	MemoryUnit           string `json:"memoryUnit,omitempty" yaml:"memoryUnit,omitempty"`
	MemoryFactor         int32  `json:"memoryFactor,omitempty" yaml:"memoryFactor,omitempty"`
	RoundingPolicy       string `json:"roundingPolicy,omitempty" yaml:"roundingPolicy,omitempty"`
	MaxListAndWatchBytes int    `json:"maxListAndWatchBytes,omitempty" yaml:"maxListAndWatchBytes,omitempty"`
	IncludeTopology      bool   `json:"includeTopology,omitempty" yaml:"includeTopology,omitempty"`
}

type HAMiGroupSpec struct {
	Enabled              bool             `json:"enabled" yaml:"enabled"`
	CompatibilityVersion string           `json:"compatibilityVersion,omitempty" yaml:"compatibilityVersion,omitempty"`
	ConfigSource         *ConfigSourceRef `json:"configSource,omitempty" yaml:"configSource,omitempty"`
	AllocationProtocol   string           `json:"allocationProtocol,omitempty" yaml:"allocationProtocol,omitempty"`
	NodePartitionMode    string           `json:"nodePartitionMode,omitempty" yaml:"nodePartitionMode,omitempty"`
}

type ConfigSourceRef struct {
	Namespace string `json:"namespace" yaml:"namespace"`
	Name      string `json:"name" yaml:"name"`
}

// DRAGroupSpec configures Kubernetes Dynamic Resource Allocation (DRA) for a group (Phase 3 / E16).
type DRAGroupSpec struct {
	DriverName         string            `json:"driverName,omitempty" yaml:"driverName,omitempty"`
	PoolName           string            `json:"poolName,omitempty" yaml:"poolName,omitempty"`
	DeviceClass        string            `json:"deviceClass,omitempty" yaml:"deviceClass,omitempty"`
	ExtraAttributes    map[string]string `json:"extraAttributes,omitempty" yaml:"extraAttributes,omitempty"`
	MaxDevicesPerSlice int               `json:"maxDevicesPerSlice,omitempty" yaml:"maxDevicesPerSlice,omitempty"`
}

// LoadProfile reads and validates a MockNodeProfile YAML file.
func LoadProfile(path string) (*MockNodeProfile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read profile %s: %w", path, err)
	}
	return ParseProfile(raw)
}

// ParseProfile decodes YAML bytes with strict KnownFields(true) and runs fail-closed validation (P1-03).
func ParseProfile(raw []byte) (*MockNodeProfile, error) {
	var p MockNodeProfile
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse profile yaml (strict): %w", err)
	}
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &p, nil
}

// ApplyDefaults populates safe defaults without overriding explicit user settings.
func (p *MockNodeProfile) ApplyDefaults() {
	if p.Spec.KernelLog.Mode == "" {
		p.Spec.KernelLog.Mode = fault.KernelLogSimulated
	}
	for i := range p.Spec.AcceleratorGroups {
		g := &p.Spec.AcceleratorGroups[i]
		if g.Fidelity == "" {
			g.Fidelity = ownership.FidelityL1
		}
		if g.Resources.Allocatable.MemoryBytes == 0 {
			g.Resources.Allocatable.MemoryBytes = g.Resources.Physical.MemoryBytes
		}
		if g.Resources.Allocatable.ComputeBasisPoints == 0 {
			g.Resources.Allocatable.ComputeBasisPoints = model.ComputeBasisPointsFull
		}
		if g.Resources.Registration.MaxListAndWatchBytes == 0 {
			g.Resources.Registration.MaxListAndWatchBytes = l1.DefaultSafeListAndWatchBudget
		}
		if g.Resources.Registration.MemoryFactor == 0 {
			g.Resources.Registration.MemoryFactor = 1
		}
		// P0-07: Explicitly default omitted allocationEngine on active resources to device-plugin.
		for ri := range g.OwnershipPlan.Resources {
			r := &g.OwnershipPlan.Resources[ri]
			if r.Publisher != ownership.PublisherDisabled && r.AllocationEngine == "" {
				r.AllocationEngine = ownership.EngineDevicePlugin
			}
		}
		// P1-21: Canonicalize slot PCI BDFs to lowercase so case aliases cannot evade overlap checks.
		for si := range g.Slots {
			if g.Slots[si].PCIBDF != "" {
				g.Slots[si].PCIBDF = strings.ToLower(strings.TrimSpace(g.Slots[si].PCIBDF))
			}
		}
	}
}

// Validate performs strict fail-closed schema, unit, slot, kernelLog, and OwnershipPlan validation.
func (p *MockNodeProfile) Validate() error {
	var errs []error

	if p.APIVersion != APIVersion {
		errs = append(errs, fmt.Errorf("unsupported apiVersion %q (expected %q)", p.APIVersion, APIVersion))
	}
	if p.Kind != KindProfile {
		errs = append(errs, fmt.Errorf("unsupported kind %q (expected %q)", p.Kind, KindProfile))
	}
	if p.Metadata.Name == "" {
		errs = append(errs, errors.New("metadata.name must not be empty"))
	}

	// Validate 3-state kernelLog safety guard (§4.2).
	switch p.Spec.KernelLog.Mode {
	case fault.KernelLogDisabled, fault.KernelLogSimulated:
		// Safe modes.
	case fault.KernelLogHost:
		if !p.Spec.KernelLog.HostWriteAuthorized {
			errs = append(errs, errors.New("kernelLog.mode=host requires explicit kernelLog.hostWriteAuthorized=true"))
		}
	default:
		errs = append(errs, fmt.Errorf("invalid kernelLog.mode %q (allowed: disabled|simulated|host)", p.Spec.KernelLog.Mode))
	}

	if len(p.Spec.AcceleratorGroups) == 0 {
		errs = append(errs, errors.New("spec.acceleratorGroups must declare at least one group"))
	}

	groupNames := make(map[string]bool)
	var ownerConfigs []ownership.AcceleratorGroupConfig

	for _, g := range p.Spec.AcceleratorGroups {
		if g.Name == "" {
			errs = append(errs, errors.New("acceleratorGroup.name must not be empty"))
			continue
		}
		if groupNames[g.Name] {
			errs = append(errs, fmt.Errorf("duplicate acceleratorGroup name %q", g.Name))
		}
		groupNames[g.Name] = true

		switch g.Vendor {
		case model.VendorNVIDIA, model.VendorAscend, model.VendorMetaX, model.VendorKunlunXin:
		default:
			errs = append(errs, fmt.Errorf("group %q has unsupported vendor %q", g.Name, g.Vendor))
		}

		// P1-03: Strict fidelity, publisher, allocationEngine, annotationRole, and HAMi version validation!
		switch g.Fidelity {
		case ownership.FidelityL1, ownership.FidelityL2:
		default:
			errs = append(errs, fmt.Errorf("group %q has invalid fidelity %q (allowed: l1|l2)", g.Name, g.Fidelity))
		}
		if g.Fidelity == ownership.FidelityL2 && g.Vendor != model.VendorNVIDIA && g.Vendor != model.VendorAscend {
			errs = append(errs, fmt.Errorf("group %q requests fidelity=l2 for vendor %q, which remains gated on Grade-D SDK header acquisition (only nvidia and ascend L2 are Grade-B verified)", g.Name, g.Vendor))
		}
		hasDRA := false
		for _, r := range g.OwnershipPlan.Resources {
			switch r.Publisher {
			case ownership.PublisherKmockGPU, ownership.PublisherExternal, ownership.PublisherDisabled:
			default:
				errs = append(errs, fmt.Errorf("group %q resource %q has invalid publisher %q", g.Name, r.ResourceName, r.Publisher))
			}
			switch r.AllocationEngine {
			case "", ownership.EngineDevicePlugin, ownership.EngineDRA, ownership.EngineNone:
				if r.AllocationEngine == ownership.EngineDRA {
					hasDRA = true
				}
			default:
				errs = append(errs, fmt.Errorf("group %q resource %q has invalid allocationEngine %q", g.Name, r.ResourceName, r.AllocationEngine))
			}
		}
		if hasDRA && g.HAMi != nil && g.HAMi.Enabled {
			errs = append(errs, fmt.Errorf("group %q enables both allocationEngine=dra and hami.enabled=true (E16: DRA and HAMi Device Plugin are mutually exclusive)", g.Name))
		}
		if g.DRA != nil && !hasDRA {
			errs = append(errs, fmt.Errorf("group %q specifies spec.dra config without any resource using allocationEngine=dra", g.Name))
		}
		if g.DRA != nil && g.DRA.MaxDevicesPerSlice < 0 {
			errs = append(errs, fmt.Errorf("group %q dra.maxDevicesPerSlice must be >= 0", g.Name))
		}
		if g.DRA != nil && g.DRA.MaxDevicesPerSlice > 128 {
			errs = append(errs, fmt.Errorf("group %q dra.maxDevicesPerSlice (%d) exceeds Kubernetes ResourceSlice 128-device ceiling", g.Name, g.DRA.MaxDevicesPerSlice))
		}
		// P1-16: Strictly validate DRA driverName, poolName, extraAttributes & 32-entry combined K8s limit.
		if g.DRA != nil {
			if g.DRA.DriverName != "" {
				if len(g.DRA.DriverName) > 63 || !dns1123SubdomainRe.MatchString(g.DRA.DriverName) {
					errs = append(errs, fmt.Errorf("group %q dra.driverName %q must be a valid DNS-1123 subdomain (<=63 chars)", g.Name, g.DRA.DriverName))
				}
			}
			if g.DRA.PoolName != "" {
				if len(g.DRA.PoolName) > 63 || !dns1123SubdomainRe.MatchString(g.DRA.PoolName) {
					errs = append(errs, fmt.Errorf("group %q dra.poolName %q must be a valid DNS-1123 subdomain (<=63 chars)", g.Name, g.DRA.PoolName))
				}
			}
			// 9 built-in attributes + 2 built-in capacities = 11 entries; K8s caps combined attributes+capacities at 32.
			if 11+len(g.DRA.ExtraAttributes) > 32 {
				errs = append(errs, fmt.Errorf("group %q dra.extraAttributes (%d) + 11 built-in attributes/capacities exceeds Kubernetes 32-entry ResourceSlice limit", g.Name, len(g.DRA.ExtraAttributes)))
			}
			for ak, av := range g.DRA.ExtraAttributes {
				if reservedDRAAttrs[ak] {
					errs = append(errs, fmt.Errorf("group %q dra.extraAttributes cannot overwrite reserved built-in attribute %q", g.Name, ak))
				}
				if len(ak) == 0 || len(ak) > 63 || !draQualifiedAttrRe.MatchString(ak) {
					errs = append(errs, fmt.Errorf("group %q dra.extraAttributes key %q is not a valid qualified attribute name", g.Name, ak))
				}
				if len(av) > 64 {
					errs = append(errs, fmt.Errorf("group %q dra.extraAttributes[%q] length (%d) exceeds Kubernetes 64-byte string attribute limit", g.Name, ak, len(av)))
				}
			}
		}
		for _, a := range g.OwnershipPlan.Annotations {
			switch a.Role {
			case ownership.RoleSinglePublisher, ownership.RoleProtocolCoordinator, ownership.RoleReadOnlyObserver, ownership.RoleExternalPublisher:
			default:
				errs = append(errs, fmt.Errorf("group %q annotation %q has invalid role %q", g.Name, a.Key, a.Role))
			}
		}
		if g.OwnershipPlan.MetricsPublisher != "" {
			switch g.OwnershipPlan.MetricsPublisher {
			case ownership.PublisherKmockGPU, ownership.PublisherExternal, ownership.PublisherDisabled:
			default:
				errs = append(errs, fmt.Errorf("group %q has invalid metricsPublisher %q", g.Name, g.OwnershipPlan.MetricsPublisher))
			}
		}
		if g.OwnershipPlan.HardwareSurfaces != "" {
			switch g.OwnershipPlan.HardwareSurfaces {
			case ownership.PublisherKmockGPU, ownership.PublisherDisabled:
			default:
				errs = append(errs, fmt.Errorf("group %q has invalid hardwareSurfaces %q", g.Name, g.OwnershipPlan.HardwareSurfaces))
			}
		}
		if g.HAMi != nil && g.HAMi.Enabled && g.HAMi.CompatibilityVersion != "" {
			switch g.HAMi.CompatibilityVersion {
			case "v2.11.1", "v2.11.0", "v2.10.0":
			default:
				errs = append(errs, fmt.Errorf("group %q has unsupported hami.compatibilityVersion %q (supported: v2.11.1|v2.11.0|v2.10.0)", g.Name, g.HAMi.CompatibilityVersion))
			}
		}

		if g.Count <= 0 {
			errs = append(errs, fmt.Errorf("group %q count must be > 0, got %d", g.Name, g.Count))
		}
		if g.Count > MaxGroupCardCount {
			errs = append(errs, fmt.Errorf("group %q count (%d) exceeds safety ceiling (%d)", g.Name, g.Count, MaxGroupCardCount))
		}
		if g.Resources.Sharing.MaxInstances < 0 || g.Resources.Sharing.MaxInstances > MaxHAMiSplitCount {
			errs = append(errs, fmt.Errorf("group %q resources.sharing.maxInstances (%d) must be within [0, %d]", g.Name, g.Resources.Sharing.MaxInstances, MaxHAMiSplitCount))
		}
		if g.Vendor == model.VendorNVIDIA && g.HAMi != nil && g.HAMi.Enabled {
			split := g.Resources.Sharing.MaxInstances
			if split <= 0 {
				split = 10
			}
			if g.Count > 0 && split > 0 && g.Count*split > 4096 {
				errs = append(errs, fmt.Errorf("group %q projected NVIDIA HAMi virtual device count (%d*%d=%d) exceeds safety ceiling 4096", g.Name, g.Count, split, g.Count*split))
			}
		}
		if len(g.Slots) > 0 && len(g.Slots) != g.Count {
			errs = append(errs, fmt.Errorf("group %q slots length (%d) must equal count (%d)", g.Name, len(g.Slots), g.Count))
		}
		seenSlot := make(map[string]bool)
		var devUIDs []string
		var bdfs []string
		for idx, slot := range g.Slots {
			if slot.SlotKey == "" {
				errs = append(errs, fmt.Errorf("group %q slot[%d] slotKey must not be empty", g.Name, idx))
			} else if seenSlot[slot.SlotKey] {
				errs = append(errs, fmt.Errorf("group %q has duplicate slotKey %q", g.Name, slot.SlotKey))
			} else {
				seenSlot[slot.SlotKey] = true
				devUIDs = append(devUIDs, model.ComputeDeviceUID(p.Metadata.Name, g.Name, slot.SlotKey, 0))
				if slot.PCIBDF != "" {
					canonBDF := strings.ToLower(strings.TrimSpace(slot.PCIBDF))
					if err := hw.ValidatePCIBDF(canonBDF); err != nil {
						errs = append(errs, fmt.Errorf("group %q slot[%d]: %w", g.Name, idx, err))
					} else {
						bdfs = append(bdfs, canonBDF)
					}
				}
			}
		}
		if len(g.Slots) == 0 {
			for i := range g.Count {
				devUIDs = append(devUIDs, model.ComputeDeviceUID(p.Metadata.Name, g.Name, fmt.Sprintf("slot-%d", i), 0))
			}
		}

		if g.Resources.Physical.MemoryBytes == 0 {
			errs = append(errs, fmt.Errorf("group %q physical.memoryBytes must be > 0", g.Name))
		}
		if g.Resources.Allocatable.ComputeBasisPoints <= 0 {
			errs = append(errs, fmt.Errorf("group %q allocatable.computeBasisPoints must be > 0", g.Name))
		}
		if g.Resources.Registration.MemoryFactor <= 0 {
			errs = append(errs, fmt.Errorf("group %q registration.memoryFactor must be > 0", g.Name))
		}
		if g.Resources.Registration.MaxListAndWatchBytes >= l1.DefaultGRPCMaxRecvMsgSize {
			errs = append(errs, fmt.Errorf("group %q maxListAndWatchBytes (%d) must be < 4 MiB gRPC ceiling",
				g.Name, g.Resources.Registration.MaxListAndWatchBytes))
		}

		ownerConfigs = append(ownerConfigs, ownership.AcceleratorGroupConfig{
			Name:               g.Name,
			Vendor:             g.Vendor,
			Fidelity:           g.Fidelity,
			PhysicalDeviceUIDs: devUIDs,
			PCIBDFs:            bdfs,
			OwnershipPlan:      g.OwnershipPlan,
		})
	}

	if err := ownership.ValidateNodeOwnership(ownerConfigs, nil, nil); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// OwnershipConfigs converts all accelerator groups into ownership.AcceleratorGroupConfig structs
// for runtime conflict detection against observable external plugins and active allocations.
func (p *MockNodeProfile) OwnershipConfigs(nodeName string) []ownership.AcceleratorGroupConfig {
	out := make([]ownership.AcceleratorGroupConfig, 0, len(p.Spec.AcceleratorGroups))
	for _, g := range p.Spec.AcceleratorGroups {
		var devUIDs []string
		var bdfs []string
		if len(g.Slots) > 0 {
			for _, slot := range g.Slots {
				devUIDs = append(devUIDs, model.ComputeDeviceUID(nodeName, g.Name, slot.SlotKey, 0))
				if slot.PCIBDF != "" {
					bdfs = append(bdfs, strings.ToLower(strings.TrimSpace(slot.PCIBDF)))
				}
			}
		} else {
			for i := range g.Count {
				devUIDs = append(devUIDs, model.ComputeDeviceUID(nodeName, g.Name, fmt.Sprintf("slot-%d", i), 0))
			}
		}
		out = append(out, ownership.AcceleratorGroupConfig{
			Name:               g.Name,
			Vendor:             g.Vendor,
			Fidelity:           g.Fidelity,
			PhysicalDeviceUIDs: devUIDs,
			PCIBDFs:            bdfs,
			OwnershipPlan:      g.OwnershipPlan,
		})
	}
	return out
}
