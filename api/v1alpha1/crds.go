package v1alpha1

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"gopkg.in/yaml.v3"
)

const (
	GroupName              = "kmockgpu.io"
	Version                = "v1alpha1"
	KindAcceleratorProfile = "MockAcceleratorProfile"
	KindNodePool           = "MockNodePool"
	KindFaultPolicy        = "MockFaultPolicy"
)

// Condition mirrors standard Kubernetes status conditions for Phase 3 CRDs.
type Condition struct {
	Type               string    `json:"type" yaml:"type"`
	Status             string    `json:"status" yaml:"status"` // True | False | Unknown
	Reason             string    `json:"reason,omitempty" yaml:"reason,omitempty"`
	Message            string    `json:"message,omitempty" yaml:"message,omitempty"`
	LastTransitionTime time.Time `json:"lastTransitionTime,omitempty" yaml:"lastTransitionTime,omitempty"`
}

// --- 1. MockAcceleratorProfile ---

// MockAcceleratorProfile is a reusable cluster-level hardware & ownership template referenced by MockNodePools.
type MockAcceleratorProfile struct {
	APIVersion string          `json:"apiVersion" yaml:"apiVersion"`
	Kind       string          `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta      `json:"metadata" yaml:"metadata"`
	Spec       NodeProfileSpec `json:"spec" yaml:"spec"`
}

// ParseAcceleratorProfile strictly decodes and validates a MockAcceleratorProfile YAML/JSON document.
func ParseAcceleratorProfile(raw []byte) (*MockAcceleratorProfile, error) {
	var p MockAcceleratorProfile
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse MockAcceleratorProfile (strict): %w", err)
	}
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &p, nil
}

// LoadAcceleratorProfile reads and validates a MockAcceleratorProfile from disk.
func LoadAcceleratorProfile(path string) (*MockAcceleratorProfile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read MockAcceleratorProfile %s: %w", path, err)
	}
	return ParseAcceleratorProfile(raw)
}

func (p *MockAcceleratorProfile) ApplyDefaults() {
	tmp := MockNodeProfile{
		APIVersion: APIVersion,
		Kind:       KindProfile,
		Metadata:   p.Metadata,
		Spec:       p.Spec,
	}
	tmp.ApplyDefaults()
	p.Spec = tmp.Spec
}

func (p *MockAcceleratorProfile) Validate() error {
	var errs []error
	if p.APIVersion != APIVersion {
		errs = append(errs, fmt.Errorf("unsupported apiVersion %q (expected %q)", p.APIVersion, APIVersion))
	}
	if p.Kind != KindAcceleratorProfile {
		errs = append(errs, fmt.Errorf("unsupported kind %q (expected %q)", p.Kind, KindAcceleratorProfile))
	}
	if p.Metadata.Name == "" {
		errs = append(errs, errors.New("metadata.name must not be empty"))
	}
	nodeProf := &MockNodeProfile{
		APIVersion: APIVersion,
		Kind:       KindProfile,
		Metadata:   ObjectMeta{Name: p.Metadata.Name, Namespace: p.Metadata.Namespace},
		Spec:       p.Spec,
	}
	if err := nodeProf.Validate(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// --- 2. MockNodePool ---

// MockNodePool declaratively binds a set of Kubernetes nodes (via nodeSelector) to a MockAcceleratorProfile.
type MockNodePool struct {
	APIVersion string             `json:"apiVersion" yaml:"apiVersion"`
	Kind       string             `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta         `json:"metadata" yaml:"metadata"`
	Generation int64              `json:"generation,omitempty" yaml:"generation,omitempty"`
	Spec       MockNodePoolSpec   `json:"spec" yaml:"spec"`
	Status     MockNodePoolStatus `json:"status,omitempty" yaml:"status,omitempty"`
}

type MockNodePoolSpec struct {
	NodeSelector map[string]string `json:"nodeSelector" yaml:"nodeSelector"`
	ProfileRef   string            `json:"profileRef" yaml:"profileRef"`
	KernelLog    *KernelLogSpec    `json:"kernelLog,omitempty" yaml:"kernelLog,omitempty"`
	RandomSeed   *int64            `json:"randomSeed,omitempty" yaml:"randomSeed,omitempty"`
	Paused       bool              `json:"paused,omitempty" yaml:"paused,omitempty"`
}

type MockNodePoolStatus struct {
	ObservedGeneration int64       `json:"observedGeneration,omitempty" yaml:"observedGeneration,omitempty"`
	MatchedNodes       []string    `json:"matchedNodes,omitempty" yaml:"matchedNodes,omitempty"`
	SyncedNodes        []string    `json:"syncedNodes,omitempty" yaml:"syncedNodes,omitempty"`
	ConflictedNodes    []string    `json:"conflictedNodes,omitempty" yaml:"conflictedNodes,omitempty"`
	Conditions         []Condition `json:"conditions,omitempty" yaml:"conditions,omitempty"`
}

// ParseNodePool strictly decodes and validates a MockNodePool YAML/JSON document.
func ParseNodePool(raw []byte) (*MockNodePool, error) {
	var p MockNodePool
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse MockNodePool (strict): %w", err)
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &p, nil
}

func (p *MockNodePool) Validate() error {
	var errs []error
	if p.APIVersion != APIVersion {
		errs = append(errs, fmt.Errorf("unsupported apiVersion %q (expected %q)", p.APIVersion, APIVersion))
	}
	if p.Kind != KindNodePool {
		errs = append(errs, fmt.Errorf("unsupported kind %q (expected %q)", p.Kind, KindNodePool))
	}
	if p.Metadata.Name == "" {
		errs = append(errs, errors.New("metadata.name must not be empty"))
	}
	if p.Spec.ProfileRef == "" {
		errs = append(errs, errors.New("spec.profileRef must not be empty"))
	}
	if len(p.Spec.NodeSelector) == 0 {
		errs = append(errs, errors.New("spec.nodeSelector must declare at least one label selector (fail-closed: refuses unrestricted wildcard match)"))
	}
	if p.Spec.KernelLog != nil {
		switch p.Spec.KernelLog.Mode {
		case fault.KernelLogDisabled, fault.KernelLogSimulated:
		case fault.KernelLogHost:
			if !p.Spec.KernelLog.HostWriteAuthorized {
				errs = append(errs, errors.New("spec.kernelLog.mode=host requires explicit hostWriteAuthorized=true"))
			}
		default:
			errs = append(errs, fmt.Errorf("invalid spec.kernelLog.mode %q", p.Spec.KernelLog.Mode))
		}
	}
	return errors.Join(errs...)
}

// MatchesNode returns true iff every key/value in NodeSelector exists in nodeLabels with exact equality (Codex P0-06).
func (p *MockNodePool) MatchesNode(nodeLabels map[string]string) bool {
	if len(p.Spec.NodeSelector) == 0 || len(nodeLabels) == 0 {
		return false
	}
	for k, v := range p.Spec.NodeSelector {
		actual, exists := nodeLabels[k]
		if !exists || actual != v {
			return false
		}
	}
	return true
}

// RenderNodeProfile produces a validated MockNodeProfile for a specific node using profile + pool overrides.
func (p *MockNodePool) RenderNodeProfile(nodeName string, profile *MockAcceleratorProfile) (*MockNodeProfile, error) {
	if nodeName == "" {
		return nil, errors.New("nodeName must not be empty")
	}
	if profile == nil {
		return nil, fmt.Errorf("profileRef %q not found", p.Spec.ProfileRef)
	}
	specCopy := profile.Spec
	// Deep-copy accelerator groups slice to prevent cross-node aliasing.
	specCopy.AcceleratorGroups = append([]AcceleratorGroupSpec(nil), profile.Spec.AcceleratorGroups...)
	if p.Spec.KernelLog != nil {
		specCopy.KernelLog = *p.Spec.KernelLog
	}
	if p.Spec.RandomSeed != nil {
		specCopy.RandomSeed = *p.Spec.RandomSeed
	}
	rendered := &MockNodeProfile{
		APIVersion: APIVersion,
		Kind:       KindProfile,
		Metadata: ObjectMeta{
			Name:      fmt.Sprintf("%s-%s", p.Metadata.Name, nodeName),
			Namespace: p.Metadata.Namespace,
			Labels: map[string]string{
				"kmockgpu.io/managed-by": "kmockgpu-controller",
				"kmockgpu.io/node-pool":  p.Metadata.Name,
				"kmockgpu.io/profile":    profile.Metadata.Name,
			},
		},
		Spec: specCopy,
	}
	rendered.ApplyDefaults()
	if err := rendered.Validate(); err != nil {
		return nil, fmt.Errorf("rendered profile for node %q invalid: %w", nodeName, err)
	}
	return rendered, nil
}

// --- 3. MockFaultPolicy ---

// FaultPolicyAction selects whether a MockFaultPolicy injects or clears target faults.
type FaultPolicyAction string

const (
	FaultPolicyActionInject FaultPolicyAction = "inject"
	FaultPolicyActionClear  FaultPolicyAction = "clear"
)

// FaultDeviceSelector scopes which devices on matched nodes receive the policy fault.
type FaultDeviceSelector struct {
	Vendor    model.VendorID `json:"vendor,omitempty" yaml:"vendor,omitempty"`
	GroupName string         `json:"groupName,omitempty" yaml:"groupName,omitempty"`
	SlotKeys  []string       `json:"slotKeys,omitempty" yaml:"slotKeys,omitempty"`
	DeviceUID string         `json:"deviceUID,omitempty" yaml:"deviceUID,omitempty"`
}

// MockFaultPolicy declaratively drives cluster-wide fault injection & auto-expiry across nodes.
type MockFaultPolicy struct {
	APIVersion string                `json:"apiVersion" yaml:"apiVersion"`
	Kind       string                `json:"kind" yaml:"kind"`
	Metadata   ObjectMeta            `json:"metadata" yaml:"metadata"`
	Generation int64                 `json:"generation,omitempty" yaml:"generation,omitempty"`
	Spec       MockFaultPolicySpec   `json:"spec" yaml:"spec"`
	Status     MockFaultPolicyStatus `json:"status,omitempty" yaml:"status,omitempty"`
}

type MockFaultPolicySpec struct {
	Enabled        bool                `json:"enabled" yaml:"enabled"`
	NodeSelector   map[string]string   `json:"nodeSelector,omitempty" yaml:"nodeSelector,omitempty"`
	NodeNames      []string            `json:"nodeNames,omitempty" yaml:"nodeNames,omitempty"`
	DeviceSelector FaultDeviceSelector `json:"deviceSelector" yaml:"deviceSelector"`
	FaultType      fault.FaultType     `json:"faultType" yaml:"faultType"`
	Action         FaultPolicyAction   `json:"action,omitempty" yaml:"action,omitempty"` // default: inject
	Duration       string              `json:"duration,omitempty" yaml:"duration,omitempty"`
	ExpiresAt      *time.Time          `json:"expiresAt,omitempty" yaml:"expiresAt,omitempty"`
}

type AppliedFaultRecord struct {
	NodeName  string          `json:"nodeName" yaml:"nodeName"`
	DeviceUID string          `json:"deviceUID" yaml:"deviceUID"`
	FaultType fault.FaultType `json:"faultType" yaml:"faultType"`
	Sequence  uint64          `json:"sequence,omitempty" yaml:"sequence,omitempty"`
	AppliedAt time.Time       `json:"appliedAt" yaml:"appliedAt"`
}

type MockFaultPolicyStatus struct {
	ObservedGeneration int64                `json:"observedGeneration,omitempty" yaml:"observedGeneration,omitempty"`
	Phase              string               `json:"phase,omitempty" yaml:"phase,omitempty"` // Pending | Active | Expired | Cleared | Disabled
	ActiveNodes        []string             `json:"activeNodes,omitempty" yaml:"activeNodes,omitempty"`
	AppliedFaults      []AppliedFaultRecord `json:"appliedFaults,omitempty" yaml:"appliedFaults,omitempty"`
	Conditions         []Condition          `json:"conditions,omitempty" yaml:"conditions,omitempty"`
}

// ParseFaultPolicy strictly decodes and validates a MockFaultPolicy YAML/JSON document.
func ParseFaultPolicy(raw []byte) (*MockFaultPolicy, error) {
	var p MockFaultPolicy
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse MockFaultPolicy (strict): %w", err)
	}
	p.ApplyDefaults()
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &p, nil
}

func (p *MockFaultPolicy) ApplyDefaults() {
	if p.Spec.Action == "" {
		p.Spec.Action = FaultPolicyActionInject
	}
}

func (p *MockFaultPolicy) Validate() error {
	var errs []error
	if p.APIVersion != APIVersion {
		errs = append(errs, fmt.Errorf("unsupported apiVersion %q (expected %q)", p.APIVersion, APIVersion))
	}
	if p.Kind != KindFaultPolicy {
		errs = append(errs, fmt.Errorf("unsupported kind %q (expected %q)", p.Kind, KindFaultPolicy))
	}
	if p.Metadata.Name == "" {
		errs = append(errs, errors.New("metadata.name must not be empty"))
	}
	if len(p.Spec.NodeSelector) == 0 && len(p.Spec.NodeNames) == 0 {
		errs = append(errs, errors.New("spec.nodeSelector or spec.nodeNames must be specified (fail-closed: refuses cluster-wide wildcard fault)"))
	}
	if p.Spec.DeviceSelector.Vendor == "" &&
		p.Spec.DeviceSelector.GroupName == "" &&
		len(p.Spec.DeviceSelector.SlotKeys) == 0 &&
		p.Spec.DeviceSelector.DeviceUID == "" {
		errs = append(errs, errors.New("spec.deviceSelector must specify at least one targeting field"))
	}
	if p.Spec.DeviceSelector.Vendor != "" {
		switch p.Spec.DeviceSelector.Vendor {
		case model.VendorNVIDIA, model.VendorAscend, model.VendorMetaX, model.VendorKunlunXin:
		default:
			errs = append(errs, fmt.Errorf("invalid deviceSelector.vendor %q", p.Spec.DeviceSelector.Vendor))
		}
	}
	switch p.Spec.FaultType {
	case fault.FaultDeviceLost, fault.FaultDeviceBusAbsent, fault.FaultDriverInitFail,
		fault.FaultECCDoubleBit, fault.FaultPageRetirement, fault.FaultContainedError:
	default:
		errs = append(errs, fmt.Errorf("unsupported spec.faultType %q", p.Spec.FaultType))
	}
	switch p.Spec.Action {
	case FaultPolicyActionInject, FaultPolicyActionClear:
	default:
		errs = append(errs, fmt.Errorf("invalid spec.action %q (allowed: inject|clear)", p.Spec.Action))
	}
	if p.Spec.Duration != "" {
		d, err := time.ParseDuration(p.Spec.Duration)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("invalid spec.duration %q (must be a positive Go duration)", p.Spec.Duration))
		}
	}
	return errors.Join(errs...)
}

// MatchesNode returns true iff the node satisfies all declared NodeNames and NodeSelector constraints (Codex P0-06).
func (p *MockFaultPolicy) MatchesNode(nodeName string, nodeLabels map[string]string) bool {
	if len(p.Spec.NodeNames) == 0 && len(p.Spec.NodeSelector) == 0 {
		return false
	}
	if len(p.Spec.NodeNames) > 0 {
		matchedName := false
		for _, n := range p.Spec.NodeNames {
			if n == nodeName {
				matchedName = true
				break
			}
		}
		if !matchedName {
			return false
		}
	}
	if len(p.Spec.NodeSelector) > 0 {
		if len(nodeLabels) == 0 {
			return false
		}
		for k, v := range p.Spec.NodeSelector {
			actual, exists := nodeLabels[k]
			if !exists || actual != v {
				return false
			}
		}
	}
	return true
}

// MatchDeviceUIDs resolves target deterministic DeviceUIDs from a node's rendered MockNodeProfile.
// P1-09: If deviceUID is set alongside vendor/groupName/slotKeys, ALL specified constraints must agree!
func (p *MockFaultPolicy) MatchDeviceUIDs(nodeName string, prof *MockNodeProfile) []string {
	if prof == nil {
		// Only allow standalone deviceUID if NO other profile-dependent constraint was specified.
		if p.Spec.DeviceSelector.DeviceUID != "" &&
			p.Spec.DeviceSelector.Vendor == "" &&
			p.Spec.DeviceSelector.GroupName == "" &&
			len(p.Spec.DeviceSelector.SlotKeys) == 0 {
			return []string{p.Spec.DeviceSelector.DeviceUID}
		}
		return nil
	}
	slotFilter := make(map[string]bool, len(p.Spec.DeviceSelector.SlotKeys))
	for _, sk := range p.Spec.DeviceSelector.SlotKeys {
		slotFilter[sk] = true
	}

	var matched []string
	for _, g := range prof.Spec.AcceleratorGroups {
		if p.Spec.DeviceSelector.Vendor != "" && g.Vendor != p.Spec.DeviceSelector.Vendor {
			continue
		}
		if p.Spec.DeviceSelector.GroupName != "" && g.Name != p.Spec.DeviceSelector.GroupName {
			continue
		}
		if len(g.Slots) > 0 {
			for _, slot := range g.Slots {
				if len(slotFilter) > 0 && !slotFilter[slot.SlotKey] {
					continue
				}
				uid := model.ComputeDeviceUID(nodeName, g.Name, slot.SlotKey, 0)
				if p.Spec.DeviceSelector.DeviceUID != "" && p.Spec.DeviceSelector.DeviceUID != uid {
					continue
				}
				matched = append(matched, uid)
			}
		} else {
			for i := range g.Count {
				sk := fmt.Sprintf("slot-%d", i)
				if len(slotFilter) > 0 && !slotFilter[sk] {
					continue
				}
				uid := model.ComputeDeviceUID(nodeName, g.Name, sk, 0)
				if p.Spec.DeviceSelector.DeviceUID != "" && p.Spec.DeviceSelector.DeviceUID != uid {
					continue
				}
				matched = append(matched, uid)
			}
		}
	}
	sort.Strings(matched)
	return matched
}

// MatchDeviceUIDsFromInventory resolves target DeviceUIDs against a node's live Inventory (respecting persisted
// PartitionGeneration > 0) enforcing full conjunction of all selector fields (Codex P1-09).
func (p *MockFaultPolicy) MatchDeviceUIDsFromInventory(inventories map[string]model.Inventory) []string {
	slotFilter := make(map[string]bool, len(p.Spec.DeviceSelector.SlotKeys))
	for _, sk := range p.Spec.DeviceSelector.SlotKeys {
		slotFilter[sk] = true
	}
	var matched []string
	for gName, inv := range inventories {
		if p.Spec.DeviceSelector.Vendor != "" && inv.Vendor != p.Spec.DeviceSelector.Vendor {
			continue
		}
		if p.Spec.DeviceSelector.GroupName != "" && gName != p.Spec.DeviceSelector.GroupName {
			continue
		}
		for _, d := range inv.Devices {
			if len(slotFilter) > 0 && !slotFilter[d.Identity.SlotKey] {
				continue
			}
			if p.Spec.DeviceSelector.DeviceUID != "" && p.Spec.DeviceSelector.DeviceUID != d.Identity.UID {
				continue
			}
			matched = append(matched, d.Identity.UID)
		}
	}
	sort.Strings(matched)
	return matched
}
