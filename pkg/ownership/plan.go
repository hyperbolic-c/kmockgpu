package ownership

import (
	"errors"
	"fmt"
	"strings"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

// PublisherMode identifies who owns publishing a resource or metric surface.
type PublisherMode string

const (
	PublisherKmockGPU PublisherMode = "kmockgpu"
	PublisherExternal PublisherMode = "external"
	PublisherDisabled PublisherMode = "disabled"
)

// AllocationEngine identifies which allocation engine governs a physical device pool.
type AllocationEngine string

const (
	EngineDevicePlugin AllocationEngine = "device-plugin"
	EngineDRA          AllocationEngine = "dra"
	EngineNone         AllocationEngine = "none"
)

// AnnotationRole defines how an annotation key is written/coordinated (§2.2).
type AnnotationRole string

const (
	RoleSinglePublisher     AnnotationRole = "single-publisher"
	RoleProtocolCoordinator AnnotationRole = "protocol-coordinator"
	RoleReadOnlyObserver    AnnotationRole = "read-only-observer"
	RoleExternalPublisher   AnnotationRole = "external-publisher"
)

// FidelityLevel distinguishes L1 vs L2 simulation fidelity.
type FidelityLevel string

const (
	FidelityL1 FidelityLevel = "l1"
	FidelityL2 FidelityLevel = "l2"
)

// ResourceOwnership binds one Kubernetes extended resource name to a publisher & engine.
type ResourceOwnership struct {
	ResourceName     string           `json:"resourceName" yaml:"resourceName"`
	Publisher        PublisherMode    `json:"publisher" yaml:"publisher"`
	AllocationEngine AllocationEngine `json:"allocationEngine" yaml:"allocationEngine"`
}

// AnnotationOwnership specifies the write protocol role for a Node/Pod annotation key.
type AnnotationOwnership struct {
	Key  string         `json:"key" yaml:"key"`
	Role AnnotationRole `json:"role" yaml:"role"`
}

// OwnershipPlan defines resource-level ownership for one accelerator group.
type OwnershipPlan struct {
	Resources        []ResourceOwnership   `json:"resources" yaml:"resources"`
	Annotations      []AnnotationOwnership `json:"annotations" yaml:"annotations"`
	MetricsPublisher PublisherMode         `json:"metricsPublisher" yaml:"metricsPublisher"`
	HardwareSurfaces PublisherMode         `json:"hardwareSurfaces" yaml:"hardwareSurfaces"`
}

// AcceleratorGroupConfig summarizes a node accelerator pool for ownership validation.
type AcceleratorGroupConfig struct {
	Name               string         `json:"name" yaml:"name"`
	Vendor             model.VendorID `json:"vendor" yaml:"vendor"`
	Fidelity           FidelityLevel  `json:"fidelity" yaml:"fidelity"`
	PhysicalDeviceUIDs []string       `json:"physicalDeviceUIDs" yaml:"physicalDeviceUIDs"`
	PCIBDFs            []string       `json:"pciBDFs,omitempty" yaml:"pciBDFs,omitempty"`
	OwnershipPlan      OwnershipPlan  `json:"ownershipPlan" yaml:"ownershipPlan"`
}

// ObservedExternalPlugin represents an observable external device plugin on the node
// (e.g., detected via DaemonSet, socket inventory, or Node.Status.Capacity/PodResources).
type ObservedExternalPlugin struct {
	ResourceName string
	SocketName   string
	Source       string
}

// ActiveAllocationState describes whether an accelerator group currently holds live allocations.
type ActiveAllocationState struct {
	GroupName       string
	ActiveSetCount  int
	CurrentPlan     OwnershipPlan
	CurrentFidelity FidelityLevel
}

// EffectiveAllocationEngine normalizes an omitted allocationEngine on an active resource
// to EngineDevicePlugin so omitting allocationEngine can NEVER bypass E16 (Codex P0-07).
func EffectiveAllocationEngine(res ResourceOwnership) AllocationEngine {
	if res.Publisher == PublisherDisabled {
		return EngineNone
	}
	if res.AllocationEngine == "" {
		return EngineDevicePlugin
	}
	return res.AllocationEngine
}

// IsDevicePluginResource returns true iff res is actively published by kmockgpu via kubelet Device Plugin.
func IsDevicePluginResource(res ResourceOwnership) bool {
	return res.Publisher == PublisherKmockGPU && EffectiveAllocationEngine(res) == EngineDevicePlugin
}

// IsDRAResource returns true iff res is actively published by kmockgpu via Kubernetes DRA.
func IsDRAResource(res ResourceOwnership) bool {
	return res.Publisher == PublisherKmockGPU && EffectiveAllocationEngine(res) == EngineDRA
}

// ValidateNodeOwnership enforces all §2.2 hard invariants fail-closed.
func ValidateNodeOwnership(
	groups []AcceleratorGroupConfig,
	observedExternal []ObservedExternalPlugin,
	activeStates map[string]ActiveAllocationState,
) error {
	var errs []error

	resourceOwners := make(map[string]string)          // resourceName -> groupName
	singlePubAnnos := make(map[string]string)          // annotationKey -> groupName
	deviceEngines := make(map[string]AllocationEngine) // deviceUID -> engine
	deviceGroups := make(map[string]string)            // deviceUID -> groupName
	bdfGroups := make(map[string]string)               // pciBDF -> groupName (P1-02)

	externalMap := make(map[string]ObservedExternalPlugin, len(observedExternal))
	for _, ext := range observedExternal {
		externalMap[ext.ResourceName] = ext
	}

	for _, g := range groups {
		if g.Name == "" {
			errs = append(errs, errors.New("accelerator group name must not be empty"))
			continue
		}

		// Invariant 5: Active allocation protection (no in-place ownershipPlan or fidelity flip).
		if active, ok := activeStates[g.Name]; ok && active.ActiveSetCount > 0 {
			if active.CurrentFidelity != g.Fidelity {
				errs = append(errs, fmt.Errorf("group %q has %d active allocations: cannot switch fidelity from %q to %q",
					g.Name, active.ActiveSetCount, active.CurrentFidelity, g.Fidelity))
			}
			if !plansEqual(active.CurrentPlan, g.OwnershipPlan) {
				errs = append(errs, fmt.Errorf("group %q has %d active allocations: cannot mutate ownershipPlan in-place",
					g.Name, active.ActiveSetCount))
			}
		}

		// Determine group's allocation engines across its resources.
		groupEngines := make(map[AllocationEngine]struct{})
		for _, res := range g.OwnershipPlan.Resources {
			if res.ResourceName == "" {
				errs = append(errs, fmt.Errorf("group %q has empty resourceName", g.Name))
				continue
			}

			// Invariant 1a: Single publisher per resourceName across kmockgpu groups.
			if res.Publisher != PublisherDisabled {
				if prev, exists := resourceOwners[res.ResourceName]; exists {
					errs = append(errs, fmt.Errorf("resource %q claimed by multiple groups (%q and %q)",
						res.ResourceName, prev, g.Name))
				} else {
					resourceOwners[res.ResourceName] = g.Name
				}
			}

			// Invariant 1b: Conflict detection against observable external plugins.
			if res.Publisher == PublisherKmockGPU {
				if ext, conflict := externalMap[res.ResourceName]; conflict {
					errs = append(errs, fmt.Errorf("resource %q publisher conflict: group %q wants kmockgpu, but external plugin %q (socket=%q) already owns it",
						res.ResourceName, g.Name, ext.Source, ext.SocketName))
				}
				// P1-19: Also detect vendor-level external DP plugins competing with kmockgpu DRA on the same vendor!
				if EffectiveAllocationEngine(res) == EngineDRA {
					for _, ext := range observedExternal {
						if externalResourceMatchesVendor(ext.ResourceName, g.Vendor) {
							errs = append(errs, fmt.Errorf("E16 external conflict: DRA group %q (%s) conflicts with observable external plugin %q publishing %q",
								g.Name, g.Vendor, ext.Source, ext.ResourceName))
						}
					}
				}
			}

			effEng := EffectiveAllocationEngine(res)
			if effEng != EngineNone {
				groupEngines[effEng] = struct{}{}
			}
		}

		// Invariant 2: A physical device pool cannot mount both device-plugin and dra engines.
		if _, hasDP := groupEngines[EngineDevicePlugin]; hasDP {
			if _, hasDRA := groupEngines[EngineDRA]; hasDRA {
				errs = append(errs, fmt.Errorf("group %q mixes mutually exclusive allocation engines (device-plugin and dra)", g.Name))
			}
		}
		var primaryEngine AllocationEngine
		for eng := range groupEngines {
			primaryEngine = eng
		}
		for _, uid := range g.PhysicalDeviceUIDs {
			if prevGroup, exists := deviceGroups[uid]; exists && prevGroup != g.Name {
				errs = append(errs, fmt.Errorf("physical device %q overlaps between groups %q and %q", uid, prevGroup, g.Name))
			} else {
				deviceGroups[uid] = g.Name
			}
			if primaryEngine != "" {
				if prevEng, exists := deviceEngines[uid]; exists && prevEng != primaryEngine {
					errs = append(errs, fmt.Errorf("physical device %q bound to conflicting engines %q and %q", uid, prevEng, primaryEngine))
				} else {
					deviceEngines[uid] = primaryEngine
				}
			}
		}
		for _, bdf := range g.PCIBDFs {
			canon := strings.ToLower(strings.TrimSpace(bdf))
			if canon == "" {
				continue
			}
			if prevGroup, exists := bdfGroups[canon]; exists {
				errs = append(errs, fmt.Errorf("PCI BDF %q overlaps between groups %q and %q", canon, prevGroup, g.Name))
			} else {
				bdfGroups[canon] = g.Name
			}
		}

		// Invariant 3: Single-publisher annotation exclusivity.
		for _, anno := range g.OwnershipPlan.Annotations {
			if anno.Key == "" {
				errs = append(errs, fmt.Errorf("group %q has empty annotation key", g.Name))
				continue
			}
			if anno.Role == RoleSinglePublisher {
				if prev, exists := singlePubAnnos[anno.Key]; exists {
					errs = append(errs, fmt.Errorf("annotation %q has conflicting single-publisher owners (%q and %q)",
						anno.Key, prev, g.Name))
				} else {
					singlePubAnnos[anno.Key] = g.Name
				}
			}
		}
	}

	return errors.Join(errs...)
}

func externalResourceMatchesVendor(resourceName string, vendor model.VendorID) bool {
	rn := strings.ToLower(resourceName)
	switch vendor {
	case model.VendorNVIDIA:
		return strings.HasPrefix(rn, "nvidia.com/")
	case model.VendorAscend:
		return strings.HasPrefix(rn, "huawei.com/")
	case model.VendorMetaX:
		return strings.HasPrefix(rn, "metax-tech.com/")
	case model.VendorKunlunXin:
		return strings.HasPrefix(rn, "kunlunxin.com/") || strings.HasPrefix(rn, "baidu.com/")
	default:
		return false
	}
}

func plansEqual(a, b OwnershipPlan) bool {
	if a.MetricsPublisher != b.MetricsPublisher || a.HardwareSurfaces != b.HardwareSurfaces {
		return false
	}
	if len(a.Resources) != len(b.Resources) || len(a.Annotations) != len(b.Annotations) {
		return false
	}
	for i := range a.Resources {
		if a.Resources[i] != b.Resources[i] {
			return false
		}
	}
	for i := range a.Annotations {
		if a.Annotations[i] != b.Annotations[i] {
			return false
		}
	}
	return true
}
