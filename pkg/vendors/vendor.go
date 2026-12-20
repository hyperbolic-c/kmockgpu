package vendors

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// Capabilities declares which simulation tiers and planes a vendor implementation supports.
type Capabilities struct {
	L1WholeCard bool
	L1HAMi      bool
	L2Hardware  bool
	UnifiedCLI  bool
	Metrics     bool
}

// Vendor is the core required interface for every accelerator vendor (§5.1).
type Vendor interface {
	ID() model.VendorID
	Capabilities() Capabilities
	DefaultWholeCardResource(group v1alpha1.AcceleratorGroupSpec) string
	ValidateProfile(group v1alpha1.AcceleratorGroupSpec) error
	BuildInventory(node model.NodeMeta, group v1alpha1.AcceleratorGroupSpec, idStore *model.InventoryIDStore) (model.Inventory, error)
}

// Registry holds all registered vendor plugins.
type Registry struct {
	mu      sync.RWMutex
	vendors map[model.VendorID]Vendor
}

// NewRegistry returns an empty Vendor Registry.
func NewRegistry() *Registry {
	return &Registry{
		vendors: make(map[model.VendorID]Vendor),
	}
}

// Register installs a vendor plugin into the registry.
func (r *Registry) Register(v Vendor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vendors[v.ID()] = v
}

// Get retrieves a vendor plugin by VendorID.
func (r *Registry) Get(id model.VendorID) (Vendor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.vendors[id]
	return v, ok
}

// All returns all registered vendors.
func (r *Registry) All() []Vendor {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Vendor, 0, len(r.vendors))
	for _, v := range r.vendors {
		out = append(out, v)
	}
	return out
}

// BuildWholeCardInventory constructs a deterministic, slot-order-independent hardware inventory
// backed by InventoryIDStore (so reordering slots in YAML never drifts DeviceIdentity.UID).
func BuildWholeCardInventory(
	node model.NodeMeta,
	group v1alpha1.AcceleratorGroupSpec,
	idStore *model.InventoryIDStore,
	defaultDriver string,
	uuidFormatter func(uid string) string,
) (model.Inventory, error) {
	driver := group.DriverVersion
	if driver == "" {
		driver = defaultDriver
	}
	allocMem := group.Resources.Allocatable.MemoryBytes
	if allocMem == 0 {
		allocMem = group.Resources.Physical.MemoryBytes
	}
	allocCompute := group.Resources.Allocatable.ComputeBasisPoints
	if allocCompute == 0 {
		allocCompute = model.ComputeBasisPointsFull
	}
	powerLimit := group.Resources.Physical.PowerLimitMilliWatts
	if powerLimit == 0 {
		powerLimit = 350000 // 350W default
	}

	slots := group.Slots
	if len(slots) == 0 {
		slots = make([]v1alpha1.SlotSpec, group.Count)
		// P1-21: Derive a deterministic group-scoped PCI domain/bus base so multiple groups
		// without explicit BDFs never collide at 0000:01:00.0!
		gh := sha256.Sum256([]byte(node.NodeName + "|" + group.Name))
		domain := (uint16(gh[0])<<8 | uint16(gh[1])) & 0x0fff
		if domain == 0 {
			domain = 1
		}
		for i := range group.Count {
			slots[i] = v1alpha1.SlotSpec{
				SlotKey:   fmt.Sprintf("slot-%d", i),
				PCIBDF:    fmt.Sprintf("%04x:%02x:%02x.0", domain, (i/32)+1, i%32),
				NUMANode:  i % 2,
				NetworkID: i,
			}
		}
	}

	devices := make([]model.DeviceSpec, 0, len(slots))
	for i, slot := range slots {
		var (
			uid   string
			vuuid string
			gen   uint64
		)
		if idStore != nil {
			rec, err := idStore.ResolveOrCreate(node.NodeName, group.Name, slot.SlotKey, uuidFormatter)
			if err != nil {
				return model.Inventory{}, fmt.Errorf("resolve inventory id for %s/%s: %w", group.Name, slot.SlotKey, err)
			}
			uid = rec.DeviceUID
			vuuid = rec.VendorUUID
			gen = rec.PartitionGeneration
		} else {
			uid = model.ComputeDeviceUID(node.NodeName, group.Name, slot.SlotKey, 0)
			vuuid = uuidFormatter(uid)
		}

		bdf := strings.ToLower(strings.TrimSpace(slot.PCIBDF))
		if bdf == "" {
			gh := sha256.Sum256([]byte(node.NodeName + "|" + group.Name))
			domain := (uint16(gh[0])<<8 | uint16(gh[1])) & 0x0fff
			if domain == 0 {
				domain = 1
			}
			bdf = fmt.Sprintf("%04x:%02x:%02x.0", domain, (i/32)+1, i%32)
		}

		devices = append(devices, model.DeviceSpec{
			Identity: model.DeviceIdentity{
				UID:                 uid,
				Vendor:              group.Vendor,
				GroupName:           group.Name,
				SlotKey:             slot.SlotKey,
				Kind:                model.DeviceKindPhysicalCard,
				PartitionGeneration: gen,
				PhysicalCardID:      i,
				CardLocalID:         0,
				PhysicalIndex:       i,
				LogicalIndex:        i,
				VendorUUID:          vuuid,
				SerialNumber:        "SN-" + strings.ToUpper(strings.TrimPrefix(uid, "dev-")),
				OriginalBDF:         bdf,
				EffectiveBDF:        bdf,
				NUMANode:            slot.NUMANode,
				NetworkID:           slot.NetworkID,
			},
			Model:                group.Model,
			DriverVersion:        driver,
			PhysicalMemoryBytes:  group.Resources.Physical.MemoryBytes,
			AllocatableMemBytes:  allocMem,
			ComputeBasisPoints:   allocCompute,
			PowerLimitMilliWatts: powerLimit,
			TemperatureMilliC:    38000 + int64(i*1000), // 38°C baseline idle
			PowerUsageMilliWatts: 45000 + int64(i*1500), // 45W baseline idle
			Healthy:              true,
			BusPresent:           true,
		})
	}

	return model.Inventory{
		GroupName: group.Name,
		Vendor:    group.Vendor,
		Devices:   devices,
	}, nil
}

// KmockOwnedWholeCardResource returns the first kmockgpu-owned Device Plugin whole-card resource name
// in the group's OwnershipPlan. Resources governed by DRA or EngineNone are strictly excluded (P0-07 / E16).
func KmockOwnedWholeCardResource(group v1alpha1.AcceleratorGroupSpec, fallback string) (string, bool) {
	for _, r := range group.OwnershipPlan.Resources {
		if ownership.IsDevicePluginResource(r) {
			// Skip virtual memory/core suffixes when finding the primary resource.
			if strings.HasSuffix(r.ResourceName, "-memory") ||
				strings.HasSuffix(r.ResourceName, "-core") ||
				strings.HasSuffix(r.ResourceName, "gpumem") ||
				strings.HasSuffix(r.ResourceName, "gpucores") ||
				strings.HasSuffix(r.ResourceName, "/vcore") ||
				strings.HasSuffix(r.ResourceName, "/vmemory") {
				continue
			}
			return r.ResourceName, true
		}
	}
	if len(group.OwnershipPlan.Resources) == 0 && fallback != "" {
		return fallback, true
	}
	return "", false
}

// BuildWholeCardResourceSpec projects a single whole-card ResourceSpec from an ImmutableView for one group.
func BuildWholeCardResourceSpec(view model.ImmutableView, group v1alpha1.AcceleratorGroupSpec, resourceName string) model.ResourceSpec {
	inv := view.Groups[group.Name]
	devs := make([]model.ResourceDevice, 0, len(inv.Devices))
	for _, d := range inv.Devices {
		if !d.BusPresent {
			// device_bus_absent removes the device from the Device Plugin list (§5.5).
			continue
		}
		rd := model.ResourceDevice{
			KubeletDevID:   d.Identity.UID,
			OwnerDeviceUID: d.Identity.UID,
			Healthy:        d.Healthy,
		}
		if group.Resources.Registration.IncludeTopology {
			rd.NUMANodes = []int64{int64(d.Identity.NUMANode)}
		}
		devs = append(devs, rd)
	}
	return model.ResourceSpec{
		Vendor:               group.Vendor,
		GroupName:            group.Name,
		ResourceName:         resourceName,
		Devices:              devs,
		MaxListAndWatchBytes: group.Resources.Registration.MaxListAndWatchBytes,
		IncludeTopology:      group.Resources.Registration.IncludeTopology,
	}
}
