package inject

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
)

// MultiVendorNRIConfig configures the Phase 2 unified multi-vendor L2 NRI container injector (§7 / E15).
type MultiVendorNRIConfig struct {
	RunRoot       string
	ShimRoot      string // Directory hosting staged vendor C shims (e.g. libdcmi.so, libmxsml.so, libxpuml.so)
	HardwareTree  *hw.RenderedHardwareTree
	CDIManager    *cdi.Manager
	RequireCDI    bool // When true, validates CDI freshness/integrity (E15 fail-closed) AND consumes verified spec directly!
	AgentEpoch    uint64
	Whitelist     []security.ManagementWhitelistRule
	ActiveVendors []model.VendorID
}

// MultiVendorAdjustment describes the strictly read-only OCI mounts, device nodes, and env vars
// computed for a single container across all active L2 vendors.
type MultiVendorAdjustment struct {
	Scope         InjectionScope
	Vendors       []model.VendorID
	Mounts        []mokka.MountSpec
	DeviceNodes   []mokka.CDIDeviceNode
	Env           map[string]string
	AllocationUID string
}

// MultiVendorNRIEngine extends Phase 1C's NVIDIA-only NRI engine into a unified multi-vendor L2 injector
// supporting Ascend (libdcmi.so), NVIDIA, MetaX, and KunlunXin with strict E15 CDI fail-closed protection.
type MultiVendorNRIEngine struct {
	cfg MultiVendorNRIConfig
}

// NewMultiVendorNRIEngine creates a Phase 2 multi-vendor L2 NRI engine.
func NewMultiVendorNRIEngine(cfg MultiVendorNRIConfig) *MultiVendorNRIEngine {
	return &MultiVendorNRIEngine{cfg: cfg}
}

// Decide evaluates a container creation request for vendor, enforcing:
//   - E15 (P0-09): When RequireCDI=true, verifies CDI HMAC + freshness + HardwareTree ManifestDigest
//     AND derives delivered device nodes & shim mounts DIRECTLY from the verified *cdi.Spec!
//   - ManagementView: ONLY granted to Pods matching cluster-admin (Namespace, SA, LabelSelector) whitelist!
//   - AllocationView: strictly checks req.PodUID == allocSet.PodUID && req.ContainerName == allocSet.ContainerName!
//   - EmptyView: ZERO vendor device nodes, ZERO state sockets!
func (e *MultiVendorNRIEngine) Decide(vendor model.VendorID, req ContainerCreateRequest, allocSet *model.AllocationSet, now time.Time) (*MultiVendorAdjustment, error) {
	if e.cfg.HardwareTree == nil {
		return nil, fmt.Errorf("multi-vendor NRI hardware tree not staged for vendor %q", vendor)
	}

	// E15 (P0-09): Verify CDI spec AND bind delivery directly to the verified spec (never discard verifiedSpec!).
	var verifiedSpec *cdi.Spec
	if e.cfg.RequireCDI {
		if e.cfg.CDIManager == nil {
			return nil, fmt.Errorf("%w: CDI required but CDIManager is nil", cdi.ErrCDIMissing)
		}
		sp, err := e.cfg.CDIManager.VerifySpec(vendor, e.cfg.AgentEpoch, e.cfg.HardwareTree.ManifestDigest, now)
		if err != nil {
			return nil, fmt.Errorf("E15 fail-closed CDI guard rejected container %s/%s for vendor %s: %w",
				req.PodUID, req.ContainerName, vendor, err)
		}
		verifiedSpec = sp
	}

	roOpts := []string{"rbind", "rprivate", "ro", "nosuid", "nodev"}
	baseMounts := e.resolveBaseMounts(vendor, verifiedSpec, roOpts)

	// 1. Whitelisted ManagementView (e.g., ascend-device-plugin, npu-exporter, nvidia-device-plugin, dcgm-exporter).
	if security.AuthorizeManagementView(req.Pod, e.cfg.Whitelist) {
		mgmtDir := filepath.Join(e.cfg.RunRoot, "management")
		mounts := append(baseMounts, mokka.MountSpec{
			Source:      mgmtDir,
			Destination: "/run/kmockgpu/management",
			ReadOnly:    true,
			Options:     roOpts,
		})
		nodes := e.resolveManagementNodes(vendor, verifiedSpec)
		return &MultiVendorAdjustment{
			Scope:       ScopeManagementView,
			Vendors:     []model.VendorID{vendor},
			Mounts:      mounts,
			DeviceNodes: nodes,
			Env: map[string]string{
				"KMOCKGPU_SCOPE": "management",
			},
		}, nil
	}

	// 2. Container-scoped AllocationView (strictly verifies PodUID + ContainerName + active Phase).
	var vendorEntries []model.AllocationEntry
	if allocSet != nil &&
		req.PodUID != "" &&
		req.ContainerName != "" &&
		allocSet.PodUID == req.PodUID &&
		allocSet.ContainerName == req.ContainerName &&
		(allocSet.Phase == model.AllocationPhaseBound || allocSet.Phase == model.AllocationPhaseRunning) {
		for _, ent := range allocSet.Entries {
			if ent.Vendor == vendor {
				vendorEntries = append(vendorEntries, ent)
			}
		}
	}

	if len(vendorEntries) > 0 {
		allowedUIDs := make(map[string]bool, len(vendorEntries))
		for _, ent := range vendorEntries {
			allowedUIDs[ent.DeviceUID] = true
		}
		nodes, err := e.resolveAllocatedNodes(vendor, verifiedSpec, allowedUIDs)
		if err != nil {
			return nil, err
		}
		allocDir := filepath.Join(e.cfg.RunRoot, "allocations", allocSet.UID)
		mounts := append(baseMounts, mokka.MountSpec{
			Source:      allocDir,
			Destination: "/run/kmockgpu/allocation",
			ReadOnly:    true,
			Options:     roOpts,
		})
		return &MultiVendorAdjustment{
			Scope:         ScopeAllocationView,
			Vendors:       []model.VendorID{vendor},
			Mounts:        mounts,
			DeviceNodes:   nodes,
			AllocationUID: allocSet.UID,
			Env: map[string]string{
				"KMOCKGPU_SCOPE":         "allocation",
				"KMOCKGPU_ALLOC_SET_UID": allocSet.UID,
			},
		}, nil
	}

	// 3. Unallocated container -> Fail-Closed EmptyView (ZERO device nodes, ZERO state sockets!).
	return &MultiVendorAdjustment{
		Scope:       ScopeEmptyView,
		Vendors:     []model.VendorID{vendor},
		Mounts:      baseMounts,
		DeviceNodes: nil,
		Env: map[string]string{
			"KMOCKGPU_SCOPE":            "empty",
			"KMOCKGPU_STRICT_ISOLATION": "1",
		},
	}, nil
}

func (e *MultiVendorNRIEngine) resolveBaseMounts(vendor model.VendorID, verifiedSpec *cdi.Spec, roOpts []string) []mokka.MountSpec {
	if verifiedSpec != nil {
		mounts := make([]mokka.MountSpec, 0, len(verifiedSpec.ContainerEdits.Mounts))
		for _, mt := range verifiedSpec.ContainerEdits.Mounts {
			mounts = append(mounts, mokka.MountSpec{
				Source:      mt.HostPath,
				Destination: mt.ContainerPath,
				ReadOnly:    true,
				Options:     append([]string(nil), mt.Options...),
			})
		}
		return mounts
	}
	return e.vendorShimMounts(vendor, roOpts)
}

func (e *MultiVendorNRIEngine) resolveManagementNodes(vendor model.VendorID, verifiedSpec *cdi.Spec) []mokka.CDIDeviceNode {
	if verifiedSpec != nil {
		var nodes []mokka.CDIDeviceNode
		for _, dn := range verifiedSpec.ContainerEdits.DeviceNodes {
			nodes = append(nodes, mokka.CDIDeviceNode{Path: dn.Path, HostPath: dn.HostPath})
		}
		for _, d := range verifiedSpec.Devices {
			if d.Name == "management" {
				for _, dn := range d.ContainerEdits.DeviceNodes {
					nodes = append(nodes, mokka.CDIDeviceNode{Path: dn.Path, HostPath: dn.HostPath})
				}
			}
		}
		return nodes
	}
	var nodes []mokka.CDIDeviceNode
	for _, cd := range e.cfg.HardwareTree.CharDevices {
		if cd.Vendor == vendor {
			nodes = append(nodes, mokka.CDIDeviceNode{Path: cd.ContainerPath, HostPath: cd.HostPath})
		}
	}
	return nodes
}

func (e *MultiVendorNRIEngine) resolveAllocatedNodes(vendor model.VendorID, verifiedSpec *cdi.Spec, allowedUIDs map[string]bool) ([]mokka.CDIDeviceNode, error) {
	if verifiedSpec != nil {
		// P0-09: Derive device nodes strictly from the verified CDI spec (fail-closed if an allocated UID isn't in verified CDI!).
		var nodes []mokka.CDIDeviceNode
		for _, dn := range verifiedSpec.ContainerEdits.DeviceNodes {
			nodes = append(nodes, mokka.CDIDeviceNode{Path: dn.Path, HostPath: dn.HostPath})
		}
		matched := 0
		for _, d := range verifiedSpec.Devices {
			uid := d.Annotations["kmockgpu.io/device-uid"]
			if uid != "" && allowedUIDs[uid] {
				matched++
				for _, dn := range d.ContainerEdits.DeviceNodes {
					nodes = append(nodes, mokka.CDIDeviceNode{Path: dn.Path, HostPath: dn.HostPath})
				}
			}
		}
		if matched != len(allowedUIDs) {
			return nil, fmt.Errorf("%w: allocated device UID(s) missing from verified CDI spec (matched %d/%d)",
				cdi.ErrCDIStaleRevision, matched, len(allowedUIDs))
		}
		return nodes, nil
	}

	var nodes []mokka.CDIDeviceNode
	for _, cd := range e.cfg.HardwareTree.CharDevices {
		if cd.Vendor != vendor {
			continue
		}
		if cd.IsControl || allowedUIDs[cd.DeviceUID] {
			nodes = append(nodes, mokka.CDIDeviceNode{Path: cd.ContainerPath, HostPath: cd.HostPath})
		}
	}
	return nodes, nil
}

func (e *MultiVendorNRIEngine) vendorShimMounts(vendor model.VendorID, roOpts []string) []mokka.MountSpec {
	if e.cfg.ShimRoot == "" {
		return nil
	}
	switch vendor {
	case model.VendorAscend:
		mounts := []mokka.MountSpec{
			{
				Source:      filepath.Join(e.cfg.ShimRoot, "ascend", "libdcmi.so"),
				Destination: "/usr/local/Ascend/driver/lib64/driver/libdcmi.so",
				ReadOnly:    true,
				Options:     roOpts,
			},
		}
		if verInfo, ok := e.cfg.HardwareTree.VendorMetadata["ascend.versionInfo"]; ok {
			mounts = append(mounts, mokka.MountSpec{
				Source:      verInfo,
				Destination: "/usr/local/Ascend/driver/version.info",
				ReadOnly:    true,
				Options:     roOpts,
			})
		}
		return mounts
	case model.VendorNVIDIA:
		return []mokka.MountSpec{
			{
				Source:      filepath.Join(e.cfg.ShimRoot, "nvidia", "libnvidia-ml.so.1"),
				Destination: "/usr/lib64/libnvidia-ml.so.1",
				ReadOnly:    true,
				Options:     roOpts,
			},
		}
	case model.VendorMetaX:
		return []mokka.MountSpec{
			{
				Source:      filepath.Join(e.cfg.ShimRoot, "metax", "libmxsml.so"),
				Destination: "/opt/mxdriver/lib/libmxsml.so",
				ReadOnly:    true,
				Options:     roOpts,
			},
		}
	case model.VendorKunlunXin:
		return []mokka.MountSpec{
			{
				Source:      filepath.Join(e.cfg.ShimRoot, "kunlun", "libxpuml.so"),
				Destination: "/usr/local/xpu/lib64/libxpuml.so",
				ReadOnly:    true,
				Options:     roOpts,
			},
		}
	default:
		return nil
	}
}
