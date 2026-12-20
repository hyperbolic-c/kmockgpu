package agent

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// unifiedL2HardwareSurface wires UnifiedHardwareRenderer + Agent-signed CDI Manager into NodeAgent's
// StagePrereq Reconciler barrier for ALL L2 accelerator groups (NVIDIA, Ascend, etc.) (P0-01, P0-09)!
type unifiedL2HardwareSurface struct {
	agent      *NodeAgent
	hwRenderer *hw.UnifiedHardwareRenderer
	cdiMgr     *cdi.Manager
	shimRoot   string
}

func (s *unifiedL2HardwareSurface) Name() string        { return "unified_l2_hardware" }
func (s *unifiedL2HardwareSurface) Stage() SurfaceStage { return StagePrereq }

func (s *unifiedL2HardwareSurface) Apply(_ context.Context, view model.ImmutableView) error {
	var l2Devs []model.DeviceSpec
	activeVendors := make(map[model.VendorID]bool)
	for _, g := range s.agent.cfg.Profile.Spec.AcceleratorGroups {
		if g.Fidelity == ownership.FidelityL2 && g.OwnershipPlan.HardwareSurfaces == ownership.PublisherKmockGPU {
			if inv, ok := view.Groups[g.Name]; ok {
				l2Devs = append(l2Devs, inv.Devices...)
				activeVendors[g.Vendor] = true
			}
		}
	}

	tree, err := s.hwRenderer.Render(l2Devs)
	if err != nil {
		return fmt.Errorf("render unified L2 hardware surface: %w", err)
	}

	s.agent.mu.Lock()
	s.agent.hwTree = tree
	s.agent.mu.Unlock()

	if s.cdiMgr != nil {
		now := time.Now().UTC()
		mgmtDir := filepath.Join(s.agent.cfg.RunRoot, "management")
		for vendor := range activeVendors {
			shimMounts := s.shimMountsForVendor(vendor, tree)
			if _, err := s.cdiMgr.WriteVendorSpec(vendor, view.AgentEpoch, view.Revision, now, tree, shimMounts, mgmtDir); err != nil {
				return fmt.Errorf("write signed CDI spec for vendor %s: %w", vendor, err)
			}
		}
	}
	return nil
}

func (s *unifiedL2HardwareSurface) Revoke(_ context.Context) error {
	if s.cdiMgr != nil {
		s.cdiMgr.RemoveAll()
	}
	if s.hwRenderer != nil {
		return s.hwRenderer.Cleanup()
	}
	return nil
}

func (s *unifiedL2HardwareSurface) shimMountsForVendor(vendor model.VendorID, tree *hw.RenderedHardwareTree) []cdi.Mount {
	if s.shimRoot == "" {
		return nil
	}
	roOpts := []string{"ro", "nosuid", "nodev", "bind"}
	switch vendor {
	case model.VendorAscend:
		mounts := []cdi.Mount{{
			HostPath:      filepath.Join(s.shimRoot, "ascend", "libdcmi.so"),
			ContainerPath: "/usr/local/Ascend/driver/lib64/driver/libdcmi.so",
			Options:       roOpts,
		}}
		if verInfo, ok := tree.VendorMetadata["ascend.versionInfo"]; ok {
			mounts = append(mounts, cdi.Mount{
				HostPath:      verInfo,
				ContainerPath: "/usr/local/Ascend/driver/version.info",
				Options:       roOpts,
			})
		}
		return mounts
	case model.VendorNVIDIA:
		return []cdi.Mount{{
			HostPath:      filepath.Join(s.shimRoot, "nvidia", "libnvidia-ml.so.1"),
			ContainerPath: "/usr/lib64/libnvidia-ml.so.1",
			Options:       roOpts,
		}}
	default:
		return nil
	}
}

// HardwareTree returns the latest rendered multi-vendor L2 hardware tree (nil for pure L1 nodes).
func (a *NodeAgent) HardwareTree() *hw.RenderedHardwareTree {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hwTree
}

// CDIManager returns the Agent's HMAC-signed CDI manager (nil if CDI is disabled).
func (a *NodeAgent) CDIManager() *cdi.Manager {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cdiMgr
}

// RenewCDISpecs re-signs and extends ExpiresAt on all active vendor CDI specs before TTL expiry (P0-01/E15).
func (a *NodeAgent) RenewCDISpecs() error {
	a.mu.Lock()
	surf := a.l2Surf
	view := a.buildImmutableViewLocked()
	a.mu.Unlock()
	if surf == nil || surf.cdiMgr == nil {
		return nil
	}
	return surf.Apply(context.Background(), view)
}
