package agent

import (
	"context"
	"path/filepath"

	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

type mokkaL2Surface struct {
	agent      *NodeAgent
	driverRoot string
	cdiDir     string
	enableCDI  bool
	staged     *mokka.StagedNodeSurface
}

func (m *mokkaL2Surface) Name() string        { return "mokka_l2_hardware" }
func (m *mokkaL2Surface) Stage() SurfaceStage { return StagePrereq }

func (m *mokkaL2Surface) Apply(_ context.Context, view model.ImmutableView) error {
	var nvDevices []model.DeviceSpec
	for _, g := range m.agent.cfg.Profile.Spec.AcceleratorGroups {
		if g.Vendor == model.VendorNVIDIA &&
			g.Fidelity == ownership.FidelityL2 &&
			g.OwnershipPlan.HardwareSurfaces == ownership.PublisherKmockGPU {
			if inv, ok := view.Groups[g.Name]; ok {
				nvDevices = append(nvDevices, inv.Devices...)
			}
		}
	}
	if len(nvDevices) == 0 {
		return nil
	}

	staged, err := mokka.StageNodeDriverTree(m.driverRoot, m.cdiDir, nvDevices, m.enableCDI)
	if err != nil {
		return err
	}

	phys := make([]mokka.PhysicalGPU, 0, len(nvDevices))
	driverVer := "550.163.01"
	for _, d := range nvDevices {
		if !d.BusPresent {
			continue
		}
		if d.DriverVersion != "" {
			driverVer = d.DriverVersion
		}
		phys = append(phys, mokka.PhysicalGPU{
			Index:         d.Identity.PhysicalIndex,
			MinorNumber:   d.Identity.PhysicalIndex,
			UUID:          d.Identity.VendorUUID,
			Name:          d.Model,
			MemoryBytes:   d.PhysicalMemoryBytes,
			DriverVersion: driverVer,
		})
	}

	allocCfgRoot := filepath.Join(m.agent.cfg.RunRoot, "mokka-configs")
	nriEngine := inject.NewNRIEngine(inject.NRIEngineConfig{
		DriverRoot:      m.driverRoot,
		AllocConfigRoot: allocCfgRoot,
		DriverVersion:   driverVer,
		SharingRoute:    m.agent.cfg.MokkaSharingRoute,
		Whitelist:       m.agent.cfg.ManagementWhitelist,
		PhysicalGPUs:    phys,
	})

	m.agent.mu.Lock()
	m.staged = staged
	m.agent.mokkaStaged = staged
	m.agent.nriEngine = nriEngine
	m.agent.mu.Unlock()
	return nil
}

func (m *mokkaL2Surface) Revoke(_ context.Context) error {
	allocCfgRoot := filepath.Join(m.agent.cfg.RunRoot, "mokka-configs")
	_ = mokka.CleanupDriverTree(allocCfgRoot, "")
	return mokka.CleanupDriverTree(m.driverRoot, m.cdiDir)
}

// MokkaSurface returns the staged NVIDIA L2 Mokka driver tree info (nil when no NVIDIA L2 group is enabled).
func (a *NodeAgent) MokkaSurface() *mokka.StagedNodeSurface {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.mokkaStaged
}

// NRIEngine returns the NVIDIA L2 container injection decision engine (nil when no NVIDIA L2 group is enabled).
func (a *NodeAgent) NRIEngine() *inject.NRIEngine {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.nriEngine
}
