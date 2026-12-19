package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/defaults"
)

// kmock-smi is the container-facing built-in multi-vendor CLI (P1-07).
// It dispatches by argv[0] (nvidia-smi / npu-smi / mx-smi / xpu-smi) or --vendor flag,
// reads STRICTLY from the container's scoped allocation directory (/run/kmockgpu/allocation or KMOCKGPU_ALLOCATION_DIR),
// NEVER supports offline --profile bypasses inside workload containers, and projects real per-device health
// from the authoritative AllocationSnapshot (fail-closed to 0 devices when absent/expired/revoked).
func main() {
	cmdName := filepath.Base(os.Args[0])
	vendorID := inferVendorFromArgv0(cmdName)

	allocDir := os.Getenv("KMOCKGPU_ALLOCATION_DIR")
	if allocDir == "" {
		allocDir = "/run/kmockgpu/allocation"
	}
	expectedSetUID := os.Getenv("KMOCKGPU_ALLOCATION_SET")

	var passArgs []string
	args := os.Args[1:]
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "--vendor" && i+1 < len(args):
			vendorID = model.VendorID(args[i+1])
			i++
		case strings.HasPrefix(args[i], "--vendor="):
			vendorID = model.VendorID(strings.TrimPrefix(args[i], "--vendor="))
		default:
			passArgs = append(passArgs, args[i])
		}
	}

	if vendorID == "" {
		vendorID = model.VendorNVIDIA
	}

	reg := defaults.NewDefaultRegistry()
	vp, ok := reg.Get(vendorID)
	if !ok {
		fmt.Fprintf(os.Stderr, "unsupported vendor %q\n", vendorID)
		os.Exit(2)
	}
	cliProvider, ok := vp.(model.CLIProvider)
	if !ok {
		fmt.Fprintf(os.Stderr, "vendor %q does not implement CLIProvider\n", vendorID)
		os.Exit(2)
	}

	var visible []model.DeviceSpec
	snap := loadScopedSnapshot(allocDir, expectedSetUID)
	if snap != nil {
		for i, entry := range snap.VisibleDevices {
			if entry.Vendor != vendorID {
				continue
			}
			// P1-07: Project authoritative health & telemetry from snapshot; default to unhealthy if unknown!
			healthy := false
			busPresent := true
			tempMilliC := int64(0)
			powerMilliW := int64(0)
			if snap.DeviceHealth != nil {
				if h, found := snap.DeviceHealth[entry.DeviceUID]; found {
					healthy = h.Healthy
					busPresent = h.BusPresent
					tempMilliC = h.TemperatureMilliC
					powerMilliW = h.PowerUsageMilliWatts
				}
			}
			if !busPresent {
				continue
			}
			visible = append(visible, model.DeviceSpec{
				Identity: model.DeviceIdentity{
					UID:           entry.DeviceUID,
					Vendor:        entry.Vendor,
					PhysicalIndex: i,
					LogicalIndex:  i,
					VendorUUID:    entry.VendorUUID,
					EffectiveBDF:  fmt.Sprintf("0000:%02x:00.0", i+1),
					SerialNumber:  "SN-" + entry.DeviceUID,
				},
				Model:                string(entry.Vendor),
				AllocatableMemBytes:  entry.MemoryBytes,
				ComputeBasisPoints:   entry.ComputeBasisPoints,
				TemperatureMilliC:    tempMilliC,
				PowerUsageMilliWatts: powerMilliW,
				Healthy:              healthy,
				BusPresent:           busPresent,
			})
		}
	}

	res := cliProvider.Execute(context.Background(), model.CLIRequest{
		Command:        cmdName,
		Args:           passArgs,
		VisibleDevices: visible,
	})
	if res.Stdout != "" {
		fmt.Print(res.Stdout)
	}
	if res.Stderr != "" {
		fmt.Fprint(os.Stderr, res.Stderr)
	}
	os.Exit(res.ExitCode)
}

func inferVendorFromArgv0(name string) model.VendorID {
	switch {
	case strings.Contains(name, "nvidia"):
		return model.VendorNVIDIA
	case strings.Contains(name, "npu"):
		return model.VendorAscend
	case strings.Contains(name, "mx"):
		return model.VendorMetaX
	case strings.Contains(name, "xpu"):
		return model.VendorKunlunXin
	default:
		return ""
	}
}

func loadScopedSnapshot(allocDir, expectedSetUID string) *state.AllocationSnapshot {
	sockPath := filepath.Join(allocDir, "state.sock")
	if snap, err := state.QueryUDS(sockPath, 1*time.Second); err == nil {
		if expectedSetUID == "" || snap.AllocationSetUID == expectedSetUID {
			return snap
		}
		return nil
	}
	snapPath := filepath.Join(allocDir, "snapshot.json")
	if snap, err := state.ReadSnapshotVerified(snapPath, expectedSetUID, state.ScopeAllocation, time.Now().UTC()); err == nil {
		return snap
	}
	return nil // Fail-Closed: return 0 visible devices when UDS unavailable & snapshot absent/expired/mismatched.
}
