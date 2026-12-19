package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	nriapi "github.com/containerd/nri/pkg/api"
	"github.com/containerd/nri/pkg/stub"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
)

type nriSidecarPlugin struct {
	stub    stub.Stub
	engine  *inject.NRIEngine
	runRoot string
}

func (p *nriSidecarPlugin) Synchronize(_ context.Context, _ []*nriapi.PodSandbox, _ []*nriapi.Container) ([]*nriapi.ContainerUpdate, error) {
	return nil, nil
}

// CreateContainer is invoked by containerd over the real NRI stub for every starting container (P0-12).
// It queries the container's authoritative AllocationSet (if any) from the Agent's scoped state directory,
// evaluates NRIEngine.Decide(), and translates the result into real NRI ContainerAdjustment mounts/env/devices!
func (p *nriSidecarPlugin) CreateContainer(_ context.Context, pod *nriapi.PodSandbox, ctr *nriapi.Container) (*nriapi.ContainerAdjustment, []*nriapi.ContainerUpdate, error) {
	if pod == nil || ctr == nil {
		return nil, nil, nil
	}

	req := inject.ContainerCreateRequest{
		PodUID:        pod.GetUid(),
		ContainerName: ctr.GetName(),
		Pod: security.PodIdentity{
			Namespace:      pod.GetNamespace(),
			Name:           pod.GetName(),
			ServiceAccount: pod.GetAnnotations()["kmockgpu.io/verified-sa"],
			Labels:         pod.GetLabels(),
			Annotations:    pod.GetAnnotations(),
		},
	}

	allocSet := p.lookupAuthoritativeAllocationSet(req.PodUID, req.ContainerName)
	adj, err := p.engine.Decide(req, allocSet)
	if err != nil {
		return nil, nil, fmt.Errorf("kmockgpu-nri decide (%s/%s/%s): %w", pod.GetNamespace(), pod.GetName(), ctr.GetName(), err)
	}

	out := &nriapi.ContainerAdjustment{}
	for _, m := range adj.Mounts {
		out.AddMount(&nriapi.Mount{
			Source:      m.Source,
			Destination: m.Destination,
			Type:        "bind",
			Options:     m.Options,
		})
	}
	for k, v := range adj.Env {
		out.AddEnv(k, v)
	}
	for _, dev := range adj.DeviceNodes {
		out.AddDevice(&nriapi.LinuxDevice{
			Path: dev.Path,
			Type: "c",
		})
	}
	return out, nil, nil
}

func (p *nriSidecarPlugin) lookupAuthoritativeAllocationSet(podUID, containerName string) *model.AllocationSet {
	if podUID == "" || containerName == "" {
		return nil
	}
	setUID := model.ComputeAllocationSetUID(podUID, containerName, 1)
	allocDir := filepath.Join(p.runRoot, "allocations", setUID)
	snap, err := state.QueryUDS(filepath.Join(allocDir, "state.sock"), 500*time.Millisecond)
	if err != nil {
		snap, err = state.ReadSnapshotVerified(filepath.Join(allocDir, "snapshot.json"), setUID, state.ScopeAllocation, time.Now().UTC())
		if err != nil {
			return nil
		}
	}
	return &model.AllocationSet{
		UID:           setUID,
		PodUID:        podUID,
		ContainerName: containerName,
		Phase:         model.AllocationPhaseRunning,
		Entries:       snap.VisibleDevices,
	}
}

// kmockgpu-nri is a real resident containerd NRI plugin using github.com/containerd/nri/pkg/stub (P0-12).
func main() {
	var (
		nriSock         = flag.String("nri-sock", "/var/run/nri/nri.sock", "containerd NRI plugin Unix socket path")
		pluginName      = flag.String("plugin-name", "kmockgpu", "NRI plugin name")
		pluginIdx       = flag.String("plugin-idx", "10", "NRI plugin index (00..99)")
		runRoot         = flag.String("run-root", "/run/kmockgpu", "Agent runtime directory for AllocationSet lookups")
		driverRoot      = flag.String("driver-root", "/var/lib/kmockgpu/mokka/driver", "Staged Mokka read-only driver root")
		allocConfigRoot = flag.String("alloc-config-root", "/run/kmockgpu/mokka-configs", "Per-AllocationSet read-only Mokka config root")
		sharingRoute    = flag.String("sharing-route", string(mokka.SharingRouteHAMiCore), "Shared GPU route: path-b-hami-core | path-a-restricted-config")
		checkOnly       = flag.Bool("check", false, "Probe NRI & containerd capabilities and exit")
	)
	flag.Parse()

	report := inject.RunDoctor(inject.OSNodeProbe{NRISockPath: *nriSock})
	if *checkOnly {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
		if !report.L2Supported {
			os.Exit(1)
		}
		return
	}

	if !report.L2Supported {
		log.Fatalf("kmockgpu-nri refusing to start (fail-closed): valid NRI Unix socket not found at %q on %s (containerd=%s)",
			*nriSock, report.RuntimeKind, report.ContainerdVersion)
	}

	engine := inject.NewNRIEngine(inject.NRIEngineConfig{
		DriverRoot:      *driverRoot,
		AllocConfigRoot: *allocConfigRoot,
		SharingRoute:    mokka.SharingRoute(*sharingRoute),
	})
	plugin := &nriSidecarPlugin{
		engine:  engine,
		runRoot: *runRoot,
	}

	s, err := stub.New(
		plugin,
		stub.WithPluginName(*pluginName),
		stub.WithPluginIdx(*pluginIdx),
		stub.WithSocketPath(*nriSock),
	)
	if err != nil {
		log.Fatalf("create containerd NRI stub: %v", err)
	}
	plugin.stub = s

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("kmockgpu-nri registering with containerd at %s (mode=%s, route=%s, driverRoot=%s)",
		*nriSock, report.RecommendedL2Mode, *sharingRoute, *driverRoot)
	if err := s.Run(ctx); err != nil {
		log.Fatalf("kmockgpu-nri exited with error: %v", err)
	}
}
