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
	"strconv"
	"strings"
	"syscall"
	"time"

	nriapi "github.com/containerd/nri/pkg/api"
	"github.com/containerd/nri/pkg/stub"
	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject/mokka"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/security"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	"gopkg.in/yaml.v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type nriSidecarPlugin struct {
	stub         stub.Stub
	nvidiaEngine *inject.NRIEngine
	runRoot      string
	stateRoot    string
	hwRoot       string
	shimRoot     string
	cdiDir       string
	requireCDI   bool
	nodeName     string
	whitelist    []security.ManagementWhitelistRule
	kubeClient   kubernetes.Interface
}

func (p *nriSidecarPlugin) Synchronize(_ context.Context, _ []*nriapi.PodSandbox, _ []*nriapi.Container) ([]*nriapi.ContainerUpdate, error) {
	return nil, nil
}

// CreateContainer is invoked by containerd over the real NRI stub for every starting container (P0-01, P0-12, P2-01).
// Resolves ServiceAccount ONLY from live K8s API (NEVER from Pod annotations!), queries the container's
// authoritative AllocationSet, verifies signed CDI specs (E15), and injects multi-vendor mounts/devices!
func (p *nriSidecarPlugin) CreateContainer(ctx context.Context, pod *nriapi.PodSandbox, ctr *nriapi.Container) (*nriapi.ContainerAdjustment, []*nriapi.ContainerUpdate, error) {
	if pod == nil || ctr == nil {
		return nil, nil, nil
	}

	// P2-01: Resolve ServiceAccount strictly from live Kubernetes API verified by PodUID + NodeName!
	// NEVER trust Pod annotations (e.g. kmockgpu.io/verified-sa) which workload owners can forge.
	trustedSA := p.resolveTrustedServiceAccount(ctx, pod.GetNamespace(), pod.GetName(), pod.GetUid())

	req := inject.ContainerCreateRequest{
		PodUID:        pod.GetUid(),
		ContainerName: ctr.GetName(),
		Pod: security.PodIdentity{
			Namespace:      pod.GetNamespace(),
			Name:           pod.GetName(),
			ServiceAccount: trustedSA,
			Labels:         pod.GetLabels(),
			Annotations:    pod.GetAnnotations(),
		},
	}

	allocSet := p.lookupAuthoritativeAllocationSet(req.PodUID, req.ContainerName)
	out := &nriapi.ContainerAdjustment{}

	// 0. E15 Consumption-Time DRA CDI Guard (Codex P0-14): if containerd applied a DRA CDI mount under
	// /run/kmockgpu/dra/<driver>/<claimUID>/..., verify HMAC, claimUID binding, epoch, and TTL fail-closed!
	if p.requireCDI && p.cdiDir != "" {
		var mountDests []string
		for _, m := range ctr.GetMounts() {
			mountDests = append(mountDests, m.GetDestination())
		}
		agentEpoch := readAgentEpoch(filepath.Join(p.stateRoot, "agent-epoch"))
		if err := inject.VerifyContainerDRACDI(p.cdiDir, filepath.Join(p.stateRoot, "cdi-trust.key"), agentEpoch, mountDests, time.Now().UTC()); err != nil {
			return nil, nil, err
		}
	}

	// 1. Unified Multi-Vendor L2 path (Ascend libdcmi.so, etc.) using signed hardware manifest + E15 CDI guard (P0-01)!
	manifestPath := filepath.Join(p.hwRoot, "hardware-manifest.json")
	if tree, err := hw.LoadManifest(manifestPath); err == nil && len(tree.ActiveVendors) > 0 {
		var cdiMgr *cdi.Manager
		if p.requireCDI && p.cdiDir != "" {
			keyPath := filepath.Join(p.stateRoot, "cdi-trust.key")
			cdiMgr, _ = cdi.NewManagerWithKeyFile(p.cdiDir, keyPath, 5*time.Minute)
		}
		agentEpoch := readAgentEpoch(filepath.Join(p.stateRoot, "agent-epoch"))
		multiEng := inject.NewMultiVendorNRIEngine(inject.MultiVendorNRIConfig{
			RunRoot:       p.runRoot,
			ShimRoot:      p.shimRoot,
			HardwareTree:  tree,
			CDIManager:    cdiMgr,
			RequireCDI:    p.requireCDI,
			AgentEpoch:    agentEpoch,
			Whitelist:     p.whitelist,
			ActiveVendors: tree.ActiveVendors,
		})

		majorMinorByPath := make(map[string]hw.CharDevDescriptor, len(tree.CharDevices))
		for _, cd := range tree.CharDevices {
			majorMinorByPath[cd.ContainerPath] = cd
		}

		for _, vendor := range tree.ActiveVendors {
			if vendor == model.VendorNVIDIA {
				continue // Handled by Mokka NRIEngine below
			}
			adj, derr := multiEng.Decide(vendor, req, allocSet, time.Now().UTC())
			if derr != nil {
				return nil, nil, fmt.Errorf("kmockgpu-nri multi-vendor decide (%s/%s/%s vendor=%s): %w",
					pod.GetNamespace(), pod.GetName(), ctr.GetName(), vendor, derr)
			}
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
				ld := &nriapi.LinuxDevice{Path: dev.Path, Type: "c"}
				if desc, ok := majorMinorByPath[dev.Path]; ok {
					ld.Major = int64(desc.Major)
					ld.Minor = int64(desc.Minor)
				}
				out.AddDevice(ld)
			}
		}
	}

	// 2. NVIDIA Mokka L2 path (Phase 1C).
	if p.nvidiaEngine != nil {
		adj, err := p.nvidiaEngine.Decide(req, allocSet)
		if err != nil {
			return nil, nil, fmt.Errorf("kmockgpu-nri nvidia decide (%s/%s/%s): %w", pod.GetNamespace(), pod.GetName(), ctr.GetName(), err)
		}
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
	}
	return out, nil, nil
}

func (p *nriSidecarPlugin) resolveTrustedServiceAccount(ctx context.Context, namespace, podName, podUID string) string {
	if p.kubeClient == nil || namespace == "" || podName == "" || podUID == "" {
		return "" // Fail-closed: cannot grant ManagementView without verified K8s API Pod identity (P2-01)!
	}
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	apiPod, err := p.kubeClient.CoreV1().Pods(namespace).Get(callCtx, podName, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	if string(apiPod.UID) != podUID {
		return ""
	}
	if p.nodeName != "" && apiPod.Spec.NodeName != p.nodeName {
		return ""
	}
	if apiPod.Spec.ServiceAccountName != "" {
		return apiPod.Spec.ServiceAccountName
	}
	return apiPod.Spec.DeprecatedServiceAccount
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

func loadWhitelistFile(path string) ([]security.ManagementWhitelistRule, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rules []security.ManagementWhitelistRule
	if err := yaml.Unmarshal(raw, &rules); err != nil {
		return nil, err
	}
	return rules, nil
}

func readAgentEpoch(path string) uint64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	v, _ := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	return v
}

// kmockgpu-nri is a real resident multi-vendor containerd NRI plugin using github.com/containerd/nri/pkg/stub (P0-01, P0-12, P2-01).
func main() {
	var (
		nriSock         = flag.String("nri-sock", "/var/run/nri/nri.sock", "containerd NRI plugin Unix socket path")
		pluginName      = flag.String("plugin-name", "kmockgpu", "NRI plugin name")
		pluginIdx       = flag.String("plugin-idx", "10", "NRI plugin index (00..99)")
		nodeName        = flag.String("node-name", "", "Node name for verified Pod SA checks (defaults to NODE_NAME env)")
		kubeconfig      = flag.String("kubeconfig", "", "Optional kubeconfig path (defaults to in-cluster config)")
		runRoot         = flag.String("run-root", "/run/kmockgpu", "Agent runtime directory for AllocationSet lookups")
		stateRoot       = flag.String("state-root", "/var/lib/kmockgpu/state", "Agent state root (agent-epoch & cdi-trust.key)")
		hwRoot          = flag.String("hw-root", "/var/lib/kmockgpu/hw", "Unified multi-vendor L2 hardware root")
		shimRoot        = flag.String("shim-root", "/var/lib/kmockgpu/shims", "Host-staged vendor C shim root")
		cdiDir          = flag.String("cdi-dir", "/var/run/cdi", "CDI specification directory for E15 verification")
		requireCDI      = flag.Bool("require-cdi", true, "Enforce E15 fail-closed CDI verification before multi-vendor L2 injection")
		whitelistFile   = flag.String("whitelist-file", "", "Optional YAML file containing cluster-admin ManagementView whitelist rules")
		driverRoot      = flag.String("driver-root", "/var/lib/kmockgpu/mokka/driver", "Staged Mokka read-only driver root")
		allocConfigRoot = flag.String("alloc-config-root", "/run/kmockgpu/mokka-configs", "Per-AllocationSet read-only Mokka config root")
		sharingRoute    = flag.String("sharing-route", string(mokka.SharingRouteHAMiCore), "Shared GPU route: path-b-hami-core | path-a-restricted-config")
		checkOnly       = flag.Bool("check", false, "Probe NRI & containerd capabilities and exit")
	)
	flag.Parse()

	if *nodeName == "" {
		*nodeName = os.Getenv("NODE_NAME")
	}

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

	whitelist, err := loadWhitelistFile(*whitelistFile)
	if err != nil {
		log.Fatalf("load management whitelist %q: %v", *whitelistFile, err)
	}
	var cs kubernetes.Interface
	if len(whitelist) > 0 {
		cs, err = kube.NewClientset(*kubeconfig)
		if err != nil {
			log.Fatalf("connect k8s api for trusted SA verification (required when managementWhitelist non-empty): %v", err)
		}
	}

	nvEngine := inject.NewNRIEngine(inject.NRIEngineConfig{
		DriverRoot:      *driverRoot,
		AllocConfigRoot: *allocConfigRoot,
		SharingRoute:    mokka.SharingRoute(*sharingRoute),
		Whitelist:       whitelist,
	})
	plugin := &nriSidecarPlugin{
		nvidiaEngine: nvEngine,
		runRoot:      *runRoot,
		stateRoot:    *stateRoot,
		hwRoot:       *hwRoot,
		shimRoot:     *shimRoot,
		cdiDir:       *cdiDir,
		requireCDI:   *requireCDI,
		nodeName:     *nodeName,
		whitelist:    whitelist,
		kubeClient:   cs,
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

	log.Printf("kmockgpu-nri registering with containerd at %s (mode=%s, route=%s, hwRoot=%s, shimRoot=%s, requireCDI=%v, whitelistRules=%d)",
		*nriSock, report.RecommendedL2Mode, *sharingRoute, *hwRoot, *shimRoot, *requireCDI, len(whitelist))
	if err := s.Run(ctx); err != nil {
		log.Fatalf("kmockgpu-nri exited with error: %v", err)
	}
}
