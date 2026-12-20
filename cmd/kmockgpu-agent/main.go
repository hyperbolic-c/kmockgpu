package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func main() {
	var (
		profilePath      = flag.String("profile", "", "Path to MockNodeProfile YAML file")
		nodeName         = flag.String("node-name", "", "Kubernetes node name (defaults to NODE_NAME env or hostname)")
		kubeconfig       = flag.String("kubeconfig", "", "Optional kubeconfig path (defaults to in-cluster config when --cluster-mode=true)")
		clusterMode      = flag.Bool("cluster-mode", true, "Connect to real Kubernetes API Server & kubelet Registration gRPC (set false only for standalone local dev)")
		watchPods        = flag.Bool("watch-pods", false, "Start Pod Informer for L1-B HAMi allocation coordination (requires pods get/list/watch/patch RBAC)")
		runRoot          = flag.String("run-root", "/run/kmockgpu", "Runtime UDS/snapshot root directory")
		stateRoot        = flag.String("state-root", "/var/lib/kmockgpu/state", "Persistent WAL and inventory ID state root")
		dpDir            = flag.String("dp-dir", "/var/lib/kubelet/device-plugins", "Device plugin socket directory")
		kubeletSock      = flag.String("kubelet-sock", "/var/lib/kubelet/device-plugins/kubelet.sock", "kubelet registration socket path")
		nriSock          = flag.String("nri-sock", "/var/run/nri/nri.sock", "containerd NRI socket path for capability probing")
		cdiDir           = flag.String("cdi-dir", "/var/run/cdi", "CDI specification output directory for L2")
		hwRoot           = flag.String("hw-root", "/var/lib/kmockgpu/hw", "Unified multi-vendor L2 hardware surface root")
		shimRoot         = flag.String("shim-root", "/var/lib/kmockgpu/shims", "Host-staged vendor C shim root (libdcmi.so, libmockfs.so)")
		podResourcesSock = flag.String("podresources-sock", "/var/lib/kubelet/pod-resources/kubelet.sock", "kubelet PodResources v1 socket path for AllocWatch")
		mokkaDriverRoot  = flag.String("mokka-driver-root", "/var/lib/kmockgpu/mokka/driver", "Staged Mokka read-only driver root")
		metricsAddr      = flag.String("metrics-addr", ":9400", "Unified L1 Exporter HTTP listen address")
		uninstallTimeout = flag.Duration("uninstall-timeout", 10*time.Second, "Bounded timeout for graceful Revoke -> Discard uninstall")
		preDeleteDrain   = flag.Bool("pre-delete-drain", false, "Helm pre-delete hook mode: delete agent DaemonSet and wait for pods to finish graceful uninstall while RBAC/VAP remain active")
		drainNamespace   = flag.String("namespace", "", "Namespace of the kmockgpu-agent DaemonSet (used with --pre-delete-drain)")
		drainDaemonSet   = flag.String("daemonset", "kmockgpu-agent", "DaemonSet name to drain (used with --pre-delete-drain)")
		drainPodSelector = flag.String("pod-selector", "app.kubernetes.io/name=kmockgpu-agent", "Pod label selector to wait on during --pre-delete-drain")
	)
	flag.Parse()

	if *preDeleteDrain {
		if err := runPreDeleteDrain(context.Background(), *kubeconfig, *drainNamespace, *drainDaemonSet, *drainPodSelector, *uninstallTimeout); err != nil {
			log.Fatalf("pre-delete drain failed: %v", err)
		}
		return
	}

	if *profilePath == "" {
		log.Fatal("--profile is required")
	}
	if *nodeName == "" {
		*nodeName = os.Getenv("NODE_NAME")
	}
	if *nodeName == "" {
		h, _ := os.Hostname()
		*nodeName = h
	}

	prof, err := v1alpha1.LoadProfile(*profilePath)
	if err != nil {
		log.Fatalf("load profile: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	agentCfg := agent.Config{
		NodeName:              *nodeName,
		RunRoot:               *runRoot,
		StateRoot:             *stateRoot,
		DevicePluginDir:       *dpDir,
		KubeletSockPath:       *kubeletSock,
		CDISpecDir:            *cdiDir,
		HardwareRoot:          *hwRoot,
		ShimRoot:              *shimRoot,
		MokkaDriverRoot:       *mokkaDriverRoot,
		Profile:               prof,
		NodeProbe:             inject.OSNodeProbe{NRISockPath: *nriSock, KubeletSockPath: *kubeletSock},
		RequireClusterClients: *clusterMode,
	}

	var kubeStore *kube.KubeClusterStore
	var nodeAgent *agent.NodeAgent

	// P0-01 / P0-03 / P1-02: Wire real Kubernetes Client, Pod Informer, Node Metadata Client,
	// external plugin discovery, and real kubelet v1beta1 gRPC RegistrationClient in cluster mode!
	if *clusterMode {
		cs, err := kube.NewClientset(*kubeconfig)
		if err != nil {
			log.Fatalf("connect kubernetes api server: %v", err)
		}
		agentCfg.MetadataClient = kube.NewNodeMetadataClient(cs)
		agentCfg.Registrar = &l1.GRPCKubeletRegistrar{KubeletSockPath: *kubeletSock}

		kmockOwned := make(map[string]bool)
		for _, g := range prof.Spec.AcceleratorGroups {
			for _, r := range g.OwnershipPlan.Resources {
				if r.Publisher == ownership.PublisherKmockGPU {
					kmockOwned[r.ResourceName] = true
				}
			}
		}
		agentCfg.ObservedExternal = kube.DiscoverExternalPlugins(ctx, *dpDir, cs, *nodeName, kmockOwned)

		// Start Pod Informer ONLY when --watch-pods=true or a group enables HAMi L1-B (§6.1 least-privilege RBAC).
		needPods := *watchPods
		for _, g := range prof.Spec.AcceleratorGroups {
			if g.HAMi != nil && g.HAMi.Enabled {
				needPods = true
				break
			}
		}
		if needPods {
			kubeStore = kube.NewKubeClusterStore(cs, *nodeName, func(podUID string) {
				if nodeAgent != nil {
					if rerr := nodeAgent.ReleasePod(podUID); rerr != nil {
						log.Printf("release deleted pod %s error: %v", podUID, rerr)
					}
				}
			})
			if err := kubeStore.Start(ctx); err != nil {
				log.Fatalf("sync pod informer cache: %v", err)
			}
			agentCfg.ClusterStore = kubeStore
		}
	}

	nodeAgent, err = agent.NewNodeAgent(agentCfg)
	if err != nil {
		log.Fatalf("initialize kmockgpu-agent: %v", err)
	}

	if err := nodeAgent.Start(ctx); err != nil {
		log.Fatalf("start kmockgpu-agent: %v", err)
	}
	adminSrv, err := nodeAgent.StartAdminControl()
	if err != nil {
		log.Fatalf("start admin control socket: %v", err)
	}
	defer adminSrv.Close()

	go nodeAgent.DevicePluginManager().WatchKubeletRestart(ctx, 500*time.Millisecond)

	// P0-05: Periodic Ticket TTL reaper prevents permanent quota leaks when a kubelet Allocate() never binds!
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if reaped := nodeAgent.ReapExpiredTickets(time.Now().UTC()); reaped > 0 {
					log.Printf("reaped %d expired AllocationTicket(s)", reaped)
				}
			}
		}
	}()

	// P0-01 / P0-05: Production PodResources v1 -> MultiSourceAllocWatch + Ticket reconciliation loop!
	if *clusterMode && *podResourcesSock != "" {
		go func() {
			prClient := &kube.PodResourcesClient{SockPath: *podResourcesSock, Timeout: 3 * time.Second}
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if _, err := os.Stat(*podResourcesSock); err != nil {
						continue
					}
					obs, err := prClient.ListObservations(ctx)
					if err != nil {
						continue
					}
					if aw := nodeAgent.AllocWatch(); aw != nil {
						aw.IngestPodResources(obs)
						for _, set := range aw.MergedSnapshot() {
							for _, ent := range set.Entries {
								_, _ = nodeAgent.BindTicketByDevices(ctx, set.PodUID, set.Namespace, set.PodName, set.ContainerName, ent.ResourceName, []string{ent.DeviceUID})
							}
						}
					}
				}
			}
		}()
	}

	// P1-06 / P0-01: Periodically renew active UDS snapshots AND signed CDI specs before TTL expiry!
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				view := nodeAgent.CurrentView()
				hmap := make(map[string]state.DeviceHealthSnapshot, len(view.DevicesByUID))
				for uid, d := range view.DevicesByUID {
					hmap[uid] = state.DeviceHealthSnapshot{
						Healthy:              d.Healthy,
						BusPresent:           d.BusPresent,
						DriverInitFailed:     d.DriverInitFailed,
						FaultCodes:           append([]string(nil), d.ActiveFaultCodes...),
						Model:                d.Model,
						PhysicalCardID:       d.Identity.PhysicalCardID,
						CardLocalID:          d.Identity.CardLocalID,
						LogicalIndex:         d.Identity.LogicalIndex,
						AllocatedMemoryBytes: d.AllocatedMemoryBytes,
						TemperatureMilliC:    d.TemperatureMilliC,
						PowerUsageMilliWatts: d.PowerUsageMilliWatts,
					}
				}
				nodeAgent.UDSServer().RenewActiveSnapshots(hmap)
				if rerr := nodeAgent.RenewCDISpecs(); rerr != nil {
					log.Printf("WARNING: renew CDI specs failed: %v", rerr)
				}
			}
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", nodeAgent.Exporter())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})

	srv := &http.Server{
		Addr:              *metricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("kmockgpu-agent serving Unified L1 Exporter on %s (node=%s, profile=%s, clusterMode=%v)",
			*metricsAddr, *nodeName, prof.Metadata.Name, *clusterMode)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("kmockgpu-agent shutting down: executing graceful Revoke -> Discard...")
	// P2-02: Isolate HTTP shutdown timeout (2s) from graceful Uninstall timeout so HTTP requests cannot starve cleanup!
	httpCtx, httpCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = srv.Shutdown(httpCtx)
	httpCancel()

	uninstCtx, cancel := context.WithTimeout(context.Background(), *uninstallTimeout)
	defer cancel()

	warnings, err := nodeAgent.Uninstall(uninstCtx)
	for _, w := range warnings {
		log.Printf("WARNING: %s", w)
	}
	if err != nil {
		log.Fatalf("graceful uninstall completed with error: %v", err)
	}
	log.Println("kmockgpu-agent cleanly uninstalled.")
}

// runPreDeleteDrain runs inside a Helm pre-delete hook BEFORE Helm tears down RBAC & VAP (E17, P2-02, P2-03):
// records target DaemonSet UID & Pod statuses, deletes the DaemonSet with UID precondition, waits for all
// agent Pods to terminate, and detects non-zero/crashed agent exits rather than blindly claiming clean uninstall!
func runPreDeleteDrain(ctx context.Context, kubeconfig, namespace, daemonSetName, podSelector string, timeout time.Duration) error {
	if namespace == "" {
		return errors.New("--namespace is required for --pre-delete-drain")
	}
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	cs, err := kube.NewClientset(kubeconfig)
	if err != nil {
		return fmt.Errorf("connect kubernetes api server: %w", err)
	}
	drainCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// P2-03: Fetch target DaemonSet UID for safe delete precondition (prevents deleting an unrelated release's DS!).
	var delOpts metav1.DeleteOptions
	if ds, gerr := cs.AppsV1().DaemonSets(namespace).Get(drainCtx, daemonSetName, metav1.GetOptions{}); gerr == nil {
		uid := ds.UID
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	} else if !apierrors.IsNotFound(gerr) {
		return fmt.Errorf("get daemonset %s/%s: %w", namespace, daemonSetName, gerr)
	}

	if err := cs.AppsV1().DaemonSets(namespace).Delete(drainCtx, daemonSetName, delOpts); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete daemonset %s/%s: %w", namespace, daemonSetName, err)
	}
	log.Printf("pre-delete drain: deleted daemonset %s/%s; waiting for agent pods (%s) to terminate...",
		namespace, daemonSetName, podSelector)

	hadNonZeroExit := make(map[string]int32)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		pods, err := cs.CoreV1().Pods(namespace).List(drainCtx, metav1.ListOptions{LabelSelector: podSelector})
		if err != nil {
			return fmt.Errorf("list agent pods in %s: %w", namespace, err)
		}
		for _, p := range pods.Items {
			for _, cs := range p.Status.ContainerStatuses {
				if cs.Name == "agent" && cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
					hadNonZeroExit[p.Spec.NodeName] = cs.State.Terminated.ExitCode
				}
			}
		}
		if len(pods.Items) == 0 {
			if len(hadNonZeroExit) > 0 {
				return fmt.Errorf("pre-delete drain: agent pod(s) exited non-zero during uninstall (cleanup-unknown on nodes %v)", hadNonZeroExit)
			}
			log.Printf("pre-delete drain: all kmockgpu-agent pods terminated cleanly.")
			return nil
		}
		select {
		case <-drainCtx.Done():
			return fmt.Errorf("timed out waiting for %d agent pod(s) to finish graceful uninstall: %w", len(pods.Items), drainCtx.Err())
		case <-ticker.C:
		}
	}
}
