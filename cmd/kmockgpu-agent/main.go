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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"github.com/hyperbolic-c/kmockgpu/pkg/l1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

func main() {
	var (
		profilePath       = flag.String("profile", "", "Path to MockNodeProfile YAML file (static mode)")
		controllerManaged = flag.Bool("controller-managed", false, "Load per-node MockNodeProfile & fault intents from kmockgpu-controller ConfigMaps (Codex P0-01/P0-02)")
		allowIdle         = flag.Bool("allow-idle", false, "Allow agent to start in Idle (0 GPU) standby and dynamically hot-reload controller ConfigMaps (Phase 4A)")
		profileNamespace  = flag.String("profile-namespace", "kmockgpu-system", "Namespace containing controller-managed profile, fault, status & override ConfigMaps")
		releaseName       = flag.String("release-name", "", "Optional Helm release identifier for status ConfigMap ownership fencing")
		agentVersion      = flag.String("agent-version", "v0.2.0", "Reported kmockgpu-agent version in node status ConfigMap")
		statusHeartbeat   = flag.Duration("status-heartbeat", 30*time.Second, "Heartbeat interval for throttled node status ConfigMap updates")
		syncInterval      = flag.Duration("sync-interval", 3*time.Second, "Sync interval for controller-managed profile, fault & override ConfigMaps")
		profileWait       = flag.Duration("profile-wait", 2*time.Minute, "Max wait duration for controller-rendered per-node ConfigMap on startup (when --allow-idle=false)")
		nodeName          = flag.String("node-name", "", "Kubernetes node name (defaults to NODE_NAME env or hostname)")
		kubeconfig        = flag.String("kubeconfig", "", "Optional kubeconfig path (defaults to in-cluster config when --cluster-mode=true)")
		clusterMode       = flag.Bool("cluster-mode", true, "Connect to real Kubernetes API Server & kubelet Registration gRPC (set false only for standalone local dev)")
		watchPods         = flag.Bool("watch-pods", false, "Start Pod Informer for L1-B HAMi allocation coordination (requires pods get/list/watch/patch RBAC)")
		enableDRA         = flag.Bool("enable-dra", false, "Explicitly enable Kubernetes DRA ResourceSlice & DRAPluginServer capability (Codex P2-03)")
		runRoot           = flag.String("run-root", "/run/kmockgpu", "Runtime UDS/snapshot root directory")
		stateRoot         = flag.String("state-root", "/var/lib/kmockgpu/state", "Persistent WAL and inventory ID state root")
		dpDir             = flag.String("dp-dir", "/var/lib/kubelet/device-plugins", "Device plugin socket directory")
		kubeletSock       = flag.String("kubelet-sock", "/var/lib/kubelet/device-plugins/kubelet.sock", "kubelet registration socket path")
		draPluginRoot     = flag.String("dra-plugin-root", "/var/lib/kubelet/plugins", "kubelet DRA plugin socket root directory")
		draRegDir         = flag.String("dra-reg-dir", "/var/lib/kubelet/plugins_registry", "kubelet DRA plugin registration socket directory")
		nriSock           = flag.String("nri-sock", "/var/run/nri/nri.sock", "containerd NRI socket path for capability probing")
		cdiDir            = flag.String("cdi-dir", "/var/run/cdi", "CDI specification output directory for L2/DRA")
		hwRoot            = flag.String("hw-root", "/var/lib/kmockgpu/hw", "Unified multi-vendor L2 hardware surface root")
		shimRoot          = flag.String("shim-root", "/var/lib/kmockgpu/shims", "Host-staged vendor C shim root (libdcmi.so, libmockfs.so)")
		podResourcesSock  = flag.String("podresources-sock", "/var/lib/kubelet/pod-resources/kubelet.sock", "kubelet PodResources v1 socket path for AllocWatch")
		mokkaDriverRoot   = flag.String("mokka-driver-root", "/var/lib/kmockgpu/mokka/driver", "Staged Mokka read-only driver root")
		metricsAddr       = flag.String("metrics-addr", ":9400", "Unified L1 Exporter HTTP listen address")
		uninstallTimeout  = flag.Duration("uninstall-timeout", 10*time.Second, "Bounded timeout for graceful Revoke -> Discard uninstall")
		preDeleteDrain    = flag.Bool("pre-delete-drain", false, "Helm pre-delete hook mode: scale down console/controller (if enabled), delete agent DaemonSet and wait for clean uninstall")
		drainNamespace    = flag.String("namespace", "", "Namespace of the kmockgpu-agent DaemonSet (used with --pre-delete-drain)")
		drainDaemonSet    = flag.String("daemonset", "kmockgpu-agent", "DaemonSet name to drain (used with --pre-delete-drain)")
		drainConsole      = flag.String("console-deployment", "", "Optional console Deployment to delete BEFORE controller & agent DaemonSet (Phase 4)")
		drainController   = flag.String("controller-deployment", "", "Optional controller Deployment to scale down BEFORE draining agent DaemonSet (Codex P2-05)")
		drainPodSelector  = flag.String("pod-selector", "app.kubernetes.io/name=kmockgpu-agent", "Pod label selector to wait on during --pre-delete-drain")
	)
	flag.Parse()

	if *preDeleteDrain {
		if err := runPreDeleteDrain(context.Background(), *kubeconfig, *drainNamespace, *drainConsole, *drainController, *drainDaemonSet, *drainPodSelector, *uninstallTimeout); err != nil {
			log.Fatalf("pre-delete drain failed: %v", err)
		}
		return
	}

	if !*controllerManaged && *profilePath == "" {
		log.Fatal("--profile is required (or enable --controller-managed=true)")
	}
	if *nodeName == "" {
		*nodeName = os.Getenv("NODE_NAME")
	}
	if *nodeName == "" {
		h, _ := os.Hostname()
		*nodeName = h
	}
	if *syncInterval <= 0 {
		*syncInterval = 3 * time.Second
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var clientset kubernetes.Interface
	if *clusterMode {
		cs, cerr := kube.NewClientset(*kubeconfig)
		if cerr != nil {
			log.Fatalf("connect kubernetes api server: %v", cerr)
		}
		clientset = cs
	}

	draFlag := *enableDRA
	baseCfg := agent.Config{
		NodeName:              *nodeName,
		RunRoot:               *runRoot,
		StateRoot:             *stateRoot,
		DevicePluginDir:       *dpDir,
		KubeletSockPath:       *kubeletSock,
		DRAPluginRoot:         *draPluginRoot,
		DRARegDir:             *draRegDir,
		DRAEnabled:            &draFlag,
		CDISpecDir:            *cdiDir,
		HardwareRoot:          *hwRoot,
		ShimRoot:              *shimRoot,
		MokkaDriverRoot:       *mokkaDriverRoot,
		NodeProbe:             inject.OSNodeProbe{NRISockPath: *nriSock, KubeletSockPath: *kubeletSock},
		RequireClusterClients: *clusterMode,
	}

	// Phase 4A: Controller-managed dynamic lifecycle mode (Idle standby + hot reload + status & overrides sync).
	if *controllerManaged && *allowIdle {
		if clientset == nil {
			log.Fatal("--controller-managed=true --allow-idle=true requires --cluster-mode=true")
		}
		runDynamicLifecycleAgent(ctx, baseCfg, clientset, *profileNamespace, *releaseName, *agentVersion,
			*watchPods, *podResourcesSock, *metricsAddr, *statusHeartbeat, *syncInterval, *uninstallTimeout)
		return
	}

	// Legacy static or wait-for-profile mode (preserves 100% backward compatibility with Phase 1-3 deployments).
	var (
		prof         *v1alpha1.MockNodeProfile
		err          error
		kubeStore    *kube.KubeClusterStore
		nodeAgent    *agent.NodeAgent
		nodeAgentRef atomic.Pointer[agent.NodeAgent]
	)
	if *controllerManaged {
		if clientset == nil {
			log.Fatal("--controller-managed=true requires --cluster-mode=true")
		}
		prof, err = agent.LoadProfileFromControllerConfigMap(ctx, clientset, *profileNamespace, *nodeName, *profileWait)
		if err != nil {
			log.Fatalf("load controller-managed profile for node %s: %v", *nodeName, err)
		}
	} else {
		prof, err = v1alpha1.LoadProfile(*profilePath)
		if err != nil {
			log.Fatalf("load profile: %v", err)
		}
	}

	baseCfg.Profile = prof
	if *clusterMode {
		baseCfg.MetadataClient = kube.NewNodeMetadataClient(clientset)
		baseCfg.Registrar = &l1.GRPCKubeletRegistrar{KubeletSockPath: *kubeletSock}
		sliceStore := dra.NewKubeSliceStore(clientset)
		if nodeObj, nerr := clientset.CoreV1().Nodes().Get(ctx, *nodeName, metav1.GetOptions{}); nerr == nil {
			sliceStore.SetNodeUID(nodeObj.UID)
		}
		baseCfg.DRASliceStore = sliceStore
		baseCfg.DRAClaimStore = dra.NewKubeClaimStore(clientset)

		kmockOwned := make(map[string]bool)
		for _, g := range prof.Spec.AcceleratorGroups {
			for _, r := range g.OwnershipPlan.Resources {
				if r.Publisher == ownership.PublisherKmockGPU {
					kmockOwned[r.ResourceName] = true
				}
			}
		}
		baseCfg.ObservedExternal = kube.DiscoverExternalPlugins(ctx, *dpDir, clientset, *nodeName, kmockOwned)

		needPods := *watchPods
		for _, g := range prof.Spec.AcceleratorGroups {
			if g.HAMi != nil && g.HAMi.Enabled {
				needPods = true
				break
			}
		}
		if needPods {
			kubeStore = kube.NewKubeClusterStore(clientset, *nodeName, func(podUID string) {
				if na := nodeAgentRef.Load(); na != nil {
					if rerr := na.ReleasePod(podUID); rerr != nil {
						log.Printf("release deleted pod %s error: %v", podUID, rerr)
					}
				}
			})
			if err := kubeStore.Start(ctx); err != nil {
				log.Fatalf("sync pod informer cache: %v", err)
			}
			baseCfg.ClusterStore = kubeStore
		}
	}

	nodeAgent, err = agent.NewNodeAgent(baseCfg)
	if err != nil {
		log.Fatalf("initialize kmockgpu-agent: %v", err)
	}
	nodeAgentRef.Store(nodeAgent)

	if err := nodeAgent.Start(ctx); err != nil {
		log.Fatalf("start kmockgpu-agent: %v", err)
	}
	adminSrv, err := nodeAgent.StartAdminControl()
	if err != nil {
		log.Fatalf("start admin control socket: %v", err)
	}
	defer adminSrv.Close()

	go nodeAgent.DevicePluginManager().WatchKubeletRestart(ctx, 500*time.Millisecond)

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

	if *clusterMode && *podResourcesSock != "" {
		go pollPodResourcesLoop(ctx, *podResourcesSock, func() *agent.NodeAgent { return nodeAgentRef.Load() })
	}

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewActiveAgentSurfaces(nodeAgent)
				if *controllerManaged && clientset != nil {
					if ferr := nodeAgent.SyncFaultIntentsFromConfigMap(ctx, clientset, *profileNamespace); ferr != nil {
						log.Printf("WARNING: sync controller fault intents failed: %v", ferr)
					}
					if oerr := nodeAgent.SyncOverridesFromConfigMap(ctx, clientset, *profileNamespace); oerr != nil {
						log.Printf("WARNING: sync console overrides failed: %v", oerr)
					}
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

func runDynamicLifecycleAgent(
	ctx context.Context,
	baseCfg agent.Config,
	clientset kubernetes.Interface,
	namespace, releaseName, agentVersion string,
	watchPods bool,
	podResourcesSock, metricsAddr string,
	statusHeartbeat, syncInterval, uninstallTimeout time.Duration,
) {
	baseCfg.MetadataClient = kube.NewNodeMetadataClient(clientset)
	baseCfg.Registrar = &l1.GRPCKubeletRegistrar{KubeletSockPath: baseCfg.KubeletSockPath}
	sliceStore := dra.NewKubeSliceStore(clientset)
	if nodeObj, nerr := clientset.CoreV1().Nodes().Get(ctx, baseCfg.NodeName, metav1.GetOptions{}); nerr == nil {
		sliceStore.SetNodeUID(nodeObj.UID)
	}
	baseCfg.DRASliceStore = sliceStore
	baseCfg.DRAClaimStore = dra.NewKubeClaimStore(clientset)
	discoverExt := func(dCtx context.Context, kmockOwned map[string]bool) []ownership.ObservedExternalPlugin {
		return kube.DiscoverExternalPlugins(dCtx, baseCfg.DevicePluginDir, clientset, baseCfg.NodeName, kmockOwned)
	}
	baseCfg.ObservedExternal = discoverExt(ctx, nil)

	var lmRef atomic.Pointer[agent.LifecycleManager]
	// Codex P0-01: ALWAYS run read-only node-filtered Pod Informer in dynamic mode so PodResources observations
	// resolve to authoritative PodUIDs and whole-card GPU workloads never lose lifecycle protection after ticket TTL!
	// HAMi Pod annotation patching remains separately gated on watchPods (rbac.l1bHAMiEnabled).
	kubeStore := kube.NewKubeClusterStore(clientset, baseCfg.NodeName, func(podUID string) {
		lm := lmRef.Load()
		if lm == nil {
			return
		}
		if na := lm.ActiveAgent(); na != nil {
			if rerr := na.ReleasePod(podUID); rerr != nil {
				log.Printf("release deleted pod %s error: %v", podUID, rerr)
			}
		}
		if uerr := lm.OnPodReleased(ctx); uerr != nil {
			log.Printf("post-release unblock reconcile error: %v", uerr)
		}
	})
	if err := kubeStore.Start(ctx); err != nil {
		log.Fatalf("sync pod informer cache: %v", err)
	}
	baseCfg.ClusterStore = kubeStore

	reporter := agent.NewStatusReporter(clientset, namespace, baseCfg.NodeName, releaseName, statusHeartbeat)
	lm, err := agent.NewLifecycleManager(baseCfg, agent.LifecycleOptions{
		AllowIdle:        true,
		HAMiSupported:    watchPods,
		StatusReporter:   reporter,
		AgentVersion:     agentVersion,
		UninstallTimeout: uninstallTimeout,
		StartAdminSock:   true,
		DiscoverExternal: discoverExt,
	})
	if err != nil {
		log.Fatalf("initialize dynamic LifecycleManager: %v", err)
	}
	lmRef.Store(lm)

	// Initial sync (succeeds cleanly into Idle if no profile exists yet).
	var initialReady atomic.Bool
	if serr := lm.SyncProfileFromKube(ctx, clientset, namespace); serr != nil {
		log.Printf("WARNING: initial profile sync on node %s: %v", baseCfg.NodeName, serr)
	} else {
		initialReady.Store(true)
	}
	if na := lm.ActiveAgent(); na != nil {
		_ = na.SyncFaultIntentsFromConfigMap(ctx, clientset, namespace)
		_ = na.SyncOverridesFromConfigMap(ctx, clientset, namespace)
	}
	if rerr := lm.ReportStatus(ctx, true); rerr != nil {
		log.Printf("WARNING: initial node status report failed: %v", rerr)
	}

	// Start HTTP /metrics + /healthz + /readyz server (Codex P1-11: gate /readyz on real init/lifecycle readiness!).
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", lm.ServeMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		ph := lm.Phase()
		if !initialReady.Load() || ph == agent.AgentPhaseError {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "not ready (phase=%s)\n", ph)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "ready (phase=%s)\n", ph)
	})
	srv := &http.Server{
		Addr:              metricsAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("kmockgpu-agent (dynamic lifecycle) listening on %s (node=%s, phase=%s, ns=%s)",
			metricsAddr, baseCfg.NodeName, lm.Phase(), namespace)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v", err)
		}
	}()

	if podResourcesSock != "" {
		go pollPodResourcesLoop(ctx, podResourcesSock, func() *agent.NodeAgent { return lm.ActiveAgent() })
	}

	// Ticket reaper loop.
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if na := lm.ActiveAgent(); na != nil {
					if reaped := na.ReapExpiredTickets(time.Now().UTC()); reaped > 0 {
						log.Printf("reaped %d expired AllocationTicket(s)", reaped)
						_ = lm.OnPodReleased(ctx)
					}
				}
			}
		}
	}()

	// Snapshot/CDI/DRA renewal loop.
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if na := lm.ActiveAgent(); na != nil {
					renewActiveAgentSurfaces(na)
				}
			}
		}
	}()

	// Main dynamic controller sync loop (Profile + Faults + Overrides + Idle capability refresh + Throttled Status Report).
	syncTicker := time.NewTicker(syncInterval)
	defer syncTicker.Stop()
	lastCapProbe := time.Now()
	for {
		select {
		case <-ctx.Done():
			log.Println("kmockgpu-agent (dynamic) shutting down: executing graceful Revoke -> Discard...")
			httpCtx, httpCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = srv.Shutdown(httpCtx)
			httpCancel()

			uninstCtx, cancel := context.WithTimeout(context.Background(), uninstallTimeout)
			defer cancel()
			if err := lm.Shutdown(uninstCtx); err != nil {
				log.Fatalf("graceful dynamic shutdown completed with error: %v", err)
			}
			log.Println("kmockgpu-agent cleanly uninstalled.")
			return
		case <-syncTicker.C:
			if lm.Phase() == agent.AgentPhaseIdle && time.Since(lastCapProbe) >= 30*time.Second {
				lm.RefreshCapabilities(ctx)
				lastCapProbe = time.Now()
			}
			if err := lm.SyncProfileFromKube(ctx, clientset, namespace); err != nil {
				log.Printf("WARNING: sync profile ConfigMap failed: %v", err)
			} else {
				initialReady.Store(true)
			}
			if na := lm.ActiveAgent(); na != nil {
				if ferr := na.SyncFaultIntentsFromConfigMap(ctx, clientset, namespace); ferr != nil {
					log.Printf("WARNING: sync controller fault intents failed: %v", ferr)
				}
				if oerr := na.SyncOverridesFromConfigMap(ctx, clientset, namespace); oerr != nil {
					log.Printf("WARNING: sync console overrides failed: %v", oerr)
				}
			}
			if rerr := lm.ReportStatus(ctx, false); rerr != nil {
				log.Printf("WARNING: node status report failed: %v", rerr)
			}
		}
	}
}

func pollPodResourcesLoop(ctx context.Context, podResourcesSock string, getAgent func() *agent.NodeAgent) {
	prClient := &kube.PodResourcesClient{SockPath: podResourcesSock, Timeout: 3 * time.Second}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			na := getAgent()
			if na == nil {
				continue
			}
			if _, err := os.Stat(podResourcesSock); err != nil {
				continue
			}
			obs, err := prClient.ListObservations(ctx)
			if err != nil {
				continue
			}
			if aw := na.AllocWatch(); aw != nil {
				aw.IngestPodResources(obs)
				// Codex P0-02: Group complete multi-GPU device slices per (PodUID, ContainerName, ResourceName)
				// instead of passing singleton device slices so multi-GPU AllocationTickets bind reliably!
				for _, set := range aw.MergedSnapshot() {
					byRes := make(map[string][]string)
					for _, ent := range set.Entries {
						byRes[ent.ResourceName] = append(byRes[ent.ResourceName], ent.DeviceUID)
					}
					for resName, devUIDs := range byRes {
						if _, berr := na.BindTicketByDevices(ctx, set.PodUID, set.Namespace, set.PodName, set.ContainerName, resName, devUIDs); berr != nil {
							log.Printf("WARNING: bind ticket (%s/%s %s %v) failed: %v", set.Namespace, set.PodName, resName, devUIDs, berr)
						}
					}
				}
			}
		}
	}
}

func renewActiveAgentSurfaces(nodeAgent *agent.NodeAgent) {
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
	if rerr := nodeAgent.RenewDRAClaimCDISpecs(time.Now().UTC()); rerr != nil {
		log.Printf("WARNING: renew DRA claim CDI specs failed: %v", rerr)
	}
}

// runPreDeleteDrain runs inside a Helm pre-delete hook BEFORE Helm tears down RBAC & VAP (E17, P2-02, P2-03, P2-05):
// deletes console Deployment first (if configured), then controller Deployment (if configured), then deletes
// DaemonSet with UID precondition, waits for all agent Pods to terminate, and detects non-zero exits!
func runPreDeleteDrain(ctx context.Context, kubeconfig, namespace, consoleDeploy, controllerDeploy, daemonSetName, podSelector string, timeout time.Duration) error {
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

	// Phase 4 (Codex P1-11c): Sequentially delete & WAIT for Console -> Controller -> Agent termination!
	waitPodsGone := func(labelSelector, component string) error {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			pods, lerr := cs.CoreV1().Pods(namespace).List(drainCtx, metav1.ListOptions{LabelSelector: labelSelector})
			if lerr != nil {
				return fmt.Errorf("list %s pods: %w", component, lerr)
			}
			if len(pods.Items) == 0 {
				return nil
			}
			select {
			case <-drainCtx.Done():
				return fmt.Errorf("timed out waiting for %d %s pod(s) to terminate: %w", len(pods.Items), component, drainCtx.Err())
			case <-t.C:
			}
		}
	}

	if consoleDeploy != "" {
		fg := metav1.DeletePropagationForeground
		if err := cs.AppsV1().Deployments(namespace).Delete(drainCtx, consoleDeploy, metav1.DeleteOptions{PropagationPolicy: &fg}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete console deployment %s/%s: %w", namespace, consoleDeploy, err)
		}
		log.Printf("pre-delete drain: deleted console deployment %s/%s; waiting for console pods to terminate...", namespace, consoleDeploy)
		if err := waitPodsGone("app.kubernetes.io/name="+consoleDeploy, "console"); err != nil {
			return err
		}
	}

	// P2-05: Quiesce & delete controller Deployment BEFORE draining agent DaemonSet so controller cannot
	// recreate ConfigMaps or fault intents while agents are shutting down!
	if controllerDeploy != "" {
		fg := metav1.DeletePropagationForeground
		if err := cs.AppsV1().Deployments(namespace).Delete(drainCtx, controllerDeploy, metav1.DeleteOptions{PropagationPolicy: &fg}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete controller deployment %s/%s: %w", namespace, controllerDeploy, err)
		}
		log.Printf("pre-delete drain: deleted controller deployment %s/%s; waiting for controller pods to terminate...", namespace, controllerDeploy)
		if err := waitPodsGone("app.kubernetes.io/name="+controllerDeploy, "controller"); err != nil {
			return err
		}
	}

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
