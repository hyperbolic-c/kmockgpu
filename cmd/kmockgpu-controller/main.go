package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

func main() {
	var (
		kubeconfig    = flag.String("kubeconfig", "", "Optional kubeconfig path (defaults to in-cluster config)")
		namespace     = flag.String("namespace", "kmockgpu-system", "Target namespace for rendered per-node profile & fault ConfigMaps")
		releaseName   = flag.String("release-name", "", "Optional Helm release identifier for ConfigMap ownership fencing")
		syncPeriod    = flag.Duration("sync-period", 10*time.Second, "Reconciliation sync interval (must be > 0)")
		healthzAddr   = flag.String("healthz-addr", ":8081", "HTTP address for /healthz and /readyz probes")
		adminDir      = flag.String("admin-sock-dir", "", "Optional directory containing <nodeName>.sock admin sockets (defaults to per-node fault-intent ConfigMaps)")
		leaderElect   = flag.Bool("leader-elect", true, "Enable Kubernetes Lease leader election to prevent multi-replica races")
		leaseName     = flag.String("lease-name", "kmockgpu-controller-leader", "Lease object name for leader election")
		holderID      = flag.String("holder-id", "", "Leader election holder identity (defaults to POD_NAME or hostname)")
		cleanupOnExit = flag.Bool("cleanup-on-exit", false, "Cleanup managed fault-intent ConfigMaps on graceful shutdown")
	)
	flag.Parse()

	// P2-04: Validate flags before starting ticker/server.
	if *syncPeriod <= 0 {
		log.Fatalf("--sync-period must be > 0, got %s", *syncPeriod)
	}
	if *holderID == "" {
		*holderID = os.Getenv("POD_NAME")
	}
	if *holderID == "" {
		h, _ := os.Hostname()
		*holderID = fmt.Sprintf("%s-%d", h, os.Getpid())
	}

	cfg, err := kube.NewRESTConfig(*kubeconfig)
	if err != nil {
		log.Fatalf("load kubernetes config: %v", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Fatalf("create kubernetes clientset: %v", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		log.Fatalf("create kubernetes dynamic client: %v", err)
	}

	var (
		dispatcher   controller.FaultDispatcher
		cmDispatcher *controller.ConfigMapFaultDispatcher
	)
	if *adminDir != "" {
		dispatcher = &controller.AdminSocketFaultDispatcher{
			SocketForNode: func(nodeName string) string {
				return filepath.Join(*adminDir, nodeName+".sock")
			},
			Timeout: 5 * time.Second,
		}
	} else {
		cmDispatcher = controller.NewConfigMapFaultDispatcher(cs, *namespace, *releaseName)
		dispatcher = cmDispatcher
	}

	store := controller.NewKubeStore(cs, dyn, *releaseName)
	rec := controller.NewReconciler(store, dispatcher, *namespace)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// P2-04: Gate /readyz on actual successful CRD reconciliation health!
	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintln(w, "not ready: waiting for healthy reconciliation")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintln(w, "ready")
	})
	srv := &http.Server{Addr: *healthzAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("kmockgpu-controller listening on %s (namespace=%s, sync=%s, leaderElect=%v)",
			*healthzAddr, *namespace, *syncPeriod, *leaderElect)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("healthz server error: %v", err)
		}
	}()

	runLoop := func(runCtx context.Context) {
		runOnce := func() {
			summary, err := rec.ReconcileOnce(runCtx, time.Now().UTC())
			if err != nil {
				ready.Store(false)
				log.Printf("reconcile completed with error: %v (summary=%+v)", err, summary)
				return
			}
			ready.Store(true)
			if summary.ProfilesSynced > 0 || summary.ProfilesDeleted > 0 || summary.FaultsInjected > 0 || summary.FaultsCleared > 0 || summary.NodeConflicts > 0 {
				log.Printf("reconcile ok: %+v", summary)
			}
		}

		runOnce()
		ticker := time.NewTicker(*syncPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				runOnce()
			}
		}
	}

	if *leaderElect {
		lock := &resourcelock.LeaseLock{
			LeaseMeta: metav1.ObjectMeta{
				Name:      *leaseName,
				Namespace: *namespace,
			},
			Client: cs.CoordinationV1(),
			LockConfig: resourcelock.ResourceLockConfig{
				Identity: *holderID,
			},
		}
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   15 * time.Second,
			RenewDeadline:   10 * time.Second,
			RetryPeriod:     2 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(leadCtx context.Context) {
					log.Printf("acquired leader lease %s/%s as %s", *namespace, *leaseName, *holderID)
					runLoop(leadCtx)
				},
				OnStoppedLeading: func() {
					ready.Store(false)
					log.Printf("lost leader lease %s/%s", *namespace, *leaseName)
				},
			},
		})
	} else {
		runLoop(ctx)
	}

	log.Println("kmockgpu-controller shutting down...")
	if *cleanupOnExit && cmDispatcher != nil {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := cmDispatcher.CleanupAllFaultIntentConfigMaps(cleanCtx); err != nil {
			log.Printf("cleanup fault-intent ConfigMaps warning: %v", err)
		}
		cleanCancel()
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_ = srv.Shutdown(shutCtx)
	cancel()
}
