package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/console"
	"github.com/hyperbolic-c/kmockgpu/pkg/console/ui"
	"github.com/hyperbolic-c/kmockgpu/pkg/kube"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

func main() {
	var (
		kubeconfig       = flag.String("kubeconfig", "", "Optional kubeconfig path (defaults to in-cluster config)")
		namespace        = flag.String("namespace", "kmockgpu-system", "Namespace containing kmockgpu ConfigMaps")
		releaseName      = flag.String("release-name", "", "Optional Helm release name for ConfigMap ownership fencing")
		clusterName      = flag.String("cluster-name", "default", "Display name of the Kubernetes cluster in the Web UI")
		listenAddr       = flag.String("listen-addr", ":8080", "HTTP listen address for Console API & embedded UI")
		authMode         = flag.String("auth-mode", "token", "Authentication mode: token | none")
		authToken        = flag.String("auth-token", "", "Access token for --auth-mode=token (defaults to KMOCKGPU_CONSOLE_TOKEN env)")
		authTokenFile    = flag.String("auth-token-file", "", "Optional file containing access token for --auth-mode=token")
		cookieSigningKey = flag.String("cookie-signing-key", "", "Shared HMAC signing key for multi-replica session cookies (defaults to KMOCKGPU_COOKIE_SIGNING_KEY env)")
		allowAnonymous   = flag.Bool("insecure-allow-anonymous", false, "Explicitly permit anonymous access when --auth-mode=none")
		secureCookie     = flag.Bool("secure-cookie", false, "Set Secure attribute on session cookies (enable behind HTTPS/Ingress TLS)")
		allowPodDrain    = flag.Bool("allow-pod-drain", false, "Enable POST /api/v1/nodes/{name}/drain-mock-pods eviction API")
		statusStaleAfter = flag.Duration("status-stale-after", console.DefaultStatusStaleThreshold, "Duration after which an agent without heartbeat is considered Offline")
		uiMode           = flag.String("ui-mode", "embedded", "UI serving mode: embedded | disabled")
		version          = flag.String("version", "v0.2.0", "Reported Console version")
	)
	flag.Parse()

	token := strings.TrimSpace(*authToken)
	if token == "" && *authTokenFile != "" {
		raw, err := os.ReadFile(*authTokenFile)
		if err != nil {
			log.Fatalf("read --auth-token-file %s: %v", *authTokenFile, err)
		}
		token = strings.TrimSpace(string(raw))
	}
	if token == "" {
		token = strings.TrimSpace(os.Getenv("KMOCKGPU_CONSOLE_TOKEN"))
	}
	cookieKey := strings.TrimSpace(*cookieSigningKey)
	if cookieKey == "" {
		cookieKey = strings.TrimSpace(os.Getenv("KMOCKGPU_COOKIE_SIGNING_KEY"))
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

	store := console.NewKubeStore(cs, dyn, *namespace, *releaseName)
	srv, err := console.NewServer(console.Config{
		Store:                store,
		Namespace:            *namespace,
		ClusterName:          *clusterName,
		AuthMode:             console.AuthMode(*authMode),
		AuthToken:            token,
		CookieSigningKey:     cookieKey,
		AllowAnonymous:       *allowAnonymous,
		SecureCookie:         *secureCookie,
		AllowPodDrain:        *allowPodDrain,
		StatusStaleThreshold: *statusStaleAfter,
		UIMode:               ui.Mode(*uiMode),
		Version:              *version,
	})
	if err != nil {
		log.Fatalf("initialize kmockgpu-console: %v", err)
	}

	httpSrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("kmockgpu-console listening on %s (namespace=%s, authMode=%s, uiMode=%s, allowPodDrain=%v)",
			*listenAddr, *namespace, *authMode, *uiMode, *allowPodDrain)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("console server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("kmockgpu-console shutting down...")
	// Close active SSE streams before HTTP shutdown so graceful drain completes promptly (Codex P2-05).
	srv.Close()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
