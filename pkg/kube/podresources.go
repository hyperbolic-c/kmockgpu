package kube

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"
)

// PodResourcesClient queries kubelet's real PodResources v1 gRPC endpoint (P0-03).
type PodResourcesClient struct {
	SockPath string
	Timeout  time.Duration
}

// ListObservations queries kubelet PodResources v1 and returns raw AllocationObservations (which lack PodUID!).
func (c *PodResourcesClient) ListObservations(ctx context.Context) ([]ledger.AllocationObservation, error) {
	if c.SockPath == "" {
		return nil, fmt.Errorf("podresources socket path is empty")
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := grpc.NewClient(
		"unix://"+c.SockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial podresources %s: %w", c.SockPath, err)
	}
	defer func() { _ = conn.Close() }()

	client := podresourcesv1.NewPodResourcesListerClient(conn)
	resp, err := client.List(callCtx, &podresourcesv1.ListPodResourcesRequest{})
	if err != nil {
		return nil, fmt.Errorf("podresources List: %w", err)
	}

	now := time.Now().UTC()
	var out []ledger.AllocationObservation
	for _, pod := range resp.PodResources {
		for _, ctr := range pod.Containers {
			for _, dev := range ctr.Devices {
				out = append(out, ledger.AllocationObservation{
					Namespace:     pod.Namespace,
					PodName:       pod.Name,
					ContainerName: ctr.Name,
					ResourceName:  dev.ResourceName,
					DeviceIDs:     append([]string(nil), dev.DeviceIds...),
					Source:        model.AllocationSourcePodResources,
					ObservedAt:    now,
				})
			}
		}
	}
	return out, nil
}

// DiscoverExternalPlugins scans the kubelet device-plugins directory AND live Node.Status.Capacity
// to detect observable external device plugins on the node before kmockgpu publishes (P1-02).
func DiscoverExternalPlugins(ctx context.Context, dpDir string, client kubernetes.Interface, nodeName string, kmockManagedResources map[string]bool) []ownership.ObservedExternalPlugin {
	var found []ownership.ObservedExternalPlugin
	seen := make(map[string]bool)

	// 1. Scan well-known external plugin sockets in dpDir (excluding kubelet.sock and kmockgpu-*.sock).
	knownSocketResources := map[string]string{
		"nvidia-gpu.sock": "nvidia.com/gpu",
		"nvidia.sock":     "nvidia.com/gpu",
		"vgpu.sock":       "nvidia.com/gpu",
	}
	if dpDir != "" {
		if entries, err := os.ReadDir(dpDir); err == nil {
			for _, e := range entries {
				name := e.Name()
				if !strings.HasSuffix(name, ".sock") || name == "kubelet.sock" || strings.HasPrefix(name, "kmockgpu-") {
					continue
				}
				if resName, ok := knownSocketResources[name]; ok && !seen[resName] {
					seen[resName] = true
					found = append(found, ownership.ObservedExternalPlugin{
						ResourceName: resName,
						SocketName:   name,
						Source:       "device-plugin-socket:" + name,
					})
				}
			}
		}
	}

	// 2. Inspect Node.Status.Capacity for accelerator extended resources published by non-kmockgpu plugins.
	if client != nil && nodeName != "" {
		if node, err := client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{}); err == nil {
			for resName, qty := range node.Status.Capacity {
				rn := string(resName)
				if qty.Value() <= 0 || seen[rn] || kmockManagedResources[rn] {
					continue
				}
				if isAcceleratorResource(rn) {
					seen[rn] = true
					found = append(found, ownership.ObservedExternalPlugin{
						ResourceName: rn,
						Source:       "node-status-capacity",
					})
				}
			}
		}
	}

	return found
}

func isAcceleratorResource(name string) bool {
	prefixes := []string{"nvidia.com/", "huawei.com/", "metax-tech.com/", "kunlunxin.com/", "baidu.com/"}
	for _, p := range prefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}
