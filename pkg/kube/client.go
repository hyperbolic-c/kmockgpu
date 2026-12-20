package kube

import (
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// NewRESTConfig builds a Kubernetes rest.Config using kubeconfig (if provided) or in-cluster ServiceAccount config.
func NewRESTConfig(kubeconfigPath string) (*rest.Config, error) {
	var (
		cfg *rest.Config
		err error
	)
	if kubeconfigPath != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("build kubernetes rest config: %w", err)
	}
	return cfg, nil
}

// NewClientset builds a real Kubernetes Clientset using kubeconfig (if provided) or in-cluster ServiceAccount config (P0-03).
func NewClientset(kubeconfigPath string) (kubernetes.Interface, error) {
	cfg, err := NewRESTConfig(kubeconfigPath)
	if err != nil {
		return nil, err
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes clientset: %w", err)
	}
	return cs, nil
}
