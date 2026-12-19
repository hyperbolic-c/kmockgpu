package kube

import (
	"context"
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// NodeMetadataClient patches and cleans up ONLY kmockgpu-managed labels/annotations on the real Kubernetes Node (P0-03).
type NodeMetadataClient struct {
	client kubernetes.Interface
}

// NewNodeMetadataClient wraps a kubernetes.Interface.
func NewNodeMetadataClient(client kubernetes.Interface) *NodeMetadataClient {
	return &NodeMetadataClient{client: client}
}

// PatchManagedMetadata merges managed labels and annotations onto the Node via JSON Merge Patch.
func (c *NodeMetadataClient) PatchManagedMetadata(ctx context.Context, nodeName string, labels, annotations map[string]string) error {
	metaPatch := make(map[string]any)
	if len(labels) > 0 {
		metaPatch["labels"] = labels
	}
	if len(annotations) > 0 {
		metaPatch["annotations"] = annotations
	}
	if len(metaPatch) == 0 {
		return nil
	}
	payload, err := json.Marshal(map[string]any{"metadata": metaPatch})
	if err != nil {
		return err
	}
	_, err = c.client.CoreV1().Nodes().Patch(ctx, nodeName, types.MergePatchType, payload, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("patch node %s metadata: %w", nodeName, err)
	}
	return nil
}

// RemoveManagedMetadata deletes ONLY the explicitly tracked kmockgpu-managed label/annotation keys using JSON Merge Patch nulls.
func (c *NodeMetadataClient) RemoveManagedMetadata(ctx context.Context, nodeName string, labelKeys, annotationKeys []string) error {
	metaPatch := make(map[string]any)
	if len(labelKeys) > 0 {
		m := make(map[string]any, len(labelKeys))
		for _, k := range labelKeys {
			m[k] = nil
		}
		metaPatch["labels"] = m
	}
	if len(annotationKeys) > 0 {
		m := make(map[string]any, len(annotationKeys))
		for _, k := range annotationKeys {
			m[k] = nil
		}
		metaPatch["annotations"] = m
	}
	if len(metaPatch) == 0 {
		return nil
	}
	payload, err := json.Marshal(map[string]any{"metadata": metaPatch})
	if err != nil {
		return err
	}
	_, err = c.client.CoreV1().Nodes().Patch(ctx, nodeName, types.MergePatchType, payload, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("remove managed metadata on node %s: %w", nodeName, err)
	}
	return nil
}
