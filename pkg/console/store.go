package console

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/agent"
	"github.com/hyperbolic-c/kmockgpu/pkg/controller"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

const (
	ConsoleManagedByValue = "kmockgpu-console"
	BindingModeLabelKey   = "kmockgpu.io/binding-mode"
	BindingModePerNode    = "per-node"
)

// KubeNodeInfo is a concise summary of a Kubernetes Node object.
type KubeNodeInfo struct {
	Name           string            `json:"name"`
	Labels         map[string]string `json:"labels"`
	Ready          bool              `json:"ready"`
	KubeletVersion string            `json:"kubeletVersion,omitempty"`
	OSImage        string            `json:"osImage,omitempty"`
	Capacity       map[string]string `json:"capacity,omitempty"`
	Allocatable    map[string]string `json:"allocatable,omitempty"`
	CreatedAt      time.Time         `json:"createdAt,omitempty"`
}

// Store abstracts cluster reads and declarative mutations for kmockgpu-console.
type Store interface {
	ListNodes(ctx context.Context) ([]KubeNodeInfo, error)
	ListNodeStatuses(ctx context.Context) (map[string]agent.NodeStatusDoc, error)
	ListNodeOverrides(ctx context.Context) (map[string]agent.NodeOverridesDoc, error)
	ListFaultAcks(ctx context.Context) (map[string]agent.NodeFaultAckDoc, error)

	ListProfiles(ctx context.Context) ([]*v1alpha1.MockAcceleratorProfile, error)
	GetProfile(ctx context.Context, name string) (*v1alpha1.MockAcceleratorProfile, error)
	CreateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error)
	UpdateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error)
	DeleteProfile(ctx context.Context, name string) error

	ListNodePools(ctx context.Context) ([]*v1alpha1.MockNodePool, error)
	GetNodePool(ctx context.Context, name string) (*v1alpha1.MockNodePool, error)
	CreateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error)
	UpdateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error)
	DeleteNodePool(ctx context.Context, name string) error

	ListFaultPolicies(ctx context.Context) ([]*v1alpha1.MockFaultPolicy, error)
	GetFaultPolicy(ctx context.Context, name string) (*v1alpha1.MockFaultPolicy, error)
	CreateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error)
	UpdateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error)
	DeleteFaultPolicy(ctx context.Context, name string) error

	UpsertDeviceOverride(ctx context.Context, nodeName string, ov state.DeviceTelemetryOverride) error
	DeleteDeviceOverride(ctx context.Context, nodeName, deviceUID string) error

	EvictPod(ctx context.Context, namespace, podName string) error
}

// KubeStore implements Store using client-go + dynamic client against Kubernetes API Server.
type KubeStore struct {
	cs          kubernetes.Interface
	dyn         dynamic.Interface
	namespace   string
	releaseName string
}

// NewKubeStore constructs a Kubernetes-backed Console store.
func NewKubeStore(cs kubernetes.Interface, dyn dynamic.Interface, namespace, releaseName string) *KubeStore {
	if namespace == "" {
		namespace = "kmockgpu-system"
	}
	return &KubeStore{
		cs:          cs,
		dyn:         dyn,
		namespace:   namespace,
		releaseName: releaseName,
	}
}

func (k *KubeStore) ListNodes(ctx context.Context) ([]KubeNodeInfo, error) {
	list, err := k.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]KubeNodeInfo, 0, len(list.Items))
	for _, n := range list.Items {
		ready := false
		for _, cond := range n.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
				ready = true
				break
			}
		}
		capMap := make(map[string]string, len(n.Status.Capacity))
		for rk, q := range n.Status.Capacity {
			capMap[string(rk)] = q.String()
		}
		allocMap := make(map[string]string, len(n.Status.Allocatable))
		for rk, q := range n.Status.Allocatable {
			allocMap[string(rk)] = q.String()
		}
		labels := make(map[string]string, len(n.Labels))
		for lk, lv := range n.Labels {
			labels[lk] = lv
		}
		out = append(out, KubeNodeInfo{
			Name:           n.Name,
			Labels:         labels,
			Ready:          ready,
			KubeletVersion: n.Status.NodeInfo.KubeletVersion,
			OSImage:        n.Status.NodeInfo.OSImage,
			Capacity:       capMap,
			Allocatable:    allocMap,
			CreatedAt:      n.CreationTimestamp.Time,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (k *KubeStore) ListNodeStatuses(ctx context.Context) (map[string]agent.NodeStatusDoc, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s",
		controller.ManagedByLabelKey, "kmockgpu-agent",
		controller.FaultIntentKindLabel, controller.NodeStatusKindValue)
	list, err := k.cs.CoreV1().ConfigMaps(k.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := make(map[string]agent.NodeStatusDoc, len(list.Items))
	for _, cm := range list.Items {
		raw := cm.Data[controller.NodeStatusDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeStatusDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		nodeName := doc.NodeName
		if nodeName == "" {
			nodeName = cm.Labels[controller.TargetNodeLabelKey]
		}
		if nodeName != "" {
			out[nodeName] = doc
		}
	}
	return out, nil
}

func (k *KubeStore) ListNodeOverrides(ctx context.Context) (map[string]agent.NodeOverridesDoc, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s",
		controller.ManagedByLabelKey, ConsoleManagedByValue,
		controller.FaultIntentKindLabel, controller.NodeOverridesKindValue)
	list, err := k.cs.CoreV1().ConfigMaps(k.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := make(map[string]agent.NodeOverridesDoc, len(list.Items))
	for _, cm := range list.Items {
		raw := cm.Data[controller.NodeOverridesDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeOverridesDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		nodeName := doc.NodeName
		if nodeName == "" {
			nodeName = cm.Labels[controller.TargetNodeLabelKey]
		}
		if nodeName != "" {
			out[nodeName] = doc
		}
	}
	return out, nil
}

func (k *KubeStore) ListFaultAcks(ctx context.Context) (map[string]agent.NodeFaultAckDoc, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s",
		controller.ManagedByLabelKey, controller.ManagedByValue,
		controller.FaultIntentKindLabel, controller.FaultIntentKindValue)
	list, err := k.cs.CoreV1().ConfigMaps(k.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := make(map[string]agent.NodeFaultAckDoc, len(list.Items))
	for _, cm := range list.Items {
		raw := cm.Data[controller.FaultAckDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeFaultAckDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		nodeName := doc.NodeName
		if nodeName == "" {
			nodeName = cm.Labels[controller.TargetNodeLabelKey]
		}
		if nodeName != "" {
			out[nodeName] = doc
		}
	}
	return out, nil
}

// --- MockAcceleratorProfile CRUD ---

func (k *KubeStore) ListProfiles(ctx context.Context) ([]*v1alpha1.MockAcceleratorProfile, error) {
	list, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockAcceleratorProfile, 0, len(list.Items))
	for _, item := range list.Items {
		var p v1alpha1.MockAcceleratorProfile
		if err := decodeUnstructured(item, &p); err != nil {
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.ApplyDefaults()
		out = append(out, &p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Metadata.Name < out[j].Metadata.Name })
	return out, nil
}

func (k *KubeStore) GetProfile(ctx context.Context, name string) (*v1alpha1.MockAcceleratorProfile, error) {
	item, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	var p v1alpha1.MockAcceleratorProfile
	if err := decodeUnstructured(*item, &p); err != nil {
		return nil, err
	}
	p.Metadata.UID = string(item.GetUID())
	p.Metadata.ResourceVersion = item.GetResourceVersion()
	p.ApplyDefaults()
	return &p, nil
}

func (k *KubeStore) CreateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error) {
	obj, err := encodeUnstructured(prof)
	if err != nil {
		return nil, err
	}
	created, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockAcceleratorProfile
	if err := decodeUnstructured(*created, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(created.GetUID())
	out.Metadata.ResourceVersion = created.GetResourceVersion()
	return &out, nil
}

func (k *KubeStore) UpdateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error) {
	existing, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Get(ctx, prof.Metadata.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	prof.Metadata.ResourceVersion = existing.GetResourceVersion()
	obj, err := encodeUnstructured(prof)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Update(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockAcceleratorProfile
	if err := decodeUnstructured(*updated, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(updated.GetUID())
	out.Metadata.ResourceVersion = updated.GetResourceVersion()
	return &out, nil
}

func (k *KubeStore) DeleteProfile(ctx context.Context, name string) error {
	err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// --- MockNodePool CRUD ---

func (k *KubeStore) ListNodePools(ctx context.Context) ([]*v1alpha1.MockNodePool, error) {
	list, err := k.dyn.Resource(controller.GVRMockNodePool).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockNodePool, 0, len(list.Items))
	for _, item := range list.Items {
		var p v1alpha1.MockNodePool
		if err := decodeUnstructured(item, &p); err != nil {
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.Generation = item.GetGeneration()
		out = append(out, &p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Metadata.Name < out[j].Metadata.Name })
	return out, nil
}

func (k *KubeStore) GetNodePool(ctx context.Context, name string) (*v1alpha1.MockNodePool, error) {
	item, err := k.dyn.Resource(controller.GVRMockNodePool).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	var p v1alpha1.MockNodePool
	if err := decodeUnstructured(*item, &p); err != nil {
		return nil, err
	}
	p.Metadata.UID = string(item.GetUID())
	p.Metadata.ResourceVersion = item.GetResourceVersion()
	p.Generation = item.GetGeneration()
	return &p, nil
}

func (k *KubeStore) CreateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error) {
	obj, err := encodeUnstructured(pool)
	if err != nil {
		return nil, err
	}
	created, err := k.dyn.Resource(controller.GVRMockNodePool).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockNodePool
	if err := decodeUnstructured(*created, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(created.GetUID())
	out.Metadata.ResourceVersion = created.GetResourceVersion()
	out.Generation = created.GetGeneration()
	return &out, nil
}

func (k *KubeStore) UpdateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error) {
	existing, err := k.dyn.Resource(controller.GVRMockNodePool).Get(ctx, pool.Metadata.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	pool.Metadata.ResourceVersion = existing.GetResourceVersion()
	obj, err := encodeUnstructured(pool)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockNodePool).Update(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockNodePool
	if err := decodeUnstructured(*updated, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(updated.GetUID())
	out.Metadata.ResourceVersion = updated.GetResourceVersion()
	out.Generation = updated.GetGeneration()
	return &out, nil
}

func (k *KubeStore) DeleteNodePool(ctx context.Context, name string) error {
	err := k.dyn.Resource(controller.GVRMockNodePool).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// --- MockFaultPolicy CRUD ---

func (k *KubeStore) ListFaultPolicies(ctx context.Context) ([]*v1alpha1.MockFaultPolicy, error) {
	list, err := k.dyn.Resource(controller.GVRMockFaultPolicy).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockFaultPolicy, 0, len(list.Items))
	for _, item := range list.Items {
		var p v1alpha1.MockFaultPolicy
		if err := decodeUnstructured(item, &p); err != nil {
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.Generation = item.GetGeneration()
		p.ApplyDefaults()
		out = append(out, &p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Metadata.Name < out[j].Metadata.Name })
	return out, nil
}

func (k *KubeStore) GetFaultPolicy(ctx context.Context, name string) (*v1alpha1.MockFaultPolicy, error) {
	item, err := k.dyn.Resource(controller.GVRMockFaultPolicy).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	var p v1alpha1.MockFaultPolicy
	if err := decodeUnstructured(*item, &p); err != nil {
		return nil, err
	}
	p.Metadata.UID = string(item.GetUID())
	p.Metadata.ResourceVersion = item.GetResourceVersion()
	p.Generation = item.GetGeneration()
	p.ApplyDefaults()
	return &p, nil
}

func (k *KubeStore) CreateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error) {
	obj, err := encodeUnstructured(pol)
	if err != nil {
		return nil, err
	}
	created, err := k.dyn.Resource(controller.GVRMockFaultPolicy).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockFaultPolicy
	if err := decodeUnstructured(*created, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(created.GetUID())
	out.Metadata.ResourceVersion = created.GetResourceVersion()
	out.Generation = created.GetGeneration()
	return &out, nil
}

func (k *KubeStore) UpdateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error) {
	existing, err := k.dyn.Resource(controller.GVRMockFaultPolicy).Get(ctx, pol.Metadata.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	pol.Metadata.ResourceVersion = existing.GetResourceVersion()
	obj, err := encodeUnstructured(pol)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockFaultPolicy).Update(ctx, obj, metav1.UpdateOptions{})
	if err != nil {
		return nil, err
	}
	var out v1alpha1.MockFaultPolicy
	if err := decodeUnstructured(*updated, &out); err != nil {
		return nil, err
	}
	out.Metadata.UID = string(updated.GetUID())
	out.Metadata.ResourceVersion = updated.GetResourceVersion()
	out.Generation = updated.GetGeneration()
	return &out, nil
}

func (k *KubeStore) DeleteFaultPolicy(ctx context.Context, name string) error {
	err := k.dyn.Resource(controller.GVRMockFaultPolicy).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// --- Declarative Telemetry Overrides ConfigMap ---

func (k *KubeStore) UpsertDeviceOverride(ctx context.Context, nodeName string, ov state.DeviceTelemetryOverride) error {
	cmName := controller.NodeOverridesConfigMapName(nodeName)
	cm, err := k.cs.CoreV1().ConfigMaps(k.namespace).Get(ctx, cmName, metav1.GetOptions{})
	creating := false
	if apierrors.IsNotFound(err) {
		creating = true
		labels := map[string]string{
			controller.ManagedByLabelKey:    ConsoleManagedByValue,
			controller.FaultIntentKindLabel: controller.NodeOverridesKindValue,
			controller.TargetNodeLabelKey:   nodeName,
		}
		if k.releaseName != "" {
			labels[controller.ReleaseNameLabelKey] = k.releaseName
		}
		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: k.namespace,
				Labels:    labels,
			},
			Data: map[string]string{},
		}
	} else if err != nil {
		return err
	} else if cm.Labels[controller.ManagedByLabelKey] != ConsoleManagedByValue ||
		cm.Labels[controller.FaultIntentKindLabel] != controller.NodeOverridesKindValue {
		return fmt.Errorf("refusing to mutate unmanaged overrides ConfigMap %s/%s", k.namespace, cmName)
	}

	doc := agent.NodeOverridesDoc{
		NodeName:  nodeName,
		Overrides: make(map[string]state.DeviceTelemetryOverride),
	}
	if raw := cm.Data[controller.NodeOverridesDataKey]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &doc)
		if doc.Overrides == nil {
			doc.Overrides = make(map[string]state.DeviceTelemetryOverride)
		}
	}
	doc.Overrides[ov.DeviceUID] = ov
	doc.UpdatedAt = time.Now().UTC()

	rawDoc, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[controller.NodeOverridesDataKey] = string(rawDoc)

	if creating {
		_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Create(ctx, cm, metav1.CreateOptions{})
		return err
	}
	_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (k *KubeStore) DeleteDeviceOverride(ctx context.Context, nodeName, deviceUID string) error {
	cmName := controller.NodeOverridesConfigMapName(nodeName)
	cm, err := k.cs.CoreV1().ConfigMaps(k.namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if cm.Labels[controller.ManagedByLabelKey] != ConsoleManagedByValue ||
		cm.Labels[controller.FaultIntentKindLabel] != controller.NodeOverridesKindValue {
		return fmt.Errorf("refusing to mutate unmanaged overrides ConfigMap %s/%s", k.namespace, cmName)
	}

	doc := agent.NodeOverridesDoc{
		NodeName:  nodeName,
		Overrides: make(map[string]state.DeviceTelemetryOverride),
	}
	if raw := cm.Data[controller.NodeOverridesDataKey]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &doc)
		if doc.Overrides == nil {
			doc.Overrides = make(map[string]state.DeviceTelemetryOverride)
		}
	}
	delete(doc.Overrides, deviceUID)
	doc.UpdatedAt = time.Now().UTC()

	if len(doc.Overrides) == 0 {
		err = k.cs.CoreV1().ConfigMaps(k.namespace).Delete(ctx, cmName, metav1.DeleteOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	rawDoc, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	cm.Data[controller.NodeOverridesDataKey] = string(rawDoc)
	_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (k *KubeStore) EvictPod(ctx context.Context, namespace, podName string) error {
	return k.cs.PolicyV1().Evictions(namespace).Evict(ctx, &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: namespace},
	})
}

func decodeUnstructured(item unstructured.Unstructured, out any) error {
	clean := map[string]any{
		"apiVersion": item.GetAPIVersion(),
		"kind":       item.GetKind(),
		"metadata": map[string]any{
			"name":        item.GetName(),
			"namespace":   item.GetNamespace(),
			"labels":      item.GetLabels(),
			"annotations": item.GetAnnotations(),
		},
	}
	if spec, ok := item.Object["spec"]; ok {
		clean["spec"] = spec
	}
	if st, ok := item.Object["status"]; ok {
		clean["status"] = st
	}
	raw, err := json.Marshal(clean)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	return dec.Decode(out)
}

func encodeUnstructured(in any) (*unstructured.Unstructured, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	// Do not send status on Spec create/update.
	delete(m, "status")
	// Ensure gvk is properly set.
	obj := &unstructured.Unstructured{Object: m}
	if obj.GetAPIVersion() == "" {
		obj.SetAPIVersion(v1alpha1.APIVersion)
	}
	return obj, nil
}

// RequiredGVRs returns the CRD GroupVersionResources managed by kmockgpu-console.
func RequiredGVRs() []schema.GroupVersionResource {
	return []schema.GroupVersionResource{
		controller.GVRMockAcceleratorProfile,
		controller.GVRMockNodePool,
		controller.GVRMockFaultPolicy,
	}
}
