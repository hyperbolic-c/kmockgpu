package console

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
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
	"k8s.io/apimachinery/pkg/types"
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

// LivePodIdentity holds verified live Kubernetes Pod identity fields for safe eviction (Codex P0-05).
type LivePodIdentity struct {
	UID       string
	Namespace string
	Name      string
	NodeName  string
	Phase     corev1.PodPhase
}

// Store abstracts cluster reads and declarative mutations for kmockgpu-console.
type Store interface {
	Ping(ctx context.Context) error
	ListNodes(ctx context.Context) ([]KubeNodeInfo, error)
	ListNodeStatuses(ctx context.Context) (map[string]agent.NodeStatusDoc, error)
	ListNodeOverrides(ctx context.Context) (map[string]agent.NodeOverridesDoc, error)
	ListFaultAcks(ctx context.Context) (map[string]agent.NodeFaultAckDoc, error)

	ListProfiles(ctx context.Context) ([]*v1alpha1.MockAcceleratorProfile, error)
	GetProfile(ctx context.Context, name string) (*v1alpha1.MockAcceleratorProfile, error)
	CreateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error)
	UpdateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error)
	DeleteProfile(ctx context.Context, name, expectedUID, expectedRV string) error

	ListNodePools(ctx context.Context) ([]*v1alpha1.MockNodePool, error)
	GetNodePool(ctx context.Context, name string) (*v1alpha1.MockNodePool, error)
	CreateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error)
	UpdateNodePool(ctx context.Context, pool *v1alpha1.MockNodePool) (*v1alpha1.MockNodePool, error)
	DeleteNodePool(ctx context.Context, name, expectedUID, expectedRV string) error

	ListFaultPolicies(ctx context.Context) ([]*v1alpha1.MockFaultPolicy, error)
	GetFaultPolicy(ctx context.Context, name string) (*v1alpha1.MockFaultPolicy, error)
	CreateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error)
	UpdateFaultPolicy(ctx context.Context, pol *v1alpha1.MockFaultPolicy) (*v1alpha1.MockFaultPolicy, error)
	DeleteFaultPolicy(ctx context.Context, name, expectedUID, expectedRV string) error

	UpsertDeviceOverride(ctx context.Context, nodeName string, ov state.DeviceTelemetryOverride) error
	DeleteDeviceOverride(ctx context.Context, nodeName, deviceUID string) error

	GetPod(ctx context.Context, namespace, podName string) (*LivePodIdentity, error)
	EvictPod(ctx context.Context, namespace, podName, expectedUID string) error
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

func (k *KubeStore) Ping(ctx context.Context) error {
	_, err := k.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 1})
	return err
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

// ListNodeStatuses enforces the Console trust boundary (Codex P0-06):
// derives authoritative nodeName strictly from ConfigMap name prefix, verifies target-node label/annotation
// and release identity, and rejects any status document whose JSON nodeName impersonates another node!
func (k *KubeStore) ListNodeStatuses(ctx context.Context) (map[string]agent.NodeStatusDoc, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s",
		controller.ManagedByLabelKey, "kmockgpu-agent",
		controller.FaultIntentKindLabel, controller.NodeStatusKindValue)
	list, err := k.cs.CoreV1().ConfigMaps(k.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	const prefix = "kmockgpu-node-status-"
	out := make(map[string]agent.NodeStatusDoc, len(list.Items))
	for _, cm := range list.Items {
		if !strings.HasPrefix(cm.Name, prefix) {
			continue
		}
		nodeName := strings.TrimPrefix(cm.Name, prefix)
		if nodeName == "" {
			continue
		}
		if !k.verifyTargetAndRelease(cm.Labels, cm.Annotations, nodeName) {
			continue
		}
		raw := cm.Data[controller.NodeStatusDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeStatusDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		// Reject impersonated payload where JSON nodeName disagrees with ConfigMap identity (Codex P0-06)!
		if doc.NodeName != nodeName {
			continue
		}
		if _, dup := out[nodeName]; dup {
			continue
		}
		out[nodeName] = doc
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
	const prefix = "kmockgpu-node-overrides-"
	out := make(map[string]agent.NodeOverridesDoc, len(list.Items))
	for _, cm := range list.Items {
		if !strings.HasPrefix(cm.Name, prefix) {
			continue
		}
		nodeName := strings.TrimPrefix(cm.Name, prefix)
		if nodeName == "" || !k.verifyTargetAndRelease(cm.Labels, cm.Annotations, nodeName) {
			continue
		}
		raw := cm.Data[controller.NodeOverridesDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeOverridesDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		if doc.NodeName != "" && doc.NodeName != nodeName {
			continue
		}
		out[nodeName] = doc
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
	const prefix = "kmockgpu-node-faults-"
	out := make(map[string]agent.NodeFaultAckDoc, len(list.Items))
	for _, cm := range list.Items {
		if !strings.HasPrefix(cm.Name, prefix) {
			continue
		}
		nodeName := strings.TrimPrefix(cm.Name, prefix)
		if nodeName == "" || !k.verifyTargetAndRelease(cm.Labels, cm.Annotations, nodeName) {
			continue
		}
		raw := cm.Data[controller.FaultAckDataKey]
		if raw == "" {
			continue
		}
		var doc agent.NodeFaultAckDoc
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			continue
		}
		if doc.NodeName != "" && doc.NodeName != nodeName {
			continue
		}
		out[nodeName] = doc
	}
	return out, nil
}

func (k *KubeStore) verifyTargetAndRelease(labels, annos map[string]string, nodeName string) bool {
	if targetLabel := labels[controller.TargetNodeLabelKey]; targetLabel != "" &&
		targetLabel != nodeName && targetLabel != agent.BoundedLabelValue(nodeName) {
		return false
	}
	if targetAnno := annos[controller.TargetNodeLabelKey]; targetAnno != "" && targetAnno != nodeName {
		return false
	}
	if k.releaseName != "" {
		rel := labels[controller.ReleaseNameLabelKey]
		if rel != "" && rel != k.releaseName && rel != agent.BoundedLabelValue(k.releaseName) {
			return false
		}
	}
	return true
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
			return nil, fmt.Errorf("decode MockAcceleratorProfile %s: %w", item.GetName(), err)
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

// UpdateProfile preserves server-managed metadata (finalizers, ownerReferences) and respects caller resourceVersion (Codex P1-19).
func (k *KubeStore) UpdateProfile(ctx context.Context, prof *v1alpha1.MockAcceleratorProfile) (*v1alpha1.MockAcceleratorProfile, error) {
	existing, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Get(ctx, prof.Metadata.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if prof.Metadata.ResourceVersion != "" && existing.GetResourceVersion() != "" && prof.Metadata.ResourceVersion != existing.GetResourceVersion() {
		return nil, apierrors.NewConflict(controller.GVRMockAcceleratorProfile.GroupResource(), prof.Metadata.Name,
			fmt.Errorf("stale resourceVersion %q (current %q)", prof.Metadata.ResourceVersion, existing.GetResourceVersion()))
	}
	merged, err := mergeUnstructuredSpecAndMeta(existing, prof)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Update(ctx, merged, metav1.UpdateOptions{})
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

func (k *KubeStore) DeleteProfile(ctx context.Context, name, expectedUID, expectedRV string) error {
	opts := buildDeletePreconditions(expectedUID, expectedRV)
	err := k.dyn.Resource(controller.GVRMockAcceleratorProfile).Delete(ctx, name, opts)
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
			return nil, fmt.Errorf("decode MockNodePool %s: %w", item.GetName(), err)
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
	if pool.Metadata.ResourceVersion != "" && existing.GetResourceVersion() != "" && pool.Metadata.ResourceVersion != existing.GetResourceVersion() {
		return nil, apierrors.NewConflict(controller.GVRMockNodePool.GroupResource(), pool.Metadata.Name,
			fmt.Errorf("stale resourceVersion %q (current %q)", pool.Metadata.ResourceVersion, existing.GetResourceVersion()))
	}
	merged, err := mergeUnstructuredSpecAndMeta(existing, pool)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockNodePool).Update(ctx, merged, metav1.UpdateOptions{})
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

func (k *KubeStore) DeleteNodePool(ctx context.Context, name, expectedUID, expectedRV string) error {
	opts := buildDeletePreconditions(expectedUID, expectedRV)
	err := k.dyn.Resource(controller.GVRMockNodePool).Delete(ctx, name, opts)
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
			return nil, fmt.Errorf("decode MockFaultPolicy %s: %w", item.GetName(), err)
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
	if pol.Metadata.ResourceVersion != "" && existing.GetResourceVersion() != "" && pol.Metadata.ResourceVersion != existing.GetResourceVersion() {
		return nil, apierrors.NewConflict(controller.GVRMockFaultPolicy.GroupResource(), pol.Metadata.Name,
			fmt.Errorf("stale resourceVersion %q (current %q)", pol.Metadata.ResourceVersion, existing.GetResourceVersion()))
	}
	merged, err := mergeUnstructuredSpecAndMeta(existing, pol)
	if err != nil {
		return nil, err
	}
	updated, err := k.dyn.Resource(controller.GVRMockFaultPolicy).Update(ctx, merged, metav1.UpdateOptions{})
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

func (k *KubeStore) DeleteFaultPolicy(ctx context.Context, name, expectedUID, expectedRV string) error {
	opts := buildDeletePreconditions(expectedUID, expectedRV)
	err := k.dyn.Resource(controller.GVRMockFaultPolicy).Delete(ctx, name, opts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// --- Declarative Telemetry Overrides ConfigMap (Codex P1-14) ---

func (k *KubeStore) UpsertDeviceOverride(ctx context.Context, nodeName string, ov state.DeviceTelemetryOverride) error {
	cmName := controller.NodeOverridesConfigMapName(nodeName)
	cm, err := k.cs.CoreV1().ConfigMaps(k.namespace).Get(ctx, cmName, metav1.GetOptions{})
	creating := false
	if apierrors.IsNotFound(err) {
		creating = true
		labels := map[string]string{
			controller.ManagedByLabelKey:    ConsoleManagedByValue,
			controller.FaultIntentKindLabel: controller.NodeOverridesKindValue,
			controller.TargetNodeLabelKey:   agent.BoundedLabelValue(nodeName),
		}
		if k.releaseName != "" {
			labels[controller.ReleaseNameLabelKey] = agent.BoundedLabelValue(k.releaseName)
		}
		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:        cmName,
				Namespace:   k.namespace,
				Labels:      labels,
				Annotations: map[string]string{controller.TargetNodeLabelKey: nodeName},
			},
			Data: map[string]string{},
		}
	} else if err != nil {
		return err
	} else if !k.ownsOverridesConfigMap(cm, nodeName) {
		return fmt.Errorf("refusing to mutate unmanaged overrides ConfigMap %s/%s", k.namespace, cmName)
	}

	doc := agent.NodeOverridesDoc{
		NodeName:  nodeName,
		Overrides: make(map[string]state.DeviceTelemetryOverride),
	}
	if raw := cm.Data[controller.NodeOverridesDataKey]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			return fmt.Errorf("malformed overrides.json in %s/%s: %w", k.namespace, cmName, err)
		}
		if doc.Overrides == nil {
			doc.Overrides = make(map[string]state.DeviceTelemetryOverride)
		}
	}
	ov.Source = "console"
	doc.NodeName = nodeName
	doc.Overrides[ov.DeviceUID] = ov
	doc.UpdatedAt = time.Now().UTC()

	rawDoc, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	cp := cm.DeepCopy()
	if cp.Data == nil {
		cp.Data = map[string]string{}
	}
	cp.Data[controller.NodeOverridesDataKey] = string(rawDoc)

	if creating {
		_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Create(ctx, cp, metav1.CreateOptions{})
		return err
	}
	_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Update(ctx, cp, metav1.UpdateOptions{})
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
	if !k.ownsOverridesConfigMap(cm, nodeName) {
		return fmt.Errorf("refusing to mutate unmanaged overrides ConfigMap %s/%s", k.namespace, cmName)
	}

	doc := agent.NodeOverridesDoc{
		NodeName:  nodeName,
		Overrides: make(map[string]state.DeviceTelemetryOverride),
	}
	if raw := cm.Data[controller.NodeOverridesDataKey]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			return fmt.Errorf("malformed overrides.json in %s/%s: %w", k.namespace, cmName, err)
		}
		if doc.Overrides == nil {
			doc.Overrides = make(map[string]state.DeviceTelemetryOverride)
		}
	}
	delete(doc.Overrides, deviceUID)
	doc.UpdatedAt = time.Now().UTC()

	if len(doc.Overrides) == 0 {
		delOpts := buildDeletePreconditions(string(cm.UID), cm.ResourceVersion)
		err = k.cs.CoreV1().ConfigMaps(k.namespace).Delete(ctx, cmName, delOpts)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	rawDoc, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	cp := cm.DeepCopy()
	cp.Data[controller.NodeOverridesDataKey] = string(rawDoc)
	_, err = k.cs.CoreV1().ConfigMaps(k.namespace).Update(ctx, cp, metav1.UpdateOptions{})
	return err
}

func (k *KubeStore) ownsOverridesConfigMap(cm *corev1.ConfigMap, nodeName string) bool {
	if cm == nil {
		return false
	}
	if cm.Labels[controller.ManagedByLabelKey] != ConsoleManagedByValue ||
		cm.Labels[controller.FaultIntentKindLabel] != controller.NodeOverridesKindValue {
		return false
	}
	return k.verifyTargetAndRelease(cm.Labels, cm.Annotations, nodeName)
}

func (k *KubeStore) GetPod(ctx context.Context, namespace, podName string) (*LivePodIdentity, error) {
	p, err := k.cs.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return &LivePodIdentity{
		UID:       string(p.UID),
		Namespace: p.Namespace,
		Name:      p.Name,
		NodeName:  p.Spec.NodeName,
		Phase:     p.Status.Phase,
	}, nil
}

// EvictPod executes a UID-preconditioned Pod eviction so a recreated Pod with the same name is NEVER evicted (Codex P0-05).
func (k *KubeStore) EvictPod(ctx context.Context, namespace, podName, expectedUID string) error {
	ev := &policyv1.Eviction{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: namespace},
	}
	if expectedUID != "" {
		uid := types.UID(expectedUID)
		ev.DeleteOptions = &metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid},
		}
	}
	return k.cs.PolicyV1().Evictions(namespace).Evict(ctx, ev)
}

func buildDeletePreconditions(uidStr, rv string) metav1.DeleteOptions {
	var opts metav1.DeleteOptions
	if uidStr != "" || rv != "" {
		pre := &metav1.Preconditions{}
		if uidStr != "" {
			u := types.UID(uidStr)
			pre.UID = &u
		}
		if rv != "" {
			pre.ResourceVersion = &rv
		}
		opts.Preconditions = pre
	}
	return opts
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

// encodeUnstructured preserves int64 numbers via json.Number conversion (Codex P2-03).
func encodeUnstructured(in any) (*unstructured.Unstructured, error) {
	raw, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	m, err := decodeMapPreservingInts(raw)
	if err != nil {
		return nil, err
	}
	delete(m, "status")
	obj := &unstructured.Unstructured{Object: m}
	if obj.GetAPIVersion() == "" {
		obj.SetAPIVersion(v1alpha1.APIVersion)
	}
	return obj, nil
}

// mergeUnstructuredSpecAndMeta updates spec + merged labels/annotations on an existing unstructured object
// without stripping finalizers, ownerReferences, or unmanaged metadata (Codex P1-19).
func mergeUnstructuredSpecAndMeta(existing *unstructured.Unstructured, updated any) (*unstructured.Unstructured, error) {
	encoded, err := encodeUnstructured(updated)
	if err != nil {
		return nil, err
	}
	out := existing.DeepCopy()
	if spec, ok := encoded.Object["spec"]; ok {
		out.Object["spec"] = spec
	}
	if newLabels := encoded.GetLabels(); len(newLabels) > 0 {
		merged := out.GetLabels()
		if merged == nil {
			merged = make(map[string]string, len(newLabels))
		}
		for k, v := range newLabels {
			merged[k] = v
		}
		out.SetLabels(merged)
	}
	if newAnnos := encoded.GetAnnotations(); len(newAnnos) > 0 {
		merged := out.GetAnnotations()
		if merged == nil {
			merged = make(map[string]string, len(newAnnos))
		}
		for k, v := range newAnnos {
			merged[k] = v
		}
		out.SetAnnotations(merged)
	}
	return out, nil
}

func decodeMapPreservingInts(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(m).(map[string]any), nil
}

func normalizeJSONNumbers(v any) any {
	switch tv := v.(type) {
	case json.Number:
		if i, err := tv.Int64(); err == nil {
			return i
		}
		if f, err := tv.Float64(); err == nil {
			return f
		}
		return tv.String()
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = normalizeJSONNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = normalizeJSONNumbers(val)
		}
		return out
	default:
		return v
	}
}

// RequiredGVRs returns the CRD GroupVersionResources managed by kmockgpu-console.
func RequiredGVRs() []schema.GroupVersionResource {
	return []schema.GroupVersionResource{
		controller.GVRMockAcceleratorProfile,
		controller.GVRMockNodePool,
		controller.GVRMockFaultPolicy,
	}
}
