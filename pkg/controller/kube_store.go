package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

var (
	GVRMockAcceleratorProfile = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "mockacceleratorprofiles"}
	GVRMockNodePool           = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "mocknodepools"}
	GVRMockFaultPolicy        = schema.GroupVersionResource{Group: v1alpha1.GroupName, Version: v1alpha1.Version, Resource: "mockfaultpolicies"}
)

// KubeStore implements Store against a real Kubernetes API Server via client-go + dynamic client,
// enforcing per-object decode isolation (P1-06), ownership verification + UID/RV delete preconditions (P0-05),
// and UID/Generation status update fencing (P1-07).
type KubeStore struct {
	cs          kubernetes.Interface
	dyn         dynamic.Interface
	releaseName string
}

func NewKubeStore(cs kubernetes.Interface, dyn dynamic.Interface, releaseName string) *KubeStore {
	return &KubeStore{cs: cs, dyn: dyn, releaseName: releaseName}
}

func (k *KubeStore) ListNodes(ctx context.Context) ([]NodeRecord, error) {
	list, err := k.cs.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]NodeRecord, 0, len(list.Items))
	for _, n := range list.Items {
		out = append(out, NodeRecord{Name: n.Name, Labels: n.Labels})
	}
	return out, nil
}

func (k *KubeStore) ListProfiles(ctx context.Context) ([]*v1alpha1.MockAcceleratorProfile, error) {
	list, err := k.dyn.Resource(GVRMockAcceleratorProfile).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockAcceleratorProfile, 0, len(list.Items))
	var decodeErrs []error
	for _, item := range list.Items {
		var p v1alpha1.MockAcceleratorProfile
		if err := decodeUnstructuredStrict(item, &p); err != nil {
			// P1-06: Isolate per-object decode failure so one malformed CRD cannot halt the cluster!
			decodeErrs = append(decodeErrs, fmt.Errorf("decode MockAcceleratorProfile %s: %w", item.GetName(), err))
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.ApplyDefaults()
		out = append(out, &p)
	}
	if len(decodeErrs) > 0 {
		return out, &PartialListError{Errs: decodeErrs}
	}
	return out, nil
}

func (k *KubeStore) ListNodePools(ctx context.Context) ([]*v1alpha1.MockNodePool, error) {
	list, err := k.dyn.Resource(GVRMockNodePool).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockNodePool, 0, len(list.Items))
	var decodeErrs []error
	for _, item := range list.Items {
		var p v1alpha1.MockNodePool
		if err := decodeUnstructuredStrict(item, &p); err != nil {
			decodeErrs = append(decodeErrs, fmt.Errorf("decode MockNodePool %s: %w", item.GetName(), err))
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.Generation = item.GetGeneration()
		out = append(out, &p)
	}
	if len(decodeErrs) > 0 {
		return out, &PartialListError{Errs: decodeErrs}
	}
	return out, nil
}

func (k *KubeStore) ListFaultPolicies(ctx context.Context) ([]*v1alpha1.MockFaultPolicy, error) {
	list, err := k.dyn.Resource(GVRMockFaultPolicy).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*v1alpha1.MockFaultPolicy, 0, len(list.Items))
	var decodeErrs []error
	for _, item := range list.Items {
		var p v1alpha1.MockFaultPolicy
		if err := decodeUnstructuredStrict(item, &p); err != nil {
			decodeErrs = append(decodeErrs, fmt.Errorf("decode MockFaultPolicy %s: %w", item.GetName(), err))
			continue
		}
		p.Metadata.UID = string(item.GetUID())
		p.Metadata.ResourceVersion = item.GetResourceVersion()
		p.Generation = item.GetGeneration()
		p.ApplyDefaults()
		out = append(out, &p)
	}
	if len(decodeErrs) > 0 {
		return out, &PartialListError{Errs: decodeErrs}
	}
	return out, nil
}

func (k *KubeStore) UpsertNodeProfileConfigMap(ctx context.Context, namespace, nodeName, poolName, poolUID string, prof *v1alpha1.MockNodeProfile) error {
	raw, err := yaml.Marshal(prof)
	if err != nil {
		return fmt.Errorf("marshal rendered profile: %w", err)
	}
	sum := sha256.Sum256(raw)
	profileHash := "sha256:" + hex.EncodeToString(sum[:])
	sourceProfile := ""
	if prof != nil {
		if prof.Metadata.Labels != nil && prof.Metadata.Labels["kmockgpu.io/profile"] != "" {
			sourceProfile = prof.Metadata.Labels["kmockgpu.io/profile"]
		} else {
			sourceProfile = prof.Metadata.Name
		}
	}

	cmName := NodeProfileConfigMapName(nodeName)
	boundedPool := boundedLabelValue(poolName)
	boundedNode := boundedLabelValue(nodeName)
	labels := map[string]string{
		ManagedByLabelKey:    ManagedByValue,
		FaultIntentKindLabel: ProfileKindValue,
		NodePoolLabelKey:     boundedPool,
		TargetNodeLabelKey:   boundedNode,
	}
	if poolUID != "" {
		labels[NodePoolUIDLabelKey] = boundedLabelValue(poolUID)
	}
	if k.releaseName != "" {
		labels[ReleaseNameLabelKey] = boundedLabelValue(k.releaseName)
	}
	annotations := map[string]string{
		ProfileHashAnnotationKey:   profileHash,
		SourcePoolAnnotationKey:    poolName,
		SourceProfileAnnotationKey: sourceProfile,
		TargetNodeLabelKey:         nodeName,
	}

	existing, err := k.cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:        cmName,
				Namespace:   namespace,
				Labels:      labels,
				Annotations: annotations,
			},
			Data: map[string]string{"profile.yaml": string(raw)},
		}
		_, err = k.cs.CoreV1().ConfigMaps(namespace).Create(ctx, cm, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}

	// P0-05: Refuse to adopt or overwrite an unmanaged / foreign-release ConfigMap!
	if !k.ownsProfileConfigMap(existing) {
		return fmt.Errorf("refusing to overwrite unmanaged ConfigMap %s/%s (missing %s=%s ownership)",
			namespace, cmName, ManagedByLabelKey, ManagedByValue)
	}

	// Skip no-op update when rendered profile, labels & provenance annotations already match (avoids continuous write load! Codex P2-08).
	if existing.Data["profile.yaml"] == string(raw) &&
		existing.Labels[NodePoolLabelKey] == boundedPool &&
		existing.Labels[TargetNodeLabelKey] == boundedNode &&
		existing.Labels[NodePoolUIDLabelKey] == boundedLabelValue(poolUID) &&
		existing.Annotations[ProfileHashAnnotationKey] == profileHash &&
		existing.Annotations[SourcePoolAnnotationKey] == poolName &&
		existing.Annotations[SourceProfileAnnotationKey] == sourceProfile &&
		existing.Annotations[TargetNodeLabelKey] == nodeName {
		return nil
	}

	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	for lk, lv := range labels {
		existing.Labels[lk] = lv
	}
	if existing.Annotations == nil {
		existing.Annotations = make(map[string]string)
	}
	for ak, av := range annotations {
		existing.Annotations[ak] = av
	}
	if existing.Data == nil {
		existing.Data = make(map[string]string)
	}
	existing.Data["profile.yaml"] = string(raw)
	_, err = k.cs.CoreV1().ConfigMaps(namespace).Update(ctx, existing, metav1.UpdateOptions{})
	return err
}

func (k *KubeStore) DeleteNodeProfileConfigMap(ctx context.Context, namespace string, rec ManagedConfigMapRecord) error {
	cmName := rec.Name
	if cmName == "" {
		cmName = NodeProfileConfigMapName(rec.NodeName)
	}
	// P0-05: Re-verify current object ownership & delete with strict UID + ResourceVersion preconditions!
	cur, err := k.cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !k.ownsProfileConfigMap(cur) || (cur.Labels[TargetNodeLabelKey] != rec.NodeName && cur.Labels[TargetNodeLabelKey] != boundedLabelValue(rec.NodeName)) {
		return fmt.Errorf("refusing to delete unmanaged or mismatched ConfigMap %s/%s", namespace, cmName)
	}
	if rec.UID != "" && string(cur.UID) != rec.UID {
		return fmt.Errorf("refusing to delete replaced ConfigMap %s/%s (uid changed)", namespace, cmName)
	}
	uid := types.UID(cur.UID)
	rv := cur.ResourceVersion
	err = k.cs.CoreV1().ConfigMaps(namespace).Delete(ctx, cmName, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (k *KubeStore) ListManagedProfileConfigMaps(ctx context.Context, namespace string) (map[string]ManagedConfigMapRecord, error) {
	sel := fmt.Sprintf("%s=%s,%s=%s", ManagedByLabelKey, ManagedByValue, FaultIntentKindLabel, ProfileKindValue)
	if k.releaseName != "" {
		sel += fmt.Sprintf(",%s=%s", ReleaseNameLabelKey, k.releaseName)
	}
	list, err := k.cs.CoreV1().ConfigMaps(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := make(map[string]ManagedConfigMapRecord, len(list.Items))
	for _, cm := range list.Items {
		target := cm.Annotations[TargetNodeLabelKey]
		if target == "" {
			target = cm.Labels[TargetNodeLabelKey]
		}
		if target != "" {
			poolName := cm.Annotations[SourcePoolAnnotationKey]
			if poolName == "" {
				poolName = cm.Labels[NodePoolLabelKey]
			}
			out[target] = ManagedConfigMapRecord{
				Name:            cm.Name,
				NodeName:        target,
				PoolName:        poolName,
				PoolUID:         cm.Labels[NodePoolUIDLabelKey],
				UID:             string(cm.UID),
				ResourceVersion: cm.ResourceVersion,
			}
		}
	}
	return out, nil
}

func (k *KubeStore) UpdateNodePoolStatus(ctx context.Context, pool *v1alpha1.MockNodePool, status v1alpha1.MockNodePoolStatus) error {
	return k.updateCRDStatus(ctx, GVRMockNodePool, pool.Metadata.Name, pool.Metadata.UID, pool.Generation, status)
}

func (k *KubeStore) UpdateFaultPolicyStatus(ctx context.Context, pol *v1alpha1.MockFaultPolicy, status v1alpha1.MockFaultPolicyStatus) error {
	return k.updateCRDStatus(ctx, GVRMockFaultPolicy, pol.Metadata.Name, pol.Metadata.UID, pol.Generation, status)
}

func (k *KubeStore) LoadCheckpoint(ctx context.Context, namespace string) (*ControllerCheckpoint, error) {
	cm, err := k.cs.CoreV1().ConfigMaps(namespace).Get(ctx, CheckpointConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	raw := cm.Data["checkpoint.json"]
	if raw == "" {
		return nil, nil
	}
	var cp ControllerCheckpoint
	if err := json.Unmarshal([]byte(raw), &cp); err != nil {
		return nil, fmt.Errorf("parse controller checkpoint: %w", err)
	}
	return &cp, nil
}

func (k *KubeStore) SaveCheckpoint(ctx context.Context, namespace string, cp *ControllerCheckpoint) error {
	if cp == nil {
		return nil
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	cm, err := k.cs.CoreV1().ConfigMaps(namespace).Get(ctx, CheckpointConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		labels := map[string]string{
			ManagedByLabelKey:    ManagedByValue,
			FaultIntentKindLabel: "checkpoint",
		}
		if k.releaseName != "" {
			labels[ReleaseNameLabelKey] = k.releaseName
		}
		_, err = k.cs.CoreV1().ConfigMaps(namespace).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: CheckpointConfigMap, Namespace: namespace, Labels: labels},
			Data:       map[string]string{"checkpoint.json": string(raw)},
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if cm.Data["checkpoint.json"] == string(raw) {
		return nil
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data["checkpoint.json"] = string(raw)
	_, err = k.cs.CoreV1().ConfigMaps(namespace).Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

func (k *KubeStore) ownsProfileConfigMap(cm *corev1.ConfigMap) bool {
	if cm == nil || cm.Labels[ManagedByLabelKey] != ManagedByValue {
		return false
	}
	if cm.Labels[FaultIntentKindLabel] != ProfileKindValue {
		return false
	}
	if k.releaseName != "" && cm.Labels[ReleaseNameLabelKey] != k.releaseName {
		return false
	}
	return true
}

func (k *KubeStore) updateCRDStatus(ctx context.Context, gvr schema.GroupVersionResource, name, expectedUID string, expectedGen int64, status any) error {
	obj, err := k.dyn.Resource(gvr).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	// P1-07: Reject stale status updates if object UID or Generation changed since list snapshot!
	if expectedUID != "" && string(obj.GetUID()) != expectedUID {
		return fmt.Errorf("stale status update for %s: UID changed (%s -> %s)", name, expectedUID, obj.GetUID())
	}
	if expectedGen > 0 && obj.GetGeneration() != expectedGen {
		return fmt.Errorf("stale status update for %s: generation changed (%d -> %d)", name, expectedGen, obj.GetGeneration())
	}
	raw, err := json.Marshal(status)
	if err != nil {
		return err
	}
	var statusMap map[string]any
	if err := json.Unmarshal(raw, &statusMap); err != nil {
		return err
	}
	if err := unstructured.SetNestedMap(obj.Object, statusMap, "status"); err != nil {
		return err
	}
	_, err = k.dyn.Resource(gvr).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
	return err
}

// decodeUnstructuredStrict strips Kubernetes server-managed metadata fields before decoding
// the CRD body with DisallowUnknownFields on spec to catch misspelled fields (Codex P1-05, P1-06).
func boundedLabelValue(raw string) string {
	if len(raw) <= 63 {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	h := hex.EncodeToString(sum[:])[:10]
	prefix := raw[:52]
	for len(prefix) > 0 && (prefix[len(prefix)-1] == '-' || prefix[len(prefix)-1] == '_' || prefix[len(prefix)-1] == '.') {
		prefix = prefix[:len(prefix)-1]
	}
	return prefix + "-" + h
}

func decodeUnstructuredStrict(item unstructured.Unstructured, out any) error {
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
	dec.DisallowUnknownFields()
	return dec.Decode(out)
}
