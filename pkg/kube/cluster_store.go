package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

const (
	// HAMiNodeLockAnnotation is the real Kubernetes Node annotation carrying the HAMi node mutex lock.
	HAMiNodeLockAnnotation = "hami.io/mutex.lock"
	// DefaultNodeLockTTL prevents permanently wedged locks if an Agent crashes before writing WAL.
	DefaultNodeLockTTL = 5 * time.Minute
)

// KubeClusterStore implements ledger.ClusterStore against a real Kubernetes API Server
// with a node-scoped Pod SharedIndexInformer, ResourceVersion-checked conditional Pod updates,
// and real Node Annotation mutex locking with PodUID+LockGeneration ownership verification (P0-03, P0-06, P0-08).
type KubeClusterStore struct {
	client       kubernetes.Interface
	nodeName     string
	lockTTL      time.Duration
	factory      informers.SharedInformerFactory
	podInformer  cache.SharedIndexInformer
	onPodDeleted func(podUID string)

	mu         sync.RWMutex
	lockGenSeq uint64
	deletedUID map[string]*ledger.PodState // Short-lived tombstone cache for fast same-name recreation detection (P0-T03)
}

// NewKubeClusterStore creates a real K8s API + Pod Informer ClusterStore scoped to nodeName.
func NewKubeClusterStore(client kubernetes.Interface, nodeName string, onPodDeleted func(podUID string)) *KubeClusterStore {
	factory := informers.NewSharedInformerFactoryWithOptions(
		client,
		30*time.Second,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", nodeName).String()
		}),
	)
	podInf := factory.Core().V1().Pods().Informer()

	s := &KubeClusterStore{
		client:       client,
		nodeName:     nodeName,
		lockTTL:      DefaultNodeLockTTL,
		factory:      factory,
		podInformer:  podInf,
		onPodDeleted: onPodDeleted,
		deletedUID:   make(map[string]*ledger.PodState),
	}

	_, _ = podInf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		DeleteFunc: func(obj any) {
			pod, ok := extractPod(obj)
			if !ok {
				return
			}
			ps := corePodToState(pod)
			ps.Deleted = true
			s.mu.Lock()
			s.deletedUID[ps.UID] = ps
			s.mu.Unlock()
			if s.onPodDeleted != nil {
				s.onPodDeleted(ps.UID)
			}
		},
	})

	return s
}

// Start starts the Pod Informer and blocks until initial cache sync completes (P0-03).
func (s *KubeClusterStore) Start(ctx context.Context) error {
	s.factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), s.podInformer.HasSynced) {
		return errors.New("timed out waiting for Pod informer cache sync")
	}
	return nil
}

func (s *KubeClusterStore) GetPod(podUID string) (*ledger.PodState, bool) {
	for _, obj := range s.podInformer.GetStore().List() {
		if p, ok := obj.(*corev1.Pod); ok && string(p.UID) == podUID {
			return corePodToState(p), true
		}
	}
	s.mu.RLock()
	del, ok := s.deletedUID[podUID]
	s.mu.RUnlock()
	if ok {
		return del.Clone(), true
	}
	return nil, false
}

func (s *KubeClusterStore) ListPendingPods(nodeName string) []*ledger.PodState {
	var out []*ledger.PodState
	for _, obj := range s.podInformer.GetStore().List() {
		p, ok := obj.(*corev1.Pod)
		if !ok || p.Spec.NodeName != nodeName || p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase == corev1.PodPending || p.Status.Phase == "" {
			out = append(out, corePodToState(p))
		}
	}
	return out
}

func (s *KubeClusterStore) ListAllPodsOnNode(nodeName string) []*ledger.PodState {
	var out []*ledger.PodState
	seen := make(map[string]bool)
	for _, obj := range s.podInformer.GetStore().List() {
		p, ok := obj.(*corev1.Pod)
		if !ok || p.Spec.NodeName != nodeName {
			continue
		}
		ps := corePodToState(p)
		seen[ps.UID] = true
		out = append(out, ps)
	}
	s.mu.RLock()
	for uid, del := range s.deletedUID {
		if !seen[uid] && del.NodeName == nodeName {
			out = append(out, del.Clone())
		}
	}
	s.mu.RUnlock()
	return out
}

// PatchPodAnnotations performs an optimistic ResourceVersion-checked update on the Pod's annotations (P0-06).
func (s *KubeClusterStore) PatchPodAnnotations(podUID string, set map[string]string, remove []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var target *corev1.Pod
	for _, obj := range s.podInformer.GetStore().List() {
		if p, ok := obj.(*corev1.Pod); ok && string(p.UID) == podUID {
			target = p.DeepCopy()
			break
		}
	}
	if target == nil {
		return fmt.Errorf("pod %q not found in informer cache", podUID)
	}

	// Fetch fresh Pod with current ResourceVersion so concurrent annotation updates trigger 409 Conflict instead of silent overwrite!
	fresh, err := s.client.CoreV1().Pods(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get pod %s/%s: %w", target.Namespace, target.Name, err)
	}
	if string(fresh.UID) != podUID {
		return fmt.Errorf("pod UID mismatch on %s/%s: expected %s, got %s", target.Namespace, target.Name, podUID, fresh.UID)
	}
	if fresh.Annotations == nil {
		fresh.Annotations = make(map[string]string)
	}
	for k, v := range set {
		fresh.Annotations[k] = v
	}
	for _, k := range remove {
		delete(fresh.Annotations, k)
	}
	if _, err := s.client.CoreV1().Pods(fresh.Namespace).Update(ctx, fresh, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("conditional update pod %s/%s annotations (rv=%s): %w", fresh.Namespace, fresh.Name, fresh.ResourceVersion, err)
	}
	return nil
}

// AcquireNodeLock atomically writes hami.io/mutex.lock on the Node using ResourceVersion optimistic concurrency (P0-06, P0-08).
func (s *KubeClusterStore) AcquireNodeLock(nodeName, podUID string) (ledger.NodeLock, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	node, err := s.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return ledger.NodeLock{}, fmt.Errorf("get node %s for lock: %w", nodeName, err)
	}
	now := time.Now().UTC()
	if raw, exists := node.Annotations[HAMiNodeLockAnnotation]; exists && raw != "" {
		var existing ledger.NodeLock
		if uerr := json.Unmarshal([]byte(raw), &existing); uerr == nil {
			if now.Sub(existing.AcquiredAt) < s.lockTTL {
				return ledger.NodeLock{}, fmt.Errorf("node %s locked by pod %s (gen=%d)", nodeName, existing.PodUID, existing.LockGeneration)
			}
			// Stale expired lock: advance generation past it!
			s.mu.Lock()
			if existing.LockGeneration >= s.lockGenSeq {
				s.lockGenSeq = existing.LockGeneration
			}
			s.mu.Unlock()
		}
	}

	s.mu.Lock()
	s.lockGenSeq++
	gen := s.lockGenSeq
	s.mu.Unlock()

	lock := ledger.NodeLock{
		NodeName:       nodeName,
		PodUID:         podUID,
		LockGeneration: gen,
		AcquiredAt:     now,
	}
	rawLock, _ := json.Marshal(lock)
	updated := node.DeepCopy()
	if updated.Annotations == nil {
		updated.Annotations = make(map[string]string)
	}
	updated.Annotations[HAMiNodeLockAnnotation] = string(rawLock)
	if _, err := s.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return ledger.NodeLock{}, fmt.Errorf("acquire node lock on %s (rv=%s): %w", nodeName, node.ResourceVersion, err)
	}
	return lock, nil
}

// ReleaseNodeLock verifies PodUID + LockGeneration on the live Node annotation before releasing (P0-08).
func (s *KubeClusterStore) ReleaseNodeLock(lock ledger.NodeLock) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	node, err := s.client.CoreV1().Nodes().Get(ctx, lock.NodeName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get node %s for unlock: %w", lock.NodeName, err)
	}
	raw, exists := node.Annotations[HAMiNodeLockAnnotation]
	if !exists || raw == "" {
		return nil
	}
	var existing ledger.NodeLock
	if err := json.Unmarshal([]byte(raw), &existing); err != nil {
		return fmt.Errorf("parse existing node lock: %w", err)
	}
	if existing.PodUID != lock.PodUID || existing.LockGeneration != lock.LockGeneration {
		return fmt.Errorf("node lock ownership mismatch on %s: held by (%s, gen=%d), caller=(%s, gen=%d)",
			lock.NodeName, existing.PodUID, existing.LockGeneration, lock.PodUID, lock.LockGeneration)
	}

	updated := node.DeepCopy()
	delete(updated.Annotations, HAMiNodeLockAnnotation)
	if _, err := s.client.CoreV1().Nodes().Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("release node lock on %s: %w", lock.NodeName, err)
	}
	return nil
}

func (s *KubeClusterStore) GetNodeLock(nodeName string) (*ledger.NodeLock, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	node, err := s.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return nil, false
	}
	raw, exists := node.Annotations[HAMiNodeLockAnnotation]
	if !exists || raw == "" {
		return nil, false
	}
	var lock ledger.NodeLock
	if err := json.Unmarshal([]byte(raw), &lock); err != nil {
		return nil, false
	}
	return &lock, true
}

func extractPod(obj any) (*corev1.Pod, bool) {
	if p, ok := obj.(*corev1.Pod); ok {
		return p, true
	}
	if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if p, ok := tomb.Obj.(*corev1.Pod); ok {
			return p, true
		}
	}
	return nil, false
}

func corePodToState(p *corev1.Pod) *ledger.PodState {
	annos := make(map[string]string, len(p.Annotations))
	for k, v := range p.Annotations {
		annos[k] = v
	}
	ready := make(map[string]bool, len(p.Status.ContainerStatuses))
	for _, cs := range p.Status.ContainerStatuses {
		ready[cs.Name] = cs.Ready
	}
	return &ledger.PodState{
		UID:            string(p.UID),
		Namespace:      p.Namespace,
		Name:           p.Name,
		NodeName:       p.Spec.NodeName,
		Phase:          string(p.Status.Phase),
		Deleted:        p.DeletionTimestamp != nil,
		ContainerReady: ready,
		Annotations:    annos,
		CreatedAt:      p.CreationTimestamp.Time,
	}
}
