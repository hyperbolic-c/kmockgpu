package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/ledger"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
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
		UpdateFunc: func(oldObj, newObj any) {
			oldPod, ok1 := extractPod(oldObj)
			newPod, ok2 := extractPod(newObj)
			if !ok1 || !ok2 {
				return
			}
			wasTerminal := oldPod.Status.Phase == corev1.PodSucceeded || oldPod.Status.Phase == corev1.PodFailed
			isTerminal := newPod.Status.Phase == corev1.PodSucceeded || newPod.Status.Phase == corev1.PodFailed
			if !wasTerminal && isTerminal && s.onPodDeleted != nil {
				s.onPodDeleted(string(newPod.UID))
			}
		},
		DeleteFunc: func(obj any) {
			pod, ok := extractPod(obj)
			if !ok {
				return
			}
			ps := corePodToState(pod)
			ps.Deleted = true
			s.mu.Lock()
			if len(s.deletedUID) >= 2048 {
				// P2-04: Evict stale tombstones to keep memory strictly bounded.
				for k := range s.deletedUID {
					delete(s.deletedUID, k)
					if len(s.deletedUID) < 1536 {
						break
					}
				}
			}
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
	// P0-01: When upstream HAMi v2.11.1 holds a named node lock (timestamp,ns,pod),
	// fetch that exact Pod directly from API server first so informer cache lag never hides it!
	if lock, held := s.GetNodeLock(nodeName); held && lock.ExternalSchedulerLock && lock.OwnerNamespace != "" && lock.OwnerPodName != "" && s.client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		p, err := s.client.CoreV1().Pods(lock.OwnerNamespace).Get(ctx, lock.OwnerPodName, metav1.GetOptions{})
		cancel()
		if err == nil && p != nil && p.Spec.NodeName == nodeName && p.DeletionTimestamp == nil && (p.Status.Phase == corev1.PodPending || p.Status.Phase == "") {
			return []*ledger.PodState{corePodToState(p)}
		}
	}

	var out []*ledger.PodState
	hasHAMiPending := false
	for _, obj := range s.podInformer.GetStore().List() {
		p, ok := obj.(*corev1.Pod)
		if !ok || p.Spec.NodeName != nodeName || p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase == corev1.PodPending || p.Status.Phase == "" {
			ps := corePodToState(p)
			out = append(out, ps)
			for k := range ps.Annotations {
				if strings.Contains(k, "devices-to-allocate") {
					hasHAMiPending = true
					break
				}
			}
		}
	}
	// Fallback to direct node-scoped API list when informer cache lags right after scheduler Bind().
	if !hasHAMiPending && s.client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		list, err := s.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
		})
		if err == nil {
			out = out[:0]
			for i := range list.Items {
				p := &list.Items[i]
				if p.DeletionTimestamp != nil {
					continue
				}
				if p.Status.Phase == corev1.PodPending || p.Status.Phase == "" {
					out = append(out, corePodToState(p))
				}
			}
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

// ResolvePodUID implements ledger.PodUIDResolver against the live node-scoped Pod Informer.
func (s *KubeClusterStore) ResolvePodUID(namespace, podName string) (string, bool) {
	for _, obj := range s.podInformer.GetStore().List() {
		p, ok := obj.(*corev1.Pod)
		if !ok || p.Namespace != namespace || p.Name != podName || p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		return string(p.UID), true
	}
	return "", false
}

// ResolvePodCreatedAt implements ledger.PodCreationResolver for E08 same-name Pod protection (P1-14).
func (s *KubeClusterStore) ResolvePodCreatedAt(podUID string) (time.Time, bool) {
	for _, obj := range s.podInformer.GetStore().List() {
		p, ok := obj.(*corev1.Pod)
		if ok && string(p.UID) == podUID {
			return p.CreationTimestamp.Time, true
		}
	}
	return time.Time{}, false
}

// jsonPatchOp models a single RFC 6902 JSON Patch operation used with K8s PATCH verb (P0-06).
type jsonPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

func escapeJSONPointer(token string) string {
	r := strings.NewReplacer("~", "~0", "/", "~1")
	return r.Replace(token)
}

// PatchPodAnnotations performs an optimistic ResourceVersion+UID-checked RFC 6902 JSON Patch
// using ONLY the least-privilege `patch` RBAC verb (P0-06: never calls Update/PUT!).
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
	if target == nil && s.client != nil {
		list, lerr := s.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			FieldSelector: fields.OneTermEqualSelector("spec.nodeName", s.nodeName).String(),
		})
		if lerr == nil {
			for i := range list.Items {
				if string(list.Items[i].UID) == podUID {
					target = list.Items[i].DeepCopy()
					break
				}
			}
		}
	}
	if target == nil {
		return fmt.Errorf("pod %q not found on node %s", podUID, s.nodeName)
	}

	// Fetch fresh Pod with current ResourceVersion so concurrent annotation updates fail atomically via JSON Patch `test`!
	fresh, err := s.client.CoreV1().Pods(target.Namespace).Get(ctx, target.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get pod %s/%s: %w", target.Namespace, target.Name, err)
	}
	if string(fresh.UID) != podUID {
		return fmt.Errorf("pod UID mismatch on %s/%s: expected %s, got %s", target.Namespace, target.Name, podUID, fresh.UID)
	}

	ops := []jsonPatchOp{
		{Op: "test", Path: "/metadata/uid", Value: podUID},
	}
	if fresh.ResourceVersion != "" {
		ops = append(ops, jsonPatchOp{Op: "test", Path: "/metadata/resourceVersion", Value: fresh.ResourceVersion})
	}
	precondCount := len(ops)
	if len(fresh.Annotations) == 0 && len(set) > 0 {
		ops = append(ops, jsonPatchOp{Op: "add", Path: "/metadata/annotations", Value: map[string]string{}})
	}
	for k, v := range set {
		op := "add"
		if fresh.Annotations != nil {
			if _, exists := fresh.Annotations[k]; exists {
				op = "replace"
			}
		}
		ops = append(ops, jsonPatchOp{
			Op:    op,
			Path:  "/metadata/annotations/" + escapeJSONPointer(k),
			Value: v,
		})
	}
	for _, k := range remove {
		if fresh.Annotations != nil {
			if _, exists := fresh.Annotations[k]; exists {
				ops = append(ops, jsonPatchOp{
					Op:   "remove",
					Path: "/metadata/annotations/" + escapeJSONPointer(k),
				})
			}
		}
	}
	if len(ops) == precondCount {
		return nil
	}
	payload, err := json.Marshal(ops)
	if err != nil {
		return err
	}
	if _, err := s.client.CoreV1().Pods(fresh.Namespace).Patch(ctx, fresh.Name, types.JSONPatchType, payload, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("conditional json-patch pod %s/%s annotations (rv=%s): %w", fresh.Namespace, fresh.Name, fresh.ResourceVersion, err)
	}
	return nil
}

// parseHAMiNodeLock decodes either kmockgpu's internal JSON NodeLock OR upstream HAMi v2.11.1's
// scheduler-owned lock format: "<RFC3339-timestamp>,<namespace>,<podName>" (or "<RFC3339-timestamp>").
// Rejects malformed values fail-closed (Codex P0-01).
func parseHAMiNodeLock(nodeName, raw string) (ledger.NodeLock, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ledger.NodeLock{}, false
	}
	if strings.HasPrefix(trimmed, "{") {
		var internal ledger.NodeLock
		if err := json.Unmarshal([]byte(trimmed), &internal); err == nil && internal.PodUID != "" && internal.LockGeneration > 0 {
			internal.RawValue = raw
			return internal, true
		}
		return ledger.NodeLock{}, false
	}
	parts := strings.Split(trimmed, ",")
	if len(parts) != 1 && len(parts) != 3 {
		return ledger.NodeLock{}, false
	}
	ts, err := time.Parse(time.RFC3339, strings.TrimSpace(parts[0]))
	if err != nil {
		return ledger.NodeLock{}, false
	}
	lock := ledger.NodeLock{
		NodeName:              nodeName,
		AcquiredAt:            ts.UTC(),
		RawValue:              raw,
		ExternalSchedulerLock: true,
		LockGeneration:        1,
	}
	if len(parts) == 3 {
		ns := strings.TrimSpace(parts[1])
		name := strings.TrimSpace(parts[2])
		if ns == "" || name == "" {
			return ledger.NodeLock{}, false
		}
		lock.OwnerNamespace = ns
		lock.OwnerPodName = name
	}
	return lock, true
}

// AcquireNodeLock respects upstream HAMi v2.11.1 scheduler-owned locks (`<RFC3339>,<ns>,<podName>`)
// without overwriting them with private JSON, verifies exact Pod ownership, and falls back to
// generation-fenced internal JSON locking only when no external scheduler lock is held (Codex P0-01).
func (s *KubeClusterStore) AcquireNodeLock(nodeName, podUID string) (ledger.NodeLock, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	node, err := s.client.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return ledger.NodeLock{}, fmt.Errorf("get node %s for lock: %w", nodeName, err)
	}
	now := time.Now().UTC()
	hadLock := false
	if raw, exists := node.Annotations[HAMiNodeLockAnnotation]; exists && raw != "" {
		hadLock = true
		existing, ok := parseHAMiNodeLock(nodeName, raw)
		if !ok {
			return ledger.NodeLock{}, fmt.Errorf("node %s has malformed %s annotation (fail-closed)", nodeName, HAMiNodeLockAnnotation)
		}
		if existing.ExternalSchedulerLock {
			// Upstream HAMi v2.11.1 lock: verify it belongs to THIS podUID and adopt verbatim!
			if existing.OwnerNamespace != "" && existing.OwnerPodName != "" {
				p, perr := s.client.CoreV1().Pods(existing.OwnerNamespace).Get(ctx, existing.OwnerPodName, metav1.GetOptions{})
				if perr != nil {
					if now.Sub(existing.AcquiredAt) < s.lockTTL {
						return ledger.NodeLock{}, fmt.Errorf("node %s locked by scheduler pod %s/%s (lookup failed: %w)", nodeName, existing.OwnerNamespace, existing.OwnerPodName, perr)
					}
				} else if string(p.UID) == podUID {
					existing.PodUID = podUID
					return existing, nil
				} else if now.Sub(existing.AcquiredAt) < s.lockTTL {
					return ledger.NodeLock{}, fmt.Errorf("node %s locked by scheduler for pod %s/%s (uid=%s), caller=%s",
						nodeName, existing.OwnerNamespace, existing.OwnerPodName, p.UID, podUID)
				}
			} else if now.Sub(existing.AcquiredAt) < s.lockTTL {
				// Legacy timestamp-only scheduler lock: adopt verbatim for active allocation!
				existing.PodUID = podUID
				return existing, nil
			}
		} else {
			if now.Sub(existing.AcquiredAt) < s.lockTTL {
				return ledger.NodeLock{}, fmt.Errorf("node %s locked by pod %s (gen=%d)", nodeName, existing.PodUID, existing.LockGeneration)
			}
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
	lock.RawValue = string(rawLock)

	var ops []jsonPatchOp
	if node.ResourceVersion != "" {
		ops = append(ops, jsonPatchOp{Op: "test", Path: "/metadata/resourceVersion", Value: node.ResourceVersion})
	}
	if len(node.Annotations) == 0 {
		ops = append(ops, jsonPatchOp{Op: "add", Path: "/metadata/annotations", Value: map[string]string{}})
	}
	op := "add"
	if hadLock {
		op = "replace"
	}
	ops = append(ops, jsonPatchOp{
		Op:    op,
		Path:  "/metadata/annotations/" + escapeJSONPointer(HAMiNodeLockAnnotation),
		Value: string(rawLock),
	})
	payload, err := json.Marshal(ops)
	if err != nil {
		return ledger.NodeLock{}, err
	}
	if _, err := s.client.CoreV1().Nodes().Patch(ctx, nodeName, types.JSONPatchType, payload, metav1.PatchOptions{}); err != nil {
		return ledger.NodeLock{}, fmt.Errorf("acquire node lock via json-patch on %s (rv=%s): %w", nodeName, node.ResourceVersion, err)
	}
	return lock, nil
}

// ReleaseNodeLock verifies exact lock ownership (upstream HAMi RawValue OR internal PodUID+LockGeneration)
// and removes hami.io/mutex.lock via conditional RFC 6902 JSON Patch (`patch` verb only, P0-01/P0-06/P0-08).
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
	if lock.ExternalSchedulerLock {
		if lock.RawValue == "" || raw != lock.RawValue {
			return fmt.Errorf("external scheduler node lock mismatch on %s: current=%q expected=%q", lock.NodeName, raw, lock.RawValue)
		}
	} else {
		existing, ok := parseHAMiNodeLock(lock.NodeName, raw)
		if !ok || existing.ExternalSchedulerLock {
			return fmt.Errorf("node lock format mismatch on %s (cannot release external/malformed lock as internal)", lock.NodeName)
		}
		if existing.PodUID != lock.PodUID || existing.LockGeneration != lock.LockGeneration {
			return fmt.Errorf("node lock ownership mismatch on %s: held by (%s, gen=%d), caller=(%s, gen=%d)",
				lock.NodeName, existing.PodUID, existing.LockGeneration, lock.PodUID, lock.LockGeneration)
		}
	}

	lockPath := "/metadata/annotations/" + escapeJSONPointer(HAMiNodeLockAnnotation)
	var ops []jsonPatchOp
	if node.ResourceVersion != "" {
		ops = append(ops, jsonPatchOp{Op: "test", Path: "/metadata/resourceVersion", Value: node.ResourceVersion})
	}
	ops = append(ops,
		jsonPatchOp{Op: "test", Path: lockPath, Value: raw},
		jsonPatchOp{Op: "remove", Path: lockPath},
	)
	payload, err := json.Marshal(ops)
	if err != nil {
		return err
	}
	if _, err := s.client.CoreV1().Nodes().Patch(ctx, lock.NodeName, types.JSONPatchType, payload, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("release node lock via json-patch on %s: %w", lock.NodeName, err)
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
	lock, ok := parseHAMiNodeLock(nodeName, raw)
	if !ok {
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
	names := make([]string, 0, len(p.Spec.Containers))
	limits := make(map[string]map[string]string, len(p.Spec.Containers))
	for _, c := range p.Spec.Containers {
		names = append(names, c.Name)
		if len(c.Resources.Limits) > 0 {
			m := make(map[string]string, len(c.Resources.Limits))
			for rk, rv := range c.Resources.Limits {
				m[string(rk)] = rv.String()
			}
			limits[c.Name] = m
		}
	}
	sa := p.Spec.ServiceAccountName
	if sa == "" {
		sa = p.Spec.DeprecatedServiceAccount
	}
	return &ledger.PodState{
		UID:             string(p.UID),
		ResourceVersion: p.ResourceVersion,
		Namespace:       p.Namespace,
		Name:            p.Name,
		NodeName:        p.Spec.NodeName,
		ServiceAccount:  sa,
		Phase:           string(p.Status.Phase),
		Deleted:         p.DeletionTimestamp != nil,
		ContainerNames:  names,
		ContainerLimits: limits,
		ContainerReady:  ready,
		Annotations:     annos,
		CreatedAt:       p.CreationTimestamp.Time,
	}
}
