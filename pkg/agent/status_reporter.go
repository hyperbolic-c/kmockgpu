package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/inject"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

// AgentPhase describes the node agent's dynamic lifecycle phase reported to Console & UI (Phase 4A).
type AgentPhase string

const (
	AgentPhaseIdle      AgentPhase = "Idle"
	AgentPhaseActive    AgentPhase = "Active"
	AgentPhaseReloading AgentPhase = "Reloading"
	AgentPhaseBlocked   AgentPhase = "Blocked"
	AgentPhaseError     AgentPhase = "Error"
)

const (
	statusManagedByLabelKey  = "kmockgpu.io/managed-by"
	statusManagedByValue     = "kmockgpu-agent"
	statusResourceKindKey    = "kmockgpu.io/resource-kind"
	statusResourceKindValue  = "node-status"
	statusTargetNodeLabelKey = "kmockgpu.io/target-node"
	statusReleaseLabelKey    = "kmockgpu.io/release"
	statusDataKey            = "status.json"
	maxStatusJSONBytes       = 512 * 1024 // Codex P1-10: keep well under Kubernetes 1 MiB ConfigMap limit
)

// BoundedLabelValue guarantees any label value fits within Kubernetes' 63-character limit with a deterministic
// hash suffix when truncated (Codex P0-09, P2-08).
func BoundedLabelValue(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) <= 63 {
		return s
	}
	sum := sha256.Sum256([]byte(s))
	h := hex.EncodeToString(sum[:])[:10]
	prefix := s[:52]
	prefix = strings.TrimRight(prefix, "-_.")
	if prefix == "" {
		return "h-" + h
	}
	return prefix + "-" + h
}

// NodeStatusConfigMapName returns the deterministic namespaced ConfigMap name for nodeName status.
func NodeStatusConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-status-%s", nodeName)
}

// BlockingPodInfo identifies an active GPU Pod/container blocking a destructive profile reload or removal.
type BlockingPodInfo struct {
	PodUID        string                 `json:"podUID"`
	Namespace     string                 `json:"namespace"`
	PodName       string                 `json:"podName"`
	ContainerName string                 `json:"containerName"`
	Source        model.AllocationSource `json:"source,omitempty"`
	Devices       []string               `json:"devices,omitempty"`
}

// NodeCapabilitiesSnapshot captures node-local doctor probes & observed external plugins for Console preflight.
type NodeCapabilitiesSnapshot struct {
	RuntimeKind             string   `json:"runtimeKind"`
	ContainerdVersion       string   `json:"containerdVersion"`
	NRIAvailable            bool     `json:"nriAvailable"`
	KubeletSockAvailable    bool     `json:"kubeletSockAvailable"`
	ProcfsHookSupported     bool     `json:"procfsHookSupported"`
	HAMiSupported           bool     `json:"hamiSupported"`
	DRAEnabled              bool     `json:"draEnabled"`
	L1Supported             bool     `json:"l1Supported"`
	L2Supported             bool     `json:"l2Supported"`
	RecommendedL2Mode       string   `json:"recommendedL2Mode"`
	L2RejectReason          string   `json:"l2RejectReason,omitempty"`
	ObservedExternalPlugins []string `json:"observedExternalPlugins,omitempty"`
}

// GroupStatusSnapshot summarizes one simulated accelerator group on a node.
type GroupStatusSnapshot struct {
	Name             string                     `json:"name"`
	Vendor           model.VendorID             `json:"vendor"`
	Model            string                     `json:"model"`
	Fidelity         ownership.FidelityLevel    `json:"fidelity"`
	AllocationEngine ownership.AllocationEngine `json:"allocationEngine"`
	HAMiEnabled      bool                       `json:"hamiEnabled"`
	DRAEnabled       bool                       `json:"draEnabled"`
	Count            int                        `json:"count"`
	HealthyCount     int                        `json:"healthyCount"`
	ResourceNames    []string                   `json:"resourceNames,omitempty"`
}

// DeviceStatusSnapshot captures per-device health, quota, telemetry, and fault/override state.
type DeviceStatusSnapshot struct {
	UID                  string         `json:"uid"`
	GroupName            string         `json:"groupName"`
	Vendor               model.VendorID `json:"vendor"`
	Model                string         `json:"model"`
	SlotKey              string         `json:"slotKey"`
	LogicalIndex         int            `json:"logicalIndex"`
	EffectiveBDF         string         `json:"effectiveBDF"`
	NUMANode             int            `json:"numaNode"`
	Healthy              bool           `json:"healthy"`
	BusPresent           bool           `json:"busPresent"`
	DriverInitFailed     bool           `json:"driverInitFailed,omitempty"`
	PhysicalMemoryBytes  uint64         `json:"physicalMemoryBytes"`
	AllocatedMemoryBytes uint64         `json:"allocatedMemoryBytes"`
	AvailableMemoryBytes uint64         `json:"availableMemoryBytes"`
	ComputeBasisPoints   int64          `json:"computeBasisPoints"`
	AllocatedComputeBP   int64          `json:"allocatedComputeBP"`
	TemperatureMilliC    int64          `json:"temperatureMilliC"`
	PowerUsageMilliWatts int64          `json:"powerUsageMilliWatts"`
	ActiveFaults         []string       `json:"activeFaults,omitempty"`
	HasOverride          bool           `json:"hasOverride"`
}

// AllocationEntrySnapshot summarizes a single device allocation within a container AllocationSet.
type AllocationEntrySnapshot struct {
	Vendor             model.VendorID         `json:"vendor"`
	ResourceName       string                 `json:"resourceName"`
	DeviceUID          string                 `json:"deviceUID"`
	MemoryBytes        uint64                 `json:"memoryBytes"`
	ComputeBasisPoints int64                  `json:"computeBasisPoints"`
	Source             model.AllocationSource `json:"source,omitempty"`
}

// AllocationStatusSnapshot summarizes one active container AllocationSet on the node.
type AllocationStatusSnapshot struct {
	SetUID        string                    `json:"setUID"`
	PodUID        string                    `json:"podUID"`
	Namespace     string                    `json:"namespace"`
	PodName       string                    `json:"podName"`
	ContainerName string                    `json:"containerName"`
	Source        model.AllocationSource    `json:"source,omitempty"`
	Phase         model.AllocationPhase     `json:"phase"`
	Entries       []AllocationEntrySnapshot `json:"entries"`
}

// NodeStatusDoc is the structured status document persisted to kmockgpu-node-status-<nodeName>.
type NodeStatusDoc struct {
	SchemaVersion      string                     `json:"schemaVersion"`
	NodeName           string                     `json:"nodeName"`
	Phase              AgentPhase                 `json:"phase"`
	AgentVersion       string                     `json:"agentVersion,omitempty"`
	AgentEpoch         uint64                     `json:"agentEpoch,omitempty"`
	Revision           uint64                     `json:"revision,omitempty"`
	StatusGeneration   uint64                     `json:"statusGeneration,omitempty"`
	AppliedProfileName string                     `json:"appliedProfileName,omitempty"`
	AppliedProfileHash string                     `json:"appliedProfileHash,omitempty"`
	DesiredProfileHash string                     `json:"desiredProfileHash,omitempty"`
	BlockedReason      string                     `json:"blockedReason,omitempty"`
	BlockingPods       []BlockingPodInfo          `json:"blockingPods,omitempty"`
	LastError          string                     `json:"lastError,omitempty"`
	Truncated          bool                       `json:"truncated,omitempty"`
	UpdatedAt          time.Time                  `json:"updatedAt"`
	HeartbeatAt        time.Time                  `json:"heartbeatAt"`
	Capabilities       NodeCapabilitiesSnapshot   `json:"capabilities"`
	Groups             []GroupStatusSnapshot      `json:"groups,omitempty"`
	Devices            []DeviceStatusSnapshot     `json:"devices,omitempty"`
	Allocations        []AllocationStatusSnapshot `json:"allocations,omitempty"`
	SurfaceBoard       []SurfaceStatus            `json:"surfaceBoard,omitempty"`
}

// CapabilitiesFromDoctor converts a DoctorReport + observed external plugins into NodeCapabilitiesSnapshot.
func CapabilitiesFromDoctor(doc inject.DoctorReport, hamiSupported, draEnabled bool, external []ownership.ObservedExternalPlugin) NodeCapabilitiesSnapshot {
	snap := NodeCapabilitiesSnapshot{
		RuntimeKind:          doc.RuntimeKind,
		ContainerdVersion:    doc.ContainerdVersion,
		NRIAvailable:         doc.NRIAvailable,
		KubeletSockAvailable: doc.KubeletSockAvailable,
		ProcfsHookSupported:  doc.ProcfsHookSupported,
		HAMiSupported:        hamiSupported,
		DRAEnabled:           draEnabled,
		L1Supported:          doc.L1Supported,
		L2Supported:          doc.L2Supported,
		RecommendedL2Mode:    doc.RecommendedL2Mode,
	}
	if !doc.L2Supported && len(doc.Blockers) > 0 {
		snap.L2RejectReason = doc.Blockers[0]
	}
	if len(external) > 0 {
		seen := make(map[string]bool, len(external))
		for _, ext := range external {
			if ext.ResourceName != "" && !seen[ext.ResourceName] {
				seen[ext.ResourceName] = true
				snap.ObservedExternalPlugins = append(snap.ObservedExternalPlugins, ext.ResourceName)
			}
		}
		sort.Strings(snap.ObservedExternalPlugins)
	}
	return snap
}

// StatusReporter writes kmockgpu-node-status-<nodeName> with serialized writes, monotonic generations,
// semantic-hash throttling, byte-budget capping, and strict ownership fencing (Codex P1-09, P1-10).
type StatusReporter struct {
	mu                sync.Mutex // Serializes API writes so out-of-order reports never regress status (Codex P1-09)
	cs                kubernetes.Interface
	namespace         string
	nodeName          string
	releaseName       string
	heartbeatInterval time.Duration
	lastSemanticHash  string
	lastWriteAt       time.Time
	gen               uint64
	lastUID           types.UID
	lastRV            string
}

// NewStatusReporter constructs a throttled per-node status ConfigMap reporter.
func NewStatusReporter(cs kubernetes.Interface, namespace, nodeName, releaseName string, heartbeatInterval time.Duration) *StatusReporter {
	if namespace == "" {
		namespace = "kmockgpu-system"
	}
	if heartbeatInterval <= 0 {
		heartbeatInterval = 30 * time.Second
	}
	return &StatusReporter{
		cs:                cs,
		namespace:         namespace,
		nodeName:          nodeName,
		releaseName:       releaseName,
		heartbeatInterval: heartbeatInterval,
	}
}

// Report persists doc to kmockgpu-node-status-<nodeName>, skipping unchanged semantic updates within heartbeatInterval.
func (r *StatusReporter) Report(ctx context.Context, doc NodeStatusDoc, force bool) error {
	if r == nil || r.cs == nil || r.nodeName == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if doc.SchemaVersion == "" {
		doc.SchemaVersion = "v1alpha1"
	}
	if doc.NodeName == "" {
		doc.NodeName = r.nodeName
	}
	now := doc.HeartbeatAt
	if now.IsZero() {
		now = doc.UpdatedAt
	}
	if now.IsZero() {
		now = time.Now().UTC()
		doc.UpdatedAt = now
		doc.HeartbeatAt = now
	}

	semHash, err := semanticStatusHash(doc)
	if err != nil {
		return fmt.Errorf("hash node status: %w", err)
	}

	unchanged := !force && r.lastSemanticHash == semHash && !r.lastWriteAt.IsZero() && now.Sub(r.lastWriteAt) < r.heartbeatInterval
	if unchanged {
		return nil
	}

	r.gen++
	doc.StatusGeneration = r.gen

	raw, err := marshalBoundedStatus(doc)
	if err != nil {
		return fmt.Errorf("marshal node status: %w", err)
	}

	cmName := NodeStatusConfigMapName(r.nodeName)
	boundedNode := BoundedLabelValue(r.nodeName)
	labels := map[string]string{
		statusManagedByLabelKey:  statusManagedByValue,
		statusResourceKindKey:    statusResourceKindValue,
		statusTargetNodeLabelKey: boundedNode,
	}
	if r.releaseName != "" {
		labels[statusReleaseLabelKey] = BoundedLabelValue(r.releaseName)
	}
	annotations := map[string]string{
		statusTargetNodeLabelKey: r.nodeName,
	}

	existing, err := r.cs.CoreV1().ConfigMaps(r.namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:        cmName,
				Namespace:   r.namespace,
				Labels:      labels,
				Annotations: annotations,
			},
			Data: map[string]string{statusDataKey: string(raw)},
		}
		created, cerr := r.cs.CoreV1().ConfigMaps(r.namespace).Create(ctx, cm, metav1.CreateOptions{})
		if cerr != nil {
			return fmt.Errorf("create node status ConfigMap %s/%s: %w", r.namespace, cmName, cerr)
		}
		r.lastSemanticHash = semHash
		r.lastWriteAt = now
		r.lastUID = created.UID
		r.lastRV = created.ResourceVersion
		return nil
	}
	if err != nil {
		return fmt.Errorf("get node status ConfigMap %s/%s: %w", r.namespace, cmName, err)
	}

	if !r.ownsStatusConfigMap(existing) {
		return fmt.Errorf("refusing to overwrite unmanaged status ConfigMap %s/%s", r.namespace, cmName)
	}

	cp := existing.DeepCopy()
	if cp.Data == nil {
		cp.Data = make(map[string]string)
	}
	cp.Data[statusDataKey] = string(raw)
	updated, uerr := r.cs.CoreV1().ConfigMaps(r.namespace).Update(ctx, cp, metav1.UpdateOptions{})
	if uerr != nil {
		return fmt.Errorf("update node status ConfigMap %s/%s: %w", r.namespace, cmName, uerr)
	}

	r.lastSemanticHash = semHash
	r.lastWriteAt = now
	r.lastUID = updated.UID
	r.lastRV = updated.ResourceVersion
	return nil
}

// Delete removes this node's owned kmockgpu-node-status-<nodeName> ConfigMap using strict UID/RV preconditions (E17, Codex P1-09).
func (r *StatusReporter) Delete(ctx context.Context) error {
	if r == nil || r.cs == nil || r.nodeName == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	cmName := NodeStatusConfigMapName(r.nodeName)
	existing, err := r.cs.CoreV1().ConfigMaps(r.namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !r.ownsStatusConfigMap(existing) {
		return fmt.Errorf("refusing to delete unmanaged status ConfigMap %s/%s", r.namespace, cmName)
	}
	if r.lastUID != "" && existing.UID != "" && existing.UID != r.lastUID {
		// Another replacement agent instance created a newer status ConfigMap; do not delete it!
		return nil
	}
	var delOpts metav1.DeleteOptions
	if existing.UID != "" {
		uid := existing.UID
		rv := existing.ResourceVersion
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}
	}
	err = r.cs.CoreV1().ConfigMaps(r.namespace).Delete(ctx, cmName, delOpts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (r *StatusReporter) ownsStatusConfigMap(cm *corev1.ConfigMap) bool {
	if cm == nil {
		return false
	}
	if cm.Labels[statusManagedByLabelKey] != statusManagedByValue {
		return false
	}
	if cm.Labels[statusResourceKindKey] != statusResourceKindValue {
		return false
	}
	target := cm.Labels[statusTargetNodeLabelKey]
	if target != r.nodeName && target != BoundedLabelValue(r.nodeName) {
		return false
	}
	if r.releaseName != "" && cm.Labels[statusReleaseLabelKey] != BoundedLabelValue(r.releaseName) {
		return false
	}
	return true
}

func semanticStatusHash(doc NodeStatusDoc) (string, error) {
	// Zero timestamps & statusGeneration so semantic hash ignores wall-clock drift.
	doc.UpdatedAt = time.Time{}
	doc.HeartbeatAt = time.Time{}
	doc.StatusGeneration = 0
	raw, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// marshalBoundedStatus enforces the 512 KiB status ceiling while preserving Phase, Capabilities,
// BlockedReason, and compact BlockingPods (Codex P1-10).
func marshalBoundedStatus(doc NodeStatusDoc) ([]byte, error) {
	raw, err := json.Marshal(doc)
	if err != nil || len(raw) <= maxStatusJSONBytes {
		return raw, err
	}
	// Stage 1: Drop verbose surfaceBoard & trim device list if oversized, always preserving blockingPods & allocations summary.
	doc.Truncated = true
	doc.SurfaceBoard = nil
	if len(doc.Devices) > 256 {
		doc.Devices = doc.Devices[:256]
	}
	raw, err = json.Marshal(doc)
	if err != nil || len(raw) <= maxStatusJSONBytes {
		return raw, err
	}
	// Stage 2: Compact allocations to essential blocker identities.
	doc.Devices = nil
	if len(doc.Allocations) > 512 {
		doc.Allocations = doc.Allocations[:512]
	}
	return json.Marshal(doc)
}
