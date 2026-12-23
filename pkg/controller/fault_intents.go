package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	FaultIntentDataKey         = "intents.json"
	FaultAckDataKey            = "acks.json"
	FaultIntentKindLabel       = "kmockgpu.io/resource-kind"
	FaultIntentKindValue       = "fault-intents"
	ProfileKindValue           = "node-profile"
	NodeStatusKindValue        = "node-status"
	NodeOverridesKindValue     = "node-overrides"
	NodeStatusDataKey          = "status.json"
	NodeOverridesDataKey       = "overrides.json"
	CheckpointConfigMap        = "kmockgpu-controller-checkpoint"
	ReleaseNameLabelKey        = "kmockgpu.io/release"
	NodePoolUIDLabelKey        = "kmockgpu.io/node-pool-uid"
	ProfileHashAnnotationKey   = "kmockgpu.io/profile-hash"
	SourcePoolAnnotationKey    = "kmockgpu.io/source-pool"
	SourceProfileAnnotationKey = "kmockgpu.io/source-profile"
)

// NodeFaultConfigMapName returns the deterministic namespaced ConfigMap storing desired fault intents
// and agent acknowledgements for nodeName (Codex P0-02: replaces single-value Node annotation!).
func NodeFaultConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-faults-%s", nodeName)
}

// NodeStatusConfigMapName returns the deterministic namespaced ConfigMap where kmockgpu-agent reports
// live node capabilities, phase, devices, allocations, and blocking reasons (Phase 4A).
func NodeStatusConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-status-%s", nodeName)
}

// NodeOverridesConfigMapName returns the deterministic namespaced ConfigMap where kmockgpu-console
// declares per-device telemetry overrides for nodeName (Phase 4A).
func NodeOverridesConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-overrides-%s", nodeName)
}

// FaultIntentEntry represents one desired fault on a specific device owned by one or more policies.
type FaultIntentEntry struct {
	DeviceUID   string          `json:"deviceUID"`
	FaultType   fault.FaultType `json:"faultType"`
	Owners      []string        `json:"owners,omitempty"`
	RequestedAt time.Time       `json:"requestedAt"`
}

// FaultIntentAck records the agent's confirmed application or clearance of a desired fault intent.
type FaultIntentAck struct {
	DeviceUID  string          `json:"deviceUID"`
	FaultType  fault.FaultType `json:"faultType"`
	AgentEpoch uint64          `json:"agentEpoch"`
	FaultID    string          `json:"faultID,omitempty"`
	Sequence   uint64          `json:"sequence"`
	Active     bool            `json:"active"`
	UpdatedAt  time.Time       `json:"updatedAt"`
}

// FaultIntentKey builds a deterministic map key for (deviceUID, faultType).
func FaultIntentKey(deviceUID string, ft fault.FaultType) string {
	return deviceUID + "|" + string(ft)
}

// NodeFaultDoc is the complete desired-fault set for a node, persisted atomically so multiple
// faults on the same node never overwrite each other (Codex P0-02).
type NodeFaultDoc struct {
	NodeName  string                      `json:"nodeName"`
	UpdatedAt time.Time                   `json:"updatedAt"`
	Intents   map[string]FaultIntentEntry `json:"intents"`
}

// NodeFaultAckDoc is written by kmockgpu-agent to acknowledge confirmed fault state.
type NodeFaultAckDoc struct {
	NodeName   string                    `json:"nodeName"`
	AgentEpoch uint64                    `json:"agentEpoch"`
	UpdatedAt  time.Time                 `json:"updatedAt"`
	Acks       map[string]FaultIntentAck `json:"acks"`
}

// ConfigMapFaultDispatcher implements FaultDispatcher using per-node namespaced ConfigMaps
// (`kmockgpu-node-faults-<nodeName>`), preserving ALL concurrent device intents on a node and
// returning real agent-acknowledged FaultEvent sequences when available (Codex P0-02 & P1-10).
type ConfigMapFaultDispatcher struct {
	cs          kubernetes.Interface
	namespace   string
	releaseName string
}

func NewConfigMapFaultDispatcher(cs kubernetes.Interface, namespace, releaseName string) *ConfigMapFaultDispatcher {
	if namespace == "" {
		namespace = "kmockgpu-system"
	}
	return &ConfigMapFaultDispatcher{cs: cs, namespace: namespace, releaseName: releaseName}
}

func (d *ConfigMapFaultDispatcher) InjectFault(ctx context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	return d.mutateIntent(ctx, nodeName, deviceUID, ft, true)
}

func (d *ConfigMapFaultDispatcher) ClearFault(ctx context.Context, nodeName, deviceUID string, ft fault.FaultType) (uint64, error) {
	return d.mutateIntent(ctx, nodeName, deviceUID, ft, false)
}

func (d *ConfigMapFaultDispatcher) mutateIntent(ctx context.Context, nodeName, deviceUID string, ft fault.FaultType, active bool) (uint64, error) {
	cmName := NodeFaultConfigMapName(nodeName)
	cm, err := d.cs.CoreV1().ConfigMaps(d.namespace).Get(ctx, cmName, metav1.GetOptions{})
	creating := false
	if apierrors.IsNotFound(err) {
		if !active {
			return 0, nil // Already absent => idempotent clear.
		}
		creating = true
		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      cmName,
				Namespace: d.namespace,
				Labels: map[string]string{
					ManagedByLabelKey:    ManagedByValue,
					FaultIntentKindLabel: FaultIntentKindValue,
					TargetNodeLabelKey:   nodeName,
				},
			},
			Data: map[string]string{},
		}
		if d.releaseName != "" {
			cm.Labels[ReleaseNameLabelKey] = d.releaseName
		}
	} else if err != nil {
		return 0, err
	} else {
		// Ownership safety check (P0-05).
		if cm.Labels[ManagedByLabelKey] != ManagedByValue || cm.Labels[FaultIntentKindLabel] != FaultIntentKindValue {
			return 0, fmt.Errorf("refusing to mutate unmanaged ConfigMap %s/%s", d.namespace, cmName)
		}
	}

	doc := NodeFaultDoc{NodeName: nodeName, Intents: make(map[string]FaultIntentEntry)}
	if raw := cm.Data[FaultIntentDataKey]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &doc)
		if doc.Intents == nil {
			doc.Intents = make(map[string]FaultIntentEntry)
		}
	}

	key := FaultIntentKey(deviceUID, ft)
	if active {
		doc.Intents[key] = FaultIntentEntry{
			DeviceUID:   deviceUID,
			FaultType:   ft,
			RequestedAt: time.Now().UTC(),
		}
	} else {
		delete(doc.Intents, key)
	}
	doc.UpdatedAt = time.Now().UTC()

	rawDoc, err := json.Marshal(doc)
	if err != nil {
		return 0, err
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[FaultIntentDataKey] = string(rawDoc)

	if creating {
		if _, err := d.cs.CoreV1().ConfigMaps(d.namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			return 0, err
		}
	} else {
		if _, err := d.cs.CoreV1().ConfigMaps(d.namespace).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			return 0, err
		}
	}

	// Return agent-acknowledged sequence if present (0 means pending agent acknowledgement).
	if ackRaw := cm.Data[FaultAckDataKey]; ackRaw != "" {
		var ackDoc NodeFaultAckDoc
		if err := json.Unmarshal([]byte(ackRaw), &ackDoc); err == nil {
			if ack, ok := ackDoc.Acks[key]; ok {
				return ack.Sequence, nil
			}
		}
	}
	return 0, nil
}

// CleanupAllFaultIntentConfigMaps removes all controller-managed fault-intent ConfigMaps on uninstall (P2-05).
func (d *ConfigMapFaultDispatcher) CleanupAllFaultIntentConfigMaps(ctx context.Context) error {
	sel := fmt.Sprintf("%s=%s,%s=%s", ManagedByLabelKey, ManagedByValue, FaultIntentKindLabel, FaultIntentKindValue)
	if d.releaseName != "" {
		sel += fmt.Sprintf(",%s=%s", ReleaseNameLabelKey, d.releaseName)
	}
	list, err := d.cs.CoreV1().ConfigMaps(d.namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return err
	}
	names := make([]string, 0, len(list.Items))
	byName := make(map[string]corev1.ConfigMap, len(list.Items))
	for _, item := range list.Items {
		names = append(names, item.Name)
		byName[item.Name] = item
	}
	sort.Strings(names)
	for _, name := range names {
		item := byName[name]
		uid := item.UID
		rv := item.ResourceVersion
		err := d.cs.CoreV1().ConfigMaps(d.namespace).Delete(ctx, name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
		})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}
