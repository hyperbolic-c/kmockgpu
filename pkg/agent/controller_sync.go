package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// FaultIntentEntry mirrors controller.FaultIntentEntry without circular imports.
type FaultIntentEntry struct {
	DeviceUID   string          `json:"deviceUID"`
	FaultType   fault.FaultType `json:"faultType"`
	Owners      []string        `json:"owners,omitempty"`
	RequestedAt time.Time       `json:"requestedAt"`
}

// FaultIntentAck mirrors controller.FaultIntentAck.
type FaultIntentAck struct {
	DeviceUID  string          `json:"deviceUID"`
	FaultType  fault.FaultType `json:"faultType"`
	AgentEpoch uint64          `json:"agentEpoch"`
	FaultID    string          `json:"faultID,omitempty"`
	Sequence   uint64          `json:"sequence"`
	Active     bool            `json:"active"`
	UpdatedAt  time.Time       `json:"updatedAt"`
}

// NodeFaultDoc mirrors controller.NodeFaultDoc.
type NodeFaultDoc struct {
	NodeName  string                      `json:"nodeName"`
	UpdatedAt time.Time                   `json:"updatedAt"`
	Intents   map[string]FaultIntentEntry `json:"intents"`
}

// NodeFaultAckDoc mirrors controller.NodeFaultAckDoc.
type NodeFaultAckDoc struct {
	NodeName   string                    `json:"nodeName"`
	AgentEpoch uint64                    `json:"agentEpoch"`
	UpdatedAt  time.Time                 `json:"updatedAt"`
	Acks       map[string]FaultIntentAck `json:"acks"`
}

// LoadProfileFromControllerConfigMap waits (up to timeout) and loads the controller-rendered
// `kmockgpu-node-profile-<nodeName>` ConfigMap for this node (Codex P0-01).
func LoadProfileFromControllerConfigMap(ctx context.Context, cs kubernetes.Interface, namespace, nodeName string, waitTimeout time.Duration) (*v1alpha1.MockNodeProfile, error) {
	if namespace == "" || nodeName == "" {
		return nil, fmt.Errorf("namespace and nodeName are required for controller-managed profile mode")
	}
	cmName := fmt.Sprintf("kmockgpu-node-profile-%s", nodeName)
	deadline := time.Now().Add(waitTimeout)
	for {
		cm, err := cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
		if err == nil {
			if cm.Labels["kmockgpu.io/managed-by"] != "kmockgpu-controller" {
				return nil, fmt.Errorf("ConfigMap %s/%s lacks kmockgpu-controller ownership label", namespace, cmName)
			}
			raw := cm.Data["profile.yaml"]
			if raw == "" {
				return nil, fmt.Errorf("ConfigMap %s/%s has empty profile.yaml", namespace, cmName)
			}
			return v1alpha1.ParseProfile([]byte(raw))
		}
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("get controller profile ConfigMap %s/%s: %w", namespace, cmName, err)
		}
		if waitTimeout <= 0 || time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out waiting for controller-rendered ConfigMap %s/%s", namespace, cmName)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// ReconcileNodeFaultIntents applies and clears desired faults declared in `kmockgpu-node-faults-<nodeName>`,
// tracking controller-owned faults separately from manual faults (Codex P1-09) and preserving original
// FaultEvent sequences & timestamps across unchanged polls (Codex P1-08 & P2-05).
func (a *NodeAgent) ReconcileNodeFaultIntents(ctx context.Context, doc NodeFaultDoc) (NodeFaultAckDoc, error) {
	ackDoc := NodeFaultAckDoc{
		NodeName:   a.cfg.NodeName,
		AgentEpoch: a.uds.AgentEpoch(),
		Acks:       make(map[string]FaultIntentAck),
	}

	// Index currently active faults on this agent.
	activeNow := make(map[string]fault.ActiveFault)
	for _, af := range a.faultEngine.ActiveFaults() {
		activeNow[af.DeviceUID+"|"+string(af.Type)] = af
	}

	a.mu.Lock()
	if a.controllerFaults == nil {
		a.controllerFaults = make(map[string]FaultIntentAck)
	}
	prevOwned := make(map[string]FaultIntentAck, len(a.controllerFaults))
	for k, v := range a.controllerFaults {
		prevOwned[k] = v
	}
	a.mu.Unlock()

	changed := false
	// 1. Inject desired faults not yet active (or preserve original Sequence/UpdatedAt when already active!).
	for key, intent := range doc.Intents {
		if af, already := activeNow[key]; already {
			if prev, ok := prevOwned[key]; ok && prev.Active && prev.FaultID == af.FaultID {
				ackDoc.Acks[key] = prev
			} else {
				ack := FaultIntentAck{
					DeviceUID:  af.DeviceUID,
					FaultType:  af.Type,
					AgentEpoch: a.uds.AgentEpoch(),
					FaultID:    af.FaultID,
					Sequence:   prev.Sequence,
					Active:     true,
					UpdatedAt:  time.Now().UTC(),
				}
				ackDoc.Acks[key] = ack
				changed = true
			}
			continue
		}
		ev, err := a.InjectFault(ctx, intent.DeviceUID, intent.FaultType)
		if err != nil {
			return ackDoc, fmt.Errorf("apply fault intent %s: %w", key, err)
		}
		ack := FaultIntentAck{
			DeviceUID:  ev.DeviceUID,
			FaultType:  ev.Type,
			AgentEpoch: ev.AgentEpoch,
			FaultID:    ev.FaultID,
			Sequence:   ev.Sequence,
			Active:     true,
			UpdatedAt:  ev.Timestamp,
		}
		ackDoc.Acks[key] = ack
		changed = true
	}

	// 2. Clear ONLY previously controller-owned active faults removed from doc.Intents (never wiping manual faults! P1-09).
	for key, prev := range prevOwned {
		if !prev.Active {
			continue
		}
		if _, wanted := doc.Intents[key]; wanted {
			continue
		}
		if af, stillActive := activeNow[key]; stillActive {
			ev, err := a.ClearFault(ctx, af.DeviceUID, af.Type)
			if err != nil {
				return ackDoc, fmt.Errorf("clear removed fault intent %s: %w", key, err)
			}
			ackDoc.Acks[key] = FaultIntentAck{
				DeviceUID:  ev.DeviceUID,
				FaultType:  ev.Type,
				AgentEpoch: ev.AgentEpoch,
				FaultID:    ev.FaultID,
				Sequence:   ev.Sequence,
				Active:     false,
				UpdatedAt:  ev.Timestamp,
			}
			changed = true
		}
	}

	a.mu.Lock()
	a.controllerFaults = make(map[string]FaultIntentAck, len(ackDoc.Acks))
	for k, v := range ackDoc.Acks {
		a.controllerFaults[k] = v
		if v.UpdatedAt.After(ackDoc.UpdatedAt) {
			ackDoc.UpdatedAt = v.UpdatedAt
		}
	}
	a.mu.Unlock()
	if changed && ackDoc.UpdatedAt.IsZero() {
		ackDoc.UpdatedAt = time.Now().UTC()
	}

	return ackDoc, nil
}

// SyncFaultIntentsFromConfigMap reads `kmockgpu-node-faults-<nodeName>`, reconciles FaultEngine,
// and writes back real agent acknowledgements into the ConfigMap's `acks.json` key (Codex P0-02).
func (a *NodeAgent) SyncFaultIntentsFromConfigMap(ctx context.Context, cs kubernetes.Interface, namespace string) error {
	cmName := fmt.Sprintf("kmockgpu-node-faults-%s", a.cfg.NodeName)
	cm, err := cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	raw := cm.Data["intents.json"]
	if raw == "" {
		return nil
	}
	var doc NodeFaultDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return fmt.Errorf("parse fault intents %s/%s: %w", namespace, cmName, err)
	}
	ackDoc, err := a.ReconcileNodeFaultIntents(ctx, doc)
	if err != nil {
		return err
	}
	ackRaw, err := json.Marshal(ackDoc)
	if err != nil {
		return err
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	if cm.Data["acks.json"] == string(ackRaw) {
		return nil
	}
	cmCopy := cm.DeepCopy()
	cmCopy.Data["acks.json"] = string(ackRaw)
	_, err = cs.CoreV1().ConfigMaps(namespace).Update(ctx, cmCopy, metav1.UpdateOptions{})
	return err
}

// WatchControllerProfileConfigMap checks whether the node's controller-rendered ConfigMap changed
// and validates ownership safety against active allocations (Codex P0-01).
func ValidateControllerProfileReload(cm *corev1.ConfigMap, expectedNode string) (*v1alpha1.MockNodeProfile, error) {
	if cm == nil {
		return nil, fmt.Errorf("configmap is nil")
	}
	if cm.Labels["kmockgpu.io/managed-by"] != "kmockgpu-controller" {
		return nil, fmt.Errorf("configmap %s is not managed by kmockgpu-controller", cm.Name)
	}
	if target := cm.Labels["kmockgpu.io/target-node"]; target != "" && target != expectedNode {
		return nil, fmt.Errorf("configmap %s targets node %q, not %q", cm.Name, target, expectedNode)
	}
	return v1alpha1.ParseProfile([]byte(cm.Data["profile.yaml"]))
}
