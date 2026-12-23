package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/state"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	overridesManagedByValue  = "kmockgpu-console"
	overridesResourceKindVal = "node-overrides"
	overridesDataKey         = "overrides.json"
)

// NodeOverridesConfigMapName returns the deterministic ConfigMap name storing Console telemetry overrides.
func NodeOverridesConfigMapName(nodeName string) string {
	return fmt.Sprintf("kmockgpu-node-overrides-%s", nodeName)
}

// NodeOverridesDoc is the desired console-declared telemetry override set for a node.
type NodeOverridesDoc struct {
	NodeName  string                                   `json:"nodeName"`
	UpdatedAt time.Time                                `json:"updatedAt"`
	Overrides map[string]state.DeviceTelemetryOverride `json:"overrides"`
}

// ReconcileNodeOverrides applies desired Console-owned telemetry overrides to the local OverridesStore
// while preserving any manual kmockctl overrides on untouched devices (Phase 4A).
func (a *NodeAgent) ReconcileNodeOverrides(ctx context.Context, doc NodeOverridesDoc) (bool, error) {
	if a.overridesStore == nil {
		return false, nil
	}
	now := time.Now().UTC()

	a.mu.Lock()
	if a.consoleOverrides == nil {
		a.consoleOverrides = make(map[string]state.DeviceTelemetryOverride)
	}
	prevOwned := make(map[string]state.DeviceTelemetryOverride, len(a.consoleOverrides))
	for k, v := range a.consoleOverrides {
		prevOwned[k] = v
	}
	a.mu.Unlock()

	desired := make(map[string]state.DeviceTelemetryOverride, len(doc.Overrides))
	for uid, ov := range doc.Overrides {
		if ov.DeviceUID == "" {
			ov.DeviceUID = uid
		}
		if ov.DeviceUID == "" {
			continue
		}
		if !ov.ExpiresAt.IsZero() && now.After(ov.ExpiresAt) {
			continue
		}
		// Only apply overrides targeting devices present on this node.
		if _, ok := a.LookupDevice(ov.DeviceUID); !ok {
			continue
		}
		desired[ov.DeviceUID] = ov
	}

	changed := false
	nextOwned := make(map[string]state.DeviceTelemetryOverride, len(desired))

	// 1. Apply new or modified console overrides in deterministic UID order.
	desiredUIDs := make([]string, 0, len(desired))
	for uid := range desired {
		desiredUIDs = append(desiredUIDs, uid)
	}
	sort.Strings(desiredUIDs)
	for _, uid := range desiredUIDs {
		ov := desired[uid]
		if prev, ok := prevOwned[uid]; ok && overridesEqual(prev, ov) {
			nextOwned[uid] = prev
			continue
		}
		if _, err := a.overridesStore.Upsert(ov, 0, now); err != nil {
			return false, fmt.Errorf("upsert console override for %s: %w", uid, err)
		}
		nextOwned[uid] = ov
		changed = true
	}

	// 2. Delete ONLY previously console-owned overrides that were removed from desired (never wiping manual overrides!).
	prevUIDs := make([]string, 0, len(prevOwned))
	for uid := range prevOwned {
		prevUIDs = append(prevUIDs, uid)
	}
	sort.Strings(prevUIDs)
	for _, uid := range prevUIDs {
		if _, stillWanted := desired[uid]; stillWanted {
			continue
		}
		if _, err := a.overridesStore.Delete(uid, now); err != nil {
			return false, fmt.Errorf("delete removed console override for %s: %w", uid, err)
		}
		changed = true
	}

	a.mu.Lock()
	a.consoleOverrides = nextOwned
	a.mu.Unlock()

	if changed {
		if err := a.Publish(ctx); err != nil {
			return true, fmt.Errorf("publish after console overrides sync: %w", err)
		}
	}
	return changed, nil
}

// SyncOverridesFromConfigMap reads kmockgpu-node-overrides-<nodeName> and reconciles console telemetry overrides.
func (a *NodeAgent) SyncOverridesFromConfigMap(ctx context.Context, cs kubernetes.Interface, namespace string) error {
	if cs == nil {
		return nil
	}
	cmName := NodeOverridesConfigMapName(a.cfg.NodeName)
	cm, err := cs.CoreV1().ConfigMaps(namespace).Get(ctx, cmName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// ConfigMap absent/deleted -> clear any previously console-owned overrides while protecting manual ones.
		_, rerr := a.ReconcileNodeOverrides(ctx, NodeOverridesDoc{NodeName: a.cfg.NodeName})
		return rerr
	}
	if err != nil {
		return err
	}
	if cm.Labels[statusManagedByLabelKey] != overridesManagedByValue || cm.Labels[statusResourceKindKey] != overridesResourceKindVal {
		return fmt.Errorf("ignoring unmanaged overrides ConfigMap %s/%s", namespace, cmName)
	}
	if target := cm.Labels[statusTargetNodeLabelKey]; target != "" && target != a.cfg.NodeName {
		return fmt.Errorf("overrides ConfigMap %s/%s targets node %q, not %q", namespace, cmName, target, a.cfg.NodeName)
	}
	raw := cm.Data[overridesDataKey]
	if raw == "" {
		_, rerr := a.ReconcileNodeOverrides(ctx, NodeOverridesDoc{NodeName: a.cfg.NodeName})
		return rerr
	}
	var doc NodeOverridesDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return fmt.Errorf("parse overrides ConfigMap %s/%s: %w", namespace, cmName, err)
	}
	_, err = a.ReconcileNodeOverrides(ctx, doc)
	return err
}

func overridesEqual(a, b state.DeviceTelemetryOverride) bool {
	return a.OperationID == b.OperationID &&
		a.DeviceUID == b.DeviceUID &&
		a.ExpiresAt.Equal(b.ExpiresAt) &&
		reflect.DeepEqual(a.TemperatureMilliC, b.TemperatureMilliC) &&
		reflect.DeepEqual(a.PowerUsageMilliWatts, b.PowerUsageMilliWatts) &&
		reflect.DeepEqual(a.MemoryUsedBytes, b.MemoryUsedBytes) &&
		reflect.DeepEqual(a.ComputeUtilBP, b.ComputeUtilBP)
}
