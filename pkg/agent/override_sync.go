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
	overrideSourceConsole    = "console"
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

// ReconcileNodeOverrides applies desired Console-owned telemetry overrides to the persistent OverridesStore
// while preserving any manual kmockctl overrides (even on the same device UID and across restarts; Codex P1-12/P1-13).
func (a *NodeAgent) ReconcileNodeOverrides(ctx context.Context, doc NodeOverridesDoc) (bool, error) {
	if a.overridesStore == nil {
		return false, nil
	}
	now := time.Now().UTC()

	// Load actual persisted store state so console ownership survives agent restarts (Codex P1-12)!
	diskDoc, err := a.overridesStore.Load(now)
	if err != nil {
		return false, fmt.Errorf("load persisted overrides: %w", err)
	}
	persistedConsole := make(map[string]state.DeviceTelemetryOverride)
	for uid, ov := range diskDoc.Devices {
		if ov.Source == overrideSourceConsole {
			persistedConsole[uid] = ov
		}
	}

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
		if _, ok := a.LookupDevice(ov.DeviceUID); !ok {
			continue
		}
		ov.Source = overrideSourceConsole
		desired[ov.DeviceUID] = ov
	}

	changed := false
	desiredUIDs := make([]string, 0, len(desired))
	for uid := range desired {
		desiredUIDs = append(desiredUIDs, uid)
	}
	sort.Strings(desiredUIDs)
	for _, uid := range desiredUIDs {
		ov := desired[uid]
		if existing, ok := diskDoc.Devices[uid]; ok && existing.Source == overrideSourceConsole && overridesEqual(existing, ov) {
			continue
		}
		if _, err := a.overridesStore.Upsert(ov, 0, now); err != nil {
			return false, fmt.Errorf("upsert console override for %s: %w", uid, err)
		}
		changed = true
	}

	// Atomically remove ONLY persisted console-owned entries removed from desired (never wiping manual overrides!).
	prevUIDs := make([]string, 0, len(persistedConsole))
	for uid := range persistedConsole {
		prevUIDs = append(prevUIDs, uid)
	}
	sort.Strings(prevUIDs)
	for _, uid := range prevUIDs {
		if _, stillWanted := desired[uid]; stillWanted {
			continue
		}
		deleted, _, err := a.overridesStore.DeleteIfSource(uid, overrideSourceConsole, now)
		if err != nil {
			return false, fmt.Errorf("delete removed console override for %s: %w", uid, err)
		}
		if deleted {
			changed = true
		}
	}

	a.mu.Lock()
	if changed {
		a.overridesDirty = true
	}
	needsPublish := a.overridesDirty
	a.mu.Unlock()

	if needsPublish {
		if err := a.Publish(ctx); err != nil {
			// Retain overridesDirty=true so next sync retries Publish() (Codex P1-13)!
			return true, fmt.Errorf("publish after console overrides sync: %w", err)
		}
		a.mu.Lock()
		a.overridesDirty = false
		a.consoleOverrides = desired
		a.mu.Unlock()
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
		_, rerr := a.ReconcileNodeOverrides(ctx, NodeOverridesDoc{NodeName: a.cfg.NodeName})
		return rerr
	}
	if err != nil {
		return err
	}
	if cm.Labels[statusManagedByLabelKey] != overridesManagedByValue || cm.Labels[statusResourceKindKey] != overridesResourceKindVal {
		return fmt.Errorf("ignoring unmanaged overrides ConfigMap %s/%s", namespace, cmName)
	}
	target := cm.Annotations[statusTargetNodeLabelKey]
	if target == "" {
		target = cm.Labels[statusTargetNodeLabelKey]
	}
	if target != "" && target != a.cfg.NodeName && target != BoundedLabelValue(a.cfg.NodeName) {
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
	if doc.NodeName != "" && doc.NodeName != a.cfg.NodeName {
		return fmt.Errorf("overrides ConfigMap %s/%s payload nodeName %q disagrees with %q", namespace, cmName, doc.NodeName, a.cfg.NodeName)
	}
	_, err = a.ReconcileNodeOverrides(ctx, doc)
	return err
}

func overridesEqual(a, b state.DeviceTelemetryOverride) bool {
	return a.OperationID == b.OperationID &&
		a.Source == b.Source &&
		a.DeviceUID == b.DeviceUID &&
		a.ExpiresAt.Equal(b.ExpiresAt) &&
		reflect.DeepEqual(a.TemperatureMilliC, b.TemperatureMilliC) &&
		reflect.DeepEqual(a.PowerUsageMilliWatts, b.PowerUsageMilliWatts) &&
		reflect.DeepEqual(a.MemoryUsedBytes, b.MemoryUsedBytes) &&
		reflect.DeepEqual(a.ComputeUtilBP, b.ComputeUtilBP)
}
