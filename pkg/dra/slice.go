package dra

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	MaxDevicesPerResourceSlice = 128
	LabelManagedBy             = "kmockgpu.io/managed-by"
	LabelManagedByValue        = "kmockgpu-dra"
	LabelNodeName              = "kmockgpu.io/node"
	LabelDriver                = "kmockgpu.io/dra-driver"
)

// DevicePoolKey uniquely identifies a DRA device per Kubernetes ResourceSlice contract:
// <driverName, poolName, deviceName> (Codex P0-08).
type DevicePoolKey struct {
	Driver     string
	Pool       string
	DeviceName string
}

// DefaultDriverName returns the canonical DNS-subdomain DRA driver name for a vendor.
func DefaultDriverName(vendor model.VendorID) string {
	switch vendor {
	case model.VendorNVIDIA:
		return "gpu.nvidia.kmockgpu.io"
	case model.VendorAscend:
		return "npu.ascend.kmockgpu.io"
	case model.VendorMetaX:
		return "gpu.metax.kmockgpu.io"
	case model.VendorKunlunXin:
		return "xpu.kunlun.kmockgpu.io"
	default:
		return fmt.Sprintf("%s.kmockgpu.io", vendor)
	}
}

// GroupDriverName resolves the effective DRA driver name for an AcceleratorGroupSpec.
func GroupDriverName(g v1alpha1.AcceleratorGroupSpec) string {
	if g.DRA != nil && g.DRA.DriverName != "" {
		return g.DRA.DriverName
	}
	return DefaultDriverName(g.Vendor)
}

// GroupPoolName resolves the effective node-local DRA pool name for a node & group.
// P1-17: If an explicit poolName is configured without node scoping, keep it node-local
// unless it already contains nodeName, preventing cross-node ResourceSlice pool collisions!
func GroupPoolName(nodeName string, g v1alpha1.AcceleratorGroupSpec) string {
	if g.DRA != nil && g.DRA.PoolName != "" {
		if strings.Contains(g.DRA.PoolName, nodeName) {
			return g.DRA.PoolName
		}
		return sanitizeLabelValue(nodeName + "-" + g.DRA.PoolName)
	}
	return nodeName
}

// GroupUsesDRA reports whether an AcceleratorGroupSpec has any kmockgpu-published resource bound to EngineDRA.
func GroupUsesDRA(g v1alpha1.AcceleratorGroupSpec) bool {
	for _, r := range g.OwnershipPlan.Resources {
		if ownership.IsDRAResource(r) {
			return true
		}
	}
	return false
}

// DRADeviceName returns a deterministic DNS-1123-safe device name derived from DeviceIdentity.UID.
func DRADeviceName(d model.DeviceSpec) string {
	return strings.ToLower(d.Identity.UID)
}

// BuildAuthoritativeDeviceIndex builds the strict <driver, pool, deviceName> -> DeviceSpec index
// covering ONLY DRA-owned groups on this node (Codex P0-08: prevents cross-driver/DP authorization!).
func BuildAuthoritativeDeviceIndex(
	nodeName string,
	groups []v1alpha1.AcceleratorGroupSpec,
	view model.ImmutableView,
) map[DevicePoolKey]model.DeviceSpec {
	idx := make(map[DevicePoolKey]model.DeviceSpec)
	for _, g := range groups {
		if !GroupUsesDRA(g) {
			continue
		}
		inv, ok := view.Groups[g.Name]
		if !ok {
			continue
		}
		drv := GroupDriverName(g)
		pool := GroupPoolName(nodeName, g)
		for _, d := range inv.Devices {
			idx[DevicePoolKey{
				Driver:     drv,
				Pool:       pool,
				DeviceName: DRADeviceName(d),
			}] = d
		}
	}
	return idx
}

// BuildResourceSlices projects all DRA-owned kmockgpu groups in view into Kubernetes v1 ResourceSlices.
// Unhealthy or bus-absent devices are excluded so kube-scheduler immediately stops placing new claims on faulted cards.
func BuildResourceSlices(
	nodeName string,
	groups []v1alpha1.AcceleratorGroupSpec,
	view model.ImmutableView,
	generation int64,
) ([]*resourcev1.ResourceSlice, error) {
	if nodeName == "" {
		return nil, fmt.Errorf("nodeName must not be empty")
	}
	if generation <= 0 {
		generation = 1
	}

	type poolKey struct {
		driver string
		pool   string
	}
	type poolBucket struct {
		maxPerSlice int
		devices     []resourcev1.Device
	}

	buckets := make(map[poolKey]*poolBucket)
	for _, g := range groups {
		if !GroupUsesDRA(g) {
			continue
		}
		inv, ok := view.Groups[g.Name]
		if !ok {
			continue
		}
		pk := poolKey{
			driver: GroupDriverName(g),
			pool:   GroupPoolName(nodeName, g),
		}
		b, exists := buckets[pk]
		if !exists {
			maxPer := MaxDevicesPerResourceSlice
			if g.DRA != nil && g.DRA.MaxDevicesPerSlice > 0 && g.DRA.MaxDevicesPerSlice <= MaxDevicesPerResourceSlice {
				maxPer = g.DRA.MaxDevicesPerSlice
			}
			b = &poolBucket{maxPerSlice: maxPer}
			buckets[pk] = b
		}
		for _, d := range inv.Devices {
			if !d.BusPresent || !d.Healthy {
				continue
			}
			b.devices = append(b.devices, buildDRADevice(d, g))
		}
	}

	keys := make([]poolKey, 0, len(buckets))
	for k := range buckets {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].driver != keys[j].driver {
			return keys[i].driver < keys[j].driver
		}
		return keys[i].pool < keys[j].pool
	})

	var slices []*resourcev1.ResourceSlice
	nodeLabel := sanitizeLabelValue(nodeName)
	for _, k := range keys {
		b := buckets[k]
		sort.Slice(b.devices, func(i, j int) bool { return b.devices[i].Name < b.devices[j].Name })

		chunkSize := b.maxPerSlice
		if chunkSize <= 0 || chunkSize > MaxDevicesPerResourceSlice {
			chunkSize = MaxDevicesPerResourceSlice
		}
		totalChunks := 1
		if len(b.devices) > 0 {
			totalChunks = (len(b.devices) + chunkSize - 1) / chunkSize
		}

		for idx := range totalChunks {
			start := idx * chunkSize
			end := start + chunkSize
			if end > len(b.devices) {
				end = len(b.devices)
			}
			var chunk []resourcev1.Device
			if start < len(b.devices) {
				chunk = append([]resourcev1.Device(nil), b.devices[start:end]...)
			}
			nn := nodeName
			// P1-17: Collision-resistant bounded ResourceSlice name preserving hash & chunk index!
			sliceName := buildResourceSliceName(nodeName, k.driver, k.pool, idx)
			slices = append(slices, &resourcev1.ResourceSlice{
				TypeMeta: metav1.TypeMeta{
					APIVersion: resourcev1.SchemeGroupVersion.String(),
					Kind:       "ResourceSlice",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name: sliceName,
					Labels: map[string]string{
						LabelManagedBy: LabelManagedByValue,
						LabelNodeName:  nodeLabel,
						LabelDriver:    sanitizeLabelValue(k.driver),
					},
				},
				Spec: resourcev1.ResourceSliceSpec{
					Driver:   k.driver,
					NodeName: &nn,
					Pool: resourcev1.ResourcePool{
						Name:               k.pool,
						Generation:         generation,
						ResourceSliceCount: int64(totalChunks),
					},
					Devices: chunk,
				},
			})
		}
	}
	return slices, nil
}

func buildDRADevice(d model.DeviceSpec, g v1alpha1.AcceleratorGroupSpec) resourcev1.Device {
	vendorStr := truncateAttr(string(d.Identity.Vendor))
	modelStr := truncateAttr(d.Model)
	driverStr := truncateAttr(d.DriverVersion)
	groupStr := truncateAttr(d.Identity.GroupName)
	uidStr := truncateAttr(d.Identity.UID)
	vuuidStr := truncateAttr(d.Identity.VendorUUID)
	bdfStr := truncateAttr(d.Identity.EffectiveBDF)
	numaVal := int64(d.Identity.NUMANode)
	netVal := int64(d.Identity.NetworkID)

	attrs := map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
		"vendor":        {StringValue: &vendorStr},
		"model":         {StringValue: &modelStr},
		"driverVersion": {StringValue: &driverStr},
		"groupName":     {StringValue: &groupStr},
		"deviceUID":     {StringValue: &uidStr},
		"vendorUUID":    {StringValue: &vuuidStr},
		"pciBDF":        {StringValue: &bdfStr},
		"numaNode":      {IntValue: &numaVal},
		"networkID":     {IntValue: &netVal},
	}
	if g.DRA != nil {
		for k, v := range g.DRA.ExtraAttributes {
			if _, reserved := attrs[resourcev1.QualifiedName(k)]; reserved {
				continue // P1-16: Never allow ExtraAttributes to overwrite authoritative built-in fields!
			}
			val := truncateAttr(v)
			attrs[resourcev1.QualifiedName(k)] = resourcev1.DeviceAttribute{StringValue: &val}
		}
	}

	memQty := *resource.NewQuantity(int64(d.AllocatableMemBytes), resource.BinarySI)
	computeQty := *resource.NewQuantity(d.ComputeBasisPoints, resource.DecimalSI)

	return resourcev1.Device{
		Name:       DRADeviceName(d),
		Attributes: attrs,
		Capacity: map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{
			"memory":             {Value: memQty},
			"computeBasisPoints": {Value: computeQty},
		},
	}
}

func truncateAttr(s string) string {
	if len(s) > 64 {
		return s[:64]
	}
	return s
}

// buildResourceSliceName builds a collision-resistant DNS-1123 ResourceSlice name bounded well under 253 chars,
// incorporating a SHA-256 digest of (nodeName, driver, pool) plus the exact chunk index (Codex P1-17).
func buildResourceSliceName(nodeName, driver, pool string, chunkIdx int) string {
	sum := sha256.Sum256([]byte(nodeName + "|" + driver + "|" + pool))
	digest := hex.EncodeToString(sum[:6]) // 12 hex chars
	prefix := sanitizeDNSChunk(nodeName)
	if len(prefix) > 40 {
		prefix = strings.TrimRight(prefix[:40], "-.")
	}
	drvChunk := sanitizeDNSChunk(driver)
	if len(drvChunk) > 40 {
		drvChunk = strings.TrimRight(drvChunk[:40], "-.")
	}
	return fmt.Sprintf("kmock-%s-%s-%s-%d", prefix, drvChunk, digest, chunkIdx)
}

func sanitizeDNSChunk(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "x"
	}
	return out
}

func sanitizeLabelValue(s string) string {
	clean := sanitizeDNSChunk(s)
	if len(clean) <= 63 {
		return clean
	}
	sum := sha256.Sum256([]byte(s))
	return strings.TrimRight(clean[:50], "-") + "-" + hex.EncodeToString(sum[:6])
}

// SliceStore persists and cleans up ResourceSlices for a node.
type SliceStore interface {
	SyncNodeSlices(ctx context.Context, nodeName string, desired []*resourcev1.ResourceSlice) error
	DeleteNodeSlices(ctx context.Context, nodeName string) error
	ListNodeSlices(ctx context.Context, nodeName string) ([]*resourcev1.ResourceSlice, error)
}

// MemorySliceStore is a concurrency-safe in-memory SliceStore for hermetic tests.
type MemorySliceStore struct {
	mu     sync.RWMutex
	slices map[string]*resourcev1.ResourceSlice // sliceName -> slice
}

func NewMemorySliceStore() *MemorySliceStore {
	return &MemorySliceStore{slices: make(map[string]*resourcev1.ResourceSlice)}
}

func (m *MemorySliceStore) SyncNodeSlices(_ context.Context, nodeName string, desired []*resourcev1.ResourceSlice) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	nodeLbl := sanitizeLabelValue(nodeName)
	keep := make(map[string]bool, len(desired))
	for _, s := range desired {
		keep[s.Name] = true
		m.slices[s.Name] = s.DeepCopy()
	}
	for name, s := range m.slices {
		if s.Labels[LabelNodeName] == nodeLbl && !keep[name] {
			delete(m.slices, name)
		}
	}
	return nil
}

func (m *MemorySliceStore) DeleteNodeSlices(_ context.Context, nodeName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	nodeLbl := sanitizeLabelValue(nodeName)
	for name, s := range m.slices {
		if s.Labels[LabelNodeName] == nodeLbl {
			delete(m.slices, name)
		}
	}
	return nil
}

func (m *MemorySliceStore) ListNodeSlices(_ context.Context, nodeName string) ([]*resourcev1.ResourceSlice, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	nodeLbl := sanitizeLabelValue(nodeName)
	var out []*resourcev1.ResourceSlice
	for _, s := range m.slices {
		if s.Labels[LabelNodeName] == nodeLbl {
			out = append(out, s.DeepCopy())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// KubeSliceStore syncs real resource.k8s.io/v1 ResourceSlices via client-go,
// attaching Node OwnerReferences for automatic GC if the node is deleted (Codex P1-18).
type KubeSliceStore struct {
	cs      kubernetes.Interface
	nodeUID types.UID
}

func NewKubeSliceStore(cs kubernetes.Interface) *KubeSliceStore {
	return &KubeSliceStore{cs: cs}
}

func (k *KubeSliceStore) SetNodeUID(uid types.UID) {
	k.nodeUID = uid
}

func (k *KubeSliceStore) SyncNodeSlices(ctx context.Context, nodeName string, desired []*resourcev1.ResourceSlice) error {
	nodeLbl := sanitizeLabelValue(nodeName)
	sel := fmt.Sprintf("%s=%s,%s=%s", LabelManagedBy, LabelManagedByValue, LabelNodeName, nodeLbl)
	existingList, err := k.cs.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return fmt.Errorf("list ResourceSlices for node %s: %w", nodeName, err)
	}
	existingByName := make(map[string]resourcev1.ResourceSlice, len(existingList.Items))
	for _, item := range existingList.Items {
		existingByName[item.Name] = item
	}

	var ownerRef []metav1.OwnerReference
	if k.nodeUID != "" {
		ownerRef = []metav1.OwnerReference{{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       nodeName,
			UID:        k.nodeUID,
		}}
	}

	keep := make(map[string]bool, len(desired))
	for _, s := range desired {
		keep[s.Name] = true
		cp := s.DeepCopy()
		if len(ownerRef) > 0 {
			cp.OwnerReferences = ownerRef
		}
		if cur, ok := existingByName[cp.Name]; ok {
			cur.Labels = cp.Labels
			cur.Spec = cp.Spec
			if len(ownerRef) > 0 {
				cur.OwnerReferences = ownerRef
			}
			if _, err := k.cs.ResourceV1().ResourceSlices().Update(ctx, &cur, metav1.UpdateOptions{}); err != nil {
				return fmt.Errorf("update ResourceSlice %s: %w", cp.Name, err)
			}
		} else {
			if _, err := k.cs.ResourceV1().ResourceSlices().Create(ctx, cp, metav1.CreateOptions{}); err != nil {
				return fmt.Errorf("create ResourceSlice %s: %w", cp.Name, err)
			}
		}
	}

	for name := range existingByName {
		if !keep[name] {
			if err := k.cs.ResourceV1().ResourceSlices().Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete stale ResourceSlice %s: %w", name, err)
			}
		}
	}
	return nil
}

func (k *KubeSliceStore) DeleteNodeSlices(ctx context.Context, nodeName string) error {
	nodeLbl := sanitizeLabelValue(nodeName)
	sel := fmt.Sprintf("%s=%s,%s=%s", LabelManagedBy, LabelManagedByValue, LabelNodeName, nodeLbl)
	list, err := k.cs.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return err
	}
	for _, item := range list.Items {
		// Codex P1-11: Verify exact spec.nodeName match and pass UID precondition before deleting!
		if item.Spec.NodeName == nil || *item.Spec.NodeName != nodeName {
			continue
		}
		uid := item.UID
		if err := k.cs.ResourceV1().ResourceSlices().Delete(ctx, item.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid},
		}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (k *KubeSliceStore) ListNodeSlices(ctx context.Context, nodeName string) ([]*resourcev1.ResourceSlice, error) {
	nodeLbl := sanitizeLabelValue(nodeName)
	sel := fmt.Sprintf("%s=%s,%s=%s", LabelManagedBy, LabelManagedByValue, LabelNodeName, nodeLbl)
	list, err := k.cs.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	out := make([]*resourcev1.ResourceSlice, 0, len(list.Items))
	for i := range list.Items {
		cp := list.Items[i]
		out = append(out, &cp)
	}
	return out, nil
}
