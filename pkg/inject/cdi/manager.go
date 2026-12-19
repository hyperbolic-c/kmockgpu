package cdi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/hw"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

const (
	CDISpecVersion = "0.6.0"

	AnnoAgentEpoch  = "kmockgpu.io/agent-epoch"
	AnnoRevision    = "kmockgpu.io/revision"
	AnnoGeneratedAt = "kmockgpu.io/generated-at"
	AnnoExpiresAt   = "kmockgpu.io/expires-at"
	AnnoDigest      = "kmockgpu.io/sha256"
)

var (
	// Sentinel errors for E15 fail-closed CDI verification.
	ErrCDIMissing       = errors.New("CDI spec file missing (fail-closed: refusing to widen device authorization)")
	ErrCDICorrupt       = errors.New("CDI spec file corrupt or integrity digest mismatch (fail-closed)")
	ErrCDIExpired       = errors.New("CDI spec file expired (fail-closed: refusing stale device grant)")
	ErrCDIStaleEpoch    = errors.New("CDI spec agentEpoch mismatch (fail-closed)")
	ErrCDIWritableMount = errors.New("CDI spec contains forbidden writable mount (fail-closed)")
)

// Spec models a multi-vendor CDI v0.6.0 specification with signed/hashed freshness annotations (E15).
type Spec struct {
	CDIVersion     string            `json:"cdiVersion"`
	Kind           string            `json:"kind"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	Devices        []Device          `json:"devices"`
	ContainerEdits ContainerEdits    `json:"containerEdits"`
}

type Device struct {
	Name           string         `json:"name"`
	ContainerEdits ContainerEdits `json:"containerEdits"`
}

type ContainerEdits struct {
	Env         []string     `json:"env,omitempty"`
	DeviceNodes []DeviceNode `json:"deviceNodes,omitempty"`
	Mounts      []Mount      `json:"mounts,omitempty"`
}

type DeviceNode struct {
	Path     string `json:"path"`
	HostPath string `json:"hostPath"`
}

type Mount struct {
	HostPath      string   `json:"hostPath"`
	ContainerPath string   `json:"containerPath"`
	Options       []string `json:"options"`
}

// Manager generates, renews, verifies, and cleans up multi-vendor read-only CDI v0.6.0 specs (E15).
type Manager struct {
	cdiDir string
	ttl    time.Duration
}

// NewManager constructs a multi-vendor CDI manager writing specs into cdiDir.
func NewManager(cdiDir string, ttl time.Duration) (*Manager, error) {
	if cdiDir == "" {
		return nil, errors.New("cdiDir must not be empty")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if err := os.MkdirAll(cdiDir, 0o755); err != nil {
		return nil, fmt.Errorf("create cdi dir %s: %w", cdiDir, err)
	}
	return &Manager{cdiDir: cdiDir, ttl: ttl}, nil
}

// SpecPath returns the deterministic CDI file path for vendor.
func (m *Manager) SpecPath(vendor model.VendorID) string {
	return filepath.Join(m.cdiDir, fmt.Sprintf("kmockgpu-%s.json", vendor))
}

// VendorKind maps VendorID to its canonical CDI kind string.
func VendorKind(vendor model.VendorID) string {
	switch vendor {
	case model.VendorNVIDIA:
		return "nvidia.com/gpu"
	case model.VendorAscend:
		return "huawei.com/npu"
	case model.VendorMetaX:
		return "metax-tech.com/gpu"
	case model.VendorKunlunXin:
		return "kunlunxin.com/xpu"
	default:
		return fmt.Sprintf("kmockgpu.io/%s", vendor)
	}
}

// WriteVendorSpec renders a read-only CDI v0.6.0 specification for vendor from the node hardware tree.
func (m *Manager) WriteVendorSpec(
	vendor model.VendorID,
	agentEpoch uint64,
	revision uint64,
	now time.Time,
	tree *hw.RenderedHardwareTree,
	shimMounts []Mount,
	mgmtHostDir string,
) (string, error) {
	if tree == nil {
		return "", errors.New("hardware tree is nil")
	}
	roOpts := []string{"ro", "nosuid", "nodev", "bind"}

	// Validate caller-supplied shim mounts are strictly read-only.
	safeMounts := make([]Mount, 0, len(shimMounts))
	for _, mt := range shimMounts {
		if !hasReadOnlyOption(mt.Options) {
			return "", fmt.Errorf("%w: mount %s -> %s lacks 'ro'", ErrCDIWritableMount, mt.HostPath, mt.ContainerPath)
		}
		safeMounts = append(safeMounts, mt)
	}

	var ctrlNodes []DeviceNode
	devNodesByUID := make(map[string][]DeviceNode)
	for _, cd := range tree.CharDevices {
		if cd.Vendor != vendor {
			continue
		}
		dn := DeviceNode{Path: cd.ContainerPath, HostPath: cd.HostPath}
		if cd.IsControl {
			ctrlNodes = append(ctrlNodes, dn)
		} else {
			devNodesByUID[cd.DeviceUID] = append(devNodesByUID[cd.DeviceUID], dn)
		}
	}

	uids := make([]string, 0, len(devNodesByUID))
	for uid := range devNodesByUID {
		uids = append(uids, uid)
	}
	sort.Strings(uids)

	var devices []Device
	var allDataNodes []DeviceNode
	for idx, uid := range uids {
		nodes := devNodesByUID[uid]
		allDataNodes = append(allDataNodes, nodes...)
		devices = append(devices, Device{
			Name: fmt.Sprintf("%d", idx),
			ContainerEdits: ContainerEdits{
				DeviceNodes: nodes,
			},
		})
	}

	// Whitelisted management CDI entry mounts management view strictly READ-ONLY.
	mgmtEdits := ContainerEdits{
		DeviceNodes: allDataNodes,
	}
	if mgmtHostDir != "" {
		mgmtEdits.Mounts = []Mount{{
			HostPath:      mgmtHostDir,
			ContainerPath: "/run/kmockgpu/management",
			Options:       roOpts,
		}}
	}
	devices = append(devices, Device{
		Name:           "management",
		ContainerEdits: mgmtEdits,
	})

	genAt := now.UTC()
	expAt := genAt.Add(m.ttl)

	spec := Spec{
		CDIVersion: CDISpecVersion,
		Kind:       VendorKind(vendor),
		Devices:    devices,
		ContainerEdits: ContainerEdits{
			Env: []string{
				"KMOCKGPU_STRICT_ISOLATION=1",
				"KMOCKGPU_CDI_VENDOR=" + string(vendor),
			},
			DeviceNodes: ctrlNodes,
			Mounts:      safeMounts,
		},
	}

	digest, err := computeSpecDigest(&spec)
	if err != nil {
		return "", err
	}
	spec.Annotations = map[string]string{
		AnnoAgentEpoch:  strconv.FormatUint(agentEpoch, 10),
		AnnoRevision:    strconv.FormatUint(revision, 10),
		AnnoGeneratedAt: genAt.Format(time.RFC3339Nano),
		AnnoExpiresAt:   expAt.Format(time.RFC3339Nano),
		AnnoDigest:      digest,
	}

	raw, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return "", err
	}
	path := m.SpecPath(vendor)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return path, nil
}

// VerifySpec enforces E15 Fail-Closed CDI verification before any CDI-backed container injection:
//   - Missing file -> ErrCDIMissing
//   - Invalid JSON or SHA-256 mismatch -> ErrCDICorrupt
//   - AgentEpoch mismatch -> ErrCDIStaleEpoch
//   - Expired timestamp -> ErrCDIExpired
//   - Any writable mount -> ErrCDIWritableMount
func (m *Manager) VerifySpec(vendor model.VendorID, expectedEpoch uint64, now time.Time) (*Spec, error) {
	path := m.SpecPath(vendor)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrCDIMissing, path)
		}
		return nil, fmt.Errorf("%w: read %s: %v", ErrCDICorrupt, path, err)
	}
	var spec Spec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return nil, fmt.Errorf("%w: parse %s: %v", ErrCDICorrupt, path, err)
	}
	if spec.Kind != VendorKind(vendor) {
		return nil, fmt.Errorf("%w: kind mismatch (got %q, expected %q)", ErrCDICorrupt, spec.Kind, VendorKind(vendor))
	}

	// 1. Verify integrity digest before trusting contents.
	recordedDigest := spec.Annotations[AnnoDigest]
	computedDigest, err := computeSpecDigest(&spec)
	if err != nil || recordedDigest == "" || recordedDigest != computedDigest {
		return nil, fmt.Errorf("%w: digest mismatch on %s", ErrCDICorrupt, path)
	}

	// 2. Verify monotonic agentEpoch.
	epochStr := spec.Annotations[AnnoAgentEpoch]
	epoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil || (expectedEpoch > 0 && epoch != expectedEpoch) {
		return nil, fmt.Errorf("%w: spec epoch=%q expected=%d", ErrCDIStaleEpoch, epochStr, expectedEpoch)
	}

	// 3. Verify freshness (ExpiresAt).
	expStr := spec.Annotations[AnnoExpiresAt]
	expAt, err := time.Parse(time.RFC3339Nano, expStr)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid expiresAt %q", ErrCDICorrupt, expStr)
	}
	if now.UTC().After(expAt) {
		return nil, fmt.Errorf("%w: expired at %s (now=%s)", ErrCDIExpired, expAt.Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	}

	// 4. Verify zero writable mounts anywhere in the spec.
	for _, mt := range spec.ContainerEdits.Mounts {
		if !hasReadOnlyOption(mt.Options) {
			return nil, fmt.Errorf("%w: %s", ErrCDIWritableMount, mt.ContainerPath)
		}
	}
	for _, d := range spec.Devices {
		for _, mt := range d.ContainerEdits.Mounts {
			if !hasReadOnlyOption(mt.Options) {
				return nil, fmt.Errorf("%w: device %s mount %s", ErrCDIWritableMount, d.Name, mt.ContainerPath)
			}
		}
	}

	return &spec, nil
}

// RemoveAll cleans up all kmockgpu-*.json CDI files managed by this manager (E17).
func (m *Manager) RemoveAll() {
	for _, v := range []model.VendorID{model.VendorNVIDIA, model.VendorAscend, model.VendorMetaX, model.VendorKunlunXin} {
		_ = os.Remove(m.SpecPath(v))
	}
}

func computeSpecDigest(spec *Spec) (string, error) {
	cp := *spec
	cp.Annotations = nil // Digest covers everything outside Annotations.
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func hasReadOnlyOption(opts []string) bool {
	hasRO := false
	for _, o := range opts {
		o = strings.TrimSpace(o)
		if o == "rw" {
			return false
		}
		if o == "ro" {
			hasRO = true
		}
	}
	return hasRO
}
