package cdi

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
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

	AnnoAgentEpoch     = "kmockgpu.io/agent-epoch"
	AnnoRevision       = "kmockgpu.io/revision"
	AnnoGeneratedAt    = "kmockgpu.io/generated-at"
	AnnoExpiresAt      = "kmockgpu.io/expires-at"
	AnnoHardwareDigest = "kmockgpu.io/hardware-digest"
	AnnoHMAC           = "kmockgpu.io/hmac-sha256"
)

var (
	// Sentinel errors for E15 fail-closed CDI verification (P0-09).
	ErrCDIMissing       = errors.New("CDI spec file missing (fail-closed: refusing to widen device authorization)")
	ErrCDICorrupt       = errors.New("CDI spec file corrupt or integrity MAC mismatch (fail-closed)")
	ErrCDIExpired       = errors.New("CDI spec file expired (fail-closed: refusing stale device grant)")
	ErrCDIStaleEpoch    = errors.New("CDI spec agentEpoch mismatch (fail-closed)")
	ErrCDIStaleRevision = errors.New("CDI spec hardware revision/digest mismatch (fail-closed)")
	ErrCDIWritableMount = errors.New("CDI spec contains forbidden writable mount (fail-closed)")
)

// Spec models a multi-vendor CDI v0.6.0 specification with Agent-keyed HMAC integrity over ALL fields
// INCLUDING freshness metadata (agentEpoch, revision, generatedAt, expiresAt, hardwareDigest) (P0-09).
type Spec struct {
	CDIVersion     string            `json:"cdiVersion"`
	Kind           string            `json:"kind"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	Devices        []Device          `json:"devices"`
	ContainerEdits ContainerEdits    `json:"containerEdits"`
}

type Device struct {
	Name           string            `json:"name"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	ContainerEdits ContainerEdits    `json:"containerEdits"`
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

// Manager generates, renews, verifies, and cleans up multi-vendor read-only CDI v0.6.0 specs (P0-09 / E15).
// Uses an Agent-held HMAC key (stored mode 0600 outside container mounts) so modifying expiresAt, agentEpoch,
// revision, devices, or unknown fields is cryptographically detected and rejected!
type Manager struct {
	cdiDir  string
	ttl     time.Duration
	hmacKey []byte
}

// NewManager constructs a multi-vendor CDI manager writing specs into cdiDir with an ephemeral trust key.
// For multi-process Agent + NRI sharing, use NewManagerWithKeyFile(cdiDir, keyPath, ttl).
func NewManager(cdiDir string, ttl time.Duration) (*Manager, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate CDI trust key: %w", err)
	}
	return newManagerWithKey(cdiDir, ttl, key)
}

// NewManagerWithKeyFile loads or generates a 0600 Agent-held HMAC trust key shared ONLY between
// kmockgpu-agent and kmockgpu-nri (never mounted into workload containers) (P0-09).
func NewManagerWithKeyFile(cdiDir, keyPath string, ttl time.Duration) (*Manager, error) {
	if keyPath == "" {
		return NewManager(cdiDir, ttl)
	}
	if err := os.MkdirAll(filepath.Dir(keyPath), 0o700); err != nil {
		return nil, fmt.Errorf("create key dir: %w", err)
	}
	var key []byte
	if raw, err := os.ReadFile(keyPath); err == nil && len(raw) >= 32 {
		key = raw[:32]
	} else {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("generate CDI trust key: %w", err)
		}
		tmp := keyPath + ".tmp"
		if err := os.WriteFile(tmp, key, 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(tmp, keyPath); err != nil {
			_ = os.Remove(tmp)
			return nil, err
		}
	}
	return newManagerWithKey(cdiDir, ttl, key)
}

func newManagerWithKey(cdiDir string, ttl time.Duration, key []byte) (*Manager, error) {
	if cdiDir == "" {
		return nil, errors.New("cdiDir must not be empty")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if err := os.MkdirAll(cdiDir, 0o755); err != nil {
		return nil, fmt.Errorf("create cdi dir %s: %w", cdiDir, err)
	}
	return &Manager{cdiDir: cdiDir, ttl: ttl, hmacKey: append([]byte(nil), key...)}, nil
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

// WriteVendorSpec renders a read-only CDI v0.6.0 specification for vendor from tree,
// signing ALL devices, mounts, freshness metadata, and hardware manifest digest with Agent HMAC!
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
	if agentEpoch == 0 {
		return "", errors.New("agentEpoch must be > 0")
	}
	roOpts := []string{"ro", "nosuid", "nodev", "bind"}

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
			Name:        fmt.Sprintf("%d", idx),
			Annotations: map[string]string{"kmockgpu.io/device-uid": uid},
			ContainerEdits: ContainerEdits{
				DeviceNodes: nodes,
			},
		})
	}

	// Whitelisted management CDI entry mounts management view strictly READ-ONLY.
	// NOTE (P2-01): NRI enforces ManagementWhitelist BEFORE allowing use of this entry!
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
		Annotations: map[string]string{
			AnnoAgentEpoch:     strconv.FormatUint(agentEpoch, 10),
			AnnoRevision:       strconv.FormatUint(revision, 10),
			AnnoGeneratedAt:    genAt.Format(time.RFC3339Nano),
			AnnoExpiresAt:      expAt.Format(time.RFC3339Nano),
			AnnoHardwareDigest: tree.ManifestDigest,
		},
		Devices: devices,
		ContainerEdits: ContainerEdits{
			Env: []string{
				"KMOCKGPU_STRICT_ISOLATION=1",
				"KMOCKGPU_CDI_VENDOR=" + string(vendor),
			},
			DeviceNodes: ctrlNodes,
			Mounts:      safeMounts,
		},
	}

	mac, err := m.computeSpecHMAC(&spec)
	if err != nil {
		return "", err
	}
	spec.Annotations[AnnoHMAC] = mac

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

// VerifySpec enforces E15 Fail-Closed CDI verification with strict unknown-field rejection,
// HMAC verification covering freshness metadata (expiresAt/agentEpoch/revision/hardwareDigest),
// and strict now >= expiresAt expiry rejection (P0-09).
func (m *Manager) VerifySpec(vendor model.VendorID, expectedEpoch uint64, expectedHardwareDigest string, now time.Time) (*Spec, error) {
	if expectedEpoch == 0 {
		return nil, fmt.Errorf("%w: expectedEpoch must be > 0", ErrCDIStaleEpoch)
	}
	path := m.SpecPath(vendor)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrCDIMissing, path)
		}
		return nil, fmt.Errorf("%w: read %s: %v", ErrCDICorrupt, path, err)
	}

	// P0-09: Strict JSON decoding rejects unknown fields (e.g., attacker-injected OCI hooks)!
	var spec Spec
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		return nil, fmt.Errorf("%w: strict parse %s: %v", ErrCDICorrupt, path, err)
	}
	if spec.Kind != VendorKind(vendor) || spec.CDIVersion != CDISpecVersion {
		return nil, fmt.Errorf("%w: kind/version mismatch (got %q/%q)", ErrCDICorrupt, spec.Kind, spec.CDIVersion)
	}

	// 1. Verify Agent-keyed HMAC covering devices, edits, AND freshness annotations (P0-09)!
	recordedMAC := spec.Annotations[AnnoHMAC]
	computedMAC, err := m.computeSpecHMAC(&spec)
	if err != nil || recordedMAC == "" || !hmac.Equal([]byte(recordedMAC), []byte(computedMAC)) {
		return nil, fmt.Errorf("%w: HMAC mismatch on %s", ErrCDICorrupt, path)
	}

	// 2. Verify monotonic agentEpoch.
	epochStr := spec.Annotations[AnnoAgentEpoch]
	epoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil || epoch == 0 || epoch != expectedEpoch {
		return nil, fmt.Errorf("%w: spec epoch=%q expected=%d", ErrCDIStaleEpoch, epochStr, expectedEpoch)
	}

	// 3. Verify HardwareTree ManifestDigest binding (R17: reject CDI/HardwareTree revision drift!).
	if expectedHardwareDigest != "" && spec.Annotations[AnnoHardwareDigest] != expectedHardwareDigest {
		return nil, fmt.Errorf("%w: hardware digest mismatch (spec=%q expected=%q)",
			ErrCDIStaleRevision, spec.Annotations[AnnoHardwareDigest], expectedHardwareDigest)
	}

	// 4. Verify freshness (now >= expiresAt => EXPIRED).
	expStr := spec.Annotations[AnnoExpiresAt]
	expAt, err := time.Parse(time.RFC3339Nano, expStr)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid expiresAt %q", ErrCDICorrupt, expStr)
	}
	if !now.UTC().Before(expAt) {
		return nil, fmt.Errorf("%w: expired at %s (now=%s)", ErrCDIExpired, expAt.Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	}

	// 5. Verify zero writable mounts anywhere in the spec.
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

// computeSpecHMAC signs the FULL canonical Spec including ALL freshness/revision annotations (except AnnoHMAC itself) (P0-09)!
func (m *Manager) computeSpecHMAC(spec *Spec) (string, error) {
	cp := *spec
	cp.Annotations = make(map[string]string, len(spec.Annotations))
	for k, v := range spec.Annotations {
		if k == AnnoHMAC {
			continue
		}
		cp.Annotations[k] = v
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, m.hmacKey)
	_, _ = mac.Write(raw)
	return hex.EncodeToString(mac.Sum(nil)), nil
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
