package dra

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/inject/cdi"
	"github.com/hyperbolic-c/kmockgpu/pkg/model"
)

const (
	AnnoDRAClaimUID  = "kmockgpu.io/dra-claim-uid"
	AnnoDRADriver    = "kmockgpu.io/dra-driver"
	AnnoDRAGen       = "kmockgpu.io/dra-generation"
	DRAMountBasePath = "/run/kmockgpu/dra"
)

// PreparedDeviceBinding binds one DRA device allocation (and optional ShareID + RequestName)
// to its request-scoped read-only allocation directory (Codex P0-10 & P1-13).
type PreparedDeviceBinding struct {
	RequestName string
	ShareID     string
	Device      model.DeviceSpec
	AllocSetUID string
	AllocDir    string
}

// ClaimCDIManager writes, verifies (E15 fail-closed), renews, and removes per-claim read-only CDI v0.6.0 specs.
type ClaimCDIManager struct {
	cdiDir  string
	ttl     time.Duration
	hmacKey []byte
}

// NewClaimCDIManager constructs a ClaimCDIManager sharing the Agent's 0600 HMAC key file.
// P2-02: Generates a key ONLY when os.IsNotExist(err); corrupted/unreadable keys fail closed!
func NewClaimCDIManager(cdiDir, keyPath string, ttl time.Duration) (*ClaimCDIManager, error) {
	if cdiDir == "" {
		return nil, errors.New("cdiDir must not be empty")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if err := os.MkdirAll(cdiDir, 0o755); err != nil {
		return nil, fmt.Errorf("create DRA CDI dir %s: %w", cdiDir, err)
	}

	var key []byte
	if keyPath != "" {
		if err := os.MkdirAll(filepath.Dir(keyPath), 0o700); err != nil {
			return nil, fmt.Errorf("create key dir: %w", err)
		}
		raw, err := os.ReadFile(keyPath)
		if err == nil {
			if len(raw) < 32 {
				return nil, fmt.Errorf("CDI trust key %s is truncated/corrupt (%d bytes < 32): refusing silent regeneration", keyPath, len(raw))
			}
			key = append([]byte(nil), raw[:32]...)
		} else if errors.Is(err, os.ErrNotExist) {
			key = make([]byte, 32)
			if _, rerr := rand.Read(key); rerr != nil {
				return nil, rerr
			}
			tmp, terr := os.CreateTemp(filepath.Dir(keyPath), "cdi-key-*.tmp")
			if terr != nil {
				return nil, terr
			}
			tmpName := tmp.Name()
			if _, werr := tmp.Write(key); werr != nil {
				_ = tmp.Close()
				_ = os.Remove(tmpName)
				return nil, werr
			}
			if cerr := tmp.Close(); cerr != nil {
				_ = os.Remove(tmpName)
				return nil, cerr
			}
			if cerr := os.Chmod(tmpName, 0o600); cerr != nil {
				_ = os.Remove(tmpName)
				return nil, cerr
			}
			if rerr := os.Rename(tmpName, keyPath); rerr != nil {
				_ = os.Remove(tmpName)
				return nil, rerr
			}
		} else {
			return nil, fmt.Errorf("read CDI trust key %s: %w", keyPath, err)
		}
	} else {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
	}
	return &ClaimCDIManager{cdiDir: cdiDir, ttl: ttl, hmacKey: key}, nil
}

// SpecPath returns the deterministic CDI file path for one prepared (driverName, claimUID).
func (m *ClaimCDIManager) SpecPath(driverName, claimUID string) string {
	safeDriver := sanitizeFilenamePart(driverName)
	safeClaim := sanitizeFilenamePart(claimUID)
	return filepath.Join(m.cdiDir, fmt.Sprintf("kmockgpu-dra-%s-%s.json", safeDriver, safeClaim))
}

// WriteClaimSpec renders and HMAC-signs a strictly read-only CDI v0.6.0 spec for a prepared ResourceClaim.
// P0-10 & P1-13: Each binding mounts ONLY its request-scoped allocation directory at a non-colliding
// container path `/run/kmockgpu/dra/<driver>/<claimUID>/<requestName>` and incorporates ShareID into CDI identity!
func (m *ClaimCDIManager) WriteClaimSpec(
	driverName string,
	claimUID string,
	generation uint64,
	agentEpoch uint64,
	revision uint64,
	bindings []PreparedDeviceBinding,
	now time.Time,
) (string, map[string][]string, error) {
	if driverName == "" || claimUID == "" {
		return "", nil, errors.New("driverName and claimUID are required")
	}
	if agentEpoch == 0 {
		return "", nil, errors.New("agentEpoch must be > 0")
	}
	if len(bindings) == 0 {
		return "", nil, errors.New("cannot generate DRA CDI spec with 0 bindings")
	}

	roOpts := []string{"ro", "nosuid", "nodev", "bind"}
	cdiKind := fmt.Sprintf("%s/claim", driverName)
	safeDriver := sanitizeFilenamePart(driverName)
	safeClaim := sanitizeFilenamePart(claimUID)

	cdiDevices := make([]cdi.Device, 0, len(bindings))
	cdiIDsByKey := make(map[string][]string, len(bindings))

	for _, b := range bindings {
		devName := DRADeviceName(b.Device)
		safeReq := sanitizeFilenamePart(b.RequestName)
		entryName := fmt.Sprintf("%s-%s-%s", safeClaim, safeReq, devName)
		if b.ShareID != "" {
			entryName = fmt.Sprintf("%s-%s", entryName, sanitizeFilenamePart(b.ShareID))
		}
		containerMountPath := fmt.Sprintf("%s/%s/%s/%s", DRAMountBasePath, safeDriver, safeClaim, safeReq)
		if b.ShareID != "" {
			containerMountPath += "/" + sanitizeFilenamePart(b.ShareID)
		}

		// Use unique per-request env suffix to avoid colliding across multiple claims/requests (P0-10).
		envPrefix := fmt.Sprintf("KMOCKGPU_DRA_%s", strings.ToUpper(strings.ReplaceAll(safeReq, "-", "_")))
		envs := []string{
			"KMOCKGPU_STRICT_ISOLATION=1",
			fmt.Sprintf("%s_DRIVER=%s", envPrefix, driverName),
			fmt.Sprintf("%s_CLAIM_UID=%s", envPrefix, claimUID),
			fmt.Sprintf("%s_ALLOCATION_SET=%s", envPrefix, b.AllocSetUID),
			fmt.Sprintf("%s_ALLOCATION_DIR=%s", envPrefix, containerMountPath),
			fmt.Sprintf("%s_VISIBLE_DEVICE=%s", envPrefix, b.Device.Identity.VendorUUID),
		}
		if b.ShareID != "" {
			envs = append(envs, fmt.Sprintf("%s_SHARE_ID=%s", envPrefix, b.ShareID))
		}

		edits := cdi.ContainerEdits{Env: envs}
		if b.AllocDir != "" {
			edits.Mounts = []cdi.Mount{{
				HostPath:      b.AllocDir,
				ContainerPath: containerMountPath,
				Options:       roOpts,
			}}
		}
		cdiDevices = append(cdiDevices, cdi.Device{
			Name: entryName,
			Annotations: map[string]string{
				"kmockgpu.io/device-uid": b.Device.Identity.UID,
				"kmockgpu.io/request":    b.RequestName,
				"kmockgpu.io/alloc-set":  b.AllocSetUID,
				"kmockgpu.io/share-id":   b.ShareID,
			},
			ContainerEdits: edits,
		})
		bKey := BindingKey(b.RequestName, devName, b.ShareID)
		cdiIDsByKey[bKey] = []string{fmt.Sprintf("%s=%s", cdiKind, entryName)}
	}

	genAt := now.UTC()
	expAt := genAt.Add(m.ttl)
	spec := cdi.Spec{
		CDIVersion: cdi.CDISpecVersion,
		Kind:       cdiKind,
		Annotations: map[string]string{
			cdi.AnnoAgentEpoch:  strconv.FormatUint(agentEpoch, 10),
			cdi.AnnoRevision:    strconv.FormatUint(revision, 10),
			cdi.AnnoGeneratedAt: genAt.Format(time.RFC3339Nano),
			cdi.AnnoExpiresAt:   expAt.Format(time.RFC3339Nano),
			AnnoDRAClaimUID:     claimUID,
			AnnoDRADriver:       driverName,
			AnnoDRAGen:          strconv.FormatUint(generation, 10),
		},
		Devices: cdiDevices,
	}

	mac, err := m.computeHMAC(&spec)
	if err != nil {
		return "", nil, err
	}
	spec.Annotations[cdi.AnnoHMAC] = mac

	raw, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return "", nil, err
	}
	path := m.SpecPath(driverName, claimUID)
	// P0-11: Unique temp file avoids concurrent .tmp collisions!
	tmp, err := os.CreateTemp(m.cdiDir, "kmockgpu-dra-*.tmp")
	if err != nil {
		return "", nil, err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", nil, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", nil, err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		_ = os.Remove(tmpName)
		return "", nil, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return "", nil, err
	}
	return path, cdiIDsByKey, nil
}

// BindingKey builds a unique lookup key for (requestName, deviceName, shareID).
func BindingKey(requestName, deviceName, shareID string) string {
	return requestName + "|" + deviceName + "|" + shareID
}

// VerifyClaimSpec enforces E15 Fail-Closed verification on a per-claim DRA CDI spec,
// binding driverName, claimUID (prevents cross-claim replay! Codex P0-14), epoch, expiry,
// trailing EOF, top-level + device-level read-only mounts, and mount path containment (Codex P2-02).
func (m *ClaimCDIManager) VerifyClaimSpec(driverName, claimUID string, expectedEpoch uint64, now time.Time) (*cdi.Spec, error) {
	if expectedEpoch == 0 {
		return nil, fmt.Errorf("%w: expectedEpoch must be > 0", cdi.ErrCDIStaleEpoch)
	}
	path := m.SpecPath(driverName, claimUID)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", cdi.ErrCDIMissing, path)
		}
		return nil, fmt.Errorf("%w: read %s: %v", cdi.ErrCDICorrupt, path, err)
	}

	var spec cdi.Spec
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		return nil, fmt.Errorf("%w: strict parse %s: %v", cdi.ErrCDICorrupt, path, err)
	}
	// P2-02: Enforce single JSON document (reject trailing garbage!).
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing content after JSON document in %s", cdi.ErrCDICorrupt, path)
	}

	expectedKind := fmt.Sprintf("%s/claim", driverName)
	if spec.Kind != expectedKind || spec.CDIVersion != cdi.CDISpecVersion {
		return nil, fmt.Errorf("%w: kind/version mismatch", cdi.ErrCDICorrupt)
	}

	// P0-14: Bind signed annotations strictly to BOTH requested driverName AND claimUID!
	if spec.Annotations[AnnoDRAClaimUID] != claimUID {
		return nil, fmt.Errorf("%w: claimUID replay mismatch (spec=%q expected=%q)",
			cdi.ErrCDICorrupt, spec.Annotations[AnnoDRAClaimUID], claimUID)
	}
	if spec.Annotations[AnnoDRADriver] != driverName {
		return nil, fmt.Errorf("%w: driver mismatch (spec=%q expected=%q)",
			cdi.ErrCDICorrupt, spec.Annotations[AnnoDRADriver], driverName)
	}

	recordedMAC := spec.Annotations[cdi.AnnoHMAC]
	computedMAC, err := m.computeHMAC(&spec)
	if err != nil || recordedMAC == "" || !hmac.Equal([]byte(recordedMAC), []byte(computedMAC)) {
		return nil, fmt.Errorf("%w: HMAC mismatch on %s", cdi.ErrCDICorrupt, path)
	}

	epoch, err := strconv.ParseUint(spec.Annotations[cdi.AnnoAgentEpoch], 10, 64)
	if err != nil || epoch == 0 || epoch != expectedEpoch {
		return nil, fmt.Errorf("%w: spec epoch=%q expected=%d", cdi.ErrCDIStaleEpoch, spec.Annotations[cdi.AnnoAgentEpoch], expectedEpoch)
	}

	expAt, err := time.Parse(time.RFC3339Nano, spec.Annotations[cdi.AnnoExpiresAt])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid expiresAt", cdi.ErrCDICorrupt)
	}
	if !now.UTC().Before(expAt) {
		return nil, fmt.Errorf("%w: DRA CDI spec expired at %s", cdi.ErrCDIExpired, expAt.Format(time.RFC3339))
	}

	// P2-02: Validate BOTH top-level AND device-level mounts are strictly RO and within DRAMountBasePath.
	for _, mt := range spec.ContainerEdits.Mounts {
		if err := validateDRAMount(mt); err != nil {
			return nil, err
		}
	}
	for _, d := range spec.Devices {
		for _, mt := range d.ContainerEdits.Mounts {
			if err := validateDRAMount(mt); err != nil {
				return nil, err
			}
		}
	}
	return &spec, nil
}

func validateDRAMount(mt cdi.Mount) error {
	if !isReadOnlyMount(mt.Options) {
		return fmt.Errorf("%w: %s", cdi.ErrCDIWritableMount, mt.ContainerPath)
	}
	clean := filepath.Clean(mt.ContainerPath)
	if !strings.HasPrefix(clean, DRAMountBasePath+"/") {
		return fmt.Errorf("%w: mount destination %q escapes %s", cdi.ErrCDICorrupt, mt.ContainerPath, DRAMountBasePath)
	}
	return nil
}

// RemoveClaimSpec removes a claim's CDI spec on NodeUnprepareResources.
func (m *ClaimCDIManager) RemoveClaimSpec(driverName, claimUID string) error {
	err := os.Remove(m.SpecPath(driverName, claimUID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// RemoveDriverSpecs removes ONLY CDI specs owned by driverName (Codex P2-01: never wipes other drivers' specs!).
func (m *ClaimCDIManager) RemoveDriverSpecs(driverName string) error {
	entries, err := os.ReadDir(m.cdiDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	prefix := fmt.Sprintf("kmockgpu-dra-%s-", sanitizeFilenamePart(driverName))
	var errs []error
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) && strings.HasSuffix(e.Name(), ".json") {
			if rerr := os.Remove(filepath.Join(m.cdiDir, e.Name())); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				errs = append(errs, rerr)
			}
		}
	}
	return errors.Join(errs...)
}

// RemoveAll removes all kmockgpu-dra-*.json files in cdiDir (full uninstall only).
func (m *ClaimCDIManager) RemoveAll() error {
	entries, err := os.ReadDir(m.cdiDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var errs []error
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "kmockgpu-dra-") && strings.HasSuffix(e.Name(), ".json") {
			if rerr := os.Remove(filepath.Join(m.cdiDir, e.Name())); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				errs = append(errs, rerr)
			}
		}
	}
	return errors.Join(errs...)
}

func (m *ClaimCDIManager) computeHMAC(spec *cdi.Spec) (string, error) {
	cp := *spec
	cp.Annotations = make(map[string]string, len(spec.Annotations))
	for k, v := range spec.Annotations {
		if k == cdi.AnnoHMAC {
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

func sanitizeFilenamePart(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '.' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteRune('-')
		}
	}
	out := strings.Trim(b.String(), "-.")
	if out == "" {
		return "x"
	}
	return out
}

func isReadOnlyMount(opts []string) bool {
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
