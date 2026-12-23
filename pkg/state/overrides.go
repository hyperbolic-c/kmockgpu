package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"
)

// DeviceTelemetryOverride stores explicit operator-set telemetry overrides targeting a stable DeviceUID (§4.4).
// Explicit non-expired overrides ALWAYS take precedence over Synthetic Telemetry (never overwritten by AllocWatch).
type DeviceTelemetryOverride struct {
	OperationID          string    `yaml:"operationID" json:"operationID"`
	Source               string    `yaml:"source,omitempty" json:"source,omitempty"` // "" / "manual" | "console" (Codex P1-12)
	DeviceUID            string    `yaml:"deviceUID" json:"deviceUID"`
	TemperatureMilliC    *int64    `yaml:"temperatureMilliC,omitempty" json:"temperatureMilliC,omitempty"`
	PowerUsageMilliWatts *int64    `yaml:"powerUsageMilliWatts,omitempty" json:"powerUsageMilliWatts,omitempty"`
	MemoryUsedBytes      *uint64   `yaml:"memoryUsedBytes,omitempty" json:"memoryUsedBytes,omitempty"`
	ComputeUtilBP        *int64    `yaml:"computeUtilBP,omitempty" json:"computeUtilBP,omitempty"`
	ExpiresAt            time.Time `yaml:"expiresAt,omitempty" json:"expiresAt,omitempty"`
}

// OverridesFile is persisted atomically to overrides.yaml under an independent stable overrides.yaml.lock flock (§4.4).
type OverridesFile struct {
	Revision  uint64                             `yaml:"revision" json:"revision"`
	UpdatedAt time.Time                          `yaml:"updatedAt" json:"updatedAt"`
	Devices   map[string]DeviceTelemetryOverride `yaml:"devices" json:"devices"`
}

// OverridesStore manages concurrent-safe, flock-protected, atomic-rename overrides.yaml updates.
type OverridesStore struct {
	mu       sync.Mutex
	path     string
	lockPath string
}

// NewOverridesStore opens an OverridesStore at path (e.g., /var/lib/kmockgpu/state/overrides.yaml).
func NewOverridesStore(path string) (*OverridesStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, err
	}
	return &OverridesStore{
		path:     path,
		lockPath: path + ".lock",
	}, nil
}

// Load reads overrides.yaml and filters out expired entries relative to now.
func (s *OverridesStore) Load(now time.Time) (*OverridesFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked(now)
}

// Upsert applies an operator telemetry override with optimistic revision check, flock serialization, and atomic rename.
// Pass expectedRevision == 0 to skip optimistic version check.
func (s *OverridesStore) Upsert(ov DeviceTelemetryOverride, expectedRevision uint64, now time.Time) (*OverridesFile, error) {
	if ov.DeviceUID == "" {
		return nil, errors.New("override deviceUID must not be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	unlock, err := s.acquireFlock()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cur, err := s.loadLocked(now)
	if err != nil {
		return nil, err
	}
	if expectedRevision > 0 && cur.Revision != expectedRevision {
		return nil, fmt.Errorf("overrides revision conflict: expected %d, actual %d", expectedRevision, cur.Revision)
	}
	if cur.Devices == nil {
		cur.Devices = make(map[string]DeviceTelemetryOverride)
	}
	cur.Revision++
	cur.UpdatedAt = now.UTC()
	cur.Devices[ov.DeviceUID] = ov

	if err := s.saveAtomicLocked(cur); err != nil {
		return nil, err
	}
	return cur, nil
}

// DeleteIfSource atomically deletes an override for deviceUID ONLY if its persisted Source matches expectedSource
// (preventing console sync from wiping a newer manual kmockctl override on the same device; Codex P1-12).
func (s *OverridesStore) DeleteIfSource(deviceUID, expectedSource string, now time.Time) (bool, *OverridesFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	unlock, err := s.acquireFlock()
	if err != nil {
		return false, nil, err
	}
	defer unlock()

	cur, err := s.loadLocked(now)
	if err != nil {
		return false, nil, err
	}
	existing, ok := cur.Devices[deviceUID]
	if !ok || existing.Source != expectedSource {
		return false, cur, nil
	}
	delete(cur.Devices, deviceUID)
	cur.Revision++
	cur.UpdatedAt = now.UTC()
	if err := s.saveAtomicLocked(cur); err != nil {
		return false, nil, err
	}
	return true, cur, nil
}

// Delete removes an explicit override for deviceUID.
func (s *OverridesStore) Delete(deviceUID string, now time.Time) (*OverridesFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	unlock, err := s.acquireFlock()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cur, err := s.loadLocked(now)
	if err != nil {
		return nil, err
	}
	delete(cur.Devices, deviceUID)
	cur.Revision++
	cur.UpdatedAt = now.UTC()
	if err := s.saveAtomicLocked(cur); err != nil {
		return nil, err
	}
	return cur, nil
}

func (s *OverridesStore) loadLocked(now time.Time) (*OverridesFile, error) {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &OverridesFile{Devices: make(map[string]DeviceTelemetryOverride)}, nil
		}
		return nil, err
	}
	var out OverridesFile
	if err := yaml.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("parse overrides.yaml: %w", err)
	}
	if out.Devices == nil {
		out.Devices = make(map[string]DeviceTelemetryOverride)
	}
	// Prune expired TTL entries on read.
	for uid, ov := range out.Devices {
		if !ov.ExpiresAt.IsZero() && now.After(ov.ExpiresAt) {
			delete(out.Devices, uid)
		}
	}
	return &out, nil
}

func (s *OverridesStore) saveAtomicLocked(doc *OverridesFile) error {
	data, err := yaml.Marshal(doc)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *OverridesStore) acquireFlock() (func(), error) {
	lf, err := os.OpenFile(s.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock file %s: %w", s.lockPath, err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX); err != nil {
		_ = lf.Close()
		return nil, fmt.Errorf("flock %s: %w", s.lockPath, err)
	}
	return func() {
		_ = syscall.Flock(int(lf.Fd()), syscall.LOCK_UN)
		_ = lf.Close()
	}, nil
}
