package agent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hyperbolic-c/kmockgpu/api/v1alpha1"
	"github.com/hyperbolic-c/kmockgpu/pkg/ownership"
)

// OwnershipCheckpoint persists the last committed group OwnershipPlan & Fidelity to StateRoot
// so reloading a modified Profile while WAL allocations remain active compares the NEW profile
// against the PREVIOUSLY COMMITTED ownership plan rather than against itself (Codex P1-20).
type OwnershipCheckpoint struct {
	Groups map[string]GroupOwnershipRecord `json:"groups"`
}

type GroupOwnershipRecord struct {
	Fidelity      ownership.FidelityLevel `json:"fidelity"`
	OwnershipPlan ownership.OwnershipPlan `json:"ownershipPlan"`
}

func loadOwnershipCheckpoint(path string) (*OwnershipCheckpoint, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read ownership checkpoint %s: %w", path, err)
	}
	var cp OwnershipCheckpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, fmt.Errorf("parse ownership checkpoint %s: %w", path, err)
	}
	if cp.Groups == nil {
		cp.Groups = make(map[string]GroupOwnershipRecord)
	}
	return &cp, nil
}

func saveOwnershipCheckpoint(path string, groups []v1alpha1.AcceleratorGroupSpec) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	cp := OwnershipCheckpoint{
		Groups: make(map[string]GroupOwnershipRecord, len(groups)),
	}
	for _, g := range groups {
		cp.Groups[g.Name] = GroupOwnershipRecord{
			Fidelity:      g.Fidelity,
			OwnershipPlan: g.OwnershipPlan,
		}
	}
	raw, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "ownership-cp-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
