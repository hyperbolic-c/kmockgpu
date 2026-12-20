package inject

import (
	"fmt"
	"strings"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/dra"
)

// VerifyContainerDRACDI enforces E15 Fail-Closed verification at container-creation consumption time
// (inside kmockgpu-nri CreateContainer) for every DRA mount under /run/kmockgpu/dra/<driver>/<claimUID>/...
// so a tampered, expired, stale-epoch, or replayed DRA CDI file is rejected BEFORE the container starts (Codex P0-14)!
func VerifyContainerDRACDI(cdiDir, keyPath string, agentEpoch uint64, mountDestinations []string, now time.Time) error {
	if cdiDir == "" || len(mountDestinations) == 0 {
		return nil
	}
	type claimTarget struct {
		driver   string
		claimUID string
	}
	seen := make(map[claimTarget]bool)
	prefix := dra.DRAMountBasePath + "/"
	for _, dst := range mountDestinations {
		if !strings.HasPrefix(dst, prefix) {
			continue
		}
		rest := strings.TrimPrefix(dst, prefix)
		parts := strings.Split(rest, "/")
		if len(parts) < 3 || parts[0] == "" || parts[1] == "" {
			return fmt.Errorf("E15 fail-closed: malformed DRA mount path %q", dst)
		}
		seen[claimTarget{driver: parts[0], claimUID: parts[1]}] = true
	}
	if len(seen) == 0 {
		return nil
	}
	mgr, err := dra.NewClaimCDIManager(cdiDir, keyPath, 5*time.Minute)
	if err != nil {
		return fmt.Errorf("E15 fail-closed: open DRA ClaimCDIManager: %w", err)
	}
	for t := range seen {
		if _, err := mgr.VerifyClaimSpec(t.driver, t.claimUID, agentEpoch, now); err != nil {
			return fmt.Errorf("E15 fail-closed DRA CDI consumption rejected (%s/%s): %w", t.driver, t.claimUID, err)
		}
	}
	return nil
}
