//go:build !linux

package procfs

import (
	"fmt"
	"runtime"
)

// OSMountAPIMounter is the non-Linux fail-closed stub.
type OSMountAPIMounter struct{}

// ProbeMountAPISupport reports unsupported on non-Linux hosts.
func ProbeMountAPISupport() KernelMountProbe {
	return KernelMountProbe{
		Supported:     false,
		KernelRelease: runtime.GOOS,
		Reason:        "Linux >= 5.12 Mount API required (non-Linux host)",
	}
}

func (OSMountAPIMounter) Probe() KernelMountProbe {
	return ProbeMountAPISupport()
}

func (OSMountAPIMounter) BindMountRO(_ BindMountRequest) error {
	return fmt.Errorf("%w: host OS is %s", ErrMountAPIUnsupported, runtime.GOOS)
}
