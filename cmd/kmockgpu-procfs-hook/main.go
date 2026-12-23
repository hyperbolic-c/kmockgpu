package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/hyperbolic-c/kmockgpu/pkg/procfs"
)

func main() {
	var (
		probeOnly   = flag.Bool("probe", false, "Probe Linux >= 5.12 Mount API support and exit 0 if supported, 1 otherwise")
		allowedRoot = flag.String("allowed-root", procfs.DefaultAllowedSourceRoot, "Authoritative host root directory under which procfs mock sources must reside")
		source      = flag.String("source", "", "Optional host source path override (defaults to OCI annotation kmockgpu.io/procfs-source)")
		target      = flag.String("target", "", "Optional container target path override (must stay under /proc/driver; defaults to kmockgpu.io/procfs-target or /proc/driver)")
		dryRun      = flag.Bool("dry-run", false, "Validate OCI state and containment without issuing mount syscalls")
	)
	flag.Parse()

	if *probeOnly {
		res := procfs.ProbeMountAPISupport()
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
		if !res.Supported {
			os.Exit(1)
		}
		return
	}

	opts := procfs.HookOptions{
		AllowedSourceRoot: *allowedRoot,
		SourceOverride:    *source,
		TargetOverride:    *target,
		DryRun:            *dryRun,
		RequirePID:        !*dryRun,
	}
	if _, err := procfs.RunHook(os.Stdin, opts, procfs.OSMountAPIMounter{}); err != nil {
		fmt.Fprintf(os.Stderr, "kmockgpu-procfs-hook failed: %v\n", err)
		os.Exit(1)
	}
}
