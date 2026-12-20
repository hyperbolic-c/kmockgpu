package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hyperbolic-c/kmockgpu/pkg/capture"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]

	switch sub {
	case "collect":
		runCollect(args)
	case "scrub":
		runScrub(args)
	case "generate":
		runGenerate(args)
	case "diff":
		runDiff(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", sub)
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: kmock-capture <collect|scrub|generate|diff> [flags]")
}

func runCollect(args []string) {
	fs := flag.NewFlagSet("collect", flag.ExitOnError)
	sysPCI := fs.String("sys-pci", "/sys/bus/pci/devices", "Path to /sys/bus/pci/devices")
	procMod := fs.String("proc-modules", "/proc/modules", "Path to /proc/modules")
	devDir := fs.String("dev-dir", "/dev", "Path to /dev")
	outPath := fs.String("out", "", "Output JSON path (mode 0600; defaults to stdout)")
	_ = fs.Parse(args)
	rejectExtraArgs(fs)

	collector := capture.OSReadOnlyCollector{
		SysPCIDir:       *sysPCI,
		ProcModulesPath: *procMod,
		DevDir:          *devDir,
	}
	bundle, err := collector.Collect(context.Background())
	if err != nil {
		fmt.Fprintf(os.Stderr, "collect failed: %v\n", err)
		os.Exit(1)
	}
	// P2-09: Raw captures may contain host IPs/MACs -> always write 0600 atomically!
	writeJSON(*outPath, bundle, 0o600)
}

func runScrub(args []string) {
	fs := flag.NewFlagSet("scrub", flag.ExitOnError)
	inPath := fs.String("in", "", "Input raw CaptureBundle JSON path")
	outPath := fs.String("out", "", "Output scrubbed CaptureBundle JSON path (defaults to stdout)")
	salt := fs.String("salt", "", "Deterministic anonymization salt (defaults to KMOCKGPU_SCRUB_SALT env or built-in salt)")
	_ = fs.Parse(args)
	rejectExtraArgs(fs)

	if *inPath == "" {
		fmt.Fprintln(os.Stderr, "--in is required")
		os.Exit(2)
	}
	if *outPath != "" && sameCleanPath(*inPath, *outPath) {
		fmt.Fprintln(os.Stderr, "ERROR: --in and --out must not point to the same file")
		os.Exit(2)
	}
	effectiveSalt := *salt
	if effectiveSalt == "" {
		effectiveSalt = os.Getenv("KMOCKGPU_SCRUB_SALT")
	}

	var in capture.CaptureBundle
	readJSON(*inPath, &in)

	scrubbed, report, err := capture.Scrub(&in, effectiveSalt)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scrub failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "scrubbed: hostnames=%d ips=%d macs=%d uuids=%d serials=%d\n",
		report.HostnamesRedacted, report.IPsRedacted, report.MACsRedacted, report.UUIDsRedacted, report.SerialsRedacted)
	writeJSON(*outPath, scrubbed, 0o600)
}

func runGenerate(args []string) {
	fs := flag.NewFlagSet("generate", flag.ExitOnError)
	inPath := fs.String("in", "", "Input scrubbed CaptureBundle JSON path")
	profileName := fs.String("name", "captured-node", "Generated MockNodeProfile metadata.name")
	profileOut := fs.String("profile-out", "", "Output path for generated MockNodeProfile YAML")
	goldenOut := fs.String("golden-out", "", "Output path for generated GoldenSnapshot JSON")
	allowInferred := fs.Bool("allow-inferred", false, "Allow inferred fallback model/memory when SMI evidence is absent (non-authoritative approximate mode)")
	_ = fs.Parse(args)
	rejectExtraArgs(fs)

	if *inPath == "" {
		fmt.Fprintln(os.Stderr, "--in is required")
		os.Exit(2)
	}
	if (*profileOut != "" && sameCleanPath(*inPath, *profileOut)) || (*goldenOut != "" && sameCleanPath(*inPath, *goldenOut)) {
		fmt.Fprintln(os.Stderr, "ERROR: output path must not overwrite --in file")
		os.Exit(2)
	}
	var scrubbed capture.CaptureBundle
	readJSON(*inPath, &scrubbed)

	profYAML, golden, _, err := capture.GenerateWithOptions(&scrubbed, *profileName, capture.GenerateOptions{
		AllowInferred: *allowInferred,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "generate failed: %v\n", err)
		os.Exit(1)
	}

	if *profileOut != "" {
		if err := atomicWriteFile(*profileOut, profYAML, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write profile %s: %v\n", *profileOut, err)
			os.Exit(1)
		}
	} else {
		if _, err := os.Stdout.Write(profYAML); err != nil {
			fmt.Fprintf(os.Stderr, "write stdout: %v\n", err)
			os.Exit(1)
		}
	}

	if *goldenOut != "" {
		writeJSON(*goldenOut, golden, 0o644)
	}
}

func runDiff(args []string) {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	goldenPath := fs.String("golden", "", "Path to GoldenSnapshot JSON")
	candidatePath := fs.String("candidate", "", "Path to candidate CaptureBundle JSON")
	_ = fs.Parse(args)
	rejectExtraArgs(fs)

	if *goldenPath == "" || *candidatePath == "" {
		fmt.Fprintln(os.Stderr, "--golden and --candidate are required")
		os.Exit(2)
	}
	var golden capture.GoldenSnapshot
	readJSON(*goldenPath, &golden)
	var cand capture.CaptureBundle
	readJSON(*candidatePath, &cand)

	report := capture.Diff(&golden, &cand)
	writeJSON("", report, 0o644)
	if !report.Passed {
		os.Exit(1)
	}
}

func rejectExtraArgs(fs *flag.FlagSet) {
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unexpected positional arguments: %v\n", fs.Args())
		os.Exit(2)
	}
}

func sameCleanPath(a, b string) bool {
	aa, err1 := filepath.Abs(a)
	bb, err2 := filepath.Abs(b)
	if err1 != nil || err2 != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return aa == bb
}

func readJSON(path string, out any) {
	raw, err := os.ReadFile(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read %s: %v\n", path, err)
		os.Exit(1)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		fmt.Fprintf(os.Stderr, "decode %s: %v\n", path, err)
		os.Exit(1)
	}
}

func writeJSON(path string, v any, mode os.FileMode) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal json: %v\n", err)
		os.Exit(1)
	}
	raw = append(raw, '\n')
	if path == "" {
		if _, err := os.Stdout.Write(raw); err != nil {
			fmt.Fprintf(os.Stderr, "write stdout: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if err := atomicWriteFile(path, raw, mode); err != nil {
		fmt.Fprintf(os.Stderr, "write %s: %v\n", path, err)
		os.Exit(1)
	}
}

func atomicWriteFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".kmock-capture-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
