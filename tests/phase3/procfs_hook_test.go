package phase3_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/hyperbolic-c/kmockgpu/pkg/procfs"
)

type fakeMounter struct {
	probe procfs.KernelMountProbe
	calls []procfs.BindMountRequest
	err   error
}

func (f *fakeMounter) Probe() procfs.KernelMountProbe { return f.probe }
func (f *fakeMounter) BindMountRO(req procfs.BindMountRequest) error {
	f.calls = append(f.calls, req)
	return f.err
}

func makeTestOCIBundle(t *testing.T, rootRel string) (bundleDir, rootfsDir string) {
	t.Helper()
	base := t.TempDir()
	bundleDir = filepath.Join(base, "bundle")
	rootfsDir = filepath.Join(bundleDir, rootRel)
	if err := os.MkdirAll(filepath.Join(rootfsDir, "proc", "driver"), 0o755); err != nil {
		t.Fatalf("mkdir bundle rootfs: %v", err)
	}
	cfg := map[string]any{
		"ociVersion": "1.0.2",
		"root":       map[string]any{"path": rootRel},
	}
	raw, _ := json.Marshal(cfg)
	if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), raw, 0o644); err != nil {
		t.Fatalf("write config.json: %v", err)
	}
	return bundleDir, rootfsDir
}

func TestProcfsHook_ValidBindMountAndNoOp(t *testing.T) {
	bundleDir, rootfsDir := makeTestOCIBundle(t, "rootfs")
	allowedRoot := filepath.Join(t.TempDir(), "hw")
	srcDir := filepath.Join(allowedRoot, "proc", "nvidia")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatalf("mkdir srcDir: %v", err)
	}

	// 1. Valid OCI state with kmockgpu.io/procfs-source annotation -> calls BindMountRO with clean relative paths!
	st := procfs.OCIState{
		OCIVersion: "1.0.2",
		ID:         "ctr-1",
		Status:     "creating",
		Pid:        4242,
		Bundle:     bundleDir,
		Annotations: map[string]string{
			procfs.AnnoProcfsSource: srcDir,
			procfs.AnnoProcfsTarget: "/proc/driver/nvidia",
		},
	}
	raw, _ := json.Marshal(st)
	fm := &fakeMounter{probe: procfs.KernelMountProbe{Supported: true, KernelRelease: "6.8.0"}}
	res, err := procfs.RunHook(strings.NewReader(string(raw)), procfs.HookOptions{
		AllowedSourceRoot: allowedRoot,
		RequirePID:        true,
	}, fm)
	if err != nil {
		t.Fatalf("RunHook valid failed: %v", err)
	}
	if !res.Validated || !res.Mounted || len(fm.calls) != 1 {
		t.Fatalf("expected 1 BindMountRO call, res=%+v calls=%d", res, len(fm.calls))
	}
	got := fm.calls[0]
	if got.ContainerPID != 4242 {
		t.Fatalf("expected ContainerPID=4242, got %d", got.ContainerPID)
	}
	if got.AllowedSourceRoot != allowedRoot || got.SourceRelPath != filepath.Join("proc", "nvidia") {
		t.Fatalf("unexpected source fields: %+v", got)
	}
	if got.RootfsPath != rootfsDir || got.TargetRelPath != "proc/driver/nvidia" {
		t.Fatalf("unexpected target fields: %+v", got)
	}

	// 1b. Dry-run distinguishes Validated=true from Mounted=false (Codex P2-03)!
	fmDry := &fakeMounter{probe: procfs.KernelMountProbe{Supported: true, KernelRelease: "6.8.0"}}
	resDry, err := procfs.RunHook(strings.NewReader(string(raw)), procfs.HookOptions{
		AllowedSourceRoot: allowedRoot,
		DryRun:            true,
	}, fmDry)
	if err != nil || !resDry.Validated || resDry.Mounted || len(fmDry.calls) != 0 {
		t.Fatalf("expected dry-run Validated=true Mounted=false, got res=%+v calls=%d err=%v", resDry, len(fmDry.calls), err)
	}

	// 2. Non-kmockgpu container (no annotation, no override) -> clean no-op!
	stNoOp := procfs.OCIState{
		OCIVersion: "1.0.2",
		ID:         "ctr-normal",
		Status:     "creating",
		Pid:        4243,
		Bundle:     bundleDir,
	}
	rawNoOp, _ := json.Marshal(stNoOp)
	fm2 := &fakeMounter{probe: procfs.KernelMountProbe{Supported: true, KernelRelease: "6.8.0"}}
	res2, err := procfs.RunHook(strings.NewReader(string(rawNoOp)), procfs.HookOptions{
		AllowedSourceRoot: allowedRoot,
		RequirePID:        true,
	}, fm2)
	if err != nil || res2.Validated || res2.Mounted || len(fm2.calls) != 0 {
		t.Fatalf("expected clean no-op for non-kmockgpu container, got res=%+v calls=%d err=%v", res2, len(fm2.calls), err)
	}
}

func TestProcfsHook_FailClosedSecurityBoundaries(t *testing.T) {
	bundleDir, _ := makeTestOCIBundle(t, "rootfs")
	allowedRoot := filepath.Join(t.TempDir(), "hw")
	validSrc := filepath.Join(allowedRoot, "proc", "nvidia")
	if err := os.MkdirAll(validSrc, 0o755); err != nil {
		t.Fatalf("mkdir validSrc: %v", err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret")
	if err := os.MkdirAll(outsideFile, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	symlinkEscape := filepath.Join(allowedRoot, "proc", "escape-link")
	if err := os.Symlink(outsideFile, symlinkEscape); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	cases := []struct {
		name   string
		source string
		target string
		pid    int
	}{
		{name: "source_escapes_allowed_root", source: outsideFile, target: "/proc/driver/nvidia", pid: 100},
		{name: "source_equals_allowed_root", source: allowedRoot, target: "/proc/driver/nvidia", pid: 100},
		{name: "source_dotdot_traversal", source: allowedRoot + "/proc/../outside", target: "/proc/driver/nvidia", pid: 100},
		{name: "source_symlink_escape", source: symlinkEscape, target: "/proc/driver/nvidia", pid: 100},
		{name: "target_outside_proc_driver", source: validSrc, target: "/etc/passwd", pid: 100},
		{name: "target_proc_driver_prefix_spoof", source: validSrc, target: "/proc/driver2/nvidia", pid: 100},
		{name: "target_dotdot_escape", source: validSrc, target: "/proc/driver/../../etc", pid: 100},
		{name: "missing_pid", source: validSrc, target: "/proc/driver/nvidia", pid: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := procfs.OCIState{
				OCIVersion: "1.0.2",
				ID:         "ctr-bad",
				Pid:        tc.pid,
				Bundle:     bundleDir,
				Annotations: map[string]string{
					procfs.AnnoProcfsSource: tc.source,
					procfs.AnnoProcfsTarget: tc.target,
				},
			}
			raw, _ := json.Marshal(st)
			fm := &fakeMounter{probe: procfs.KernelMountProbe{Supported: true, KernelRelease: "6.8.0"}}
			res, err := procfs.RunHook(strings.NewReader(string(raw)), procfs.HookOptions{
				AllowedSourceRoot: allowedRoot,
				RequirePID:        true,
			}, fm)
			if err == nil {
				t.Fatalf("expected fail-closed rejection for %s, got nil (res=%+v)", tc.name, res)
			}
			if len(fm.calls) != 0 {
				t.Fatalf("BindMountRO must NEVER be called on rejected input %s", tc.name)
			}
		})
	}
}

func TestProcfsHook_KernelVersion512GateAndOSProbe(t *testing.T) {
	if !procfs.KernelMeetsMinimum512("5.12.0") {
		t.Fatal("5.12.0 must pass >= 5.12 check")
	}
	if !procfs.KernelMeetsMinimum512("6.8.0-49-generic") {
		t.Fatal("6.8.0-49-generic must pass >= 5.12 check")
	}
	if procfs.KernelMeetsMinimum512("5.11.22") {
		t.Fatal("5.11.22 must fail >= 5.12 check")
	}
	if procfs.KernelMeetsMinimum512("4.19.0-27-amd64") {
		t.Fatal("4.19.0 must fail >= 5.12 check")
	}

	probe := procfs.ProbeMountAPISupport()
	if runtime.GOOS != "linux" {
		if probe.Supported {
			t.Fatalf("non-Linux host (%s) must report Supported=false", runtime.GOOS)
		}
		err := (procfs.OSMountAPIMounter{}).BindMountRO(procfs.BindMountRequest{})
		if !errors.Is(err, procfs.ErrMountAPIUnsupported) {
			t.Fatalf("expected ErrMountAPIUnsupported on %s, got %v", runtime.GOOS, err)
		}
	} else {
		if probe.KernelRelease == "" {
			t.Fatal("Linux ProbeMountAPISupport returned empty KernelRelease")
		}
	}
}
