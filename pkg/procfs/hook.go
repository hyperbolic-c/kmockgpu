package procfs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	DefaultAllowedSourceRoot = "/var/lib/kmockgpu/hw"
	AllowedProcDriverPrefix  = "/proc/driver"
	AnnoProcfsSource         = "kmockgpu.io/procfs-source"
	AnnoProcfsTarget         = "kmockgpu.io/procfs-target"

	maxOCIStateBytes  = 1 << 20 // 1 MiB
	maxOCIConfigBytes = 4 << 20 // 4 MiB
)

var (
	ErrMountAPIUnsupported = errors.New("Linux >= 5.12 Mount API (openat2/open_tree/mount_setattr/move_mount) is unavailable")
	ErrUnsafePath          = errors.New("unsafe or unauthorized procfs-hook path (fail-closed)")
	ErrInvalidOCIState     = errors.New("invalid OCI hook state")
)

// OCIState models the OCI Runtime Specification Hook state JSON passed on stdin.
type OCIState struct {
	OCIVersion  string            `json:"ociVersion"`
	ID          string            `json:"id"`
	Status      string            `json:"status"`
	Pid         int               `json:"pid"`
	Bundle      string            `json:"bundle"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type ociConfigMinimal struct {
	Root struct {
		Path string `json:"path"`
	} `json:"root"`
}

// KernelMountProbe reports whether the host kernel supports the safe Linux >= 5.12 Mount API.
type KernelMountProbe struct {
	Supported     bool   `json:"supported"`
	KernelRelease string `json:"kernelRelease"`
	Reason        string `json:"reason,omitempty"`
}

// BindMountRequest is a validated, containment-checked read-only bind mount request.
// ContainerPID binds mounting on Linux directly to /proc/<pid>/root (the verified container mount namespace, Codex P0-06).
type BindMountRequest struct {
	ContainerPID      int
	AllowedSourceRoot string
	SourceRelPath     string // Relative to AllowedSourceRoot (never escapes, no symlinks)
	RootfsPath        string // Resolved OCI bundle rootfs directory
	TargetRelPath     string // Strictly "proc/driver" or "proc/driver/<subpath>"
}

// HookResult distinguishes dry-run validation from actual mount execution (Codex P2-03).
type HookResult struct {
	Validated bool
	Mounted   bool
	Request   *BindMountRequest
}

// Mounter executes kernel mount probing and safe RO bind-mounting.
type Mounter interface {
	Probe() KernelMountProbe
	BindMountRO(req BindMountRequest) error
}

// HookOptions configures one invocation of kmockgpu-procfs-hook.
type HookOptions struct {
	AllowedSourceRoot string
	SourceOverride    string // Optional CLI override (otherwise read from OCI annotation kmockgpu.io/procfs-source)
	TargetOverride    string // Optional CLI override (otherwise kmockgpu.io/procfs-target or /proc/driver)
	DryRun            bool
	RequirePID        bool
}

// RunHook parses OCI state from stdin, enforces fail-closed path containment and symlink checks,
// and performs a read-only Linux >= 5.12 bind mount onto the container's /proc/driver subtree.
// Returns HookResult distinguishing validation (--dry-run) from actual execution (Codex P2-03).
func RunHook(stdin io.Reader, opts HookOptions, mounter Mounter) (HookResult, error) {
	if mounter == nil {
		return HookResult{}, errors.New("mounter must not be nil")
	}
	state, err := ParseOCIState(stdin)
	if err != nil {
		return HookResult{}, err
	}
	req, err := PrepareMountRequest(state, opts)
	if err != nil {
		return HookResult{}, err
	}
	if req == nil {
		return HookResult{}, nil
	}
	if opts.DryRun {
		return HookResult{Validated: true, Mounted: false, Request: req}, nil
	}
	if err := mounter.BindMountRO(*req); err != nil {
		return HookResult{Validated: true, Mounted: false, Request: req}, err
	}
	return HookResult{Validated: true, Mounted: true, Request: req}, nil
}

// ParseOCIState strictly parses OCI runtime hook state JSON from r (bounded size, single JSON object).
func ParseOCIState(r io.Reader) (*OCIState, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil stdin", ErrInvalidOCIState)
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxOCIStateBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read stdin: %v", ErrInvalidOCIState, err)
	}
	if len(raw) > maxOCIStateBytes {
		return nil, fmt.Errorf("%w: stdin exceeds %d bytes", ErrInvalidOCIState, maxOCIStateBytes)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("%w: empty OCI state", ErrInvalidOCIState)
	}
	var st OCIState
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&st); err != nil {
		return nil, fmt.Errorf("%w: decode JSON: %v", ErrInvalidOCIState, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data after OCI state JSON", ErrInvalidOCIState)
	}
	if strings.TrimSpace(st.ID) == "" {
		return nil, fmt.Errorf("%w: missing container id", ErrInvalidOCIState)
	}
	if strings.TrimSpace(st.Bundle) == "" || !filepath.IsAbs(st.Bundle) {
		return nil, fmt.Errorf("%w: bundle must be an absolute path", ErrInvalidOCIState)
	}
	if hasPathTraversalOrNUL(st.Bundle) {
		return nil, fmt.Errorf("%w: unsafe bundle path %q", ErrUnsafePath, st.Bundle)
	}
	return &st, nil
}

// PrepareMountRequest resolves container rootfs and strictly validates source & target containment.
// Returns (nil, nil) if neither SourceOverride nor kmockgpu.io/procfs-source is set.
func PrepareMountRequest(state *OCIState, opts HookOptions) (*BindMountRequest, error) {
	if state == nil {
		return nil, fmt.Errorf("%w: nil OCI state", ErrInvalidOCIState)
	}
	if opts.RequirePID && state.Pid <= 0 {
		return nil, fmt.Errorf("%w: pid must be > 0 (got %d)", ErrInvalidOCIState, state.Pid)
	}

	source := strings.TrimSpace(opts.SourceOverride)
	if source == "" && state.Annotations != nil {
		source = strings.TrimSpace(state.Annotations[AnnoProcfsSource])
	}
	if source == "" {
		return nil, nil
	}

	allowedRoot := strings.TrimSpace(opts.AllowedSourceRoot)
	if allowedRoot == "" {
		allowedRoot = DefaultAllowedSourceRoot
	}
	if !filepath.IsAbs(allowedRoot) || hasPathTraversalOrNUL(allowedRoot) {
		return nil, fmt.Errorf("%w: invalid allowedSourceRoot %q", ErrUnsafePath, allowedRoot)
	}
	allowedRoot = filepath.Clean(allowedRoot)
	if err := verifyDirectoryNoSymlinkFinal(allowedRoot); err != nil {
		return nil, fmt.Errorf("%w: allowedSourceRoot %q: %v", ErrUnsafePath, allowedRoot, err)
	}

	if !filepath.IsAbs(source) || hasPathTraversalOrNUL(source) {
		return nil, fmt.Errorf("%w: source path %q must be clean absolute path", ErrUnsafePath, source)
	}
	cleanSource := filepath.Clean(source)
	relSource, err := filepath.Rel(allowedRoot, cleanSource)
	if err != nil || relSource == "." || relSource == "" || relSource == ".." || strings.HasPrefix(relSource, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("%w: source %q escapes allowedSourceRoot %q", ErrUnsafePath, source, allowedRoot)
	}
	if err := rejectSymlinksBeneath(allowedRoot, relSource); err != nil {
		return nil, fmt.Errorf("%w: source symlink check failed: %v", ErrUnsafePath, err)
	}

	target := strings.TrimSpace(opts.TargetOverride)
	if target == "" && state.Annotations != nil {
		target = strings.TrimSpace(state.Annotations[AnnoProcfsTarget])
	}
	if target == "" {
		target = AllowedProcDriverPrefix
	}
	targetRel, err := validateProcDriverTarget(target)
	if err != nil {
		return nil, err
	}

	rootfs, err := resolveBundleRootfs(state.Bundle)
	if err != nil {
		return nil, err
	}

	return &BindMountRequest{
		ContainerPID:      state.Pid,
		AllowedSourceRoot: allowedRoot,
		SourceRelPath:     relSource,
		RootfsPath:        rootfs,
		TargetRelPath:     targetRel,
	}, nil
}

func validateProcDriverTarget(target string) (string, error) {
	if !filepath.IsAbs(target) || hasPathTraversalOrNUL(target) {
		return "", fmt.Errorf("%w: target %q must be clean absolute path under %s", ErrUnsafePath, target, AllowedProcDriverPrefix)
	}
	clean := filepath.Clean(target)
	if clean != AllowedProcDriverPrefix && !strings.HasPrefix(clean, AllowedProcDriverPrefix+"/") {
		return "", fmt.Errorf("%w: target %q is outside authorized %s subtree", ErrUnsafePath, target, AllowedProcDriverPrefix)
	}
	rel := strings.TrimPrefix(clean, "/")
	if rel == "" || strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("%w: invalid relative target %q", ErrUnsafePath, rel)
	}
	return rel, nil
}

func resolveBundleRootfs(bundle string) (string, error) {
	cleanBundle := filepath.Clean(bundle)
	if err := verifyDirectoryNoSymlinkFinal(cleanBundle); err != nil {
		return "", fmt.Errorf("%w: bundle %q: %v", ErrInvalidOCIState, cleanBundle, err)
	}
	cfgPath := filepath.Join(cleanBundle, "config.json")
	if fi, lerr := os.Lstat(cfgPath); lerr != nil {
		return "", fmt.Errorf("%w: stat bundle config.json: %v", ErrInvalidOCIState, lerr)
	} else if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%w: bundle config.json must be a regular non-symlink file", ErrUnsafePath)
	}
	f, err := os.Open(cfgPath)
	if err != nil {
		return "", fmt.Errorf("%w: open bundle config.json: %v", ErrInvalidOCIState, err)
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxOCIConfigBytes+1))
	if err != nil {
		return "", fmt.Errorf("%w: read bundle config.json: %v", ErrInvalidOCIState, err)
	}
	if len(raw) > maxOCIConfigBytes {
		return "", fmt.Errorf("%w: bundle config.json exceeds %d bytes", ErrInvalidOCIState, maxOCIConfigBytes)
	}
	var cfg ociConfigMinimal
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return "", fmt.Errorf("%w: parse bundle config.json: %v", ErrInvalidOCIState, err)
	}
	rootPath := strings.TrimSpace(cfg.Root.Path)
	if rootPath == "" {
		rootPath = "rootfs"
	}
	if hasPathTraversalOrNUL(rootPath) {
		return "", fmt.Errorf("%w: unsafe root.path %q", ErrUnsafePath, rootPath)
	}
	if !filepath.IsAbs(rootPath) {
		if err := rejectSymlinksBeneath(cleanBundle, rootPath); err != nil {
			return "", fmt.Errorf("%w: rootfs symlink check failed: %v", ErrUnsafePath, err)
		}
		rootPath = filepath.Join(cleanBundle, rootPath)
	}
	rootPath = filepath.Clean(rootPath)
	if err := verifyDirectoryNoSymlinkFinal(rootPath); err != nil {
		return "", fmt.Errorf("%w: rootfs %q: %v", ErrUnsafePath, rootPath, err)
	}
	return rootPath, nil
}

func hasPathTraversalOrNUL(p string) bool {
	if strings.ContainsRune(p, '\x00') {
		return true
	}
	for _, seg := range strings.Split(filepath.ToSlash(p), "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func verifyDirectoryNoSymlinkFinal(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink rejected: %s", path)
	}
	if !fi.IsDir() {
		return fmt.Errorf("not a directory: %s", path)
	}
	return nil
}

func rejectSymlinksBeneath(root, rel string) error {
	cur := root
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink component %q rejected", cur)
		}
	}
	return nil
}

// KernelMeetsMinimum512 checks whether a Linux kernel release string (e.g. "6.8.0-49-generic") is >= 5.12.
func KernelMeetsMinimum512(release string) bool {
	parts := strings.Split(strings.TrimSpace(release), ".")
	if len(parts) < 2 {
		return false
	}
	maj, err1 := strconv.Atoi(leadingDigits(parts[0]))
	min, err2 := strconv.Atoi(leadingDigits(parts[1]))
	if err1 != nil || err2 != nil {
		return false
	}
	return maj > 5 || (maj == 5 && min >= 12)
}

func leadingDigits(s string) string {
	for i, ch := range s {
		if ch < '0' || ch > '9' {
			return s[:i]
		}
	}
	return s
}
