//go:build linux

package procfs

import (
	"bytes"
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// OSMountAPIMounter executes Linux >= 5.12 safe read-only bind mounts using
// openat2(RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS|RESOLVE_NO_XDEV) ->
// open_tree(OPEN_TREE_CLONE) -> mount_setattr(MOUNT_ATTR_RDONLY|NOSUID|NODEV|NOEXEC) ->
// verified container /proc/<pid>/root procfs check -> move_mount (Codex P0-06 & P0-07).
type OSMountAPIMounter struct{}

// Probe checks both Linux kernel release >= 5.12 and non-ENOSYS availability of all four Mount API syscalls.
func (OSMountAPIMounter) Probe() KernelMountProbe {
	return ProbeMountAPISupport()
}

// ProbeMountAPISupport probes kernel >= 5.12 and openat2/open_tree/mount_setattr/move_mount support.
func ProbeMountAPISupport() KernelMountProbe {
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		return KernelMountProbe{Supported: false, Reason: fmt.Sprintf("uname failed: %v", err)}
	}
	rel := string(bytes.TrimRight(u.Release[:], "\x00"))
	if !KernelMeetsMinimum512(rel) {
		return KernelMountProbe{
			Supported:     false,
			KernelRelease: rel,
			Reason:        fmt.Sprintf("kernel %s < 5.12 (requires openat2/open_tree/mount_setattr/move_mount)", rel),
		}
	}

	if _, err := unix.Openat2(-1, "", &unix.OpenHow{}); errors.Is(err, unix.ENOSYS) {
		return KernelMountProbe{Supported: false, KernelRelease: rel, Reason: "openat2 syscall unavailable (ENOSYS)"}
	}
	if _, err := unix.OpenTree(-1, "", 0); errors.Is(err, unix.ENOSYS) {
		return KernelMountProbe{Supported: false, KernelRelease: rel, Reason: "open_tree syscall unavailable (ENOSYS)"}
	}
	if err := unix.MountSetattr(-1, "", 0, &unix.MountAttr{}); errors.Is(err, unix.ENOSYS) {
		return KernelMountProbe{Supported: false, KernelRelease: rel, Reason: "mount_setattr syscall unavailable (ENOSYS)"}
	}
	if err := unix.MoveMount(-1, "", -1, "", 0); errors.Is(err, unix.ENOSYS) {
		return KernelMountProbe{Supported: false, KernelRelease: rel, Reason: "move_mount syscall unavailable (ENOSYS)"}
	}

	return KernelMountProbe{
		Supported:     true,
		KernelRelease: rel,
	}
}

// BindMountRO performs a race-free, symlink-proof, no-xdev, strictly read-only bind mount
// anchored directly to the verified container PID's mount namespace root (/proc/<pid>/root)
// and verified procfs filesystem (PROC_SUPER_MAGIC) (Codex P0-06 & P0-07).
func (OSMountAPIMounter) BindMountRO(req BindMountRequest) error {
	probe := ProbeMountAPISupport()
	if !probe.Supported {
		return fmt.Errorf("%w: %s", ErrMountAPIUnsupported, probe.Reason)
	}
	if req.ContainerPID <= 0 {
		return fmt.Errorf("%w: ContainerPID must be > 0 for container-namespace mounting", ErrInvalidOCIState)
	}

	allowedRootFD, err := unix.Open(req.AllowedSourceRoot, unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open allowed source root %s: %w", req.AllowedSourceRoot, err)
	}
	defer func() { _ = unix.Close(allowedRootFD) }()

	// 1. openat2: strictly resolve source beneath allowedSourceRoot with NO symlinks, NO magic links, NO xdev (P0-07)!
	srcFD, err := unix.Openat2(allowedRootFD, req.SourceRelPath, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return fmt.Errorf("openat2 source %s beneath %s: %w", req.SourceRelPath, req.AllowedSourceRoot, err)
	}
	defer func() { _ = unix.Close(srcFD) }()

	// P0-07: Verify source descriptor is ONLY a regular file or directory (never device/FIFO/socket).
	var srcStat unix.Stat_t
	if err := unix.Fstat(srcFD, &srcStat); err != nil {
		return fmt.Errorf("fstat source descriptor: %w", err)
	}
	srcType := srcStat.Mode & unix.S_IFMT
	if srcType != unix.S_IFDIR && srcType != unix.S_IFREG {
		return fmt.Errorf("%w: source must be directory or regular file (mode=0%o)", ErrUnsafePath, srcType)
	}

	// 2. open_tree: clone ONLY the single target subtree (no AT_RECURSIVE exposing nested mounts, P0-07)!
	treeFD, err := unix.OpenTree(srcFD, "", unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
	if err != nil {
		return fmt.Errorf("open_tree clone source: %w", err)
	}
	defer func() { _ = unix.Close(treeFD) }()

	// 3. mount_setattr: enforce read-only + nosuid + nodev + noexec BEFORE attaching!
	attr := &unix.MountAttr{
		Attr_set: unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOEXEC,
	}
	if err := unix.MountSetattr(treeFD, "", unix.AT_EMPTY_PATH, attr); err != nil {
		return fmt.Errorf("mount_setattr RO/NOSUID/NODEV/NOEXEC: %w", err)
	}

	// 4. Codex P0-06: Pin the container's live root filesystem through /proc/<pid>/root so the mount
	//    ALWAYS targets the actual container mount namespace (never an unverified host path)!
	procRootPath := fmt.Sprintf("/proc/%d/root", req.ContainerPID)
	containerRootFD, err := unix.Open(procRootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open container root %s: %w", procRootPath, err)
	}
	defer func() { _ = unix.Close(containerRootFD) }()

	// Verify /proc inside the container root is a real procfs mount (PROC_SUPER_MAGIC)!
	containerProcFD, err := unix.Openat2(containerRootFD, "proc", &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return fmt.Errorf("openat2 container /proc: %w", err)
	}
	defer func() { _ = unix.Close(containerProcFD) }()

	var procFS unix.Statfs_t
	if err := unix.Fstatfs(containerProcFD, &procFS); err != nil {
		return fmt.Errorf("fstatfs container /proc: %w", err)
	}
	if procFS.Type != unix.PROC_SUPER_MAGIC {
		return fmt.Errorf("%w: container /proc is not procfs (magic=0x%x, expected PROC_SUPER_MAGIC)", ErrUnsafePath, procFS.Type)
	}

	// 5. openat2: strictly resolve target inside container rootfs with NO symlinks & NO magic links!
	dstFD, err := unix.Openat2(containerRootFD, req.TargetRelPath, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return fmt.Errorf("openat2 container target %s beneath %s: %w", req.TargetRelPath, procRootPath, err)
	}
	defer func() { _ = unix.Close(dstFD) }()

	// 6. move_mount: atomically attach the pre-hardened read-only mount into container /proc/driver!
	if err := unix.MoveMount(treeFD, "", dstFD, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); err != nil {
		return fmt.Errorf("move_mount into container %s: %w", req.TargetRelPath, err)
	}
	return nil
}
