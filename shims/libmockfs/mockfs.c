/*
 * libmockfs.so — C-consumer LD_PRELOAD supplement redirecting /proc/modules and
 * /sys/bus/pci/devices reads to KMOCKGPU_HW_ROOT (§5.4).
 *
 * NOTE: Go direct-syscall & static binaries bypass LD_PRELOAD; those consumers use
 * read-only sysfs overlayfs + Linux >=5.12 procfs-hook (see pkg/hw/surface.go).
 */
#define _GNU_SOURCE

#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char *rewrite_path(const char *path, char *out, size_t out_sz) {
    if (!path) return path;
    const char *hw_root = getenv("KMOCKGPU_HW_ROOT");
    if (!hw_root || hw_root[0] == '\0') return path;

    if (strcmp(path, "/proc/modules") == 0) {
        snprintf(out, out_sz, "%s/proc/modules", hw_root);
        return out;
    }
    if (strncmp(path, "/sys/bus/pci/devices/", 21) == 0 || strcmp(path, "/sys/bus/pci/devices") == 0) {
        snprintf(out, out_sz, "%s%s", hw_root, path);
        return out;
    }
    return path;
}

int open(const char *pathname, int flags, ...) {
    static int (*real_open)(const char *, int, ...) = NULL;
    if (!real_open) {
        real_open = (int (*)(const char *, int, ...))dlsym(RTLD_NEXT, "open");
    }
    char rewritten[PATH_MAX];
    const char *target = rewrite_path(pathname, rewritten, sizeof(rewritten));
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_open(target, flags, mode);
    }
    return real_open(target, flags);
}

int openat(int dirfd, const char *pathname, int flags, ...) {
    static int (*real_openat)(int, const char *, int, ...) = NULL;
    if (!real_openat) {
        real_openat = (int (*)(int, const char *, int, ...))dlsym(RTLD_NEXT, "openat");
    }
    char rewritten[PATH_MAX];
    const char *target = rewrite_path(pathname, rewritten, sizeof(rewritten));
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_openat(dirfd, target, flags, mode);
    }
    return real_openat(dirfd, target, flags);
}
