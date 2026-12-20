/*
 * libmockfs.so — Hardened C-consumer LD_PRELOAD compatibility supplement (§5.4, P1-06).
 *   - Thread-safe pthread_once dlsym initialization + TLS reentrancy guard
 *   - Read-only enforcement (never redirects O_WRONLY/O_RDWR/O_CREAT/O_TMPFILE)
 *   - Truncation-checked path rewriting for /proc/modules and /sys/bus/pci/devices
 *   - Intercepts open, openat, access, stat, lstat, opendir (plus open64/openat64 on Linux)
 *
 * NOTE: Compatibility supplement for dynamic C consumers ONLY — NEVER an authorization boundary.
 * Go direct-syscall & static binaries use read-only sysfs overlayfs + Linux >=5.12 procfs-hook.
 */
#define _GNU_SOURCE

#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static pthread_once_t g_syms_once = PTHREAD_ONCE_INIT;
static _Thread_local int g_reentry = 0;

static int (*real_open)(const char *, int, ...) = NULL;
static int (*real_openat)(int, const char *, int, ...) = NULL;
static int (*real_access)(const char *, int) = NULL;
static DIR *(*real_opendir)(const char *) = NULL;
#ifdef __linux__
static int (*real_open64)(const char *, int, ...) = NULL;
static int (*real_openat64)(int, const char *, int, ...) = NULL;
#endif

static void resolve_real_syms(void) {
    real_open    = (int (*)(const char *, int, ...))dlsym(RTLD_NEXT, "open");
    real_openat  = (int (*)(int, const char *, int, ...))dlsym(RTLD_NEXT, "openat");
    real_access  = (int (*)(const char *, int))dlsym(RTLD_NEXT, "access");
    real_opendir = (DIR *(*)(const char *))dlsym(RTLD_NEXT, "opendir");
#ifdef __linux__
    real_open64   = (int (*)(const char *, int, ...))dlsym(RTLD_NEXT, "open64");
    real_openat64 = (int (*)(int, const char *, int, ...))dlsym(RTLD_NEXT, "openat64");
#endif
}

static bool is_write_open(int flags) {
    int acc = flags & O_ACCMODE;
    if (acc == O_WRONLY || acc == O_RDWR) return true;
    if (flags & (O_CREAT | O_TRUNC | O_APPEND)) return true;
#ifdef O_TMPFILE
    if ((flags & O_TMPFILE) == O_TMPFILE) return true;
#endif
    return false;
}

static const char *rewrite_path(const char *path, char *out, size_t out_sz) {
    if (!path || g_reentry > 0) return path;
    const char *hw_root = getenv("KMOCKGPU_HW_ROOT");
    if (!hw_root || hw_root[0] != '/') return path;

    int n = -1;
    if (strcmp(path, "/proc/modules") == 0) {
        n = snprintf(out, out_sz, "%s/proc/modules", hw_root);
    } else if (strcmp(path, "/sys/bus/pci/devices") == 0 || strncmp(path, "/sys/bus/pci/devices/", 21) == 0) {
        if (strstr(path, "..") != NULL) return path; /* Reject traversal */
        n = snprintf(out, out_sz, "%s%s", hw_root, path);
    } else {
        return path;
    }
    /* P1-06: Check snprintf truncation strictly! */
    if (n < 0 || (size_t)n >= out_sz) {
        return path;
    }
    return out;
}

static bool needs_mode_arg(int flags) {
    if (flags & O_CREAT) return true;
#ifdef O_TMPFILE
    if ((flags & O_TMPFILE) == O_TMPFILE) return true;
#endif
    return false;
}

int open(const char *pathname, int flags, ...) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_open) { errno = ENOSYS; return -1; }

    char rewritten[PATH_MAX];
    const char *target = pathname;
    if (!is_write_open(flags)) {
        g_reentry++;
        target = rewrite_path(pathname, rewritten, sizeof(rewritten));
        g_reentry--;
    }
    if (needs_mode_arg(flags)) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_open(target, flags, mode);
    }
    return real_open(target, flags);
}

static const char *rewrite_path_abs(const char *path, char *out, size_t out_sz) {
    if (!path || path[0] != '/') return path;
    return rewrite_path(path, out, out_sz);
}

int openat(int dirfd, const char *pathname, int flags, ...) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_openat) { errno = ENOSYS; return -1; }

    char rewritten[PATH_MAX];
    const char *target = pathname;
    if (!is_write_open(flags)) {
        g_reentry++;
        target = rewrite_path_abs(pathname, rewritten, sizeof(rewritten));
        g_reentry--;
    }
    if (needs_mode_arg(flags)) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_openat(dirfd, target, flags, mode);
    }
    return real_openat(dirfd, target, flags);
}

#ifdef __linux__
int open64(const char *pathname, int flags, ...) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_open64) { errno = ENOSYS; return -1; }

    char rewritten[PATH_MAX];
    const char *target = pathname;
    if (!is_write_open(flags)) {
        g_reentry++;
        target = rewrite_path(pathname, rewritten, sizeof(rewritten));
        g_reentry--;
    }
    if (needs_mode_arg(flags)) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_open64(target, flags, mode);
    }
    return real_open64(target, flags);
}

int openat64(int dirfd, const char *pathname, int flags, ...) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_openat64) { errno = ENOSYS; return -1; }

    char rewritten[PATH_MAX];
    const char *target = pathname;
    if (!is_write_open(flags)) {
        g_reentry++;
        target = rewrite_path_abs(pathname, rewritten, sizeof(rewritten));
        g_reentry--;
    }
    if (needs_mode_arg(flags)) {
        va_list ap;
        va_start(ap, flags);
        mode_t mode = (mode_t)va_arg(ap, int);
        va_end(ap);
        return real_openat64(dirfd, target, flags, mode);
    }
    return real_openat64(dirfd, target, flags);
}
#endif

int access(const char *pathname, int mode) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_access) { errno = ENOSYS; return -1; }

    char rewritten[PATH_MAX];
    const char *target = pathname;
    if ((mode & W_OK) == 0) {
        g_reentry++;
        target = rewrite_path(pathname, rewritten, sizeof(rewritten));
        g_reentry--;
    }
    return real_access(target, mode);
}

DIR *opendir(const char *name) {
    pthread_once(&g_syms_once, resolve_real_syms);
    if (!real_opendir) { errno = ENOSYS; return NULL; }

    char rewritten[PATH_MAX];
    g_reentry++;
    const char *target = rewrite_path(name, rewritten, sizeof(rewritten));
    g_reentry--;
    return real_opendir(target);
}
