#define _POSIX_C_SOURCE 200809L

#include "kmock_client.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define KMOCK_IO_BUF_SIZE (256 * 1024)

static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static int             g_refcount = 0;
static bool            g_atfork_registered = false;

static void kmock_atfork_prepare(void) {
    pthread_mutex_lock(&g_lock);
}

static void kmock_atfork_parent(void) {
    pthread_mutex_unlock(&g_lock);
}

static void kmock_atfork_child(void) {
    /* Reset mutex and refcount cleanly in forked child to prevent deadlocks (§5.3.1). */
    pthread_mutex_init(&g_lock, NULL);
    g_refcount = 0;
}

__attribute__((destructor))
static void kmock_dlclose_cleanup(void) {
    pthread_mutex_lock(&g_lock);
    g_refcount = 0;
    pthread_mutex_unlock(&g_lock);
}

/* Portable zero-dependency RFC3339 UTC timestamp parser (pure C11, no timegm/BSD macro dependency). */
static int64_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= (m <= 2);
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? (unsigned)-3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return (int64_t)era * 146097 + (int64_t)doe - 719468;
}

static bool parse_rfc3339_utc(const char *s, time_t *out) {
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, sec = 0;
    if (!s || sscanf(s, "%d-%d-%dT%d:%d:%d", &y, &mo, &d, &h, &mi, &sec) != 6) {
        return false;
    }
    if (mo < 1 || mo > 12 || d < 1 || d > 31) {
        return false;
    }
    int64_t days = days_from_civil(y, (unsigned)mo, (unsigned)d);
    int64_t ts = days * 86400LL + (int64_t)h * 3600LL + (int64_t)mi * 60LL + (int64_t)sec;
    *out = (time_t)ts;
    return true;
}

/* Extract JSON string value for key within [start, end). */
static bool json_get_string(const char *start, const char *end, const char *key, char *out, size_t out_sz) {
    char needle[128];
    snprintf(needle, sizeof(needle), "\"%s\"", key);
    const char *p = start;
    while (p && p < end) {
        p = strstr(p, needle);
        if (!p || p >= end) {
            return false;
        }
        p += strlen(needle);
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end || *p != ':') continue;
        p++;
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end || *p != '"') return false;
        p++;
        size_t idx = 0;
        while (p < end && *p != '"') {
            if (*p == '\\' && p + 1 < end) p++;
            if (idx + 1 < out_sz) out[idx++] = *p;
            p++;
        }
        out[idx] = '\0';
        return true;
    }
    return false;
}

static bool json_get_u64(const char *start, const char *end, const char *key, uint64_t *out) {
    char needle[128];
    snprintf(needle, sizeof(needle), "\"%s\"", key);
    const char *p = start;
    while (p && p < end) {
        p = strstr(p, needle);
        if (!p || p >= end) return false;
        p += strlen(needle);
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end || *p != ':') continue;
        p++;
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end) return false;
        char *ep = NULL;
        unsigned long long v = strtoull(p, &ep, 10);
        if (ep == p) return false;
        *out = (uint64_t)v;
        return true;
    }
    return false;
}

static bool json_get_i64(const char *start, const char *end, const char *key, int64_t *out) {
    char needle[128];
    snprintf(needle, sizeof(needle), "\"%s\"", key);
    const char *p = start;
    while (p && p < end) {
        p = strstr(p, needle);
        if (!p || p >= end) return false;
        p += strlen(needle);
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end || *p != ':') continue;
        p++;
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end) return false;
        char *ep = NULL;
        long long v = strtoll(p, &ep, 10);
        if (ep == p) return false;
        *out = (int64_t)v;
        return true;
    }
    return false;
}

static bool json_get_bool(const char *start, const char *end, const char *key, bool *out) {
    char needle[128];
    snprintf(needle, sizeof(needle), "\"%s\"", key);
    const char *p = start;
    while (p && p < end) {
        p = strstr(p, needle);
        if (!p || p >= end) return false;
        p += strlen(needle);
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p >= end || *p != ':') continue;
        p++;
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
        if (p + 4 <= end && strncmp(p, "true", 4) == 0) {
            *out = true;
            return true;
        }
        if (p + 5 <= end && strncmp(p, "false", 5) == 0) {
            *out = false;
            return true;
        }
        return false;
    }
    return false;
}

/* Locate matching closing brace/bracket starting at open_char. */
static const char *find_matching(const char *p, const char *end, char open_ch, char close_ch) {
    int depth = 0;
    bool in_str = false;
    for (; p < end; p++) {
        if (*p == '"' && (p == end || *(p - 1) != '\\')) {
            in_str = !in_str;
            continue;
        }
        if (in_str) continue;
        if (*p == open_ch) depth++;
        else if (*p == close_ch) {
            depth--;
            if (depth == 0) return p;
        }
    }
    return NULL;
}

static kmock_status_t fetch_uds_json(const char *sock_path, char *buf, size_t buf_sz) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return KMOCK_ERR_CONNECT;

    struct timeval tv;
    tv.tv_sec = 2;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (strlen(sock_path) >= sizeof(addr.sun_path)) {
        close(fd);
        return KMOCK_ERR_INVALID_ARG;
    }
    strncpy(addr.sun_path, sock_path, sizeof(addr.sun_path) - 1);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return KMOCK_ERR_CONNECT;
    }

    const char *req = "{\"action\":\"query\"}\n";
    ssize_t w = write(fd, req, strlen(req));
    if (w < 0) {
        close(fd);
        return KMOCK_ERR_CONNECT;
    }

    size_t total = 0;
    while (total + 1 < buf_sz) {
        ssize_t n = read(fd, buf + total, buf_sz - 1 - total);
        if (n <= 0) break;
        total += (size_t)n;
        if (memchr(buf, '\n', total) != NULL) break;
    }
    close(fd);
    if (total == 0) return KMOCK_ERR_PROTOCOL;
    buf[total] = '\0';
    return KMOCK_OK;
}

static kmock_status_t fetch_snapshot_file(const char *path, char *buf, size_t buf_sz) {
    FILE *fp = fopen(path, "r");
    if (!fp) return KMOCK_ERR_CONNECT;
    size_t n = fread(buf, 1, buf_sz - 1, fp);
    fclose(fp);
    if (n == 0) return KMOCK_ERR_PROTOCOL;
    buf[n] = '\0';
    return KMOCK_OK;
}

static kmock_status_t parse_snapshot_json(const char *json, bool is_uds_envelope, const char *vendor_filter, kmock_snapshot_t *out) {
    memset(out, 0, sizeof(*out));
    const char *end = json + strlen(json);
    const char *snap_start = json;
    const char *snap_end = end;

    if (is_uds_envelope) {
        bool ok = false;
        if (!json_get_bool(json, end, "ok", &ok) || !ok) {
            if (strstr(json, "revoked") != NULL) return KMOCK_ERR_REVOKED;
            return KMOCK_ERR_PROTOCOL;
        }
        const char *sp = strstr(json, "\"snapshot\"");
        if (!sp) return KMOCK_ERR_PROTOCOL;
        sp = strchr(sp, '{');
        if (!sp) return KMOCK_ERR_PROTOCOL;
        const char *se = find_matching(sp, end, '{', '}');
        if (!se) return KMOCK_ERR_PROTOCOL;
        snap_start = sp;
        snap_end = se + 1;
    }

    /* Verify ExpiresAt fail-closed (§5.3.1): expired snapshot returns 0 devices + KMOCK_ERR_EXPIRED! */
    char exp_str[64] = {0};
    if (json_get_string(snap_start, snap_end, "expiresAt", exp_str, sizeof(exp_str))) {
        time_t exp_ts = 0;
        if (parse_rfc3339_utc(exp_str, &exp_ts)) {
            if (time(NULL) > exp_ts) {
                return KMOCK_ERR_EXPIRED;
            }
        }
    }

    (void)json_get_u64(snap_start, snap_end, "agentEpoch", &out->agent_epoch);
    (void)json_get_u64(snap_start, snap_end, "revision", &out->revision);
    (void)json_get_bool(snap_start, snap_end, "driverInitFailed", &out->driver_init_failed);

    /* Parse visibleDevices array */
    const char *vd = strstr(snap_start, "\"visibleDevices\"");
    if (vd && vd < snap_end) {
        const char *arr_open = strchr(vd, '[');
        if (arr_open && arr_open < snap_end) {
            const char *arr_close = find_matching(arr_open, snap_end, '[', ']');
            if (arr_close) {
                const char *cur = arr_open + 1;
                while (cur < arr_close && out->device_count < KMOCK_MAX_DEVICES) {
                    const char *obj_open = strchr(cur, '{');
                    if (!obj_open || obj_open >= arr_close) break;
                    const char *obj_close = find_matching(obj_open, arr_close, '{', '}');
                    if (!obj_close) break;

                    kmock_device_t dev;
                    memset(&dev, 0, sizeof(dev));
                    dev.healthy = true;
                    dev.bus_present = true;
                    dev.temp_milli_c = 42000;
                    dev.power_milli_w = 65000;

                    (void)json_get_string(obj_open, obj_close, "vendor", dev.vendor, sizeof(dev.vendor));
                    (void)json_get_string(obj_open, obj_close, "deviceUID", dev.device_uid, sizeof(dev.device_uid));
                    (void)json_get_string(obj_open, obj_close, "vendorUUID", dev.vendor_uuid, sizeof(dev.vendor_uuid));
                    (void)json_get_u64(obj_open, obj_close, "memoryBytes", &dev.memory_bytes);
                    (void)json_get_i64(obj_open, obj_close, "computeBasisPoints", &dev.compute_bp);

                    if (!vendor_filter || vendor_filter[0] == '\0' || strcmp(dev.vendor, vendor_filter) == 0) {
                        out->devices[out->device_count++] = dev;
                    }
                    cur = obj_close + 1;
                }
            }
        }
    }

    /* Enrich per-device health, driverInitFailed, and faultCodes from deviceHealth map */
    const char *dh = strstr(snap_start, "\"deviceHealth\"");
    if (dh && dh < snap_end) {
        const char *dh_open = strchr(dh, '{');
        const char *dh_close = dh_open ? find_matching(dh_open, snap_end, '{', '}') : NULL;
        if (dh_open && dh_close) {
            for (int i = 0; i < out->device_count; i++) {
                char key_needle[KMOCK_STR_LEN + 4];
                snprintf(key_needle, sizeof(key_needle), "\"%s\"", out->devices[i].device_uid);
                const char *kp = strstr(dh_open, key_needle);
                if (!kp || kp >= dh_close) continue;
                const char *ho = strchr(kp, '{');
                const char *hc = ho ? find_matching(ho, dh_close, '{', '}') : NULL;
                if (!ho || !hc) continue;

                (void)json_get_bool(ho, hc, "healthy", &out->devices[i].healthy);
                (void)json_get_bool(ho, hc, "busPresent", &out->devices[i].bus_present);
                (void)json_get_bool(ho, hc, "driverInitFailed", &out->devices[i].driver_init_failed);
                (void)json_get_i64(ho, hc, "temperatureMilliC", &out->devices[i].temp_milli_c);
                (void)json_get_i64(ho, hc, "powerUsageMilliWatts", &out->devices[i].power_milli_w);
                if (out->devices[i].driver_init_failed) {
                    out->driver_init_failed = true;
                }
                /* Parse faultCodes array for hex codes like "0x80E01801" */
                const char *fc = strstr(ho, "\"faultCodes\"");
                if (fc && fc < hc) {
                    const char *fo = strchr(fc, '[');
                    const char *fcl = fo ? find_matching(fo, hc, '[', ']') : NULL;
                    if (fo && fcl) {
                        const char *p = fo;
                        while (p < fcl && out->devices[i].fault_count < KMOCK_MAX_FAULTS) {
                            p = strstr(p, "0x");
                            if (!p || p >= fcl) break;
                            char *ep = NULL;
                            unsigned long code = strtoul(p, &ep, 16);
                            if (ep != p) {
                                out->devices[i].fault_codes[out->devices[i].fault_count++] = (uint32_t)code;
                                p = ep;
                            } else {
                                p += 2;
                            }
                        }
                    }
                }
            }
        }
    }

    return KMOCK_OK;
}

kmock_status_t kmock_client_init(void) {
    pthread_mutex_lock(&g_lock);
    if (!g_atfork_registered) {
        pthread_atfork(kmock_atfork_prepare, kmock_atfork_parent, kmock_atfork_child);
        g_atfork_registered = true;
    }
    g_refcount++;
    pthread_mutex_unlock(&g_lock);

    /* Probe driverInitFailed on init (E11): PCI sysfs stays intact, library Init() fails! */
    kmock_snapshot_t snap;
    kmock_status_t st = kmock_client_query(NULL, &snap);
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL || (st == KMOCK_OK && snap.driver_init_failed)) {
        return KMOCK_ERR_DRIVER_INIT_FAIL;
    }
    /* EmptyView (0 devices, no socket) still initializes cleanly returning 0 devices! */
    return KMOCK_OK;
}

void kmock_client_shutdown(void) {
    pthread_mutex_lock(&g_lock);
    if (g_refcount > 0) g_refcount--;
    pthread_mutex_unlock(&g_lock);
}

kmock_status_t kmock_client_query(const char *vendor_filter, kmock_snapshot_t *out) {
    if (!out) return KMOCK_ERR_INVALID_ARG;
    memset(out, 0, sizeof(*out));

    /* Fail-Closed EmptyView guard: unallocated container explicitly sees 0 devices! */
    const char *scope = getenv("KMOCKGPU_SCOPE");
    if (scope && strcmp(scope, "empty") == 0) {
        return KMOCK_OK;
    }

    const char *sock_path = getenv("KMOCKGPU_STATE_SOCK");
    if (!sock_path) {
        sock_path = "/run/kmockgpu/allocation/state.sock";
    }
    if (sock_path[0] == '\0') {
        /* Explicit empty socket path => Fail-Closed 0 devices */
        return KMOCK_OK;
    }

    char *buf = (char *)malloc(KMOCK_IO_BUF_SIZE);
    if (!buf) return KMOCK_ERR_CONNECT;

    kmock_status_t st = fetch_uds_json(sock_path, buf, KMOCK_IO_BUF_SIZE);
    if (st == KMOCK_OK) {
        st = parse_snapshot_json(buf, true, vendor_filter, out);
        free(buf);
        if (st == KMOCK_OK && out->driver_init_failed) {
            return KMOCK_ERR_DRIVER_INIT_FAIL;
        }
        return st;
    }

    /* Fallback to verified snapshot.json ONLY if non-expired (§5.3.1). */
    const char *snap_path = getenv("KMOCKGPU_SNAPSHOT_PATH");
    if (snap_path && snap_path[0] != '\0') {
        st = fetch_snapshot_file(snap_path, buf, KMOCK_IO_BUF_SIZE);
        if (st == KMOCK_OK) {
            st = parse_snapshot_json(buf, false, vendor_filter, out);
            free(buf);
            if (st == KMOCK_OK && out->driver_init_failed) {
                return KMOCK_ERR_DRIVER_INIT_FAIL;
            }
            return st;
        }
    }

    free(buf);
    /* Fail-Closed: neither socket nor valid snapshot available => 0 devices, never fabricate hardware! */
    return KMOCK_OK;
}
