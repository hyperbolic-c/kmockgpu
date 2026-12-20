#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#else
#define _POSIX_C_SOURCE 200809L
#endif

#include "kmock_client.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define KMOCK_IO_BUF_SIZE   (512 * 1024)
#define KMOCK_DEADLINE_MS   2000
#define KMOCK_SCHEMA_VER    "kmockgpu.io/state-snapshot/v1alpha1"
#define KMOCK_MAX_DEPTH     16
#define KMOCK_MAX_KEYS      64

/* Fixed kernel-mounted authorization paths in production builds (P0-08). */
#define KMOCK_PROD_ALLOC_SOCK "/run/kmockgpu/allocation/state.sock"
#define KMOCK_PROD_ALLOC_SNAP "/run/kmockgpu/allocation/snapshot.json"
#define KMOCK_PROD_MGMT_SOCK  "/run/kmockgpu/management/state.sock"
#define KMOCK_PROD_MGMT_SNAP  "/run/kmockgpu/management/snapshot.json"

static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_once_t  g_atfork_once = PTHREAD_ONCE_INIT;
static int             g_refcount = 0;
static atomic_int      g_in_flight = 0;
static atomic_bool     g_unloading = false;
static int             g_atfork_err = 0;

/* POSIX-compliant atfork handlers (P1-04): unlock in child instead of re-initializing a locked mutex! */
static void kmock_atfork_prepare(void) {
    pthread_mutex_lock(&g_lock);
}

static void kmock_atfork_parent(void) {
    pthread_mutex_unlock(&g_lock);
}

static void kmock_atfork_child(void) {
    g_refcount = 0;
    atomic_store(&g_in_flight, 0);
    pthread_mutex_unlock(&g_lock);
}

static void kmock_register_atfork(void) {
    g_atfork_err = pthread_atfork(kmock_atfork_prepare, kmock_atfork_parent, kmock_atfork_child);
}

__attribute__((destructor))
static void kmock_dlclose_cleanup(void) {
    atomic_store(&g_unloading, true);
    /* Wait briefly for any in-flight queries before library teardown (P1-04). */
    for (int i = 0; i < 200 && atomic_load(&g_in_flight) > 0; i++) {
        struct timespec ts = {0, 5000000}; /* 5ms */
        nanosleep(&ts, NULL);
    }
    pthread_mutex_lock(&g_lock);
    g_refcount = 0;
    pthread_mutex_unlock(&g_lock);
}

/* ============================================================================
 * Strict RFC3339 / RFC3339Nano Parser with Timezone Offsets & Leap Validation (P1-03)
 * ============================================================================ */

static bool is_leap_year(int y) {
    return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0);
}

static int days_in_month(int y, int m) {
    static const int dim[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (m < 1 || m > 12) return 0;
    if (m == 2 && is_leap_year(y)) return 29;
    return dim[m - 1];
}

static int64_t days_from_civil(int y, unsigned m, unsigned d) {
    y -= (m <= 2);
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? (unsigned)-3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return (int64_t)era * 146097 + (int64_t)doe - 719468;
}

static bool parse_digits(const char *p, int n, int *out) {
    int v = 0;
    for (int i = 0; i < n; i++) {
        if (p[i] < '0' || p[i] > '9') return false;
        v = v * 10 + (p[i] - '0');
    }
    *out = v;
    return true;
}

/* Strictly parses YYYY-MM-DDTHH:MM:SS(.frac)?(Z|+HH:MM|-HH:MM) into UTC (sec, nsec). */
static bool parse_rfc3339_nano_strict(const char *s, int64_t *out_sec, int64_t *out_nsec) {
    if (!s || strlen(s) < 20) return false;
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, sec = 0;
    if (!parse_digits(s + 0, 4, &y) || s[4] != '-' ||
        !parse_digits(s + 5, 2, &mo) || s[7] != '-' ||
        !parse_digits(s + 8, 2, &d) || (s[10] != 'T' && s[10] != 't') ||
        !parse_digits(s + 11, 2, &h) || s[13] != ':' ||
        !parse_digits(s + 14, 2, &mi) || s[16] != ':' ||
        !parse_digits(s + 17, 2, &sec)) {
        return false;
    }
    if (mo < 1 || mo > 12 || d < 1 || d > days_in_month(y, mo) ||
        h < 0 || h > 23 || mi < 0 || mi > 59 || sec < 0 || sec > 59) {
        return false;
    }

    const char *p = s + 19;
    int64_t nsec = 0;
    if (*p == '.') {
        p++;
        int frac_digits = 0;
        int64_t scale = 100000000LL;
        while (*p >= '0' && *p <= '9') {
            if (frac_digits < 9) {
                nsec += (int64_t)(*p - '0') * scale;
                scale /= 10;
            }
            frac_digits++;
            p++;
        }
        if (frac_digits == 0 || frac_digits > 9) return false;
    }

    int64_t tz_offset_sec = 0;
    if (*p == 'Z' || *p == 'z') {
        p++;
    } else if (*p == '+' || *p == '-') {
        int sign = (*p == '+') ? 1 : -1;
        p++;
        int tzh = 0, tzm = 0;
        if (!parse_digits(p, 2, &tzh) || p[2] != ':' || !parse_digits(p + 3, 2, &tzm)) {
            return false;
        }
        if (tzh > 23 || tzm > 59) return false;
        tz_offset_sec = (int64_t)sign * ((int64_t)tzh * 3600LL + (int64_t)tzm * 60LL);
        p += 5;
    } else {
        return false;
    }
    if (*p != '\0') return false;

    int64_t days = days_from_civil(y, (unsigned)mo, (unsigned)d);
    /* Subtract timezone offset to obtain exact UTC epoch seconds (+08:00 -> UTC = local - 8h). */
    *out_sec = days * 86400LL + (int64_t)h * 3600LL + (int64_t)mi * 60LL + (int64_t)sec - tz_offset_sec;
    *out_nsec = nsec;
    return true;
}

static bool is_expired_now(int64_t exp_sec, int64_t exp_nsec) {
    struct timespec now;
    if (clock_gettime(CLOCK_REALTIME, &now) != 0) {
        return true; /* Fail-closed if system clock fails */
    }
    /* Strict boundary: now >= expiresAt => EXPIRED (P1-03). */
    if ((int64_t)now.tv_sec > exp_sec) return true;
    if ((int64_t)now.tv_sec == exp_sec && (int64_t)now.tv_nsec >= exp_nsec) return true;
    return false;
}

/* ============================================================================
 * Strict Bounded Recursive-Descent JSON Parser (P1-02)
 *   - Rejects malformed JSON, duplicate object keys, truncation, integer overflow
 *   - Enforces exact top-level vs nested schema structure
 * ============================================================================ */

typedef struct {
    const char *p;
    const char *end;
    int         depth;
} jcursor_t;

static void jskip_ws(jcursor_t *c) {
    while (c->p < c->end && (*c->p == ' ' || *c->p == '\t' || *c->p == '\n' || *c->p == '\r')) {
        c->p++;
    }
}

static bool jconsume_char(jcursor_t *c, char ch) {
    jskip_ws(c);
    if (c->p >= c->end || *c->p != ch) return false;
    c->p++;
    return true;
}

/* Parses a JSON string into out[out_sz]; rejects truncation! */
static bool jparse_string(jcursor_t *c, char *out, size_t out_sz) {
    jskip_ws(c);
    if (c->p >= c->end || *c->p != '"') return false;
    c->p++;
    size_t idx = 0;
    while (c->p < c->end) {
        unsigned char ch = (unsigned char)*c->p++;
        if (ch == '"') {
            if (out && out_sz > 0) out[idx] = '\0';
            return true;
        }
        if (ch < 0x20) return false; /* Control chars forbidden in JSON strings */
        if (ch == '\\') {
            if (c->p >= c->end) return false;
            char esc = *c->p++;
            switch (esc) {
                case '"':  ch = '"';  break;
                case '\\': ch = '\\'; break;
                case '/':  ch = '/';  break;
                case 'b':  ch = '\b'; break;
                case 'f':  ch = '\f'; break;
                case 'n':  ch = '\n'; break;
                case 'r':  ch = '\r'; break;
                case 't':  ch = '\t'; break;
                case 'u': {
                    if (c->p + 4 > c->end) return false;
                    unsigned int code = 0;
                    for (int i = 0; i < 4; i++) {
                        char h = c->p[i];
                        code <<= 4;
                        if (h >= '0' && h <= '9') code |= (unsigned)(h - '0');
                        else if (h >= 'a' && h <= 'f') code |= (unsigned)(h - 'a' + 10);
                        else if (h >= 'A' && h <= 'F') code |= (unsigned)(h - 'A' + 10);
                        else return false;
                    }
                    c->p += 4;
                    ch = (code < 0x80) ? (unsigned char)code : '?';
                    break;
                }
                default:
                    return false;
            }
        }
        if (out && out_sz > 0) {
            if (idx + 1 >= out_sz) return false; /* Reject silent string truncation (P1-02)! */
            out[idx++] = (char)ch;
        }
    }
    return false;
}

static bool jparse_bool(jcursor_t *c, bool *out) {
    jskip_ws(c);
    if (c->p + 4 <= c->end && strncmp(c->p, "true", 4) == 0) {
        c->p += 4;
        *out = true;
        return true;
    }
    if (c->p + 5 <= c->end && strncmp(c->p, "false", 5) == 0) {
        c->p += 5;
        *out = false;
        return true;
    }
    return false;
}

static bool jparse_u64(jcursor_t *c, uint64_t *out) {
    jskip_ws(c);
    if (c->p >= c->end || *c->p < '0' || *c->p > '9') return false;
    uint64_t v = 0;
    while (c->p < c->end && *c->p >= '0' && *c->p <= '9') {
        uint64_t digit = (uint64_t)(*c->p - '0');
        if (v > (UINT64_MAX - digit) / 10ULL) return false; /* Overflow check */
        v = v * 10ULL + digit;
        c->p++;
    }
    /* Reject fractional/exponent/trailing identifier chars on integer fields */
    if (c->p < c->end && (*c->p == '.' || *c->p == 'e' || *c->p == 'E' || isalnum((unsigned char)*c->p))) {
        return false;
    }
    *out = v;
    return true;
}

static bool jparse_i64(jcursor_t *c, int64_t *out) {
    jskip_ws(c);
    if (c->p >= c->end) return false;
    bool neg = false;
    if (*c->p == '-') {
        neg = true;
        c->p++;
    }
    uint64_t u = 0;
    if (!jparse_u64(c, &u)) return false;
    if (neg) {
        if (u > (uint64_t)INT64_MAX + 1ULL) return false;
        if (u == (uint64_t)INT64_MAX + 1ULL) *out = INT64_MIN;
        else *out = -(int64_t)u;
    } else {
        if (u > (uint64_t)INT64_MAX) return false;
        *out = (int64_t)u;
    }
    return true;
}

static bool jskip_value(jcursor_t *c);

static bool jskip_object(jcursor_t *c) {
    if (++c->depth > KMOCK_MAX_DEPTH) return false;
    if (!jconsume_char(c, '{')) return false;
    jskip_ws(c);
    if (c->p < c->end && *c->p == '}') {
        c->p++;
        c->depth--;
        return true;
    }
    for (;;) {
        if (!jparse_string(c, NULL, 0)) return false;
        if (!jconsume_char(c, ':')) return false;
        if (!jskip_value(c)) return false;
        jskip_ws(c);
        if (c->p < c->end && *c->p == ',') {
            c->p++;
            continue;
        }
        if (c->p < c->end && *c->p == '}') {
            c->p++;
            c->depth--;
            return true;
        }
        return false;
    }
}

static bool jskip_array(jcursor_t *c) {
    if (++c->depth > KMOCK_MAX_DEPTH) return false;
    if (!jconsume_char(c, '[')) return false;
    jskip_ws(c);
    if (c->p < c->end && *c->p == ']') {
        c->p++;
        c->depth--;
        return true;
    }
    for (;;) {
        if (!jskip_value(c)) return false;
        jskip_ws(c);
        if (c->p < c->end && *c->p == ',') {
            c->p++;
            continue;
        }
        if (c->p < c->end && *c->p == ']') {
            c->p++;
            c->depth--;
            return true;
        }
        return false;
    }
}

static bool jskip_value(jcursor_t *c) {
    jskip_ws(c);
    if (c->p >= c->end) return false;
    char ch = *c->p;
    if (ch == '"') return jparse_string(c, NULL, 0);
    if (ch == '{') return jskip_object(c);
    if (ch == '[') return jskip_array(c);
    if (ch == 't') { bool b; return jparse_bool(c, &b); }
    if (ch == 'f') { bool b; return jparse_bool(c, &b); }
    if (ch == 'n') {
        if (c->p + 4 <= c->end && strncmp(c->p, "null", 4) == 0) {
            c->p += 4;
            return true;
        }
        return false;
    }
    if (ch == '-' || (ch >= '0' && ch <= '9')) {
        if (*c->p == '-') c->p++;
        if (c->p >= c->end || *c->p < '0' || *c->p > '9') return false;
        while (c->p < c->end && *c->p >= '0' && *c->p <= '9') c->p++;
        if (c->p < c->end && *c->p == '.') {
            c->p++;
            if (c->p >= c->end || *c->p < '0' || *c->p > '9') return false;
            while (c->p < c->end && *c->p >= '0' && *c->p <= '9') c->p++;
        }
        if (c->p < c->end && (*c->p == 'e' || *c->p == 'E')) {
            c->p++;
            if (c->p < c->end && (*c->p == '+' || *c->p == '-')) c->p++;
            if (c->p >= c->end || *c->p < '0' || *c->p > '9') return false;
            while (c->p < c->end && *c->p >= '0' && *c->p <= '9') c->p++;
        }
        return true;
    }
    return false;
}

typedef struct {
    char keys[KMOCK_MAX_KEYS][KMOCK_STR_LEN];
    int  count;
} keyset_t;

static bool keyset_add_unique(keyset_t *ks, const char *k) {
    for (int i = 0; i < ks->count; i++) {
        if (strcmp(ks->keys[i], k) == 0) return false; /* Duplicate key rejected (P1-02)! */
    }
    if (ks->count >= KMOCK_MAX_KEYS) return false;
    size_t len = strlen(k);
    if (len >= KMOCK_STR_LEN) return false;
    memcpy(ks->keys[ks->count++], k, len + 1);
    return true;
}

typedef struct {
    char     uid[KMOCK_STR_LEN];
    char     model[64];
    int      physical_card_id;
    int      card_local_id;
    int      logical_index;
    uint64_t allocated_memory_bytes;
    bool     healthy;
    bool     has_healthy;
    bool     bus_present;
    bool     has_bus_present;
    bool     driver_init_failed;
    int64_t  temp_milli_c;
    int64_t  power_milli_w;
    int      fault_count;
    uint32_t fault_codes[KMOCK_MAX_FAULTS];
} health_entry_t;

static bool parse_device_entry(jcursor_t *c, kmock_device_t *dev) {
    memset(dev, 0, sizeof(*dev));
    if (!jconsume_char(c, '{')) return false;
    keyset_t seen = {0};
    jskip_ws(c);
    if (c->p < c->end && *c->p == '}') { c->p++; return false; } /* Empty device invalid */
    for (;;) {
        char key[KMOCK_STR_LEN];
        if (!jparse_string(c, key, sizeof(key))) return false;
        if (!keyset_add_unique(&seen, key)) return false;
        if (!jconsume_char(c, ':')) return false;

        if (strcmp(key, "vendor") == 0) {
            if (!jparse_string(c, dev->vendor, sizeof(dev->vendor))) return false;
        } else if (strcmp(key, "deviceUID") == 0) {
            if (!jparse_string(c, dev->device_uid, sizeof(dev->device_uid))) return false;
        } else if (strcmp(key, "vendorUUID") == 0) {
            if (!jparse_string(c, dev->vendor_uuid, sizeof(dev->vendor_uuid))) return false;
        } else if (strcmp(key, "memoryBytes") == 0) {
            if (!jparse_u64(c, &dev->memory_bytes)) return false;
        } else if (strcmp(key, "computeBasisPoints") == 0) {
            if (!jparse_i64(c, &dev->compute_bp)) return false;
        } else {
            if (!jskip_value(c)) return false;
        }
        jskip_ws(c);
        if (c->p < c->end && *c->p == ',') { c->p++; continue; }
        if (c->p < c->end && *c->p == '}') { c->p++; break; }
        return false;
    }
    /* Mandatory device identity fields (P0-08 / P1-02). */
    return dev->vendor[0] != '\0' && dev->device_uid[0] != '\0';
}

static bool parse_health_obj(jcursor_t *c, health_entry_t *he) {
    if (!jconsume_char(c, '{')) return false;
    keyset_t seen = {0};
    he->temp_milli_c = 42000;
    he->power_milli_w = 65000;
    jskip_ws(c);
    if (c->p < c->end && *c->p == '}') { c->p++; return false; }
    for (;;) {
        char key[KMOCK_STR_LEN];
        if (!jparse_string(c, key, sizeof(key))) return false;
        if (!keyset_add_unique(&seen, key)) return false;
        if (!jconsume_char(c, ':')) return false;

        if (strcmp(key, "healthy") == 0) {
            if (!jparse_bool(c, &he->healthy)) return false;
            he->has_healthy = true;
        } else if (strcmp(key, "busPresent") == 0) {
            if (!jparse_bool(c, &he->bus_present)) return false;
            he->has_bus_present = true;
        } else if (strcmp(key, "driverInitFailed") == 0) {
            if (!jparse_bool(c, &he->driver_init_failed)) return false;
        } else if (strcmp(key, "model") == 0) {
            if (!jparse_string(c, he->model, sizeof(he->model))) return false;
        } else if (strcmp(key, "physicalCardID") == 0) {
            int64_t v = 0;
            if (!jparse_i64(c, &v) || v < 0 || v > INT_MAX) return false;
            he->physical_card_id = (int)v;
        } else if (strcmp(key, "cardLocalID") == 0) {
            int64_t v = 0;
            if (!jparse_i64(c, &v) || v < 0 || v > INT_MAX) return false;
            he->card_local_id = (int)v;
        } else if (strcmp(key, "logicalIndex") == 0) {
            int64_t v = 0;
            if (!jparse_i64(c, &v) || v < 0 || v > INT_MAX) return false;
            he->logical_index = (int)v;
        } else if (strcmp(key, "allocatedMemoryBytes") == 0) {
            if (!jparse_u64(c, &he->allocated_memory_bytes)) return false;
        } else if (strcmp(key, "temperatureMilliC") == 0) {
            if (!jparse_i64(c, &he->temp_milli_c)) return false;
        } else if (strcmp(key, "powerUsageMilliWatts") == 0) {
            if (!jparse_i64(c, &he->power_milli_w)) return false;
        } else if (strcmp(key, "faultCodes") == 0) {
            jskip_ws(c);
            if (c->p + 4 <= c->end && strncmp(c->p, "null", 4) == 0) {
                c->p += 4;
            } else {
                if (!jconsume_char(c, '[')) return false;
                jskip_ws(c);
                if (c->p < c->end && *c->p == ']') {
                    c->p++;
                } else {
                    for (;;) {
                        char code_str[64];
                        if (!jparse_string(c, code_str, sizeof(code_str))) return false;
                        if (strncmp(code_str, "0x", 2) == 0 || strncmp(code_str, "0X", 2) == 0) {
                            errno = 0;
                            char *ep = NULL;
                            unsigned long val = strtoul(code_str, &ep, 16);
                            if (errno == 0 && ep && *ep == '\0' && val <= UINT32_MAX && he->fault_count < KMOCK_MAX_FAULTS) {
                                he->fault_codes[he->fault_count++] = (uint32_t)val;
                            }
                        }
                        jskip_ws(c);
                        if (c->p < c->end && *c->p == ',') { c->p++; continue; }
                        if (c->p < c->end && *c->p == ']') { c->p++; break; }
                        return false;
                    }
                }
            }
        } else {
            if (!jskip_value(c)) return false;
        }
        jskip_ws(c);
        if (c->p < c->end && *c->p == ',') { c->p++; continue; }
        if (c->p < c->end && *c->p == '}') { c->p++; break; }
        return false;
    }
    return he->has_healthy && he->has_bus_present;
}

static kmock_status_t parse_snapshot_object(
    jcursor_t *c,
    const char *expected_scope,
    const char *vendor_filter,
    kmock_snapshot_t *out
) {
    memset(out, 0, sizeof(*out));
    if (!jconsume_char(c, '{')) return KMOCK_ERR_PROTOCOL;

    keyset_t seen = {0};
    char schema_ver[96] = {0};
    char exp_str[64] = {0};
    bool has_schema = false, has_scope = false, has_epoch = false, has_expires = false, has_visible = false;
    bool snap_driver_init_failed = false;

    kmock_device_t all_devs[KMOCK_MAX_DEVICES];
    int all_dev_count = 0;
    health_entry_t healths[KMOCK_MAX_DEVICES];
    int health_count = 0;

    jskip_ws(c);
    if (c->p < c->end && *c->p == '}') { c->p++; return KMOCK_ERR_PROTOCOL; }

    for (;;) {
        char key[KMOCK_STR_LEN];
        if (!jparse_string(c, key, sizeof(key))) return KMOCK_ERR_PROTOCOL;
        if (!keyset_add_unique(&seen, key)) return KMOCK_ERR_PROTOCOL;
        if (!jconsume_char(c, ':')) return KMOCK_ERR_PROTOCOL;

        if (strcmp(key, "schemaVersion") == 0) {
            if (!jparse_string(c, schema_ver, sizeof(schema_ver))) return KMOCK_ERR_PROTOCOL;
            has_schema = true;
        } else if (strcmp(key, "scope") == 0) {
            if (!jparse_string(c, out->scope, sizeof(out->scope))) return KMOCK_ERR_PROTOCOL;
            has_scope = true;
        } else if (strcmp(key, "allocationSetUID") == 0) {
            if (!jparse_string(c, out->alloc_set_uid, sizeof(out->alloc_set_uid))) return KMOCK_ERR_PROTOCOL;
        } else if (strcmp(key, "agentEpoch") == 0) {
            if (!jparse_u64(c, &out->agent_epoch)) return KMOCK_ERR_PROTOCOL;
            has_epoch = true;
        } else if (strcmp(key, "revision") == 0) {
            if (!jparse_u64(c, &out->revision)) return KMOCK_ERR_PROTOCOL;
        } else if (strcmp(key, "expiresAt") == 0) {
            if (!jparse_string(c, exp_str, sizeof(exp_str))) return KMOCK_ERR_PROTOCOL;
            has_expires = true;
        } else if (strcmp(key, "driverInitFailed") == 0) {
            if (!jparse_bool(c, &snap_driver_init_failed)) return KMOCK_ERR_PROTOCOL;
        } else if (strcmp(key, "visibleDevices") == 0) {
            if (!jconsume_char(c, '[')) return KMOCK_ERR_PROTOCOL;
            has_visible = true;
            jskip_ws(c);
            if (c->p < c->end && *c->p == ']') {
                c->p++;
            } else {
                for (;;) {
                    if (all_dev_count >= KMOCK_MAX_DEVICES) {
                        /* Reject >KMOCK_MAX_DEVICES instead of silently truncating (P1-02)! */
                        return KMOCK_ERR_OVERFLOW;
                    }
                    if (!parse_device_entry(c, &all_devs[all_dev_count])) return KMOCK_ERR_PROTOCOL;
                    all_dev_count++;
                    jskip_ws(c);
                    if (c->p < c->end && *c->p == ',') { c->p++; continue; }
                    if (c->p < c->end && *c->p == ']') { c->p++; break; }
                    return KMOCK_ERR_PROTOCOL;
                }
            }
        } else if (strcmp(key, "deviceHealth") == 0) {
            jskip_ws(c);
            if (c->p + 4 <= c->end && strncmp(c->p, "null", 4) == 0) {
                c->p += 4;
            } else {
                if (!jconsume_char(c, '{')) return KMOCK_ERR_PROTOCOL;
                keyset_t seen_uids = {0};
                jskip_ws(c);
                if (c->p < c->end && *c->p == '}') {
                    c->p++;
                } else {
                    for (;;) {
                        if (health_count >= KMOCK_MAX_DEVICES) return KMOCK_ERR_OVERFLOW;
                        health_entry_t *he = &healths[health_count];
                        memset(he, 0, sizeof(*he));
                        if (!jparse_string(c, he->uid, sizeof(he->uid))) return KMOCK_ERR_PROTOCOL;
                        if (!keyset_add_unique(&seen_uids, he->uid)) return KMOCK_ERR_PROTOCOL;
                        if (!jconsume_char(c, ':')) return KMOCK_ERR_PROTOCOL;
                        if (!parse_health_obj(c, he)) return KMOCK_ERR_PROTOCOL;
                        health_count++;
                        jskip_ws(c);
                        if (c->p < c->end && *c->p == ',') { c->p++; continue; }
                        if (c->p < c->end && *c->p == '}') { c->p++; break; }
                        return KMOCK_ERR_PROTOCOL;
                    }
                }
            }
        } else {
            if (!jskip_value(c)) return KMOCK_ERR_PROTOCOL;
        }

        jskip_ws(c);
        if (c->p < c->end && *c->p == ',') { c->p++; continue; }
        if (c->p < c->end && *c->p == '}') { c->p++; break; }
        return KMOCK_ERR_PROTOCOL;
    }

    /* Strict mandatory schema & authorization identity validation (P0-08, P1-02, P1-03). */
    if (!has_schema || strcmp(schema_ver, KMOCK_SCHEMA_VER) != 0) return KMOCK_ERR_PROTOCOL;
    if (!has_scope || !has_epoch || out->agent_epoch == 0 || !has_expires || !has_visible) return KMOCK_ERR_PROTOCOL;
    if (strcmp(out->scope, "allocation") != 0 && strcmp(out->scope, "management") != 0) return KMOCK_ERR_PROTOCOL;
    if (expected_scope && expected_scope[0] != '\0' && strcmp(out->scope, expected_scope) != 0) return KMOCK_ERR_PROTOCOL;
    if (strcmp(out->scope, "allocation") == 0 && out->alloc_set_uid[0] == '\0') return KMOCK_ERR_PROTOCOL;

    int64_t exp_sec = 0, exp_nsec = 0;
    if (!parse_rfc3339_nano_strict(exp_str, &exp_sec, &exp_nsec)) return KMOCK_ERR_PROTOCOL;
    if (is_expired_now(exp_sec, exp_nsec)) return KMOCK_ERR_EXPIRED;

    /* Join visibleDevices with deviceHealth strictly scoped to vendor_filter (P1-01, P1-02). */
    bool vendor_driver_init_failed = false;
    bool any_device_matched_health = false;
    for (int i = 0; i < all_dev_count; i++) {
        kmock_device_t dev = all_devs[i];
        if (vendor_filter && vendor_filter[0] != '\0' && strcmp(dev.vendor, vendor_filter) != 0) {
            continue;
        }
        /* Match authoritative health record; NEVER default missing health to healthy (P1-02)! */
        bool found_health = false;
        for (int j = 0; j < health_count; j++) {
            if (strcmp(healths[j].uid, dev.device_uid) == 0) {
                found_health = true;
                any_device_matched_health = true;
                dev.has_health = true;
                dev.healthy = healths[j].healthy;
                dev.bus_present = healths[j].bus_present;
                dev.driver_init_failed = healths[j].driver_init_failed;
                dev.physical_card_id = healths[j].physical_card_id;
                dev.card_local_id = healths[j].card_local_id;
                dev.logical_index = healths[j].logical_index;
                dev.allocated_memory_bytes = healths[j].allocated_memory_bytes;
                dev.temp_milli_c = healths[j].temp_milli_c;
                dev.power_milli_w = healths[j].power_milli_w;
                dev.fault_count = healths[j].fault_count;
                memcpy(dev.fault_codes, healths[j].fault_codes, sizeof(dev.fault_codes));
                if (healths[j].model[0] != '\0') {
                    strncpy(dev.model, healths[j].model, sizeof(dev.model) - 1);
                }
                if (dev.driver_init_failed) {
                    vendor_driver_init_failed = true;
                }
                break;
            }
        }
        if (!found_health) {
            /* Fail-Closed on missing deviceHealth when device list is non-empty! */
            return KMOCK_ERR_PROTOCOL;
        }
        out->devices[out->device_count++] = dev;
    }

    /* P1-01: Per-vendor E11 isolation! Only fail vendor init if THIS vendor's devices failed driver init
     * (or if no vendor filter was requested and top-level driverInitFailed is set). */
    if (vendor_filter && vendor_filter[0] != '\0') {
        out->driver_init_failed = vendor_driver_init_failed;
    } else {
        out->driver_init_failed = vendor_driver_init_failed || (!any_device_matched_health && snap_driver_init_failed);
    }

    return KMOCK_OK;
}

static kmock_status_t parse_payload(
    const char *json,
    size_t json_len,
    bool is_uds_envelope,
    const char *expected_scope,
    const char *vendor_filter,
    kmock_snapshot_t *out
) {
    jcursor_t c = {json, json + json_len, 0};
    kmock_status_t st;

    if (!is_uds_envelope) {
        st = parse_snapshot_object(&c, expected_scope, vendor_filter, out);
        if (st != KMOCK_OK) return st;
        jskip_ws(&c);
        return (c.p == c.end) ? KMOCK_OK : KMOCK_ERR_PROTOCOL;
    }

    /* Parse UDS envelope: {"ok":true,"snapshot":{...}} or {"ok":false,"error":"..."} */
    if (!jconsume_char(&c, '{')) return KMOCK_ERR_PROTOCOL;
    keyset_t seen = {0};
    bool has_ok = false, ok_val = false, has_snap = false;
    char err_msg[128] = {0};
    kmock_status_t snap_st = KMOCK_ERR_PROTOCOL;

    jskip_ws(&c);
    if (c.p < c.end && *c.p == '}') return KMOCK_ERR_PROTOCOL;
    for (;;) {
        char key[KMOCK_STR_LEN];
        if (!jparse_string(&c, key, sizeof(key))) return KMOCK_ERR_PROTOCOL;
        if (!keyset_add_unique(&seen, key)) return KMOCK_ERR_PROTOCOL;
        if (!jconsume_char(&c, ':')) return KMOCK_ERR_PROTOCOL;

        if (strcmp(key, "ok") == 0) {
            if (!jparse_bool(&c, &ok_val)) return KMOCK_ERR_PROTOCOL;
            has_ok = true;
        } else if (strcmp(key, "error") == 0) {
            if (!jparse_string(&c, err_msg, sizeof(err_msg))) return KMOCK_ERR_PROTOCOL;
        } else if (strcmp(key, "snapshot") == 0) {
            snap_st = parse_snapshot_object(&c, expected_scope, vendor_filter, out);
            has_snap = true;
            if (snap_st != KMOCK_OK) return snap_st;
        } else {
            if (!jskip_value(&c)) return KMOCK_ERR_PROTOCOL;
        }
        jskip_ws(&c);
        if (c.p < c.end && *c.p == ',') { c.p++; continue; }
        if (c.p < c.end && *c.p == '}') { c.p++; break; }
        return KMOCK_ERR_PROTOCOL;
    }
    jskip_ws(&c);
    if (c.p != c.end) return KMOCK_ERR_PROTOCOL;
    if (!has_ok) return KMOCK_ERR_PROTOCOL;
    if (!ok_val) {
        if (strstr(err_msg, "revoked") != NULL) return KMOCK_ERR_REVOKED;
        return KMOCK_ERR_PROTOCOL;
    }
    return has_snap ? snap_st : KMOCK_ERR_PROTOCOL;
}

/* ============================================================================
 * Hardened Monotonic-Deadline UDS & Regular-File I/O (P1-05)
 * ============================================================================ */

static int64_t monotonic_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) return 0;
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000L);
}

static kmock_status_t fetch_uds_json(const char *sock_path, char *buf, size_t buf_sz, size_t *out_len) {
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return KMOCK_ERR_CONNECT;

#ifdef SO_NOSIGPIPE
    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0) (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (strlen(sock_path) >= sizeof(addr.sun_path)) {
        close(fd);
        return KMOCK_ERR_INVALID_ARG;
    }
    strncpy(addr.sun_path, sock_path, sizeof(addr.sun_path) - 1);

    int64_t deadline = monotonic_ms() + KMOCK_DEADLINE_MS;

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        if (errno != EINPROGRESS) {
            close(fd);
            return KMOCK_ERR_CONNECT;
        }
        int rem = (int)(deadline - monotonic_ms());
        if (rem <= 0) { close(fd); return KMOCK_ERR_CONNECT; }
        struct pollfd pfd = {fd, POLLOUT, 0};
        if (poll(&pfd, 1, rem) <= 0) { close(fd); return KMOCK_ERR_CONNECT; }
        int so_err = 0;
        socklen_t slen = sizeof(so_err);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) != 0 || so_err != 0) {
            close(fd);
            return KMOCK_ERR_CONNECT;
        }
    }

    /* Full non-short write loop with MSG_NOSIGNAL & monotonic deadline (P1-05). */
    const char *req = "{\"action\":\"query\"}\n";
    size_t req_len = strlen(req);
    size_t written = 0;
    while (written < req_len) {
        int rem = (int)(deadline - monotonic_ms());
        if (rem <= 0) { close(fd); return KMOCK_ERR_CONNECT; }
        struct pollfd pfd = {fd, POLLOUT, 0};
        int pr = poll(&pfd, 1, rem);
        if (pr < 0 && errno == EINTR) continue;
        if (pr <= 0) { close(fd); return KMOCK_ERR_CONNECT; }

        int send_flags = 0;
#ifdef MSG_NOSIGNAL
        send_flags |= MSG_NOSIGNAL;
#endif
        ssize_t w = send(fd, req + written, req_len - written, send_flags);
        if (w < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            close(fd);
            return KMOCK_ERR_CONNECT;
        }
        written += (size_t)w;
    }

    /* Read complete newline-delimited response; reject truncation on buffer overflow (P1-05)! */
    size_t total = 0;
    bool got_newline = false;
    while (!got_newline) {
        if (total + 1 >= buf_sz) {
            close(fd);
            return KMOCK_ERR_OVERFLOW;
        }
        int rem = (int)(deadline - monotonic_ms());
        if (rem <= 0) { close(fd); return KMOCK_ERR_CONNECT; }
        struct pollfd pfd = {fd, POLLIN, 0};
        int pr = poll(&pfd, 1, rem);
        if (pr < 0 && errno == EINTR) continue;
        if (pr <= 0) { close(fd); return KMOCK_ERR_CONNECT; }

        ssize_t n = recv(fd, buf + total, buf_sz - 1 - total, 0);
        if (n < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            close(fd);
            return KMOCK_ERR_CONNECT;
        }
        if (n == 0) break;
        total += (size_t)n;
        char *nl = (char *)memchr(buf, '\n', total);
        if (nl) {
            total = (size_t)(nl - buf);
            got_newline = true;
        }
    }
    close(fd);
    if (!got_newline || total == 0) return KMOCK_ERR_PROTOCOL;
    buf[total] = '\0';
    *out_len = total;
    return KMOCK_OK;
}

static kmock_status_t fetch_snapshot_file(const char *path, char *buf, size_t buf_sz, size_t *out_len) {
    int oflags = O_RDONLY;
#ifdef O_NOFOLLOW
    oflags |= O_NOFOLLOW;
#endif
    int fd = open(path, oflags);
    if (fd < 0) return KMOCK_ERR_CONNECT;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return KMOCK_ERR_PROTOCOL;
    }
    if (st.st_size <= 0 || (size_t)st.st_size >= buf_sz) {
        close(fd);
        return KMOCK_ERR_OVERFLOW;
    }
    size_t total = 0;
    while (total < (size_t)st.st_size) {
        ssize_t n = read(fd, buf + total, (size_t)st.st_size - total);
        if (n < 0) {
            if (errno == EINTR) continue;
            close(fd);
            return KMOCK_ERR_CONNECT;
        }
        if (n == 0) break;
        total += (size_t)n;
    }
    close(fd);
    if (total != (size_t)st.st_size) return KMOCK_ERR_PROTOCOL;
    buf[total] = '\0';
    *out_len = total;
    return KMOCK_OK;
}

/* ============================================================================
 * Public Lifecycle & Query API (P0-08, P1-01, P1-04)
 * ============================================================================ */

kmock_status_t kmock_client_init_vendor(const char *vendor_filter) {
    if (atomic_load(&g_unloading)) return KMOCK_ERR_CONNECT;

    pthread_once(&g_atfork_once, kmock_register_atfork);
    if (g_atfork_err != 0) return KMOCK_ERR_CONNECT;

    pthread_mutex_lock(&g_lock);
    g_refcount++;
    pthread_mutex_unlock(&g_lock);

    kmock_snapshot_t snap;
    kmock_status_t st = kmock_client_query(vendor_filter, &snap);
    if (st != KMOCK_OK) {
        /* Roll back refcount on init failure (P1-04)! */
        pthread_mutex_lock(&g_lock);
        if (g_refcount > 0) g_refcount--;
        pthread_mutex_unlock(&g_lock);
        return st;
    }
    if (snap.driver_init_failed) {
        pthread_mutex_lock(&g_lock);
        if (g_refcount > 0) g_refcount--;
        pthread_mutex_unlock(&g_lock);
        return KMOCK_ERR_DRIVER_INIT_FAIL;
    }
    return KMOCK_OK;
}

kmock_status_t kmock_client_init(void) {
    return kmock_client_init_vendor(NULL);
}

void kmock_client_shutdown(void) {
    pthread_mutex_lock(&g_lock);
    if (g_refcount > 0) g_refcount--;
    pthread_mutex_unlock(&g_lock);
}

#ifndef KMOCK_ALLOW_ENV_OVERRIDE
static bool path_exists(const char *p) {
    struct stat st;
    return p && p[0] != '\0' && lstat(p, &st) == 0;
}
#endif

kmock_status_t kmock_client_query(const char *vendor_filter, kmock_snapshot_t *out) {
    if (!out) return KMOCK_ERR_INVALID_ARG;
    memset(out, 0, sizeof(*out));
    if (atomic_load(&g_unloading)) return KMOCK_ERR_CONNECT;

    atomic_fetch_add(&g_in_flight, 1);

    const char *sock_path = NULL;
    const char *snap_path = NULL;
    const char *expected_scope = NULL;

#ifdef KMOCK_ALLOW_ENV_OVERRIDE
    /* Test-only build explicitly allows pointing at temp UDS/snapshot paths (P0-08). */
    const char *scope = getenv("KMOCKGPU_SCOPE");
    if (scope && strcmp(scope, "empty") == 0) {
        atomic_fetch_sub(&g_in_flight, 1);
        return KMOCK_OK;
    }
    expected_scope = scope;
    sock_path = getenv("KMOCKGPU_STATE_SOCK");
    snap_path = getenv("KMOCKGPU_SNAPSHOT_PATH");
    if ((!sock_path || sock_path[0] == '\0') && (!snap_path || snap_path[0] == '\0')) {
        atomic_fetch_sub(&g_in_flight, 1);
        return KMOCK_OK;
    }
#else
    /* Production build (P0-08): NEVER trusts KMOCKGPU_* env vars!
     * Uses ONLY kernel bind-mounted read-only directories (/run/kmockgpu/allocation or /management).
     * Unallocated containers have neither directory mounted => Fail-Closed 0 devices! */
    if (path_exists(KMOCK_PROD_ALLOC_SOCK) || path_exists(KMOCK_PROD_ALLOC_SNAP)) {
        sock_path = KMOCK_PROD_ALLOC_SOCK;
        snap_path = KMOCK_PROD_ALLOC_SNAP;
        expected_scope = "allocation";
    } else if (path_exists(KMOCK_PROD_MGMT_SOCK) || path_exists(KMOCK_PROD_MGMT_SNAP)) {
        sock_path = KMOCK_PROD_MGMT_SOCK;
        snap_path = KMOCK_PROD_MGMT_SNAP;
        expected_scope = "management";
    } else {
        atomic_fetch_sub(&g_in_flight, 1);
        return KMOCK_OK; /* True EmptyView: 0 devices */
    }
#endif

    char *buf = (char *)malloc(KMOCK_IO_BUF_SIZE);
    if (!buf) {
        atomic_fetch_sub(&g_in_flight, 1);
        return KMOCK_ERR_CONNECT;
    }

    kmock_status_t final_st = KMOCK_ERR_CONNECT;
    size_t n = 0;

    if (sock_path && sock_path[0] != '\0') {
        kmock_status_t io_st = fetch_uds_json(sock_path, buf, KMOCK_IO_BUF_SIZE, &n);
        if (io_st == KMOCK_OK) {
            final_st = parse_payload(buf, n, true, expected_scope, vendor_filter, out);
            free(buf);
            atomic_fetch_sub(&g_in_flight, 1);
            if (final_st == KMOCK_OK && out->driver_init_failed) return KMOCK_ERR_DRIVER_INIT_FAIL;
            return final_st;
        }
        if (io_st == KMOCK_ERR_OVERFLOW || io_st == KMOCK_ERR_PROTOCOL) {
            free(buf);
            atomic_fetch_sub(&g_in_flight, 1);
            return io_st;
        }
    }

    /* Fallback to verified snapshot.json ONLY if UDS is unreachable (e.g., Agent restarting). */
    if (snap_path && snap_path[0] != '\0') {
        kmock_status_t io_st = fetch_snapshot_file(snap_path, buf, KMOCK_IO_BUF_SIZE, &n);
        if (io_st == KMOCK_OK) {
            final_st = parse_payload(buf, n, false, expected_scope, vendor_filter, out);
            free(buf);
            atomic_fetch_sub(&g_in_flight, 1);
            if (final_st == KMOCK_OK && out->driver_init_failed) return KMOCK_ERR_DRIVER_INIT_FAIL;
            return final_st;
        }
        final_st = io_st;
    }

    free(buf);
    atomic_fetch_sub(&g_in_flight, 1);
    /* Fail-Closed: return error if mounted auth source is unreadable/corrupt (never silently expand). */
    return final_st;
}
