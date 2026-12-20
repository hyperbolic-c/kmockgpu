#ifndef KMOCKGPU_CLIENT_H
#define KMOCKGPU_CLIENT_H

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define KMOCK_MAX_DEVICES 64
#define KMOCK_MAX_FAULTS  8
#define KMOCK_STR_LEN     96

typedef enum {
    KMOCK_OK                   = 0,
    KMOCK_ERR_INVALID_ARG      = -1,
    KMOCK_ERR_CONNECT          = -2,
    KMOCK_ERR_PROTOCOL         = -3,
    KMOCK_ERR_EXPIRED          = -4,
    KMOCK_ERR_REVOKED          = -5,
    KMOCK_ERR_DRIVER_INIT_FAIL = -6,
    KMOCK_ERR_NOT_FOUND        = -7,
    KMOCK_ERR_OVERFLOW         = -8
} kmock_status_t;

typedef struct {
    char     vendor[32];
    char     device_uid[KMOCK_STR_LEN];
    char     vendor_uuid[KMOCK_STR_LEN];
    char     model[64];
    int      physical_card_id;
    int      card_local_id;
    int      logical_index;
    uint64_t memory_bytes;
    uint64_t allocated_memory_bytes;
    int64_t  compute_bp;
    bool     healthy;
    bool     bus_present;
    bool     driver_init_failed;
    bool     has_health;
    int64_t  temp_milli_c;
    int64_t  power_milli_w;
    int      fault_count;
    uint32_t fault_codes[KMOCK_MAX_FAULTS];
} kmock_device_t;

typedef struct {
    char           scope[32];
    char           alloc_set_uid[KMOCK_STR_LEN];
    uint64_t       agent_epoch;
    uint64_t       revision;
    bool           driver_init_failed;
    int            device_count;
    kmock_device_t devices[KMOCK_MAX_DEVICES];
} kmock_snapshot_t;

/* Reference-counted, vendor-scoped lifecycle API (P1-01, P1-04). */
kmock_status_t kmock_client_init_vendor(const char *vendor_filter);
kmock_status_t kmock_client_init(void);
void           kmock_client_shutdown(void);

/* Query authoritative container-scoped view via UDS (or verified non-expired snapshot fallback). */
kmock_status_t kmock_client_query(const char *vendor_filter, kmock_snapshot_t *out);

#ifdef __cplusplus
}
#endif

#endif /* KMOCKGPU_CLIENT_H */
