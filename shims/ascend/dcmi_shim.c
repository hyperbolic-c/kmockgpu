#include "dcmi_shim.h"
#include "../common/kmock_client.h"

#include <stdio.h>
#include <string.h>

static int map_kmock_status(kmock_status_t st) {
    switch (st) {
        case KMOCK_OK:                   return DCMI_OK;
        case KMOCK_ERR_INVALID_ARG:      return DCMI_ERR_CODE_INVALID_PARA;
        case KMOCK_ERR_NOT_FOUND:        return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
        case KMOCK_ERR_DRIVER_INIT_FAIL: return DCMI_ERR_CODE_INNER_ERR;
        case KMOCK_ERR_EXPIRED:
        case KMOCK_ERR_REVOKED:
        case KMOCK_ERR_PROTOCOL:
        case KMOCK_ERR_OVERFLOW:
        case KMOCK_ERR_CONNECT:
        default:                         return DCMI_ERR_CODE_INNER_ERR;
    }
}

static int query_ascend_snapshot(kmock_snapshot_t *snap) {
    return map_kmock_status(kmock_client_query("ascend", snap));
}

/* Unified device identity resolver honoring real PhysicalCardID & CardLocalID + bus_present (P1-07). */
static int find_ascend_device(const kmock_snapshot_t *snap, int card_id, int device_id, const kmock_device_t **out_dev) {
    if (card_id < 0 || device_id < 0) {
        return DCMI_ERR_CODE_INVALID_DEVICE_ID;
    }
    for (int i = 0; i < snap->device_count; i++) {
        const kmock_device_t *d = &snap->devices[i];
        if (d->physical_card_id == card_id && d->card_local_id == device_id) {
            if (!d->bus_present) {
                return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
            }
            *out_dev = d;
            return DCMI_OK;
        }
    }
    return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
}

static unsigned int aicore_count_for_model(const char *model) {
    if (!model || model[0] == '\0') return 20;
    if (strstr(model, "910B1") != NULL) return 24;
    if (strstr(model, "910B2") != NULL) return 24;
    if (strstr(model, "910B3") != NULL) return 20;
    if (strstr(model, "910B4") != NULL) return 20;
    if (strstr(model, "910A") != NULL)  return 32;
    if (strstr(model, "310P") != NULL)  return 8;
    return 20;
}

int dcmi_init(void) {
    /* P1-01: Vendor-scoped init ensures a faulted NVIDIA card NEVER breaks healthy Ascend dcmi_init()! */
    return map_kmock_status(kmock_client_init_vendor("ascend"));
}

int dcmi_get_card_list(int *card_num, int *card_list, int list_len) {
    if (!card_num || !card_list || list_len <= 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) {
        *card_num = 0;
        return rc;
    }

    int unique_cards[KMOCK_MAX_DEVICES];
    int unique_count = 0;
    for (int i = 0; i < snap.device_count; i++) {
        if (!snap.devices[i].bus_present) continue;
        int cid = snap.devices[i].physical_card_id;
        bool seen = false;
        for (int j = 0; j < unique_count; j++) {
            if (unique_cards[j] == cid) { seen = true; break; }
        }
        if (!seen) {
            unique_cards[unique_count++] = cid;
        }
    }

    /* P1-07: Never silently truncate when caller's buffer is smaller than actual card count! */
    if (unique_count > list_len) {
        *card_num = unique_count;
        return DCMI_ERR_CODE_OUT_OF_RANGE;
    }
    for (int i = 0; i < unique_count; i++) {
        card_list[i] = unique_cards[i];
    }
    *card_num = unique_count;
    return DCMI_OK;
}

/* P0-10: Critical MindCluster enumeration symbol called immediately after dcmi_get_card_list(). */
int dcmi_get_device_num_in_card(int card_id, int *device_num) {
    if (card_id < 0 || !device_num) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    int cnt = 0;
    for (int i = 0; i < snap.device_count; i++) {
        if (snap.devices[i].bus_present && snap.devices[i].physical_card_id == card_id) {
            cnt++;
        }
    }
    if (cnt == 0) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
    *device_num = cnt;
    return DCMI_OK;
}

int dcmi_get_device_id_in_card(int card_id, int *device_id_max, int *mcu_id, int *cpu_id) {
    if (card_id < 0 || !device_id_max) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    int cnt = 0;
    int rc = dcmi_get_device_num_in_card(card_id, &cnt);
    if (rc != DCMI_OK) return rc;

    *device_id_max = cnt;
    if (mcu_id) *mcu_id = 0;
    if (cpu_id) *cpu_id = 0;
    return DCMI_OK;
}

int dcmi_get_device_logic_id(int *device_logic_id, int card_id, int device_id) {
    if (!device_logic_id) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    *device_logic_id = dev->logical_index;
    return DCMI_OK;
}

/* P0-10: Reverse mapping from logic_id to (card_id, device_id) used by MindCluster devmanager. */
int dcmi_get_card_id_device_id_from_logicid(int *card_id, int *device_id, unsigned int device_logic_id) {
    if (!card_id || !device_id) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    for (int i = 0; i < snap.device_count; i++) {
        const kmock_device_t *d = &snap.devices[i];
        if (d->bus_present && d->logical_index >= 0 && (unsigned int)d->logical_index == device_logic_id) {
            *card_id = d->physical_card_id;
            *device_id = d->card_local_id;
            return DCMI_OK;
        }
    }
    return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
}

int dcmi_get_device_health(int card_id, int device_id, unsigned int *health) {
    if (!health) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    *health = dev->healthy ? DCMI_HEALTH_OK : DCMI_HEALTH_CRITICAL;
    return DCMI_OK;
}

int dcmi_get_device_errorcode_v2(int card_id, int device_id, int *error_count, unsigned int *error_code_list, unsigned int list_len) {
    if (!error_count || !error_code_list) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    int count = dev->fault_count;
    if ((unsigned int)count > list_len) {
        count = (int)list_len;
    }
    for (int i = 0; i < count; i++) {
        error_code_list[i] = dev->fault_codes[i];
    }
    *error_count = count;
    return DCMI_OK;
}

int dcmi_get_device_memory_info_v3(int card_id, int device_id, struct dcmi_get_memory_info_stru *memory_info) {
    if (!memory_info) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    memset(memory_info, 0, sizeof(*memory_info));
    unsigned long long total_mb = dev->memory_bytes / (1024ULL * 1024ULL);
    unsigned long long used_mb = dev->allocated_memory_bytes / (1024ULL * 1024ULL);
    if (used_mb > total_mb) used_mb = total_mb;

    memory_info->memory_size = total_mb;
    memory_info->memory_available = total_mb - used_mb;
    memory_info->freq = 1600;
    memory_info->utiliza = (total_mb > 0) ? (unsigned int)((used_mb * 100ULL) / total_mb) : 0u;
    return DCMI_OK;
}

/* P0-10: HBM telemetry API consumed by MindCluster npu-exporter. */
int dcmi_get_device_hbm_info(int card_id, int device_id, struct dcmi_hbm_info *hbm_info) {
    if (!hbm_info) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    memset(hbm_info, 0, sizeof(*hbm_info));
    unsigned long long total_mb = dev->memory_bytes / (1024ULL * 1024ULL);
    unsigned long long used_mb = dev->allocated_memory_bytes / (1024ULL * 1024ULL);
    if (used_mb > total_mb) used_mb = total_mb;

    hbm_info->memory_size = total_mb;
    hbm_info->memory_usage = used_mb;
    hbm_info->freq = 1600;
    hbm_info->temp = (int)(dev->temp_milli_c / 1000);
    hbm_info->bandwith_util_rate = (total_mb > 0) ? (unsigned int)((used_mb * 100ULL) / total_mb) : 0u;
    return DCMI_OK;
}

/* P0-10: Utilization API consumed by MindCluster npu-exporter (input_type: 1=mem, 2=aicore, 6=hbm). */
int dcmi_get_device_utilization_rate(int card_id, int device_id, int input_type, unsigned int *utilization_rate) {
    if (!utilization_rate || input_type < 0) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    if (input_type == 1 || input_type == 6) {
        unsigned long long total = dev->memory_bytes;
        unsigned long long used = dev->allocated_memory_bytes;
        if (used > total) used = total;
        *utilization_rate = (total > 0) ? (unsigned int)((used * 100ULL) / total) : 0u;
    } else {
        int64_t pct = dev->compute_bp / 100;
        if (pct < 0) pct = 0;
        if (pct > 100) pct = 100;
        *utilization_rate = (unsigned int)pct;
    }
    return DCMI_OK;
}

int dcmi_get_device_temperature(int card_id, int device_id, int *temperature) {
    if (!temperature) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    *temperature = (int)(dev->temp_milli_c / 1000);
    return DCMI_OK;
}

int dcmi_get_device_power_info(int card_id, int device_id, int *power) {
    if (!power) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    /* DCMI reports power in 0.1 W units (deciwatts), aligned with MindCluster dcmi.go. */
    *power = (int)(dev->power_milli_w / 100);
    return DCMI_OK;
}

int dcmi_get_device_chip_info(int card_id, int device_id, struct dcmi_chip_info *chip_info) {
    if (!chip_info) return DCMI_ERR_CODE_INVALID_PARA;
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;

    const kmock_device_t *dev = NULL;
    rc = find_ascend_device(&snap, card_id, device_id, &dev);
    if (rc != DCMI_OK) return rc;

    memset(chip_info, 0, sizeof(*chip_info));
    snprintf((char *)chip_info->chip_type, MAX_CHIP_NAME_LEN, "Ascend");
    const char *m = (dev->model[0] != '\0') ? dev->model : "Ascend910B4";
    if (strncmp(m, "Ascend", 6) == 0) m += 6;
    snprintf((char *)chip_info->chip_name, MAX_CHIP_NAME_LEN, "%s", m);
    snprintf((char *)chip_info->chip_ver, MAX_CHIP_NAME_LEN, "V1");
    chip_info->aicore_cnt = aicore_count_for_model(dev->model);
    return DCMI_OK;
}

int dcmi_get_device_chip_info_v2(int card_id, int device_id, struct dcmi_chip_info *chip_info) {
    return dcmi_get_device_chip_info(card_id, device_id, chip_info);
}
