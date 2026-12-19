#include "dcmi_shim.h"
#include "../common/kmock_client.h"

#include <stdio.h>
#include <string.h>

static int query_ascend_snapshot(kmock_snapshot_t *snap) {
    kmock_status_t st = kmock_client_query("ascend", snap);
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) {
        return DCMI_ERR_CODE_INNER_ERR;
    }
    if (st == KMOCK_ERR_EXPIRED || st == KMOCK_ERR_REVOKED) {
        /* Fail-Closed: expired or revoked snapshot returns inner error and 0 devices */
        return DCMI_ERR_CODE_INNER_ERR;
    }
    if (st != KMOCK_OK) {
        return DCMI_ERR_CODE_INNER_ERR;
    }
    return DCMI_OK;
}

int dcmi_init(void) {
    kmock_status_t st = kmock_client_init();
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) {
        /* E11: PCI sysfs stays healthy, dcmi_init() returns driver initialization failure! */
        return DCMI_ERR_CODE_INNER_ERR;
    }
    if (st != KMOCK_OK) {
        return DCMI_ERR_CODE_INNER_ERR;
    }
    return DCMI_OK;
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
    int count = snap.device_count;
    if (count > list_len) {
        count = list_len;
    }
    for (int i = 0; i < count; i++) {
        card_list[i] = i;
    }
    *card_num = count;
    return DCMI_OK;
}

int dcmi_get_device_id_in_card(int card_id, int *device_id_max, int *mcu_id, int *cpu_id) {
    if (card_id < 0 || !device_id_max) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    *device_id_max = 1;
    if (mcu_id) *mcu_id = 0;
    if (cpu_id) *cpu_id = 0;
    return DCMI_OK;
}

int dcmi_get_device_logic_id(int *device_logic_id, int card_id, int device_id) {
    if (!device_logic_id || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    *device_logic_id = card_id;
    return DCMI_OK;
}

int dcmi_get_device_health(int card_id, int device_id, unsigned int *health) {
    if (!health || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    const kmock_device_t *dev = &snap.devices[card_id];
    if (!dev->bus_present) {
        return DCMI_ERR_CODE_DEVICE_NOT_EXIST;
    }
    *health = dev->healthy ? DCMI_HEALTH_OK : DCMI_HEALTH_CRITICAL;
    return DCMI_OK;
}

int dcmi_get_device_errorcode_v2(int card_id, int device_id, int *error_count, unsigned int *error_code_list, unsigned int list_len) {
    if (!error_count || !error_code_list || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    const kmock_device_t *dev = &snap.devices[card_id];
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
    if (!memory_info || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    const kmock_device_t *dev = &snap.devices[card_id];
    memset(memory_info, 0, sizeof(*memory_info));
    memory_info->memory_size = dev->memory_bytes / (1024ULL * 1024ULL);
    memory_info->memory_available = memory_info->memory_size;
    memory_info->freq = 1600;
    memory_info->utiliza = (unsigned int)(dev->compute_bp / 100);
    return DCMI_OK;
}

int dcmi_get_device_temperature(int card_id, int device_id, int *temperature) {
    if (!temperature || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    *temperature = (int)(snap.devices[card_id].temp_milli_c / 1000);
    return DCMI_OK;
}

int dcmi_get_device_power_info(int card_id, int device_id, int *power) {
    if (!power || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    /* DCMI reports power in 0.1 W units (deciwatts). */
    *power = (int)(snap.devices[card_id].power_milli_w / 100);
    return DCMI_OK;
}

int dcmi_get_device_chip_info(int card_id, int device_id, struct dcmi_chip_info *chip_info) {
    if (!chip_info || card_id < 0 || device_id != 0) {
        return DCMI_ERR_CODE_INVALID_PARA;
    }
    kmock_snapshot_t snap;
    int rc = query_ascend_snapshot(&snap);
    if (rc != DCMI_OK) return rc;
    if (card_id >= snap.device_count) return DCMI_ERR_CODE_DEVICE_NOT_EXIST;

    memset(chip_info, 0, sizeof(*chip_info));
    snprintf((char *)chip_info->chip_type, MAX_CHIP_NAME_LEN, "Ascend");
    snprintf((char *)chip_info->chip_name, MAX_CHIP_NAME_LEN, "910B4");
    snprintf((char *)chip_info->chip_ver, MAX_CHIP_NAME_LEN, "V1");
    chip_info->aicore_cnt = 20;
    return DCMI_OK;
}
