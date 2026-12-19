#ifndef KMOCKGPU_ASCEND_DCMI_SHIM_H
#define KMOCKGPU_ASCEND_DCMI_SHIM_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Verified Ascend DCMI return codes (Grade B: MindCluster ascend-device-plugin & npu-exporter bindings). */
#define DCMI_OK                       0
#define DCMI_ERR_CODE_INVALID_PARA   (-8001)
#define DCMI_ERR_CODE_INVALID_HANDLE (-8002)
#define DCMI_ERR_CODE_INNER_ERR      (-8005)
#define DCMI_ERR_CODE_DEVICE_NOT_EXIST (-8007)

/* Health codes returned by dcmi_get_device_health */
#define DCMI_HEALTH_OK       0u
#define DCMI_HEALTH_WARNING  1u
#define DCMI_HEALTH_ERROR    2u
#define DCMI_HEALTH_CRITICAL 3u

#define MAX_CHIP_NAME_LEN 32

struct dcmi_get_memory_info_stru {
    unsigned long long memory_size;      /* Total memory in MB */
    unsigned long long memory_available; /* Available memory in MB */
    unsigned int       freq;             /* MHz */
    unsigned long      hugepagesize;
    unsigned long      hugepages_total;
    unsigned long      hugepages_free;
    unsigned int       utiliza;          /* Utilization % */
    unsigned char      reserve[60];
};

struct dcmi_chip_info {
    unsigned char chip_type[MAX_CHIP_NAME_LEN];
    unsigned char chip_name[MAX_CHIP_NAME_LEN];
    unsigned char chip_ver[MAX_CHIP_NAME_LEN];
    unsigned int  aicore_cnt;
};

int dcmi_init(void);
int dcmi_get_card_list(int *card_num, int *card_list, int list_len);
int dcmi_get_device_id_in_card(int card_id, int *device_id_max, int *mcu_id, int *cpu_id);
int dcmi_get_device_logic_id(int *device_logic_id, int card_id, int device_id);
int dcmi_get_device_health(int card_id, int device_id, unsigned int *health);
int dcmi_get_device_errorcode_v2(int card_id, int device_id, int *error_count, unsigned int *error_code_list, unsigned int list_len);
int dcmi_get_device_memory_info_v3(int card_id, int device_id, struct dcmi_get_memory_info_stru *memory_info);
int dcmi_get_device_temperature(int card_id, int device_id, int *temperature);
int dcmi_get_device_power_info(int card_id, int device_id, int *power);
int dcmi_get_device_chip_info(int card_id, int device_id, struct dcmi_chip_info *chip_info);

#ifdef __cplusplus
}
#endif

#endif /* KMOCKGPU_ASCEND_DCMI_SHIM_H */
