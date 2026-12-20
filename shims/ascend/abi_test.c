#include "dcmi_shim.h"

#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef int (*fn_dcmi_init)(void);
typedef int (*fn_dcmi_get_card_list)(int *, int *, int);
typedef int (*fn_dcmi_get_device_num_in_card)(int, int *);
typedef int (*fn_dcmi_get_device_logic_id)(int *, int, int);
typedef int (*fn_dcmi_get_card_id_from_logicid)(int *, int *, unsigned int);
typedef int (*fn_dcmi_get_device_health)(int, int, unsigned int *);
typedef int (*fn_dcmi_get_device_errorcode_v2)(int, int, int *, unsigned int *, unsigned int);
typedef int (*fn_dcmi_get_device_memory_info_v3)(int, int, struct dcmi_get_memory_info_stru *);
typedef int (*fn_dcmi_get_device_hbm_info)(int, int, struct dcmi_hbm_info *);
typedef int (*fn_dcmi_get_device_utilization_rate)(int, int, int, unsigned int *);
typedef int (*fn_dcmi_get_device_chip_info_v2)(int, int, struct dcmi_chip_info *);

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <libdcmi.so> <mode: healthy|empty|ecc|driver_init_fail|expect_error>\n", argv[0]);
        return 2;
    }
    const char *lib_path = argv[1];
    const char *mode = argv[2];

    /* Compile-time ABI layout verification matching MindCluster dcmi_interface_api.h (P1-07). */
    if (sizeof(struct dcmi_get_memory_info_stru) != 112 || sizeof(struct dcmi_chip_info) != 100) {
        fprintf(stderr, "ABI layout mismatch: mem=%zu (want 112) chip=%zu (want 100)\n",
                sizeof(struct dcmi_get_memory_info_stru), sizeof(struct dcmi_chip_info));
        return 1;
    }

    void *handle = dlopen(lib_path, RTLD_NOW);
    if (!handle) {
        fprintf(stderr, "dlopen(%s) failed: %s\n", lib_path, dlerror());
        return 1;
    }

    fn_dcmi_init init_fn = (fn_dcmi_init)dlsym(handle, "dcmi_init");
    fn_dcmi_get_card_list list_fn = (fn_dcmi_get_card_list)dlsym(handle, "dcmi_get_card_list");
    fn_dcmi_get_device_num_in_card num_fn = (fn_dcmi_get_device_num_in_card)dlsym(handle, "dcmi_get_device_num_in_card");
    fn_dcmi_get_device_logic_id logic_fn = (fn_dcmi_get_device_logic_id)dlsym(handle, "dcmi_get_device_logic_id");
    fn_dcmi_get_card_id_from_logicid rev_fn = (fn_dcmi_get_card_id_from_logicid)dlsym(handle, "dcmi_get_card_id_device_id_from_logicid");
    fn_dcmi_get_device_health health_fn = (fn_dcmi_get_device_health)dlsym(handle, "dcmi_get_device_health");
    fn_dcmi_get_device_errorcode_v2 err_fn = (fn_dcmi_get_device_errorcode_v2)dlsym(handle, "dcmi_get_device_errorcode_v2");
    fn_dcmi_get_device_memory_info_v3 mem_fn = (fn_dcmi_get_device_memory_info_v3)dlsym(handle, "dcmi_get_device_memory_info_v3");
    fn_dcmi_get_device_hbm_info hbm_fn = (fn_dcmi_get_device_hbm_info)dlsym(handle, "dcmi_get_device_hbm_info");
    fn_dcmi_get_device_utilization_rate util_fn = (fn_dcmi_get_device_utilization_rate)dlsym(handle, "dcmi_get_device_utilization_rate");
    fn_dcmi_get_device_chip_info_v2 chip2_fn = (fn_dcmi_get_device_chip_info_v2)dlsym(handle, "dcmi_get_device_chip_info_v2");

    if (!init_fn || !list_fn || !num_fn || !logic_fn || !rev_fn || !health_fn || !err_fn || !mem_fn || !hbm_fn || !util_fn || !chip2_fn) {
        fprintf(stderr, "P0-10 FAILED: MindCluster DCMI ABI symbol resolution failed!\n");
        dlclose(handle);
        return 1;
    }

    int init_rc = init_fn();
    if (strcmp(mode, "driver_init_fail") == 0 || strcmp(mode, "expect_error") == 0) {
        if (init_rc == DCMI_OK) {
            fprintf(stderr, "mode=%s FAILED: expected non-zero dcmi_init(), got 0\n", mode);
            dlclose(handle);
            return 1;
        }
        printf("PASS: mode=%s rejected dcmi_init() with rc=%d\n", mode, init_rc);
        dlclose(handle);
        return 0;
    }

    if (init_rc != DCMI_OK) {
        fprintf(stderr, "dcmi_init() failed unexpectedly: %d\n", init_rc);
        dlclose(handle);
        return 1;
    }

    int card_num = -1;
    int cards[16] = {0};
    int rc = list_fn(&card_num, cards, 16);
    if (rc != DCMI_OK) {
        fprintf(stderr, "dcmi_get_card_list() failed: %d\n", rc);
        dlclose(handle);
        return 1;
    }

    if (strcmp(mode, "empty") == 0) {
        if (card_num != 0) {
            fprintf(stderr, "E04 FAILED: expected 0 cards in EmptyView, got %d\n", card_num);
            dlclose(handle);
            return 1;
        }
        printf("PASS: E04 EmptyView returned 0 Ascend cards\n");
        dlclose(handle);
        return 0;
    }

    if (card_num <= 0) {
        fprintf(stderr, "expected >=1 Ascend card, got %d\n", card_num);
        dlclose(handle);
        return 1;
    }

    /* Exercise full MindCluster enumeration chain: card_list -> device_num_in_card -> logic_id -> reverse map */
    int dev_num = 0, logic_id = -1, rev_card = -1, rev_dev = -1;
    if (num_fn(cards[0], &dev_num) != DCMI_OK || dev_num < 1) {
        fprintf(stderr, "dcmi_get_device_num_in_card failed for card %d\n", cards[0]);
        dlclose(handle);
        return 1;
    }
    if (logic_fn(&logic_id, cards[0], 0) != DCMI_OK ||
        rev_fn(&rev_card, &rev_dev, (unsigned int)logic_id) != DCMI_OK ||
        rev_card != cards[0] || rev_dev != 0) {
        fprintf(stderr, "logic_id roundtrip mismatch: card=%d logic=%d rev=(%d,%d)\n", cards[0], logic_id, rev_card, rev_dev);
        dlclose(handle);
        return 1;
    }

    unsigned int health = 99;
    rc = health_fn(cards[0], 0, &health);
    if (rc != DCMI_OK) {
        fprintf(stderr, "dcmi_get_device_health() failed: %d\n", rc);
        dlclose(handle);
        return 1;
    }

    if (strcmp(mode, "ecc") == 0) {
        if (health != DCMI_HEALTH_CRITICAL) {
            fprintf(stderr, "ECC FAILED: expected health=3 (CRITICAL), got %u\n", health);
            dlclose(handle);
            return 1;
        }
        int err_cnt = 0;
        unsigned int err_codes[8] = {0};
        rc = err_fn(cards[0], 0, &err_cnt, err_codes, 8);
        if (rc != DCMI_OK || err_cnt <= 0 || err_codes[0] != 0x80E01801u) {
            fprintf(stderr, "ECC FAILED: expected 0x80E01801, got cnt=%d code=0x%x\n", err_cnt, err_codes[0]);
            dlclose(handle);
            return 1;
        }
        printf("PASS: ECC double-bit fault propagated health=%u code=0x%X\n", health, err_codes[0]);
        dlclose(handle);
        return 0;
    }

    if (health != DCMI_HEALTH_OK) {
        fprintf(stderr, "expected healthy card (0), got %u\n", health);
        dlclose(handle);
        return 1;
    }
    struct dcmi_get_memory_info_stru mem;
    struct dcmi_hbm_info hbm;
    struct dcmi_chip_info chip;
    unsigned int util_ai = 0;
    if (mem_fn(cards[0], 0, &mem) != DCMI_OK || hbm_fn(cards[0], 0, &hbm) != DCMI_OK ||
        util_fn(cards[0], 0, 2, &util_ai) != DCMI_OK || chip2_fn(cards[0], 0, &chip) != DCMI_OK) {
        fprintf(stderr, "MindCluster telemetry APIs failed\n");
        dlclose(handle);
        return 1;
    }
    const char *want_mem_str = getenv("KMOCKGPU_EXPECT_MEM_MB");
    if (want_mem_str && want_mem_str[0] != '\0') {
        unsigned long long want_mb = strtoull(want_mem_str, NULL, 10);
        if (mem.memory_size != want_mb || hbm.memory_size != want_mb) {
            fprintf(stderr, "memory mismatch: got mem=%llu hbm=%llu want=%llu\n", mem.memory_size, hbm.memory_size, want_mb);
            dlclose(handle);
            return 1;
        }
    }
    printf("PASS: healthy Ascend card=%d logic=%d mem=%lluMiB hbm=%lluMiB util=%u%% chip=%s\n",
           cards[0], logic_id, mem.memory_size, hbm.memory_size, util_ai, chip.chip_name);
    dlclose(handle);
    return 0;
}
