#include "dcmi_shim.h"

#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef int (*fn_dcmi_init)(void);
typedef int (*fn_dcmi_get_card_list)(int *, int *, int);
typedef int (*fn_dcmi_get_device_health)(int, int, unsigned int *);
typedef int (*fn_dcmi_get_device_errorcode_v2)(int, int, int *, unsigned int *, unsigned int);
typedef int (*fn_dcmi_get_device_memory_info_v3)(int, int, struct dcmi_get_memory_info_stru *);

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <libdcmi.so> <mode: healthy|empty|ecc|driver_init_fail>\n", argv[0]);
        return 2;
    }
    const char *lib_path = argv[1];
    const char *mode = argv[2];

    void *handle = dlopen(lib_path, RTLD_NOW);
    if (!handle) {
        fprintf(stderr, "dlopen(%s) failed: %s\n", lib_path, dlerror());
        return 1;
    }

    fn_dcmi_init init_fn = (fn_dcmi_init)dlsym(handle, "dcmi_init");
    fn_dcmi_get_card_list list_fn = (fn_dcmi_get_card_list)dlsym(handle, "dcmi_get_card_list");
    fn_dcmi_get_device_health health_fn = (fn_dcmi_get_device_health)dlsym(handle, "dcmi_get_device_health");
    fn_dcmi_get_device_errorcode_v2 err_fn = (fn_dcmi_get_device_errorcode_v2)dlsym(handle, "dcmi_get_device_errorcode_v2");
    fn_dcmi_get_device_memory_info_v3 mem_fn = (fn_dcmi_get_device_memory_info_v3)dlsym(handle, "dcmi_get_device_memory_info_v3");
    if (!init_fn || !list_fn || !health_fn || !err_fn || !mem_fn) {
        fprintf(stderr, "ABI symbol resolution failed!\n");
        dlclose(handle);
        return 1;
    }

    int init_rc = init_fn();
    if (strcmp(mode, "driver_init_fail") == 0) {
        if (init_rc != DCMI_ERR_CODE_INNER_ERR) {
            fprintf(stderr, "E11 FAILED: expected dcmi_init()=%d, got %d\n", DCMI_ERR_CODE_INNER_ERR, init_rc);
            dlclose(handle);
            return 1;
        }
        printf("PASS: E11 driver_init_fail returned DCMI_ERR_CODE_INNER_ERR (%d)\n", init_rc);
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

    /* Healthy mode */
    if (health != DCMI_HEALTH_OK) {
        fprintf(stderr, "expected healthy card (0), got %u\n", health);
        dlclose(handle);
        return 1;
    }
    struct dcmi_get_memory_info_stru mem;
    rc = mem_fn(cards[0], 0, &mem);
    if (rc != DCMI_OK || mem.memory_size == 0) {
        fprintf(stderr, "dcmi_get_device_memory_info_v3 failed rc=%d size=%llu\n", rc, mem.memory_size);
        dlclose(handle);
        return 1;
    }
    printf("PASS: healthy Ascend view cards=%d mem=%lluMiB health=%u\n", card_num, mem.memory_size, health);
    dlclose(handle);
    return 0;
}
