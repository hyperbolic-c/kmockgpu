/*
 * EXPERIMENTAL (Evidence Grade D — pending official KunlunXin xpuml.h & nm -D libxpuml.so).
 * Scaffolded on libkmock_client.a; NOT enabled in production MockNodeProfile L2 until Grade B.
 */
#include "../common/kmock_client.h"

#define XPUML_SUCCESS                 0
#define XPUML_ERROR_INVALID_ARG       1
#define XPUML_ERROR_DRIVER_NOT_LOADED 9
#define XPUML_ERROR_UNKNOWN           999

const char *kmockgpu_xpuml_evidence_grade(void) {
    return "EXPERIMENTAL_GRADE_D_PENDING_XPUML_H";
}

int xpumlInit(void) {
    kmock_status_t st = kmock_client_init_vendor("kunlunxin");
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) return XPUML_ERROR_DRIVER_NOT_LOADED;
    return st == KMOCK_OK ? XPUML_SUCCESS : XPUML_ERROR_UNKNOWN;
}

int xpumlShutdown(void) {
    kmock_client_shutdown();
    return XPUML_SUCCESS;
}

int xpumlDeviceGetCount(unsigned int *count) {
    if (!count) return XPUML_ERROR_INVALID_ARG;
    kmock_snapshot_t snap;
    kmock_status_t st = kmock_client_query("kunlunxin", &snap);
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) {
        *count = 0;
        return XPUML_ERROR_DRIVER_NOT_LOADED;
    }
    if (st != KMOCK_OK) {
        *count = 0;
        return XPUML_ERROR_UNKNOWN;
    }
    *count = (unsigned int)snap.device_count;
    return XPUML_SUCCESS;
}
