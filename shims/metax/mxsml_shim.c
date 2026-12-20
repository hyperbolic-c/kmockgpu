/*
 * EXPERIMENTAL (Evidence Grade D — pending official MetaX mxsml.h & nm -D libmxsml.so).
 * Scaffolded on libkmock_client.a; NOT enabled in production MockNodeProfile L2 until Grade B.
 */
#include "../common/kmock_client.h"

#define MXSML_SUCCESS                 0
#define MXSML_ERROR_INVALID_ARG       1
#define MXSML_ERROR_DRIVER_NOT_LOADED 9
#define MXSML_ERROR_UNKNOWN           999

const char *kmockgpu_mxsml_evidence_grade(void) {
    return "EXPERIMENTAL_GRADE_D_PENDING_MXSML_H";
}

int mxSmlInit(void) {
    kmock_status_t st = kmock_client_init_vendor("metax");
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) return MXSML_ERROR_DRIVER_NOT_LOADED;
    return st == KMOCK_OK ? MXSML_SUCCESS : MXSML_ERROR_UNKNOWN;
}

int mxSmlShutdown(void) {
    kmock_client_shutdown();
    return MXSML_SUCCESS;
}

int mxSmlGetDeviceCount(unsigned int *count) {
    if (!count) return MXSML_ERROR_INVALID_ARG;
    kmock_snapshot_t snap;
    kmock_status_t st = kmock_client_query("metax", &snap);
    if (st == KMOCK_ERR_DRIVER_INIT_FAIL) {
        *count = 0;
        return MXSML_ERROR_DRIVER_NOT_LOADED;
    }
    if (st != KMOCK_OK) {
        *count = 0;
        return MXSML_ERROR_UNKNOWN;
    }
    *count = (unsigned int)snap.device_count;
    return MXSML_SUCCESS;
}
