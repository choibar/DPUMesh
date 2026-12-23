#ifndef DMESH_DOCA_UTIL_H
#define DMESH_DOCA_UTIL_H

/* What the host and the Arm side both do with DOCA: open a device, register
 * memory, stop a context, and read a progress engine's events. */
#include <stddef.h>
#include <stdint.h>

#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>

/* Runs a DOCA call; on failure logs `what` and returns the error from the
 * calling function. The file needs DOCA_LOG_REGISTER. */
#define DOCA_TRY(call, what)                                                                   \
    do {                                                                                       \
        doca_error_t try_result_ = (call);                                                     \
        if (try_result_ != DOCA_SUCCESS) {                                                     \
            DOCA_LOG_ERR("%s: %s", (what), doca_error_get_name(try_result_));                  \
            return try_result_;                                                                \
        }                                                                                      \
    } while (0)

/* The same for a function that has to undo its setup: the error goes into the
 * local `result` and control to `label`. */
#define DOCA_TRY_GOTO(call, what, label)                                                       \
    do {                                                                                       \
        result = (call);                                                                       \
        if (result != DOCA_SUCCESS) {                                                          \
            DOCA_LOG_ERR("%s: %s", (what), doca_error_get_name(result));                       \
            goto label;                                                                        \
        }                                                                                      \
    } while (0)

uint64_t dmesh_monotonic_ns(void);
uint64_t dmesh_monotonic_ms(void);

doca_error_t dmesh_device_open_by_pci(const char *pci_address, struct doca_dev **device);
doca_error_t dmesh_device_open_by_ibdev(const char *ibdev_name, struct doca_dev **device);

/* Memory of this process that a device can access. */
struct dmesh_region {
    struct doca_mmap *mmap;
    void *base;
    size_t bytes;
};

/* Allocates zeroed, page-aligned memory and registers it. `access` is a mask of
 * DOCA_ACCESS_FLAG_*. */
doca_error_t dmesh_region_create(struct doca_dev *device, size_t bytes, uint32_t access,
                                 struct dmesh_region *region);
/* Keeps the memory when the device still holds the registration. */
doca_error_t dmesh_region_destroy(struct dmesh_region *region);

/* Progresses a context's engine until the context is in the wanted state, for a
 * second at most. After DOCA_ERROR_TIME_OUT the context must be kept. */
doca_error_t dmesh_context_await(struct doca_ctx *context, struct doca_pe *engine,
                                 enum doca_ctx_states wanted);
/* Stops a context and waits until it is idle. */
doca_error_t dmesh_context_stop(struct doca_ctx *context, struct doca_pe *engine);

#endif
