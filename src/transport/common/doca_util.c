#include "doca_util.h"

#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

DOCA_LOG_REGISTER(DOCA_UTIL);

#define PAGE_BYTES       4096u
#define STATE_TIMEOUT_MS 1000

uint64_t dmesh_monotonic_ns(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000000000ull + (uint64_t)now.tv_nsec;
}

uint64_t dmesh_monotonic_ms(void)
{
    return dmesh_monotonic_ns() / 1000000ull;
}

static bool has_pci_address(const struct doca_devinfo *info, const char *pci_address)
{
    uint8_t is_equal = 0;

    return doca_devinfo_is_equal_pci_addr(info, pci_address, &is_equal) == DOCA_SUCCESS &&
           is_equal;
}

static bool has_ibdev_name(const struct doca_devinfo *info, const char *ibdev_name)
{
    char name[DOCA_DEVINFO_IBDEV_NAME_SIZE] = "";

    return doca_devinfo_get_ibdev_name(info, name, sizeof(name)) == DOCA_SUCCESS &&
           strcmp(name, ibdev_name) == 0;
}

static doca_error_t open_matching(bool (*matches)(const struct doca_devinfo *, const char *),
                                  const char *wanted, struct doca_dev **device)
{
    struct doca_devinfo **infos;
    uint32_t count;
    doca_error_t result = DOCA_ERROR_NOT_FOUND;

    *device = NULL;
    DOCA_TRY(doca_devinfo_create_list(&infos, &count), "list DOCA devices");
    for (uint32_t i = 0; i < count && result != DOCA_SUCCESS; ++i)
        if (matches(infos[i], wanted))
            result = doca_dev_open(infos[i], device);
    doca_devinfo_destroy_list(infos);
    if (result != DOCA_SUCCESS)
        DOCA_LOG_ERR("open device %s: %s", wanted, doca_error_get_name(result));
    return result;
}

doca_error_t dmesh_device_open_by_pci(const char *pci_address, struct doca_dev **device)
{
    return open_matching(has_pci_address, pci_address, device);
}

doca_error_t dmesh_device_open_by_ibdev(const char *ibdev_name, struct doca_dev **device)
{
    return open_matching(has_ibdev_name, ibdev_name, device);
}

doca_error_t dmesh_region_create(struct doca_dev *device, size_t bytes, uint32_t access,
                                 struct dmesh_region *region)
{
    struct doca_mmap *mmap = NULL;
    void *base = NULL;
    doca_error_t result;

    DOCA_TRY(doca_mmap_create(&mmap), "create mmap");
    DOCA_TRY_GOTO(doca_mmap_add_dev(mmap, device), "add device to mmap", fail);
    DOCA_TRY_GOTO(doca_mmap_set_permissions(mmap, access), "set mmap permissions", fail);
    if (posix_memalign(&base, PAGE_BYTES, bytes) != 0) {
        base = NULL;
        DOCA_TRY_GOTO(DOCA_ERROR_NO_MEMORY, "allocate region", fail);
    }
    memset(base, 0, bytes);
    DOCA_TRY_GOTO(doca_mmap_set_memrange(mmap, base, bytes), "set mmap range", fail);
    DOCA_TRY_GOTO(doca_mmap_start(mmap), "register memory", fail);
    *region = (struct dmesh_region){.mmap = mmap, .base = base, .bytes = bytes};
    return DOCA_SUCCESS;

fail:
    (void)doca_mmap_destroy(mmap);
    free(base);
    return result;
}

doca_error_t dmesh_region_destroy(struct dmesh_region *region)
{
    if (region->mmap != NULL)
        DOCA_TRY(doca_mmap_destroy(region->mmap), "destroy mmap");
    free(region->base);
    *region = (struct dmesh_region){0};
    return DOCA_SUCCESS;
}

doca_error_t dmesh_context_await(struct doca_ctx *context, struct doca_pe *engine,
                                 enum doca_ctx_states wanted)
{
    const uint64_t deadline = dmesh_monotonic_ms() + STATE_TIMEOUT_MS;
    enum doca_ctx_states state;

    for (;;) {
        DOCA_TRY(doca_ctx_get_state(context, &state), "get context state");
        if (state == wanted)
            return DOCA_SUCCESS;
        if (dmesh_monotonic_ms() >= deadline)
            return DOCA_ERROR_TIME_OUT;
        (void)doca_pe_progress(engine);
    }
}

doca_error_t dmesh_context_stop(struct doca_ctx *context, struct doca_pe *engine)
{
    enum doca_ctx_states state;

    DOCA_TRY(doca_ctx_get_state(context, &state), "get context state");
    if (state != DOCA_CTX_STATE_IDLE && state != DOCA_CTX_STATE_STOPPING) {
        const doca_error_t result = doca_ctx_stop(context);

        if (result != DOCA_ERROR_IN_PROGRESS)
            DOCA_TRY(result, "stop context");
    }
    return dmesh_context_await(context, engine, DOCA_CTX_STATE_IDLE);
}
