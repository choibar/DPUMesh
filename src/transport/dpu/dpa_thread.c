#include "dpa_thread.h"

#include "doca_util.h"
#include "dpa_runtime.h"

DOCA_LOG_REGISTER(DPA_THREAD);

extern doca_dpa_func_t start_thread_rpc;

doca_error_t dmesh_dpa_thread_create(struct dmesh_dpa_thread *thread, struct doca_dpa *dpa,
                                     doca_dpa_func_t *kernel, size_t storage_bytes,
                                     unsigned completions)
{
    if (thread->thread != NULL || thread->storage != 0)
        return DOCA_ERROR_BAD_STATE;
    thread->dpa = dpa;
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_mem_alloc(dpa, storage_bytes, &thread->storage)),
             "allocate DPA thread storage");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_create(dpa, &thread->thread)), "create DPA thread");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_set_func_arg(thread->thread, kernel, 0)),
             "set DPA thread kernel");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_set_local_storage(thread->thread, thread->storage)),
             "set DPA thread storage");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_start(thread->thread)), "start DPA thread");

    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_completion_create(dpa, completions, &thread->completion)),
             "create DPA completion queue");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_completion_set_thread(thread->completion, thread->thread)),
             "attach DPA completion queue");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_completion_start(thread->completion)),
             "start DPA completion queue");
    thread->completion_started = true;

    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_notification_completion_create(dpa, thread->thread,
                                                                    &thread->starter)),
             "create DPA start notification");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_notification_completion_start(thread->starter)),
             "start DPA start notification");
    thread->starter_started = true;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_dpa_thread_run(struct dmesh_dpa_thread *thread, const void *state,
                                  size_t bytes)
{
    doca_dpa_dev_notification_completion_t starter;
    uint64_t rpc_result = 0;

    DOCA_TRY(DMESH_DPA_CALL(
                 doca_dpa_notification_completion_get_dpa_handle(thread->starter, &starter)),
             "get DPA start notification handle");
    DOCA_TRY(dmesh_dpa_thread_write(thread, 0, state, bytes), "copy DPA thread state");
    thread->running = true;
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_run(thread->thread)), "run DPA thread");
    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_rpc(thread->dpa, start_thread_rpc, &rpc_result, starter)),
             "notify DPA thread");
    return DOCA_SUCCESS;
}

doca_error_t dmesh_dpa_thread_write(struct dmesh_dpa_thread *thread, size_t offset,
                                    const void *value, size_t bytes)
{
    return DMESH_DPA_CALL(
        doca_dpa_h2d_memcpy(thread->dpa, thread->storage + offset, (void *)value, bytes));
}

doca_error_t dmesh_dpa_thread_destroy(struct dmesh_dpa_thread *thread)
{
    if (thread->running)
        return DOCA_ERROR_BAD_STATE;
    if (thread->starter != NULL) {
        if (thread->starter_started)
            DOCA_TRY(DMESH_DPA_CALL(doca_dpa_notification_completion_stop(thread->starter)),
                     "stop DPA start notification");
        thread->starter_started = false;
        DOCA_TRY(DMESH_DPA_CALL(doca_dpa_notification_completion_destroy(thread->starter)),
                 "destroy DPA start notification");
        thread->starter = NULL;
    }
    if (thread->completion != NULL) {
        if (thread->completion_started)
            DOCA_TRY(DMESH_DPA_CALL(doca_dpa_completion_stop(thread->completion)),
                     "stop DPA completion queue");
        thread->completion_started = false;
        DOCA_TRY(DMESH_DPA_CALL(doca_dpa_completion_destroy(thread->completion)),
                 "destroy DPA completion queue");
        thread->completion = NULL;
    }
    /* A started thread is destroyed, never stopped: doca_dpa_thread_stop()
     * fails on a finished kernel and leaves the driver's thread unusable. */
    if (thread->thread != NULL) {
        DOCA_TRY(DMESH_DPA_CALL(doca_dpa_thread_destroy(thread->thread)), "destroy DPA thread");
        thread->thread = NULL;
    }
    if (thread->storage != 0) {
        DOCA_TRY(DMESH_DPA_CALL(doca_dpa_mem_free(thread->dpa, thread->storage)),
                 "free DPA thread storage");
        thread->storage = 0;
    }
    return DOCA_SUCCESS;
}

bool dmesh_dpa_failed(struct doca_dpa *dpa)
{
    static bool logged;

    if (dpa == NULL || DMESH_DPA_CALL(doca_dpa_peek_at_last_error(dpa)) != DOCA_ERROR_BAD_STATE)
        return false;
    if (!__atomic_exchange_n(&logged, true, __ATOMIC_RELAXED))
        DOCA_LOG_ERR("The DPA context reported a device-side error: its threads no longer run "
                     "and new flows fail until the process restarts");
    return true;
}
