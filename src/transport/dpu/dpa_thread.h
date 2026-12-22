#ifndef DMESH_DPA_THREAD_H
#define DMESH_DPA_THREAD_H

/*
 * One thread on the DPA processor, with what every kernel here needs: local
 * storage, a completion queue for its copies, and a notification that starts
 * it. The forward and reverse threads are both made of this; they differ in
 * kernel and local storage (dpa_abi.h).
 */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <doca_dpa.h>
#include <doca_error.h>

struct dmesh_dpa_thread {
    struct doca_dpa *dpa; /* the worker's lease keeps it alive */
    struct doca_dpa_thread *thread;
    struct doca_dpa_completion *completion;
    struct doca_dpa_notification_completion *starter;
    doca_dpa_dev_uintptr_t storage; /* the kernel's local storage */
    bool completion_started, starter_started;
    bool running; /* from dmesh_dpa_thread_run until the kernel is known to have finished */
};

/* Creates a thread that is ready to run `kernel`. After a failure the caller
 * destroys what exists. */
doca_error_t dmesh_dpa_thread_create(struct dmesh_dpa_thread *thread, struct doca_dpa *dpa,
                                     doca_dpa_func_t *kernel, size_t storage_bytes,
                                     unsigned completions);

/* Copies the kernel's initial state into its local storage and starts it. */
doca_error_t dmesh_dpa_thread_run(struct dmesh_dpa_thread *thread, const void *state,
                                  size_t bytes);

/* Writes one field of a running kernel's local storage. */
doca_error_t dmesh_dpa_thread_write(struct dmesh_dpa_thread *thread, size_t offset,
                                    const void *value, size_t bytes);

/* Frees the thread once its kernel finished (`running` cleared by the owner).
 * What could not be freed stays, and a later call tries again. */
doca_error_t dmesh_dpa_thread_destroy(struct dmesh_dpa_thread *thread);

/* True once the DPA context reports a device-side error: none of its threads
 * runs any more. The first detection in the process is logged. */
bool dmesh_dpa_failed(struct doca_dpa *dpa);

#endif
