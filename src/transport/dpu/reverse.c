#include "reverse.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#include <doca_mmap.h>

#include "dpa_runtime.h"
#include "dpa_thread.h"

DOCA_LOG_REGISTER(REVERSE);

extern doca_dpa_func_t run_reverse;

#define BATCH_BYTES       (64u * 1024u)
#define CLOSE_TIMEOUT_NS  1000000000ull
#define RETIRE_TIMEOUT_NS 100000000ull /* the thread takes an entry within a pass */

/* A slot's queue on the thread. It serves the slot's flows one after another, and
 * is replaced when a flow ends with copies that never completed. */
struct dmesh_reverse_queue {
    struct doca_dpa_async_ops *operations;
    uint64_t handle;
    uint32_t id; /* slot + DMESH_MAX_CONNECTIONS * serial: what its completions carry */
    uint32_t serial;
    uint32_t generation; /* of the slot's last flow */
};

struct dmesh_reverse_thread {
    struct dmesh_dpa_thread dpa;
    struct dmesh_region region;
    struct dmesh_reverse_shared *shared; /* in `region` */
    uint64_t tail;                       /* entries appended */
    struct dmesh_reverse_queue queues[DMESH_MAX_CONNECTIONS];
};

/* ------------------------------------------------------------------------
 * The thread and its queues
 * ------------------------------------------------------------------------ */

doca_error_t dmesh_reverse_start(struct dmesh_worker *worker)
{
    struct dmesh_reverse_thread *thread = calloc(1, sizeof(*thread));
    struct dmesh_reverse_thread_state *state;
    uint32_t shared_mmap;
    doca_error_t result;

    if (thread == NULL)
        return DOCA_ERROR_NO_MEMORY;
    worker->reverse_thread = thread;
    DOCA_TRY(dmesh_region_create(worker->device, sizeof(*thread->shared),
                                 DOCA_ACCESS_FLAG_PCI_READ_WRITE, &thread->region),
             "register the reverse thread's shared memory");
    thread->shared = thread->region.base;
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(thread->region.mmap, worker->device,
                                                         &shared_mmap)),
             "get the shared memory's DPA handle");
    DOCA_TRY(dmesh_dpa_thread_create(&thread->dpa, worker->dpa, run_reverse, sizeof(*state),
                                     DMESH_REVERSE_COMPLETIONS),
             "create the reverse DPA thread");

    state = aligned_alloc(_Alignof(struct dmesh_reverse_thread_state), sizeof(*state));
    if (state == NULL)
        return DOCA_ERROR_NO_MEMORY;
    memset(state, 0, sizeof(*state));
    state->shared_mmap = shared_mmap;
    state->shared_address = (uint64_t)(uintptr_t)thread->shared;
    state->wake_tag = worker->index + 1;
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_dpa_completion_get_dpa_handle(thread->dpa.completion,
                                                                    &state->completion)),
                  "get the completion queue's handle", done);
    DOCA_TRY_GOTO(dmesh_dpa_thread_run(&thread->dpa, state, sizeof(*state)),
                  "run the reverse DPA thread", done);
    DOCA_LOG_INFO("worker %u: reverse DPA thread running", worker->index);
done:
    free(state);
    return result;
}

static struct dmesh_reverse_queue *queue_of(const struct dmesh_conn *conn)
{
    return &conn->worker->reverse_thread->queues[conn->slot];
}

static bool ring_full(const struct dmesh_reverse_thread *thread)
{
    return thread->tail - __atomic_load_n(&thread->shared->head, __ATOMIC_ACQUIRE) >=
           DMESH_REVERSE_RING_SIZE - 1;
}

static void append(struct dmesh_reverse_thread *thread, const struct dmesh_reverse_entry *entry)
{
    thread->shared->ring[thread->tail % DMESH_REVERSE_RING_SIZE] = *entry;
    __atomic_store_n(&thread->shared->tail, ++thread->tail, __ATOMIC_RELEASE);
}

static doca_error_t create_queue(struct dmesh_reverse_thread *thread, uint32_t slot)
{
    struct dmesh_reverse_queue *queue = &thread->queues[slot];
    struct doca_dpa_async_ops *operations;
    const uint32_t id = slot + DMESH_MAX_CONNECTIONS * ++queue->serial;
    doca_error_t result;

    DOCA_TRY(DMESH_DPA_CALL(doca_dpa_async_ops_create(thread->dpa.dpa, DMESH_REVERSE_DEPTH, id,
                                                      &operations)),
             "create a DPA copy queue");
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_dpa_async_ops_attach(operations, thread->dpa.completion)),
                  "attach a DPA copy queue", fail);
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_dpa_async_ops_start(operations)),
                  "start a DPA copy queue", fail);
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_dpa_async_ops_get_dpa_handle(operations, &queue->handle)),
                  "get a DPA copy queue's handle", fail);
    queue->operations = operations;
    queue->id = id;
    return DOCA_SUCCESS;

fail:
    (void)DMESH_DPA_CALL(doca_dpa_async_ops_destroy(operations));
    return result;
}

/* Once the thread took the entry, it posts nothing more to the slot's queue and
 * ignores the queue's completions. */
static bool retire_queue(struct dmesh_reverse_thread *thread, uint32_t slot)
{
    const uint64_t deadline = dmesh_monotonic_ns() + RETIRE_TIMEOUT_NS;

    while (ring_full(thread))
        if (dmesh_monotonic_ns() > deadline)
            return false;
    append(thread, &(struct dmesh_reverse_entry){.slot = slot, .sequence = 0});
    while (__atomic_load_n(&thread->shared->head, __ATOMIC_ACQUIRE) < thread->tail)
        if (dmesh_monotonic_ns() > deadline)
            return false;
    return true;
}

/* Destroying a retired queue flushes its copies. A queue that cannot be destroyed
 * is left allocated; the slot's next flow gets a new one either way. */
static void drop_queue(struct dmesh_reverse_thread *thread, uint32_t slot)
{
    struct dmesh_reverse_queue *queue = &thread->queues[slot];
    doca_error_t result = DOCA_ERROR_TIME_OUT;

    if (retire_queue(thread, slot)) {
        result = DMESH_DPA_CALL(doca_dpa_async_ops_stop(queue->operations));
        if (result == DOCA_SUCCESS)
            result = DMESH_DPA_CALL(doca_dpa_async_ops_destroy(queue->operations));
    }
    if (result != DOCA_SUCCESS)
        DOCA_LOG_ERR("DPA copy queue %u is left allocated: %s", queue->id,
                     doca_error_get_name(result));
    queue->operations = NULL;
}

/* ------------------------------------------------------------------------
 * Flows
 * ------------------------------------------------------------------------ */

doca_error_t dmesh_reverse_open(struct dmesh_conn *conn, const void *session_page_export,
                                size_t export_bytes)
{
    struct dmesh_worker *worker = conn->worker;
    struct dmesh_reverse_conn *reverse = &conn->reverse;
    struct dmesh_reverse_queue *queue = queue_of(conn);
    struct dmesh_reverse_flow flow = {
        .ring_bytes = DMESH_WINDOW_DATA_BYTES,
        .window_address = conn->request->open.window_address,
    };

    if (queue->operations == NULL)
        DOCA_TRY(create_queue(worker->reverse_thread, conn->slot), "create the slot's queue");
    DOCA_TRY(dmesh_import_create(worker->device, session_page_export, export_bytes,
                                 &reverse->session_page),
             "import the session page");
    if (reverse->session_page.bytes < DMESH_SESSION_PAGE_BYTES)
        return DOCA_ERROR_INVALID_VALUE;
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(worker->reverse_staging.mmap,
                                                         worker->device, &flow.staging_mmap)),
             "get the reverse staging's DPA handle");
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(conn->window.mmap, worker->device,
                                                         &flow.window_mmap)),
             "get the window's DPA handle");
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(
                 reverse->session_page.mmap, worker->device, &flow.session_page_mmap)),
             "get the session page's DPA handle");

    /* A generation the slot's progress line does not carry. */
    queue->generation = (queue->generation + 1) & DMESH_GENERATION_MASK;
    if (queue->generation == 0)
        queue->generation = 1;
    reverse->generation = queue->generation;
    reverse->staging = (uint8_t *)worker->reverse_staging.base +
                       (size_t)conn->slot * DMESH_REVERSE_STAGING_BYTES;

    flow.queue = queue->handle;
    flow.queue_id = queue->id;
    flow.generation = reverse->generation;
    flow.wake_word_address =
        reverse->session_page.base + DMESH_WAKE_WORD_OFFSET(conn->key.flow_id);
    worker->reverse_thread->shared->flows[conn->slot] = flow; /* released by its first entry */
    return DOCA_SUCCESS;
}

/* Takes over how far the thread got; false once a copy of the flow failed. */
static bool read_progress(struct dmesh_conn *conn)
{
    struct dmesh_reverse_conn *reverse = &conn->reverse;
    const struct dmesh_reverse_progress *progress =
        &conn->worker->reverse_thread->shared->progress[conn->slot];
    const uint64_t published = __atomic_load_n(&progress->published, __ATOMIC_ACQUIRE);
    const uint64_t sequence = published & ((1ull << DMESH_GENERATION_SHIFT) - 1);

    if (__atomic_load_n(&progress->failed, __ATOMIC_ACQUIRE) == reverse->generation)
        return false;
    if (published >> DMESH_GENERATION_SHIFT == reverse->generation &&
        sequence > reverse->published) {
        reverse->published = sequence;
        reverse->published_bytes =
            __atomic_load_n(&progress->published_bytes, __ATOMIC_ACQUIRE);
    }
    return true;
}

/* Whether the flow can send: it runs, and none of its copies failed. */
static bool can_send(struct dmesh_conn *conn)
{
    if (conn->state != DMESH_CONN_RUNNING)
        return false;
    if (read_progress(conn))
        return true;
    DOCA_LOG_ERR("Flow %u: a copy to the host failed", conn->key.flow_id);
    dmesh_conn_fail(conn, EIO);
    return false;
}

/* Appends the flow's next batch; without bytes it is the end of stream. False
 * when the thread's ring is full. */
static bool append_batch(struct dmesh_conn *conn, uint32_t staging_offset, uint32_t bytes)
{
    struct dmesh_reverse_thread *thread = conn->worker->reverse_thread;
    struct dmesh_reverse_conn *reverse = &conn->reverse;

    if (ring_full(thread))
        return false;
    /* A batch never crosses the end of the host's data ring. */
    if (reverse->ring_offset + bytes > DMESH_WINDOW_DATA_BYTES)
        reverse->ring_offset = 0;
    append(thread,
           &(struct dmesh_reverse_entry){
               .slot = conn->slot,
               .generation = reverse->generation,
               .sequence = reverse->issued + 1,
               .bytes = bytes,
               .offset = reverse->ring_offset,
               .staging_address = (uint64_t)(uintptr_t)reverse->staging + staging_offset,
               .total_bytes = reverse->issued_bytes + bytes,
           });
    reverse->issued++;
    reverse->issued_bytes += bytes;
    reverse->ring_offset += bytes;
    return true;
}

uint8_t *dmesh_conn_reverse_staging(const struct dmesh_worker *worker, uint32_t slot,
                                    size_t *bytes)
{
    const struct dmesh_conn *conn = &worker->conns[slot];

    *bytes = DMESH_REVERSE_STAGING_BYTES;
    return conn->state == DMESH_CONN_RUNNING ? conn->reverse.staging : NULL;
}

int64_t dmesh_conn_send(struct dmesh_worker *worker, uint32_t slot, uint32_t offset,
                        uint32_t bytes)
{
    struct dmesh_conn *conn = &worker->conns[slot];
    struct dmesh_reverse_conn *reverse = &conn->reverse;
    uint32_t sent = 0;

    if (!can_send(conn) || reverse->end_requested)
        return -1;
    /* The last place among a flow's batches stays for the end of stream. Room in
     * the host's window is the thread's to wait for. */
    while (sent < bytes && reverse->issued - reverse->published < DMESH_REVERSE_DEPTH - 1) {
        const uint32_t batch = bytes - sent < BATCH_BYTES ? bytes - sent : BATCH_BYTES;

        if (!append_batch(conn, offset + sent, batch))
            break;
        sent += batch;
    }
    return sent;
}

doca_error_t dmesh_conn_sent_bytes(struct dmesh_worker *worker, uint32_t slot, uint64_t *bytes)
{
    struct dmesh_conn *conn = &worker->conns[slot];

    if (!can_send(conn))
        return DOCA_ERROR_BAD_STATE;
    *bytes = conn->reverse.published_bytes;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_conn_end_stream(struct dmesh_worker *worker, uint32_t slot)
{
    struct dmesh_conn *conn = &worker->conns[slot];

    if (!can_send(conn))
        return DOCA_ERROR_BAD_STATE;
    conn->reverse.end_requested = true;
    dmesh_reverse_send_end(conn);
    return DOCA_SUCCESS;
}

void dmesh_reverse_send_end(struct dmesh_conn *conn)
{
    struct dmesh_reverse_conn *reverse = &conn->reverse;

    if (!reverse->end_requested || reverse->end_sent || !can_send(conn) ||
        reverse->issued - reverse->published >= DMESH_REVERSE_DEPTH)
        return;
    reverse->end_sent = append_batch(conn, 0, 0);
}

doca_error_t dmesh_reverse_close(struct dmesh_conn *conn)
{
    struct dmesh_reverse_conn *reverse = &conn->reverse;
    struct dmesh_reverse_thread *thread = conn->worker->reverse_thread;

    if (reverse->generation != 0) {
        const bool intact = read_progress(conn);

        if (intact && reverse->published != reverse->issued) {
            const uint64_t now = dmesh_monotonic_ns();

            if (reverse->close_deadline_ns == 0)
                reverse->close_deadline_ns = now + CLOSE_TIMEOUT_NS;
            if (now < reverse->close_deadline_ns)
                return DOCA_ERROR_AGAIN;
            DOCA_LOG_ERR("Flow %u: the DPA still holds batches %llu..%llu; replacing its queue",
                         conn->key.flow_id, (unsigned long long)reverse->published + 1,
                         (unsigned long long)reverse->issued);
        }
        /* Copies into the memory of a host process that died never complete, nor
         * would any behind them on the queue. */
        if (!intact || reverse->published != reverse->issued)
            drop_queue(thread, conn->slot);
        DOCA_LOG_INFO(
            "Flow %u: %llu batches, %llu bytes to the host; %llu cursor reads by worker "
            "%u's DPA thread so far",
            conn->key.flow_id, (unsigned long long)reverse->issued,
            (unsigned long long)reverse->issued_bytes,
            (unsigned long long)thread->shared->cursor_reads, conn->worker->index);
        reverse->generation = 0;
    }
    return dmesh_import_destroy(&reverse->session_page);
}
