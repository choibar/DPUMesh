/* The Arm side of DPU -> host copies without a device: the batches a flow gives
 * to its worker's reverse thread, its end of stream, and its close. The thread's
 * shared memory is real; the test plays the kernel. */
#include <assert.h>
#include <stdio.h>

#include "src/transport/dpu/reverse.c"

void run_reverse(void)
{
} /* linked by name only */

/* ------------------------------------------------------------------------
 * The kernel and the SDK
 * ------------------------------------------------------------------------ */

static struct dmesh_reverse_shared shared;
static bool kernel_takes_entries = true;
static unsigned queues_created, queues_destroyed;
static char object;

/* The clock is what a waiting worker looks at, so the kernel runs then. */
static uint64_t now_ns = 1;
uint64_t dmesh_monotonic_ns(void)
{
    if (kernel_takes_entries)
        shared.head = shared.tail;
    return now_ns += 1000;
}

doca_error_t doca_dpa_async_ops_create(struct doca_dpa *dpa, unsigned depth, uint64_t user_data,
                                       struct doca_dpa_async_ops **queue)
{
    (void)dpa;
    assert(depth == DMESH_REVERSE_DEPTH && user_data % DMESH_MAX_CONNECTIONS == 1);
    queues_created++;
    *queue = (struct doca_dpa_async_ops *)&object;
    return DOCA_SUCCESS;
}
doca_error_t doca_dpa_async_ops_attach(struct doca_dpa_async_ops *queue,
                                       struct doca_dpa_completion *completion)
{
    (void)queue;
    (void)completion;
    return DOCA_SUCCESS;
}
doca_error_t doca_dpa_async_ops_start(struct doca_dpa_async_ops *queue)
{
    (void)queue;
    return DOCA_SUCCESS;
}
doca_error_t doca_dpa_async_ops_get_dpa_handle(struct doca_dpa_async_ops *queue,
                                               doca_dpa_dev_async_ops_t *handle)
{
    (void)queue;
    *handle = 100 + queues_created;
    return DOCA_SUCCESS;
}
doca_error_t doca_dpa_async_ops_stop(struct doca_dpa_async_ops *queue)
{
    /* The thread has let go of the queue. */
    assert(queue != NULL &&
           shared.ring[(shared.tail - 1) % DMESH_REVERSE_RING_SIZE].sequence == 0);
    return DOCA_SUCCESS;
}
doca_error_t doca_dpa_async_ops_destroy(struct doca_dpa_async_ops *queue)
{
    assert(queue != NULL);
    queues_destroyed++;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_dev_get_dpa_handle(struct doca_mmap *mmap, const struct doca_dev *device,
                                          doca_dpa_dev_mmap_t *handle)
{
    (void)mmap;
    (void)device;
    *handle = 1;
    return DOCA_SUCCESS;
}

/* worker.c */
doca_error_t dmesh_import_create(struct doca_dev *device, const void *export, size_t bytes,
                                 struct dmesh_import *import)
{
    (void)device;
    assert(export == &object && bytes == 1);
    *import = (struct dmesh_import){.base = 0x1000, .bytes = DMESH_SESSION_PAGE_BYTES};
    return DOCA_SUCCESS;
}
doca_error_t dmesh_import_destroy(struct dmesh_import *import)
{
    *import = (struct dmesh_import){0};
    return DOCA_SUCCESS;
}
static int32_t failure;
void dmesh_conn_fail(struct dmesh_conn *conn, int32_t status)
{
    conn->state = DMESH_CONN_ERROR;
    failure = status;
}

/* ------------------------------------------------------------------------ */

#define SLOT 1u
static uint8_t staging[1];

static struct dmesh_worker *new_worker(void)
{
    struct dmesh_worker *worker = calloc(1, sizeof(*worker));

    assert(worker != NULL);
    worker->reverse_thread = calloc(1, sizeof(*worker->reverse_thread));
    assert(worker->reverse_thread != NULL);
    memset(&shared, 0, sizeof(shared));
    worker->reverse_thread->shared = &shared;
    worker->reverse_staging.base = staging; /* nothing reads the bytes */
    queues_created = queues_destroyed = 0;
    kernel_takes_entries = true;
    failure = 0;
    return worker;
}

static void delete_worker(struct dmesh_worker *worker)
{
    free(worker->reverse_thread);
    free(worker);
}

static struct dmesh_conn *open_flow(struct dmesh_worker *worker)
{
    static struct dmesh_flow_request request;
    struct dmesh_conn *conn = &worker->conns[SLOT];

    request.open.window_address = 0x800000;
    *conn = (struct dmesh_conn){.worker = worker,
                                .slot = SLOT,
                                .state = DMESH_CONN_RUNNING,
                                .key = {.flow_id = 3},
                                .request = &request};
    assert(dmesh_reverse_open(conn, &object, 1) == DOCA_SUCCESS);
    return conn;
}

/* The kernel published the flow's batches up to `sequence`. */
static void publish(const struct dmesh_conn *conn, uint64_t sequence, uint64_t bytes)
{
    struct dmesh_reverse_progress *progress = &shared.progress[conn->slot];

    progress->published =
        (uint64_t)conn->reverse.generation << DMESH_GENERATION_SHIFT | sequence;
    progress->published_bytes = bytes;
}

static const struct dmesh_reverse_entry *last_entry(void)
{
    return &shared.ring[(shared.tail - 1) % DMESH_REVERSE_RING_SIZE];
}

static void batch_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = open_flow(worker);
    const struct dmesh_reverse_flow *flow = &shared.flows[SLOT];
    uint64_t bytes = 0;

    assert(flow->generation == conn->reverse.generation && flow->queue == 101 &&
           flow->window_address == 0x800000 &&
           flow->wake_word_address == 0x1000 + DMESH_WAKE_WORD_OFFSET(3));

    /* A range becomes batches of at most 64 KiB, one after another in the host's
     * data ring. */
    assert(dmesh_conn_send(worker, SLOT, 4096, BATCH_BYTES + 100) == BATCH_BYTES + 100);
    assert(shared.tail == 2);
    const struct dmesh_reverse_entry *first = &shared.ring[0], *second = &shared.ring[1];
    assert(first->slot == SLOT && first->generation == conn->reverse.generation &&
           first->sequence == 1 && first->offset == 0 && first->bytes == BATCH_BYTES &&
           first->total_bytes == BATCH_BYTES &&
           first->staging_address == (uintptr_t)conn->reverse.staging + 4096);
    assert(second->sequence == 2 && second->offset == BATCH_BYTES && second->bytes == 100 &&
           second->total_bytes == BATCH_BYTES + 100 &&
           second->staging_address == first->staging_address + BATCH_BYTES);

    /* What was published may be overwritten; the line of an earlier flow of the
     * slot says nothing. */
    assert(dmesh_conn_sent_bytes(worker, SLOT, &bytes) == DOCA_SUCCESS && bytes == 0);
    publish(conn, 1, BATCH_BYTES);
    shared.progress[SLOT].published += 1ull << DMESH_GENERATION_SHIFT;
    assert(dmesh_conn_sent_bytes(worker, SLOT, &bytes) == DOCA_SUCCESS && bytes == 0);
    publish(conn, 1, BATCH_BYTES);
    assert(dmesh_conn_sent_bytes(worker, SLOT, &bytes) == DOCA_SUCCESS && bytes == BATCH_BYTES);

    /* A batch that does not fit before the end of the data ring starts at 0. */
    conn->reverse.ring_offset = DMESH_WINDOW_DATA_BYTES - 50;
    assert(dmesh_conn_send(worker, SLOT, 0, 51) == 51 && last_entry()->offset == 0);
    conn->reverse.ring_offset = DMESH_WINDOW_DATA_BYTES - 50;
    assert(dmesh_conn_send(worker, SLOT, 0, 50) == 50 &&
           last_entry()->offset == DMESH_WINDOW_DATA_BYTES - 50);

    /* A full thread ring takes nothing, nor does a flow with all its batches in
     * flight; the caller sends the rest later. */
    shared.head = shared.tail - (DMESH_REVERSE_RING_SIZE - 1);
    assert(dmesh_conn_send(worker, SLOT, 0, 10) == 0);
    shared.head = shared.tail;
    while (conn->reverse.issued - conn->reverse.published < DMESH_REVERSE_DEPTH - 2)
        assert(dmesh_conn_send(worker, SLOT, 0, 10) == 10);
    assert(dmesh_conn_send(worker, SLOT, 0, 2 * BATCH_BYTES) == BATCH_BYTES);
    assert(dmesh_conn_send(worker, SLOT, 0, 10) == 0);
    delete_worker(worker);
}

static void end_of_stream_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = open_flow(worker);

    /* It has the last place in flight, goes out once, and nothing follows it. */
    for (unsigned i = 0; i < DMESH_REVERSE_DEPTH - 1; ++i)
        assert(dmesh_conn_send(worker, SLOT, 0, 10) == 10);
    assert(dmesh_conn_end_stream(worker, SLOT) == DOCA_SUCCESS && conn->reverse.end_sent);
    assert(last_entry()->bytes == 0 && last_entry()->sequence == DMESH_REVERSE_DEPTH &&
           last_entry()->total_bytes == 10 * (DMESH_REVERSE_DEPTH - 1));
    const uint64_t tail = shared.tail;
    dmesh_reverse_send_end(conn);
    assert(dmesh_conn_send(worker, SLOT, 0, 10) == -1 && shared.tail == tail);
    delete_worker(worker);

    /* Without room it waits, also when the flow never sent a byte. */
    worker = new_worker();
    conn = open_flow(worker);
    kernel_takes_entries = false;
    shared.tail = worker->reverse_thread->tail = DMESH_REVERSE_RING_SIZE - 1;
    assert(dmesh_conn_end_stream(worker, SLOT) == DOCA_SUCCESS && !conn->reverse.end_sent);
    shared.head = 1;
    dmesh_reverse_send_end(conn);
    assert(conn->reverse.end_sent && last_entry()->sequence == 1 && last_entry()->bytes == 0);
    delete_worker(worker);
}

static void failed_copy_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = open_flow(worker);
    uint64_t bytes;

    assert(dmesh_conn_send(worker, SLOT, 0, 100) == 100);
    shared.progress[SLOT].failed = conn->reverse.generation - 1; /* an earlier flow's */
    assert(dmesh_conn_send(worker, SLOT, 0, 100) == 100);
    shared.progress[SLOT].failed = conn->reverse.generation;
    assert(dmesh_conn_send(worker, SLOT, 0, 100) == -1 && failure == EIO);
    assert(dmesh_conn_sent_bytes(worker, SLOT, &bytes) == DOCA_ERROR_BAD_STATE);

    /* Its queue cannot be used again, whatever is still on it. */
    assert(dmesh_reverse_close(conn) == DOCA_SUCCESS && queues_destroyed == 1);
    delete_worker(worker);
}

static void close_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = open_flow(worker);
    const uint32_t generation = conn->reverse.generation;

    /* The flow's memory stays until the thread is done with its batches; the
     * slot's queue then serves the next flow. */
    assert(dmesh_conn_send(worker, SLOT, 0, 100) == 100);
    assert(dmesh_reverse_close(conn) == DOCA_ERROR_AGAIN &&
           conn->reverse.session_page.base != 0);
    publish(conn, 1, 100);
    assert(dmesh_reverse_close(conn) == DOCA_SUCCESS && conn->reverse.session_page.base == 0);
    assert(dmesh_reverse_close(conn) == DOCA_SUCCESS); /* nothing left to do */
    conn = open_flow(worker);
    assert(queues_created == 1 && conn->reverse.generation == generation + 1);

    /* A copy into a dead host's memory never completes: the queue is replaced
     * after a second. */
    assert(dmesh_conn_send(worker, SLOT, 0, 100) == 100);
    assert(dmesh_reverse_close(conn) == DOCA_ERROR_AGAIN);
    now_ns += CLOSE_TIMEOUT_NS;
    assert(dmesh_reverse_close(conn) == DOCA_SUCCESS && queues_destroyed == 1);
    const uint32_t old_queue = worker->reverse_thread->queues[SLOT].id;
    conn = open_flow(worker);
    assert(queues_created == 2 && shared.flows[SLOT].queue_id != old_queue &&
           shared.flows[SLOT].queue_id % DMESH_MAX_CONNECTIONS == SLOT);

    /* A thread that does not let go of the queue keeps it; the slot goes on. */
    assert(dmesh_conn_send(worker, SLOT, 0, 100) == 100);
    assert(dmesh_reverse_close(conn) == DOCA_ERROR_AGAIN);
    now_ns += CLOSE_TIMEOUT_NS;
    kernel_takes_entries = false;
    assert(dmesh_reverse_close(conn) == DOCA_SUCCESS && queues_destroyed == 1);
    kernel_takes_entries = true;
    open_flow(worker);
    assert(queues_created == 3);
    delete_worker(worker);
}

int main(void)
{
    batch_test();
    end_of_stream_test();
    failed_copy_test();
    close_test();
    puts("reverse_test: PASS");
    return 0;
}
