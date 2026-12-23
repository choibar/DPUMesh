/* The Arm side of host -> DPU copies without a device: what a copy's message
 * does, giving staging back, and how flows join and leave their pod's thread.
 * The DPA is two structures in memory; the SDK's objects are counters. */
#include <assert.h>
#include <stdio.h>

#include "src/transport/dpu/forward.c"
/* Both files in one unit: the second logs under the first one's name. */
#undef DOCA_LOG_REGISTER
#define DOCA_LOG_REGISTER(name)
#include "src/transport/dpu/forward_pod.c"

/* The kernels are linked by name only. */
void run_forward(void)
{
}
void start_thread_rpc(void)
{
}
doca_error_t dmesh_worker_add_engine(struct dmesh_worker *worker, struct doca_pe *engine)
{
    (void)worker;
    (void)engine;
    abort();
}

static int engines_removed;

void dmesh_worker_remove_engine(struct dmesh_worker *worker, struct doca_pe *engine)
{
    assert(worker != NULL && engine != NULL);
    ++engines_removed;
}

/* ------------------------------------------------------------------------
 * The DPA
 * ------------------------------------------------------------------------ */

static struct dmesh_pod_thread_state kernel; /* its local storage */
static struct dmesh_pod_shared shared;       /* what it publishes */
static unsigned writes;
static enum dmesh_ring_command seen_while_filling;
static bool dpa_is_dead, storage_is_freed;

doca_error_t doca_dpa_h2d_memcpy(struct doca_dpa *dpa, doca_dpa_dev_uintptr_t to, void *from,
                                 size_t bytes)
{
    (void)dpa;
    /* Every DPA call holds the lock that all workers share. */
    assert(pthread_mutex_trylock(&dmesh_dpa_sdk_mutex) != 0);
    writes++;
    /* A ring's line is filled while its command is NONE. */
    if (bytes == sizeof(struct dmesh_pod_ring))
        seen_while_filling |= ((struct dmesh_pod_ring *)(uintptr_t)to)->command;
    memcpy((void *)(uintptr_t)to, from, bytes);
    return DOCA_SUCCESS;
}

/* The ring's and the memory's handles. */
doca_error_t doca_buf_arr_create(size_t count, struct doca_buf_arr **array)
{
    assert(count == DMESH_FORWARD_RING_SIZE + 1);
    *array = (struct doca_buf_arr *)&kernel;
    return DOCA_SUCCESS;
}
doca_error_t doca_buf_arr_set_target_dpa(struct doca_buf_arr *array, struct doca_dpa *dpa)
{
    (void)array;
    (void)dpa;
    return DOCA_SUCCESS;
}
doca_error_t doca_buf_arr_set_params(struct doca_buf_arr *array, struct doca_mmap *mmap,
                                     size_t element_bytes, uint64_t offset)
{
    (void)array;
    (void)mmap;
    assert(element_bytes == 64 && offset == 4096);
    return DOCA_SUCCESS;
}
doca_error_t doca_buf_arr_start(struct doca_buf_arr *array)
{
    (void)array;
    return DOCA_SUCCESS;
}
doca_error_t doca_buf_arr_get_dpa_handle(const struct doca_buf_arr *array,
                                         doca_dpa_dev_buf_arr_t *handle)
{
    (void)array;
    *handle = 77;
    return DOCA_SUCCESS;
}
doca_error_t doca_buf_arr_destroy(struct doca_buf_arr *array)
{
    assert(array != NULL);
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_dev_get_dpa_handle(struct doca_mmap *mmap, const struct doca_dev *device,
                                          doca_dpa_dev_mmap_t *handle)
{
    (void)device;
    *handle = mmap == NULL ? 1 : 2;
    return DOCA_SUCCESS;
}
doca_error_t dmesh_import_create(struct doca_dev *device, const void *export,
                                 size_t export_bytes, struct dmesh_import *import)
{
    (void)device;
    (void)export;
    (void)export_bytes;
    (void)import;
    abort(); /* the tests' thread exists */
}
doca_error_t dmesh_import_destroy(struct dmesh_import *import)
{
    assert(import->mmap == NULL);
    return DOCA_SUCCESS;
}

doca_error_t doca_dpa_peek_at_last_error(const struct doca_dpa *dpa)
{
    (void)dpa;
    return dpa_is_dead ? DOCA_ERROR_BAD_STATE : DOCA_SUCCESS;
}

doca_error_t doca_dpa_mem_free(struct doca_dpa *dpa, doca_dpa_dev_uintptr_t memory)
{
    (void)dpa;
    assert(memory == (uintptr_t)&kernel);
    storage_is_freed = true;
    return DOCA_SUCCESS;
}

/* ------------------------------------------------------------------------
 * A consumer: its context, its engine and its receives
 * ------------------------------------------------------------------------ */

#define RECEIVES 3
static struct fake_receive {
    struct dmesh_copy_done message;
    uint32_t bytes;
    bool is_posted, is_freed;
} receives[RECEIVES];
static enum doca_ctx_states context_state;
static bool consumer_is_destroyed, engine_is_destroyed;
static doca_error_t destroy_result;

struct doca_ctx *doca_comch_consumer_as_ctx(struct doca_comch_consumer *consumer)
{
    return (struct doca_ctx *)consumer;
}
struct doca_task *doca_comch_consumer_task_post_recv_as_task(
    struct doca_comch_consumer_task_post_recv *receive)
{
    return (struct doca_task *)receive;
}
const uint8_t *doca_comch_consumer_task_post_recv_get_imm_data(
    const struct doca_comch_consumer_task_post_recv *receive)
{
    return (const uint8_t *)&((const struct fake_receive *)receive)->message;
}
uint32_t doca_comch_consumer_task_post_recv_get_imm_data_len(
    const struct doca_comch_consumer_task_post_recv *receive)
{
    return ((const struct fake_receive *)receive)->bytes;
}
doca_error_t doca_task_submit(struct doca_task *task)
{
    ((struct fake_receive *)task)->is_posted = true;
    return DOCA_SUCCESS;
}

/* The context is idle, and its completion queue gone, with the last receive. */
void doca_task_free(struct doca_task *task)
{
    struct fake_receive *receive = (struct fake_receive *)task;
    unsigned freed = 0;

    assert(!receive->is_posted && !receive->is_freed);
    receive->is_freed = true;
    for (int i = 0; i < RECEIVES; ++i)
        freed += receives[i].is_freed;
    if (context_state == DOCA_CTX_STATE_STOPPING && freed == RECEIVES)
        context_state = DOCA_CTX_STATE_IDLE;
}
doca_error_t doca_ctx_get_state(const struct doca_ctx *context, enum doca_ctx_states *state)
{
    assert(context != NULL);
    *state = context_state;
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_stop(struct doca_ctx *context)
{
    assert(context != NULL && context_state == DOCA_CTX_STATE_RUNNING);
    context_state = DOCA_CTX_STATE_STOPPING;
    return DOCA_ERROR_IN_PROGRESS;
}
doca_error_t doca_comch_consumer_destroy(struct doca_comch_consumer *consumer)
{
    assert(consumer != NULL && context_state == DOCA_CTX_STATE_IDLE && engines_removed == 1);
    consumer_is_destroyed = destroy_result == DOCA_SUCCESS;
    return destroy_result;
}
doca_error_t doca_pe_destroy(struct doca_pe *engine)
{
    assert(engine != NULL && consumer_is_destroyed);
    engine_is_destroyed = true;
    return DOCA_SUCCESS;
}

static struct dmesh_copy_consumer *flushed_consumer;

/* Stopping hands the posted receives back, one per call. */
uint8_t doca_pe_progress(struct doca_pe *engine)
{
    assert(engine != NULL);
    assert(pthread_mutex_trylock(&dmesh_dpa_sdk_mutex) == 0); /* it runs callbacks */
    pthread_mutex_unlock(&dmesh_dpa_sdk_mutex);
    for (int i = 0; context_state == DOCA_CTX_STATE_STOPPING && i < RECEIVES; ++i) {
        if (!receives[i].is_posted)
            continue;
        receives[i].is_posted = false;
        on_receive_error((struct doca_comch_consumer_task_post_recv *)&receives[i],
                         (union doca_data){0}, (union doca_data){.ptr = flushed_consumer});
        return 1;
    }
    return 0;
}

/* ------------------------------------------------------------------------ */

#define SLOT    5
#define FLOW_ID 17
#define RING    (FLOW_ID - 1)
static char device_objects[2];

/* A worker whose slot SLOT is flow FLOW_ID of a session whose thread runs. */
static struct dmesh_worker *new_worker(void)
{
    struct dmesh_worker *worker = calloc(1, sizeof(*worker));
    struct dmesh_pod_thread *pod = &registry.threads[0];

    assert(worker != NULL && !pod->is_used);
    worker->count = 1;
    worker->forward_staging.base = device_objects; /* nothing reads the bytes */
    for (uint32_t slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        worker->conns[slot] = (struct dmesh_conn){.worker = worker, .slot = slot};
    worker->conns[SLOT].key = (struct dmesh_flow_key){.session_id = 8, .flow_id = FLOW_ID};
    assert(dmesh_forward_conn_init(&worker->conns[SLOT]) == DOCA_SUCCESS);

    memset(&kernel, 0, sizeof(kernel));
    memset(&shared, 0, sizeof(shared));
    *pod = (struct dmesh_pod_thread){.is_used = true,
                                     .session_id = 8,
                                     .shared = &shared,
                                     .consumers = calloc(1, sizeof(*pod->consumers)),
                                     .worker_rings = calloc(1, sizeof(*pod->worker_rings))};
    pod->dpa = (struct dmesh_dpa_thread){.dpa = (struct doca_dpa *)&device_objects[0],
                                         .storage = (uintptr_t)&kernel,
                                         .running = true};
    writes = 0;
    engines_removed = 0;
    context_state = DOCA_CTX_STATE_IDLE;
    destroy_result = DOCA_SUCCESS;
    dpa_is_dead = storage_is_freed = consumer_is_destroyed = engine_is_destroyed = false;
    return worker;
}

/* The flow joins the thread, whose worker already has a consumer. */
static struct dmesh_conn *open_flow(struct dmesh_worker *worker)
{
    struct dmesh_conn *conn = &worker->conns[SLOT];
    struct dmesh_flow_request request = {
        .open = {.ring_address = 0x5000, .send_address = 0x100000, .send_bytes = 4096}};

    registry.threads[0].consumers[0] = (struct dmesh_copy_consumer){
        .worker = worker,
        .engine = (struct doca_pe *)&device_objects[0],
        .consumer = (struct doca_comch_consumer *)&device_objects[1],
        .id = 3};
    conn->ring.base = 0x4000;
    conn->request = &request;
    assert(dmesh_forward_open(conn) == DOCA_SUCCESS);
    conn->request = NULL;
    return conn;
}

static void delete_worker(struct dmesh_worker *worker)
{
    struct dmesh_pod_thread *pod = &registry.threads[0];

    assert(dmesh_forward_conn_destroy(&worker->conns[SLOT]) == DOCA_SUCCESS);
    free(pod->consumers);
    free(pod->worker_rings);
    *pod = (struct dmesh_pod_thread){0};
    free(worker);
}

static struct dmesh_copy_done copy_of(const struct dmesh_conn *conn, uint32_t offset,
                                      uint32_t bytes)
{
    return (struct dmesh_copy_done){.slot = (uint16_t)conn->slot,
                                    .generation = conn->forward.generation,
                                    .offset = offset,
                                    .bytes = bytes};
}

static void receive_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = &worker->conns[SLOT];
    struct dmesh_copy_done done = copy_of(conn, 0, 64);
    uint32_t offset, bytes;

    /* A copy for the slot's earlier flow, or for an empty slot, is no data. */
    done.generation--;
    assert(!take_copy(worker, &done));
    done.slot++;
    assert(!take_copy(worker, &done) && worker->counters.received_copies == 0);

    /* The host's stream ends after as many copies as it has descriptors, and
     * after they were read. */
    done = copy_of(conn, 0, 64);
    assert(take_copy(worker, &done));
    conn->forward.host_ended = true;
    conn->forward.host_descriptors = 2;
    assert(dmesh_conn_receive(worker, SLOT, &offset, &bytes) == DOCA_SUCCESS && offset == 0 &&
           bytes == 64);
    assert(dmesh_conn_receive(worker, SLOT, &offset, &bytes) == DOCA_ERROR_EMPTY);
    done = copy_of(conn, 64, 32);
    assert(take_copy(worker, &done));
    assert(dmesh_conn_receive(worker, SLOT, &offset, &bytes) == DOCA_SUCCESS && offset == 64 &&
           bytes == 32);
    assert(dmesh_conn_receive(worker, SLOT, &offset, &bytes) == DOCA_ERROR_SHUTDOWN);
    assert(worker->counters.received_copies == 2 && worker->counters.received_bytes == 96);

    /* More copies than can wait for the reader fail the flow; none is lost
     * without a sign. The segments before it stay in order. */
    for (uint32_t i = 0; i < DMESH_RECEIVE_SEGMENTS; ++i) {
        done = copy_of(conn, i, 1);
        assert(take_copy(worker, &done) && !conn->forward.failed);
    }
    assert(take_copy(worker, &done) && conn->forward.failed);
    for (uint32_t i = 0; i < DMESH_RECEIVE_SEGMENTS; ++i)
        assert(dmesh_conn_receive(worker, SLOT, &offset, &bytes) == DOCA_SUCCESS &&
               offset == i);
    delete_worker(worker);
}

static void open_test(void)
{
    struct dmesh_worker *worker = new_worker();
    const struct dmesh_pod_ring *line = &kernel.rings[RING];

    /* What the ring's last flow left. */
    kernel.rings[RING].command = DMESH_RING_CLOSE;
    kernel.status.rings[RING].phase = shared.status.rings[RING].phase = DMESH_RING_CLOSED;
    shared.staging_released[RING] = 640;
    seen_while_filling = DMESH_RING_NONE;

    const struct dmesh_conn *conn = open_flow(worker);
    assert(seen_while_filling == DMESH_RING_NONE);
    assert(line->command == DMESH_RING_OPEN && kernel.command_count == 1 &&
           line->consumer == 3);
    assert(line->source.ring == 77 && line->source.send_address == 0x100000 &&
           line->source.send_bytes == 4096 && line->source.slot == SLOT &&
           line->source.generation == conn->forward.generation);
    assert(kernel.status.rings[RING].phase == DMESH_RING_IDLE &&
           shared.status.rings[RING].phase == DMESH_RING_IDLE &&
           shared.staging_released[RING] == 0);
    assert(conn->forward.pod == &registry.threads[0] && registry.threads[0].ring_count == 1);
    delete_worker(worker);

    /* Another session needs a thread of its own, and there is none left. */
    worker = new_worker();
    for (unsigned i = 1; i < MAX_THREADS; ++i)
        registry.threads[i].is_used = true;
    worker->conns[SLOT].key.session_id = 9;
    assert(dmesh_forward_open(&worker->conns[SLOT]) == DOCA_ERROR_FULL);
    for (unsigned i = 1; i < MAX_THREADS; ++i)
        registry.threads[i].is_used = false;
    delete_worker(worker);
}

static void release_test(void)
{
    struct dmesh_worker *worker = new_worker();

    /* The DPA reads it from memory: nobody is told. */
    dmesh_conn_release(worker, SLOT, 64); /* no thread yet */
    assert(shared.staging_released[RING] == 0);
    struct dmesh_conn *conn = open_flow(worker);
    writes = 0;
    dmesh_conn_release(worker, SLOT, 131072);
    assert(shared.staging_released[RING] == 131072);
    dmesh_conn_release(worker, SLOT, DMESH_FORWARD_STAGING_BYTES);
    assert(shared.staging_released[RING] == 0 && writes == 0);

    /* Not once the flow closes: the thread may be gone. */
    assert(dmesh_forward_close(conn) == DOCA_ERROR_AGAIN);
    dmesh_conn_release(worker, SLOT, 64);
    assert(shared.staging_released[RING] == 0);
    delete_worker(worker);
}

static void close_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = open_flow(worker);
    struct dmesh_pod_thread *pod = &registry.threads[0];
    struct dmesh_pod_ring_status *status = &shared.status.rings[RING];
    const struct dmesh_copy_done done = copy_of(conn, 0, 64);

    /* Told once; then the ring has to close, and every copy that did not fail
     * to arrive. The other flow keeps the thread and the consumer. */
    pod->ring_count++;
    pod->worker_rings[0]++;
    writes = 0;
    assert(dmesh_forward_close(conn) == DOCA_ERROR_AGAIN);
    assert(kernel.rings[RING].command == DMESH_RING_CLOSE && kernel.command_count == 2);
    assert(dmesh_forward_close(conn) == DOCA_ERROR_AGAIN && writes == 2);
    status->submitted = 3;
    status->failed_copies = 1;
    status->phase = DMESH_RING_CLOSED;
    assert(take_copy(worker, &done) && dmesh_forward_close(conn) == DOCA_ERROR_AGAIN);
    assert(take_copy(worker, &done) && dmesh_forward_close(conn) == DOCA_SUCCESS);
    assert(conn->forward.pod == NULL && pod->conns[RING] == NULL && pod->ring_count == 1);
    assert(!consumer_is_destroyed && !storage_is_freed);
    assert(dmesh_forward_close(conn) == DOCA_SUCCESS); /* again: nothing left */
    delete_worker(worker);

    /* The last flow takes the worker's consumer and the thread with it. */
    worker = new_worker();
    conn = open_flow(worker);
    status->phase = DMESH_RING_CLOSED;
    shared.status.stopped = 1;
    assert(dmesh_forward_close(conn) == DOCA_SUCCESS && kernel.stop == 1);
    assert(engine_is_destroyed && storage_is_freed && !pod->is_used);
    delete_worker(worker);

    /* It does not wait for ever, and what the DPA may still use stays. */
    worker = new_worker();
    conn = open_flow(worker);
    assert(dmesh_forward_close(conn) == DOCA_ERROR_AGAIN);
    conn->forward.close_deadline_ns = 1;
    assert(dmesh_forward_close(conn) == DOCA_ERROR_TIME_OUT);
    assert(pod->conns[RING] == conn && !storage_is_freed);

    /* A dead DPA answers nothing. */
    dpa_is_dead = true;
    assert(dmesh_forward_close(conn) == DOCA_ERROR_BAD_STATE && !storage_is_freed);
    delete_worker(worker);
}

static void message_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_conn *conn = &worker->conns[SLOT];
    struct dmesh_copy_consumer consumer = {.worker = worker, .receives = RECEIVES};
    struct doca_comch_consumer_task_post_recv *receive = (void *)&receives[0];
    const union doca_data none = {0}, context = {.ptr = &consumer};

    memset(receives, 0, sizeof(receives));
    receives[0].message = copy_of(conn, 0, 64);
    receives[0].bytes = sizeof(struct dmesh_copy_done);
    on_copy_message(receive, none, context);
    assert(conn->forward.received_copies == 1 && receives[0].is_posted);

    receives[0].message.generation++;
    on_copy_message(receive, none, context);
    receives[0].bytes--;
    on_copy_message(receive, none, context);
    assert(consumer.received == 3 && consumer.stale == 1 && consumer.errors == 1 &&
           conn->forward.received_copies == 1 && receives[0].is_posted);

    receives[0].is_posted = false;
    on_receive_error(receive, none, context);
    assert(consumer.errors == 2 && consumer.receives == RECEIVES - 1 && receives[0].is_freed);
    delete_worker(worker);
}

static void consumer_end_test(void)
{
    struct dmesh_worker *worker = new_worker();
    struct dmesh_copy_consumer consumer = {.worker = worker,
                                           .engine = (struct doca_pe *)&device_objects[0],
                                           .consumer =
                                               (struct doca_comch_consumer *)&device_objects[1],
                                           .receives = RECEIVES};

    memset(receives, 0, sizeof(receives));
    for (int i = 0; i < RECEIVES; ++i)
        receives[i].is_posted = true;
    flushed_consumer = &consumer;
    context_state = DOCA_CTX_STATE_RUNNING;

    /* The worker lets go of the engine first and once, and the engine ends last.
     * A failed destroy is tried again. */
    destroy_result = DOCA_ERROR_DRIVER;
    assert(dmesh_copy_consumer_destroy(&consumer) == DOCA_ERROR_DRIVER);
    assert(consumer.consumer != NULL && consumer.is_stopping);
    destroy_result = DOCA_SUCCESS;
    assert(dmesh_copy_consumer_destroy(&consumer) == DOCA_SUCCESS);
    assert(engine_is_destroyed && consumer.consumer == NULL && !consumer.is_stopping);
    delete_worker(worker);
}

int main(void)
{
    receive_test();
    open_test();
    release_test();
    close_test();
    message_test();
    consumer_end_test();
    puts("forward_test: PASS");
    return 0;
}
