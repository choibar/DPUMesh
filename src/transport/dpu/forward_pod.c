/* One forward DPA thread per pod: every flow of a host session, on whichever
 * worker it landed, is a ring of the session's thread (dpa_abi.h describes the
 * protocol with the kernel). The first flow starts the thread and the last one
 * ends it.
 *
 * The threads are shared by the process's workers. The registry's lock covers
 * them and their SDK calls; a worker's consumer belongs to that worker alone. */
#include <sched.h>
#include <stdlib.h>
#include <string.h>

#include "dpa_runtime.h"
#include "forward.h"
#include "settings.h"

DOCA_LOG_REGISTER(FORWARD_POD);

extern doca_dpa_func_t run_forward;

#define MAX_THREADS      128u          /* the DPA has 190 execution units for everybody */
#define CHECK_PERIOD_NS  1000000000ull /* of each thread */
#define STOP_TIMEOUT_NS  100000000ull  /* of a thread */
#define CLOSE_TIMEOUT_NS 1000000000ull /* of a flow */

struct dmesh_pod_thread {
    bool is_used, is_retiring;
    unsigned index;
    uint64_t session_id, session_epoch;

    struct dmesh_dpa_thread dpa;
    struct dmesh_copy_channel channel;
    struct dmesh_copy_consumer *consumers; /* one per worker, while it owns a ring */
    unsigned *worker_rings;                /* how many rings each worker owns */
    struct dmesh_import session_page;
    struct doca_buf_arr *tails; /* its tail table, one line per buffer */
    struct dmesh_region region;
    struct dmesh_pod_shared *shared; /* in `region` */

    struct dmesh_conn *conns[DMESH_POD_RINGS]; /* whose ring; NULL = free */
    unsigned ring_count;
    uint64_t command_count;

    /* The last check */
    struct dmesh_pod_status checked;
    uint64_t checked_ns;
    bool is_stalled;
};

static struct {
    pthread_mutex_t lock;
    uint64_t stall_us; /* a copy in flight for longer is reported */
    bool log_statistics;
    _Atomic uint64_t next_check_ns; /* 0 until the first thread runs */
    unsigned next_checked;
    struct dmesh_pod_thread threads[MAX_THREADS];
} registry = {.lock = PTHREAD_MUTEX_INITIALIZER};

/* ------------------------------------------------------------------------
 * Threads. The registry is locked.
 * ------------------------------------------------------------------------ */

static size_t ring_field(unsigned ring, size_t offset)
{
    return offsetof(struct dmesh_pod_thread_state, rings) +
           ring * sizeof(struct dmesh_pod_ring) + offset;
}

/* Hands a ring over to the kernel, which looks at the commands when their count
 * moved. */
static doca_error_t send_command(struct dmesh_pod_thread *pod, unsigned ring,
                                 enum dmesh_ring_command command)
{
    const uint64_t value = command, count = pod->command_count + 1;

    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa,
                                    ring_field(ring, offsetof(struct dmesh_pod_ring, command)),
                                    &value, sizeof(value)),
             "write a ring's command");
    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa,
                                    offsetof(struct dmesh_pod_thread_state, command_count),
                                    &count, sizeof(count)),
             "announce a ring's command");
    pod->command_count = count;
    return DOCA_SUCCESS;
}

static doca_error_t start_thread(struct dmesh_pod_thread *pod, struct dmesh_worker *worker,
                                 const struct dmesh_flow_request *request)
{
    struct dmesh_pod_thread_state *state;
    uint32_t shared_mmap;
    doca_error_t result;

    DOCA_TRY(dmesh_import_create(worker->device, request->session_page_export,
                                 request->session_page_export_bytes, &pod->session_page),
             "import the session page");
    DOCA_TRY(dmesh_region_create(worker->device, sizeof(*pod->shared),
                                 DOCA_ACCESS_FLAG_PCI_READ_WRITE, &pod->region),
             "register the thread's shared memory");
    pod->shared = pod->region.base;
    DOCA_TRY(dmesh_dpa_thread_create(&pod->dpa, worker->dpa, run_forward, sizeof(*state),
                                     DMESH_DPA_QUEUE_ENTRIES),
             "create the DPA thread");
    DOCA_TRY(
        dmesh_copy_channel_create(worker->device, worker->dpa, worker->count, &pod->channel),
        "create the thread's MsgQ");
    DOCA_TRY(dmesh_copy_consumer_create(&pod->consumers[worker->index], worker, &pod->channel,
                                        DMESH_DPA_MAX_INFLIGHT),
             "create the worker's MsgQ consumer");

    state = calloc(1, sizeof(*state)); /* every ring NONE and IDLE */
    if (state == NULL)
        return DOCA_ERROR_NO_MEMORY;
    DOCA_TRY_GOTO(dmesh_copy_channel_add_producer(&pod->channel, &pod->dpa, &state->producer),
                  "create the thread's MsgQ producer", done);
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_dpa_completion_get_dpa_handle(pod->dpa.completion,
                                                                    &state->completion)),
                  "get the completion queue's handle", done);
    DOCA_TRY_GOTO(dmesh_forward_buf_array_create(worker->dpa, pod->session_page.mmap, 0,
                                                 DMESH_TAILS_PER_LINE * sizeof(uint32_t),
                                                 DMESH_TAIL_LINES, &pod->tails, &state->tails),
                  "map the tail table for the DPA", done);
    DOCA_TRY_GOTO(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(pod->region.mmap, worker->device,
                                                              &shared_mmap)),
                  "get the shared memory's DPA handle", done);
    state->shared_mmap = shared_mmap;
    state->shared_address = (uint64_t)(uintptr_t)pod->shared;
    DOCA_TRY_GOTO(dmesh_dpa_thread_run(&pod->dpa, state, sizeof(*state)), "run the DPA thread",
                  done);
    if (atomic_load(&registry.next_check_ns) == 0) { /* the first one */
        registry.stall_us = dmesh_setting("DMESH_DPA_MUX_STALL_MS", 100) * 1000;
        registry.log_statistics = dmesh_setting("DMESH_DPA_MUX_STATS", 0) != 0;
        atomic_store(&registry.next_check_ns, dmesh_monotonic_ns() + CHECK_PERIOD_NS);
    }
    DOCA_LOG_INFO("DPA thread %u serves session %llx/%llu", pod->index,
                  (unsigned long long)pod->session_id, (unsigned long long)pod->session_epoch);
done:
    free(state);
    return result;
}

static doca_error_t stop_kernel(struct dmesh_pod_thread *pod)
{
    const uint64_t stop = 1, deadline = dmesh_monotonic_ns() + STOP_TIMEOUT_NS;

    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa, offsetof(struct dmesh_pod_thread_state, stop),
                                    &stop, sizeof(stop)),
             "stop the DPA thread");
    while (!__atomic_load_n(&pod->shared->status.stopped, __ATOMIC_ACQUIRE)) {
        if (dmesh_monotonic_ns() > deadline)
            return DOCA_ERROR_TIME_OUT;
        sched_yield();
    }
    pod->dpa.running = false;
    return DOCA_SUCCESS;
}

/* Ends a thread without rings, from any worker. What fails is tried again by a
 * later check. */
static doca_error_t retire_thread(struct dmesh_pod_thread *pod, unsigned workers)
{
    pod->is_retiring = true;
    for (unsigned i = 0; i < workers; ++i)
        if (pod->consumers[i].consumer != NULL || pod->consumers[i].engine != NULL)
            return DOCA_ERROR_IN_USE;
    if (pod->dpa.running)
        DOCA_TRY(stop_kernel(pod), "stop a pod's DPA thread");
    DOCA_TRY(dmesh_copy_channel_destroy(&pod->channel), "destroy a pod's MsgQ");
    DOCA_TRY(dmesh_dpa_thread_destroy(&pod->dpa), "destroy a pod's DPA thread");
    if (pod->tails != NULL)
        DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_destroy(pod->tails)), "unmap a tail table");
    pod->tails = NULL;
    DOCA_TRY(dmesh_import_destroy(&pod->session_page), "release a session page");
    DOCA_TRY(dmesh_region_destroy(&pod->region), "free a pod thread's shared memory");
    DOCA_LOG_INFO("DPA thread %u of session %llx/%llu ended", pod->index,
                  (unsigned long long)pod->session_id, (unsigned long long)pod->session_epoch);
    free(pod->consumers);
    free(pod->worker_rings);
    *pod = (struct dmesh_pod_thread){0};
    return DOCA_SUCCESS;
}

/* The session's thread, started now if this is its first flow. */
static doca_error_t get_thread(struct dmesh_conn *conn, struct dmesh_pod_thread **found)
{
    struct dmesh_worker *worker = conn->worker;
    struct dmesh_pod_thread *pod = NULL;

    for (unsigned i = 0; i < MAX_THREADS; ++i) {
        struct dmesh_pod_thread *candidate = &registry.threads[i];

        if (candidate->is_used && !candidate->is_retiring &&
            candidate->session_id == conn->key.session_id &&
            candidate->session_epoch == conn->key.session_epoch) {
            *found = candidate;
            return DOCA_SUCCESS;
        }
        if (!candidate->is_used && pod == NULL)
            pod = candidate;
    }
    if (pod == NULL) {
        DOCA_LOG_ERR("All %u DPA threads serve a session", MAX_THREADS);
        return DOCA_ERROR_FULL;
    }

    *pod = (struct dmesh_pod_thread){
        .is_used = true,
        .index = (unsigned)(pod - registry.threads),
        .session_id = conn->key.session_id,
        .session_epoch = conn->key.session_epoch,
        .consumers = calloc(worker->count, sizeof(*pod->consumers)),
        .worker_rings = calloc(worker->count, sizeof(*pod->worker_rings)),
    };
    doca_error_t result = DOCA_ERROR_NO_MEMORY;
    if (pod->consumers != NULL && pod->worker_rings != NULL)
        result = start_thread(pod, worker, conn->request);
    if (result != DOCA_SUCCESS) {
        if (pod->consumers != NULL)
            (void)dmesh_copy_consumer_destroy(&pod->consumers[worker->index]);
        (void)retire_thread(pod, pod->consumers != NULL ? worker->count : 0);
        return result;
    }
    *found = pod;
    return DOCA_SUCCESS;
}

/* ------------------------------------------------------------------------
 * Checks
 * ------------------------------------------------------------------------ */

/* A ring the kernel stopped: its worker closes the flow with an error. */
static void report_failed_rings(struct dmesh_pod_thread *pod,
                                const struct dmesh_pod_status *status)
{
    for (unsigned ring = 0; ring < DMESH_POD_RINGS; ++ring) {
        struct dmesh_conn *conn = pod->conns[ring];

        if (conn == NULL || status->rings[ring].phase != DMESH_RING_FAILED ||
            atomic_exchange(&conn->forward.failed, true))
            continue;
        DOCA_LOG_ERR("DPA thread %u: worker %u slot %u: forward ring stopped, error %llu",
                     pod->index, conn->worker->index, conn->slot,
                     (unsigned long long)status->rings[ring].error);
    }
}

static void log_statistics(const struct dmesh_pod_thread *pod,
                           const struct dmesh_pod_status *status, double seconds,
                           unsigned workers)
{
    const struct dmesh_pod_status *last = &pod->checked;
    const double passes = (double)(status->passes - last->passes);
    const double reads = (double)(status->tail_reads - last->tail_reads);
    const double visits = (double)(status->visits - last->visits);
    uint64_t stale = 0, errors = 0;

    for (unsigned i = 0; i < workers; ++i) {
        stale += pod->consumers[i].stale;
        errors += pod->consumers[i].errors;
    }
    DOCA_LOG_INFO(
        "DPA thread %u: session %llx/%llu rings=%u passes/s=%.0f reads/pass=%.3f "
        "visits/pass=%.4f copies/s=%.0f credit_waits/s=%.0f fifo_full/s=%.0f "
        "in_flight=%llu oldest_us=%llu failed_copies=%llu stray_completions=%llu "
        "stale_messages=%llu message_errors=%llu",
        pod->index, (unsigned long long)pod->session_id, (unsigned long long)pod->session_epoch,
        pod->ring_count, passes / seconds, passes > 0 ? reads / passes : 0,
        passes > 0 ? visits / passes : 0, (double)(status->copies - last->copies) / seconds,
        (double)(status->credit_waits - last->credit_waits) / seconds,
        (double)(status->fifo_full - last->fifo_full) / seconds,
        (unsigned long long)(status->fifo_tail - status->fifo_head),
        (unsigned long long)status->oldest_copy_us, (unsigned long long)status->failed_copies,
        (unsigned long long)status->stray_completions, (unsigned long long)stale,
        (unsigned long long)errors);
}

static void check_thread(struct dmesh_pod_thread *pod, unsigned workers)
{
    const uint64_t now = dmesh_monotonic_ns();
    struct dmesh_pod_status status;

    (void)dmesh_dpa_failed(pod->dpa.dpa); /* logs a dead DPA context */
    atomic_thread_fence(memory_order_acquire);
    memcpy(&status, (const void *)&pod->shared->status, sizeof(status));
    report_failed_rings(pod, &status);

    const bool has_stopped = pod->checked_ns != 0 && status.passes == pod->checked.passes;
    const bool is_stalled = status.oldest_copy_us > registry.stall_us;

    if (registry.log_statistics && pod->checked_ns != 0)
        log_statistics(pod, &status, (double)(now - pod->checked_ns) / 1e9, workers);
    if (is_stalled || has_stopped) {
        if (!pod->is_stalled)
            DOCA_LOG_ERR(
                "DPA thread %u of session %llx/%llu (%u rings) %s: its oldest copy has "
                "been in flight for %llu ms. A copy from a host process that died never "
                "completes",
                pod->index, (unsigned long long)pod->session_id,
                (unsigned long long)pod->session_epoch, pod->ring_count,
                has_stopped ? "does not run" : "is stalled",
                (unsigned long long)(status.oldest_copy_us / 1000));
    } else if (pod->is_stalled) {
        DOCA_LOG_WARN("DPA thread %u is moving again", pod->index);
    }
    pod->is_stalled = is_stalled || has_stopped;
    pod->checked = status;
    pod->checked_ns = now;
}

/* Whichever worker comes first when a check is due takes one thread. */
void dmesh_forward_watch(struct dmesh_worker *worker)
{
    struct dmesh_pod_thread *next = NULL;
    const uint64_t due = atomic_load_explicit(&registry.next_check_ns, memory_order_relaxed);
    unsigned running = 0;

    if (due == 0 || dmesh_monotonic_ns() < due || pthread_mutex_trylock(&registry.lock) != 0)
        return;
    if (atomic_load(&registry.next_check_ns) != due) {
        pthread_mutex_unlock(&registry.lock);
        return;
    }
    for (unsigned i = 0; i < MAX_THREADS; ++i) {
        struct dmesh_pod_thread *pod =
            &registry.threads[(registry.next_checked + i) % MAX_THREADS];

        if (!pod->is_used)
            continue;
        if (pod->is_retiring) {
            (void)retire_thread(pod, worker->count);
            continue;
        }
        running++;
        if (next == NULL)
            next = pod;
    }
    atomic_store(&registry.next_check_ns,
                 dmesh_monotonic_ns() + CHECK_PERIOD_NS / (running != 0 ? running : 1));
    if (next != NULL) {
        registry.next_checked = (next->index + 1) % MAX_THREADS;
        check_thread(next, worker->count);
    }
    pthread_mutex_unlock(&registry.lock);
}

/* ------------------------------------------------------------------------
 * Flows
 * ------------------------------------------------------------------------ */

/* Fills the ring's line while the kernel ignores it, and opens it last. */
static doca_error_t open_ring(struct dmesh_conn *conn, struct dmesh_pod_thread *pod,
                              unsigned ring)
{
    static const struct dmesh_pod_ring_status idle;
    struct dmesh_pod_ring line = {
        .consumer = pod->consumers[conn->worker->index].id,
        .command = DMESH_RING_NONE,
    };

    DOCA_TRY(dmesh_forward_fill_source(conn, &line.source), "describe the forward ring");
    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa,
                                    ring_field(ring, offsetof(struct dmesh_pod_ring, command)),
                                    (const void *)&line.command, sizeof(line.command)),
             "take the ring back from the DPA");
    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa, ring_field(ring, 0), &line, sizeof(line)),
             "write the ring's line");
    DOCA_TRY(dmesh_dpa_thread_write(&pod->dpa,
                                    offsetof(struct dmesh_pod_thread_state, status.rings) +
                                        ring * sizeof(idle),
                                    &idle, sizeof(idle)),
             "clear the ring's status");
    pod->shared->status.rings[ring] = idle;
    pod->shared->staging_released[ring] = 0;
    atomic_thread_fence(memory_order_release);
    return send_command(pod, ring, DMESH_RING_OPEN);
}

/* Takes a consumer for the worker's first ring, then the ring. */
static doca_error_t join_thread(struct dmesh_conn *conn, struct dmesh_pod_thread *pod,
                                unsigned ring)
{
    struct dmesh_worker *worker = conn->worker;
    struct dmesh_copy_consumer *consumer = &pod->consumers[worker->index];

    if (pod->conns[ring] != NULL)
        return DOCA_ERROR_IN_USE;
    if (consumer->is_stopping)
        DOCA_TRY(dmesh_copy_consumer_destroy(consumer), "destroy the worker's MsgQ consumer");
    if (consumer->consumer == NULL)
        DOCA_TRY(
            dmesh_copy_consumer_create(consumer, worker, &pod->channel, DMESH_DPA_MAX_INFLIGHT),
            "create the worker's MsgQ consumer");
    DOCA_TRY(open_ring(conn, pod, ring), "open the ring");
    pod->conns[ring] = conn;
    pod->ring_count++;
    pod->worker_rings[worker->index]++;
    conn->forward.pod = pod;
    conn->forward.staging_released = &pod->shared->staging_released[ring];
    return DOCA_SUCCESS;
}

/* The worker's consumer goes with its last ring, the thread with the last ring
 * of all. */
static doca_error_t leave_thread(struct dmesh_pod_thread *pod, struct dmesh_worker *worker)
{
    if (pod->worker_rings[worker->index] == 0)
        DOCA_TRY(dmesh_copy_consumer_destroy(&pod->consumers[worker->index]),
                 "destroy the worker's MsgQ consumer");
    if (pod->ring_count == 0 && retire_thread(pod, worker->count) != DOCA_SUCCESS)
        DOCA_LOG_WARN("DPA thread %u: a later check ends it", pod->index);
    return DOCA_SUCCESS;
}

doca_error_t dmesh_forward_open(struct dmesh_conn *conn)
{
    struct dmesh_pod_thread *pod;

    pthread_mutex_lock(&registry.lock);
    doca_error_t result = get_thread(conn, &pod);
    if (result == DOCA_SUCCESS) {
        result = join_thread(conn, pod, conn->key.flow_id - 1);
        if (result != DOCA_SUCCESS)
            (void)leave_thread(pod, conn->worker);
    }
    pthread_mutex_unlock(&registry.lock);
    return result;
}

/* The kernel reports a ring CLOSED after its last copy completed. Every copy that
 * succeeded sent one message. */
static doca_error_t stop_ring(struct dmesh_conn *conn, unsigned ring)
{
    struct dmesh_forward_conn *forward = &conn->forward;
    struct dmesh_pod_thread *pod = forward->pod;

    if (forward->close_deadline_ns == 0) {
        pthread_mutex_lock(&registry.lock);
        const doca_error_t result = send_command(pod, ring, DMESH_RING_CLOSE);
        pthread_mutex_unlock(&registry.lock);
        if (result != DOCA_SUCCESS)
            return result;
        forward->staging_released = NULL;
        forward->close_deadline_ns = dmesh_monotonic_ns() + CLOSE_TIMEOUT_NS;
    }
    if (dmesh_dpa_failed(pod->dpa.dpa))
        return DOCA_ERROR_BAD_STATE;

    const struct dmesh_pod_ring_status *status = &pod->shared->status.rings[ring];
    if (__atomic_load_n(&status->phase, __ATOMIC_ACQUIRE) == DMESH_RING_CLOSED &&
        forward->received_copies + status->failed_copies == status->submitted)
        return DOCA_SUCCESS;
    return dmesh_monotonic_ns() < forward->close_deadline_ns ? DOCA_ERROR_AGAIN
                                                             : DOCA_ERROR_TIME_OUT;
}

doca_error_t dmesh_forward_close(struct dmesh_conn *conn)
{
    struct dmesh_pod_thread *pod = conn->forward.pod;
    const unsigned ring = conn->key.flow_id - 1;

    if (pod == NULL)
        return DOCA_SUCCESS;
    if (pod->conns[ring] == conn) {
        const doca_error_t result = stop_ring(conn, ring);

        if (result != DOCA_SUCCESS)
            return result;
    }
    pthread_mutex_lock(&registry.lock);
    if (pod->conns[ring] == conn) {
        pod->conns[ring] = NULL;
        pod->ring_count--;
        pod->worker_rings[conn->worker->index]--;
    }
    const doca_error_t result = leave_thread(pod, conn->worker);
    pthread_mutex_unlock(&registry.lock);
    if (result == DOCA_SUCCESS)
        conn->forward.pod = NULL;
    return result;
}
