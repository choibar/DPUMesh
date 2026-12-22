#include "worker.h"

#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <doca_mmap.h>

#include "dpa_runtime.h"
#include "forward.h"
#include "peer_authority.h"
#include "peer_node.h"
#include "reverse.h"

DOCA_LOG_REGISTER(WORKER);

extern struct doca_dpa_app *DPU_mesh_dpa_app;

/* ------------------------------------------------------------------------
 * The worker
 * ------------------------------------------------------------------------ */

doca_error_t dmesh_worker_create(const char *device_pci, uint32_t index, uint32_t count,
                                 struct dmesh_worker **created)
{
    struct dmesh_worker *worker = calloc(1, sizeof(*worker));

    if (worker == NULL)
        return DOCA_ERROR_NO_MEMORY;
    *worker = (struct dmesh_worker){.index = index, .count = count, .wait_fd = -1};
    for (uint32_t slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        worker->conns[slot] = (struct dmesh_conn){.worker = worker, .slot = slot};
    *created = worker;
    return dmesh_device_open_by_pci(device_pci, &worker->device);
}

/* `engine` is whose handle `fd` is; NULL: the mailbox's. */
static doca_error_t wait_on(struct dmesh_worker *worker, int fd, struct doca_pe *engine)
{
    struct epoll_event event = {.events = EPOLLIN, .data.ptr = engine};

    return epoll_ctl(worker->wait_fd, EPOLL_CTL_ADD, fd, &event) == 0
               ? DOCA_SUCCESS
               : DOCA_ERROR_OPERATING_SYSTEM;
}

doca_error_t dmesh_worker_add_engine(struct dmesh_worker *worker, struct doca_pe *engine)
{
    doca_notification_handle_t handle;

    if (worker->engine_count == sizeof(worker->engines) / sizeof(worker->engines[0]))
        return DOCA_ERROR_FULL;
    DOCA_TRY(doca_pe_get_notification_handle(engine, &handle), "get progress engine handle");
    DOCA_TRY(doca_pe_request_notification(engine), "arm a progress engine");
    DOCA_TRY(wait_on(worker, (int)handle, engine), "wait on a progress engine");
    worker->engines[worker->engine_count++] = engine;
    return DOCA_SUCCESS;
}

void dmesh_worker_remove_engine(struct dmesh_worker *worker, struct doca_pe *engine)
{
    doca_notification_handle_t handle;

    for (uint32_t i = 0; i < worker->engine_count; ++i) {
        if (worker->engines[i] != engine)
            continue;
        worker->engines[i] = worker->engines[--worker->engine_count];
        if (doca_pe_get_notification_handle(engine, &handle) == DOCA_SUCCESS)
            (void)epoll_ctl(worker->wait_fd, EPOLL_CTL_DEL, (int)handle, NULL);
        return;
    }
}

doca_error_t dmesh_worker_start(struct dmesh_worker *worker)
{
    DOCA_TRY(dmesh_dpa_runtime_acquire(worker->device, DPU_mesh_dpa_app, &worker->dpa_runtime),
             "open the DPA context");
    worker->dpa = dmesh_dpa_runtime_context(worker->dpa_runtime);

    worker->wait_fd = epoll_create1(EPOLL_CLOEXEC);
    if (worker->wait_fd < 0)
        return DOCA_ERROR_OPERATING_SYSTEM;
    DOCA_TRY(wait_on(worker, worker->mailbox->worker_fd, NULL), "wait on the mailbox");

    /* Registered once: setting up a flow registers no memory of its own. */
    DOCA_TRY(dmesh_region_create(worker->device,
                                 (size_t)DMESH_MAX_CONNECTIONS * DMESH_FORWARD_STAGING_BYTES,
                                 DOCA_ACCESS_FLAG_PCI_READ_WRITE, &worker->forward_staging),
             "register the forward staging");
    DOCA_TRY(dmesh_region_create(worker->device,
                                 (size_t)DMESH_MAX_CONNECTIONS * DMESH_REVERSE_STAGING_BYTES,
                                 DOCA_ACCESS_FLAG_LOCAL_READ_WRITE, &worker->reverse_staging),
             "register the reverse staging");

    DOCA_TRY(dmesh_reverse_start(worker), "start the reverse DPA thread");

    worker->mailbox->thread_id = (pid_t)syscall(SYS_gettid);
    if (pthread_getcpuclockid(pthread_self(), &worker->mailbox->cpu_clock) != 0)
        return DOCA_ERROR_OPERATING_SYSTEM;
    atomic_store(&worker->mailbox->ready, true);
    dmesh_wake(worker->mailbox->dispatcher_fd);
    DOCA_LOG_INFO("Worker %u is ready", worker->index);
    return DOCA_SUCCESS;
}

void dmesh_worker_stop(struct dmesh_worker *worker)
{
    dmesh_mailbox_close_commands(worker->mailbox);
    if (worker->peer != NULL)
        (void)peer_node_worker_stop(worker->peer);
}

uint32_t dmesh_worker_index(const struct dmesh_worker *worker)
{
    return worker->index;
}

int dmesh_worker_fd(const struct dmesh_worker *worker)
{
    return worker->wait_fd;
}

/* An event ends its engine's arming; an engine without one is still armed. So
 * only those with an event are armed again, however many the worker has. */
doca_error_t dmesh_worker_arm(struct dmesh_worker *worker)
{
    struct epoll_event events[DMESH_MAX_CONNECTIONS + 1];
    const int count = epoll_wait(worker->wait_fd, events, DMESH_MAX_CONNECTIONS + 1, 0);

    for (int i = 0; i < count; ++i) {
        struct doca_pe *engine = events[i].data.ptr;

        if (engine == NULL)
            dmesh_wake_clear(worker->mailbox->worker_fd);
        else
            DOCA_TRY(doca_pe_request_notification(engine), "arm a progress engine");
    }
    return DOCA_SUCCESS;
}

/* One completion, of the engines in turn: a busy pod cannot keep the others
 * waiting. */
static bool progress_once(struct dmesh_worker *worker)
{
    for (uint32_t i = 0; i < worker->engine_count; ++i) {
        const uint32_t engine = worker->next_engine++ % worker->engine_count;

        if (doca_pe_progress(worker->engines[engine]) != 0)
            return true;
    }
    return false;
}

static void take_command(struct dmesh_worker *worker,
                         const struct dmesh_mailbox_message *command)
{
    struct dmesh_conn *conn = &worker->conns[command->slot];

    if (command->type == DMESH_COMMAND_OPEN) {
        /* The dispatcher keeps a slot reserved until it took RETIRED. */
        assert(conn->state == DMESH_CONN_FREE && conn->key.session_id == 0);
        *conn = (struct dmesh_conn){
            .worker = worker,
            .slot = command->slot,
            .state = DMESH_CONN_OPENING,
            .key = command->key,
            .request = command->request,
        };
        return;
    }
    if (conn->state == DMESH_CONN_FREE || !dmesh_flow_same_key(&conn->key, &command->key))
        return;
    switch (command->type) {
    case DMESH_COMMAND_HOST_ENDED:
        conn->forward.host_ended = true;
        conn->forward.host_descriptors = command->value;
        break;
    case DMESH_COMMAND_MIGRATE:
        conn->migrate_requested = true;
        worker->migrations_pending = true;
        break;
    case DMESH_COMMAND_SESSION_LOST:
        conn->session_lost = true;
        conn->state = DMESH_CONN_CLOSING;
        break;
    case DMESH_COMMAND_CLOSE:
        conn->state = DMESH_CONN_CLOSING;
        break;
    default:
        break;
    }
}

int dmesh_worker_drain(struct dmesh_worker *worker, int budget)
{
    struct dmesh_mailbox_message command;
    int drained = 0;

    while (dmesh_mailbox_peek(&worker->mailbox->commands, &command)) {
        dmesh_mailbox_pop(&worker->mailbox->commands);
        take_command(worker, &command);
    }
    while (drained < budget && progress_once(worker))
        drained++;
    return drained;
}

struct dmesh_worker_counters dmesh_worker_get_counters(const struct dmesh_worker *worker)
{
    return worker->counters;
}

struct peer_node_worker *dmesh_worker_peer(struct dmesh_worker *worker)
{
    return worker->peer;
}

static bool send_reply(struct dmesh_worker *worker, const struct dmesh_mailbox_message *reply)
{
    return dmesh_mailbox_send_reply(worker->mailbox, reply);
}

doca_error_t dmesh_worker_request_backend(struct dmesh_worker *worker, uint32_t ip,
                                          uint16_t port)
{
    if (ip == 0 || port == 0)
        return DOCA_ERROR_INVALID_VALUE;
    return send_reply(worker,
                      &(struct dmesh_mailbox_message){.type = DMESH_REPLY_BACKEND_REQUEST,
                                                      .value = (uint64_t)ip << 32 | port})
               ? DOCA_SUCCESS
               : DOCA_ERROR_AGAIN;
}

uint64_t dmesh_worker_load_period_ms(const struct dmesh_worker *worker)
{
    return worker->mailbox->load_period_ms;
}

void dmesh_worker_report_load(struct dmesh_worker *worker, uint64_t instructions_per_second)
{
    /* A report that does not fit is lost; the next one replaces it. */
    (void)send_reply(worker, &(struct dmesh_mailbox_message){.type = DMESH_REPLY_LOAD,
                                                             .value = instructions_per_second});
}

int32_t dmesh_worker_take_migration(struct dmesh_worker *worker)
{
    if (!worker->migrations_pending)
        return -1;
    for (uint32_t slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot) {
        if (!worker->conns[slot].migrate_requested)
            continue;
        worker->conns[slot].migrate_requested = false;
        return (int32_t)slot;
    }
    worker->migrations_pending = false;
    return -1;
}

/* ------------------------------------------------------------------------
 * Flows
 * ------------------------------------------------------------------------ */

doca_error_t dmesh_import_create(struct doca_dev *device, const void *export,
                                 size_t export_bytes, struct dmesh_import *import)
{
    void *base;
    size_t bytes;

    DOCA_TRY(doca_mmap_create_from_export(NULL, export, export_bytes, device, &import->mmap),
             "import host memory");
    DOCA_TRY(doca_mmap_start(import->mmap), "start imported memory");
    DOCA_TRY(doca_mmap_get_memrange(import->mmap, &base, &bytes),
             "get imported memory's range");
    import->base = (uint64_t)(uintptr_t)base;
    import->bytes = bytes;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_import_destroy(struct dmesh_import *import)
{
    if (import->mmap != NULL)
        DOCA_TRY(doca_mmap_destroy(import->mmap), "release imported memory");
    *import = (struct dmesh_import){0};
    return DOCA_SUCCESS;
}

static bool export_size_valid(uint64_t bytes)
{
    return bytes != 0 && bytes <= DMESH_SESSION_EXPORT_MAX;
}

static bool request_valid(const struct dmesh_open_message *open)
{
    return open->type == DMESH_OPEN_MESSAGE_TYPE &&
           export_size_valid(open->ring_export_bytes) &&
           export_size_valid(open->send_export_bytes) &&
           export_size_valid(open->window_export_bytes) && open->ring_address != 0 &&
           open->send_address != 0 && open->window_address != 0 &&
           open->ring_bytes == sizeof(struct dmesh_forward_ring) && open->send_bytes != 0 &&
           open->window_bytes == DMESH_WINDOW_BYTES &&
           (open->flow.mode == DMESH_FLOW_CLIENT || open->flow.mode == DMESH_FLOW_BACKEND);
}

static doca_error_t import_flow_memory(struct dmesh_conn *conn)
{
    const struct dmesh_open_message *open = &conn->request->open;
    struct doca_dev *device = conn->worker->device;

    if (!request_valid(open))
        return DOCA_ERROR_INVALID_VALUE;
    DOCA_TRY(
        dmesh_import_create(device, open->ring_export, open->ring_export_bytes, &conn->ring),
        "import the forward ring");
    if (open->ring_address < conn->ring.base ||
        open->ring_address - conn->ring.base > conn->ring.bytes ||
        open->ring_bytes > conn->ring.bytes - (open->ring_address - conn->ring.base))
        return DOCA_ERROR_INVALID_VALUE;
    DOCA_TRY(dmesh_import_create(device, open->send_export, open->send_export_bytes,
                                 &conn->send_memory),
             "import the send memory");
    return dmesh_import_create(device, open->window_export, open->window_export_bytes,
                               &conn->window);
}

static void set_reply(struct dmesh_conn *conn, enum dmesh_mailbox_message_type type,
                      int32_t status)
{
    conn->reply_pending = true;
    conn->reply = type;
    conn->reply_status = status;
}

void dmesh_conn_fail(struct dmesh_conn *conn, int32_t status)
{
    (void)dmesh_dpa_failed(conn->worker->dpa); /* logs a dead DPA context */
    conn->state = DMESH_CONN_ERROR;
    set_reply(conn, DMESH_REPLY_ERROR, status);
}

static void open_conn(struct dmesh_conn *conn)
{
    const struct dmesh_flow_request *request = conn->request;
    doca_error_t result = import_flow_memory(conn);

    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Flow %u: its memory cannot be used: %s", conn->key.flow_id,
                     doca_error_get_name(result));
        dmesh_conn_fail(conn, EINVAL);
        return;
    }
    conn->identity = request->open.flow;
    conn->identity.src_workload[sizeof(conn->identity.src_workload) - 1] = '\0';

    result = dmesh_reverse_open(conn, request->session_page_export,
                                request->session_page_export_bytes);
    if (result == DOCA_SUCCESS)
        result = dmesh_forward_conn_init(conn);
    if (result == DOCA_SUCCESS)
        result = dmesh_forward_open(conn);
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Flow %u: set-up failed: %s", conn->key.flow_id,
                     doca_error_get_name(result));
        dmesh_conn_fail(conn, EIO);
        return;
    }
    free(conn->request);
    conn->request = NULL;
    conn->state = DMESH_CONN_RUNNING;
    set_reply(conn, DMESH_REPLY_READY, 0);
    DOCA_LOG_INFO("Worker %u slot %u: flow %u of session %llu runs", conn->worker->index,
                  conn->slot, conn->key.flow_id, (unsigned long long)conn->key.session_id);
}

/* The host may reuse the flow's memory once this succeeds, so every copy has
 * ended before the memory goes. Each step can be called again. */
static doca_error_t release_conn(struct dmesh_conn *conn)
{
    doca_error_t result = dmesh_reverse_close(conn);

    if (result == DOCA_SUCCESS)
        result = dmesh_forward_close(conn);
    if (result == DOCA_SUCCESS)
        result = dmesh_forward_conn_destroy(conn);
    if (result == DOCA_SUCCESS)
        result = dmesh_import_destroy(&conn->ring);
    if (result == DOCA_SUCCESS)
        result = dmesh_import_destroy(&conn->send_memory);
    if (result == DOCA_SUCCESS)
        result = dmesh_import_destroy(&conn->window);
    return result;
}

static int32_t close_errno(doca_error_t result)
{
    switch (result) {
    case DOCA_ERROR_TIME_OUT:
        return ETIMEDOUT;
    case DOCA_ERROR_IN_PROGRESS:
    case DOCA_ERROR_IN_USE:
        return EBUSY;
    default:
        return EIO;
    }
}

static void close_conn(struct dmesh_conn *conn)
{
    if (!conn->readers_detached)
        return;
    const doca_error_t result = release_conn(conn);
    if (result == DOCA_ERROR_AGAIN)
        return;
    if (result != DOCA_SUCCESS) {
        /* The flow keeps its slot. The host may close it again. */
        DOCA_LOG_ERR("Worker %u slot %u: flow %u could not be closed: %s", conn->worker->index,
                     conn->slot, conn->key.flow_id, doca_error_get_name(result));
        conn->state = DMESH_CONN_ERROR;
        if (conn->session_lost)
            conn->reply_pending = false;
        else
            set_reply(conn, DMESH_REPLY_CLOSE_FAILED, close_errno(result));
        return;
    }
    free(conn->request);
    conn->request = NULL;
    conn->state = DMESH_CONN_FREE;
    set_reply(conn, DMESH_REPLY_RETIRED, 0);
}

static void send_pending_reply(struct dmesh_conn *conn)
{
    if (!conn->reply_pending || !send_reply(conn->worker, &(struct dmesh_mailbox_message){
                                                              .type = conn->reply,
                                                              .status = conn->reply_status,
                                                              .slot = conn->slot,
                                                              .key = conn->key,
                                                          }))
        return;
    conn->reply_pending = false;
    if (conn->reply == DMESH_REPLY_RETIRED)
        conn->key = (struct dmesh_flow_key){0};
}

void dmesh_worker_advance(struct dmesh_worker *worker)
{
    for (uint32_t slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot) {
        struct dmesh_conn *conn = &worker->conns[slot];

        if (conn->state == DMESH_CONN_OPENING)
            open_conn(conn);
        else if (conn->state == DMESH_CONN_CLOSING)
            close_conn(conn);
        else if (conn->state == DMESH_CONN_RUNNING && atomic_load(&conn->forward.failed))
            dmesh_conn_fail(conn, EIO);
        else if (conn->state == DMESH_CONN_RUNNING)
            dmesh_reverse_send_end(conn);
        send_pending_reply(conn);
    }
    dmesh_forward_watch(worker);
}

uint32_t dmesh_worker_slots(void)
{
    return DMESH_MAX_CONNECTIONS;
}

enum dmesh_conn_state dmesh_conn_get_state(const struct dmesh_worker *worker, uint32_t slot)
{
    return worker->conns[slot].state;
}

struct dmesh_flow_key dmesh_conn_get_key(const struct dmesh_worker *worker, uint32_t slot)
{
    return worker->conns[slot].key;
}

const struct dmesh_flow_identity *dmesh_conn_get_identity(const struct dmesh_worker *worker,
                                                          uint32_t slot)
{
    return &worker->conns[slot].identity;
}

void dmesh_conn_readers_detached(struct dmesh_worker *worker, uint32_t slot)
{
    if (worker->conns[slot].state == DMESH_CONN_CLOSING)
        worker->conns[slot].readers_detached = true;
}

void dmesh_conn_report_counters(struct dmesh_worker *worker, uint32_t slot,
                                const struct dmesh_flow_counters *counters)
{
    const uint64_t *from = (const uint64_t *)counters;
    uint64_t *to = (uint64_t *)&worker->conns[slot].counters;

    for (size_t i = 0; i < sizeof(*counters) / sizeof(*from); ++i)
        __atomic_store_n(&to[i], from[i], __ATOMIC_RELAXED);
}

int dmesh_conn_get_origin(struct dmesh_worker *worker, uint32_t slot,
                          struct peer_flow_origin *origin)
{
    const struct dmesh_conn *conn = &worker->conns[slot];
    struct peer_local_registration registration;

    memset(origin, 0, sizeof(*origin));
    if (worker->authority == NULL)
        return 0;
    if (conn->state != DMESH_CONN_RUNNING ||
        !peer_authority_session(worker->authority, conn->key.session_id,
                                conn->key.session_epoch, &registration))
        return -ESTALE;
    origin->session_id = registration.session_id;
    origin->session_epoch = registration.session_epoch;
    origin->generation = registration.peer.generation;
    origin->channel_slot = registration.peer.slot;
    memcpy(origin->pod_uid, registration.identity.pod_uid, sizeof(origin->pod_uid));
    memcpy(origin->namespace_name, registration.identity.namespace_name,
           sizeof(origin->namespace_name));
    memcpy(origin->service_account, registration.identity.service_account,
           sizeof(origin->service_account));
    memcpy(origin->service_name, registration.identity.service_name,
           sizeof(origin->service_name));
    return 1;
}
