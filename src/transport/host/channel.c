#include "channel.h"

#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <doca_sync_event.h>

#include "comch_client.h"
#include "doca_util.h"
#include "registration_client.h"

DOCA_LOG_REGISTER(CHANNEL);

#ifndef CHANNEL_REPLY_MS
#define CHANNEL_REPLY_MS 15000 /* for each reply of the DPU */
#endif
/* The Comch client gets no event when the DPU's process exits; only a send to
 * it fails. So a session that sent nothing for this long sends a PING. */
#define KEEPALIVE_MS     1000
#define WAKE_START_LIMIT 100000 /* progress calls until a sync event runs */

#define PAGE_BYTES         4096u
#define RING_STRIDE        ((sizeof(struct dmesh_forward_ring) + PAGE_BYTES - 1) & ~(PAGE_BYTES - 1ul))
#define FLOW_REGION_ACCESS (DOCA_ACCESS_FLAG_PCI_READ_WRITE | DOCA_ACCESS_FLAG_LOCAL_READ_WRITE)

/* A flow id's wake: a sync event over the id's word of the session page. A
 * wait task on the word's current value completes, and raises the engine's fd,
 * once the DPU's reverse DPA thread stored a new value with a batch. */
struct flow_wake {
    struct doca_pe *engine;
    struct doca_sync_event *event;
    uint64_t *word;
    bool is_waiting;
};

struct channel_flow {
    /* The caller serializes these with the flow's calls. */
    struct dmesh_forward_ring *ring;
    volatile uint32_t *ring_tail; /* in the session page */
    uint64_t posted;
    volatile struct dmesh_batch_descriptor *batches;
    volatile struct dmesh_window_cursor *cursor;
    uint64_t next_sequence;
    struct flow_wake wake;

    /* Control state, under session_lock. The flow's calls on the data path
     * read error, is_closed and has_request_notice without it. */
    uint32_t id;
    uint32_t generation; /* of the id's current or last flow */
    bool is_in_use;
    bool open_sent;
    bool is_ready;
    bool close_sent;
    bool is_closed;    /* the DPU answered CLOSED: no DMA of the flow is left */
    bool is_abandoned; /* a failed open that waits for CLOSED, with no owner */
    bool has_request_notice;
    bool has_prepare;
    bool has_scale;
    int error;
    int close_error;
    uint32_t scale_count;
    uint32_t scale_token;
    uint64_t open_deadline_ms;
    uint64_t close_deadline_ms;
} __attribute__((aligned(64)));

struct channel {
    struct doca_dev *device;
    struct dmesh_region send_memory;
    struct dmesh_region windows;
    struct dmesh_region rings;
    struct dmesh_region session_page;
    int session_error; /* sticky; set by fail_session */

    /* Covers everything below, and every use of the Comch client. Its message
     * callback runs under it and changes control state only. On a cache line of
     * its own: every flow's poll reads the fields above without the lock. */
    pthread_mutex_t session_lock __attribute__((aligned(64)));
    struct dmesh_comch_client comch;
    struct dmesh_registration_client registration;
    uint8_t registration_nonce[DMESH_SESSION_NONCE_SIZE];
    bool is_challenged;           /* the DPU demands a registration ... */
    bool is_registration_pending; /* ... that it did not get yet */
    bool is_open;                 /* HELLO_ACK arrived */
    bool is_listen_answered;
    int listen_error;
    uint64_t last_send_ms;
    uint32_t news;
    unsigned waiting_backend_requests; /* entries of backend_requests in either state */
    unsigned rejected_backend_requests;
    struct {
        uint32_t token; /* the worker's latest request */
        enum { REQUEST_NONE = 0, REQUEST_WAITS, REQUEST_REJECTED } state;
        int error;
    } backend_requests[DMESH_SESSION_MAX_WORKERS];

    struct channel_flow flows[DMESH_MAX_FLOWS];
};

static struct channel_flow *flow_of(struct channel *channel, uint32_t flow_id)
{
    return &channel->flows[flow_id - 1];
}

static int fail(int error)
{
    errno = error;
    return -1;
}

static int errno_of(doca_error_t result)
{
    switch (result) {
    case DOCA_ERROR_NO_MEMORY:
        return ENOMEM;
    case DOCA_ERROR_INVALID_VALUE:
        return EINVAL;
    case DOCA_ERROR_AGAIN:
        return EAGAIN;
    case DOCA_ERROR_TIME_OUT:
        return ETIMEDOUT;
    case DOCA_ERROR_CONNECTION_ABORTED:
        return ECONNRESET;
    case DOCA_ERROR_NOT_FOUND:
        return ENODEV;
    default:
        return EIO;
    }
}

/* ===== Control messages. Every function here needs session_lock. ===== */

static int send_message(struct channel *channel, uint16_t type, uint32_t flow_id,
                        uint32_t generation, int status, const void *payload,
                        size_t payload_bytes)
{
    uint8_t frame[DMESH_SESSION_MAX_FRAME];
    size_t bytes = dmesh_session_encode(frame, sizeof(frame), type, flow_id, generation, status,
                                        payload, payload_bytes);

    if (bytes == 0)
        return fail(EINVAL);
    doca_error_t result = dmesh_comch_client_send(&channel->comch, frame, bytes);
    if (result != DOCA_SUCCESS)
        return fail(errno_of(result));
    channel->last_send_ms = dmesh_monotonic_ms();
    return 0;
}

static int send_flow_message(struct channel *channel, const struct channel_flow *flow,
                             uint16_t type, const void *payload, size_t payload_bytes)
{
    return send_message(channel, type, flow->id, flow->generation, 0, payload, payload_bytes);
}

/* The session cannot recover: every flow is broken with it. */
static void fail_session(struct channel *channel, int error)
{
    if (channel->session_error == 0)
        __atomic_store_n(&channel->session_error, error, __ATOMIC_RELEASE);
}

/* The registration itself has to wait until the callback returned. */
static void receive_challenge(struct channel *channel, const uint8_t *nonce)
{
    if (channel->is_open || channel->is_challenged) {
        if (memcmp(channel->registration_nonce, nonce, DMESH_SESSION_NONCE_SIZE) != 0)
            fail_session(channel, EPROTO);
        return;
    }
    memcpy(channel->registration_nonce, nonce, DMESH_SESSION_NONCE_SIZE);
    channel->is_challenged = true;
    channel->is_registration_pending = true;
}

static void receive_backend_request(struct channel *channel, uint32_t worker, uint32_t token)
{
    if (worker >= DMESH_SESSION_MAX_WORKERS) {
        fail_session(channel, EPROTO);
        return;
    }
    if (token <= channel->backend_requests[worker].token)
        return; /* repeated */
    if (channel->backend_requests[worker].state == REQUEST_WAITS)
        --channel->waiting_backend_requests;
    if (channel->backend_requests[worker].state == REQUEST_REJECTED)
        --channel->rejected_backend_requests;
    channel->backend_requests[worker].token = token;
    channel->backend_requests[worker].state = REQUEST_WAITS;
    ++channel->waiting_backend_requests;
}

static void receive_flow_message(struct channel *channel, struct channel_flow *flow,
                                 const struct dmesh_session_header *header,
                                 const uint8_t *payload)
{
    switch (header->type) {
    case DMESH_SESSION_READY:
        flow->is_ready = true;
        return;
    case DMESH_SESSION_CLOSED:
        if (header->status != 0)
            flow->close_error = header->status;
        else
            __atomic_store_n(&flow->is_closed, true, __ATOMIC_RELEASE);
        break;
    case DMESH_SESSION_ERROR:
        __atomic_store_n(&flow->error, header->status, __ATOMIC_RELEASE);
        if (flow->close_sent)
            flow->close_error = header->status;
        break;
    case DMESH_SESSION_PREPARE:
        flow->has_prepare = true;
        __atomic_store_n(&flow->has_request_notice, true, __ATOMIC_RELEASE);
        break;
    case DMESH_SESSION_SCALE:
        if (dmesh_session_get_u32(payload) == 0)
            break;
        flow->scale_count = dmesh_session_get_u32(payload);
        flow->scale_token = dmesh_session_get_u32(payload + 4);
        flow->has_scale = true;
        __atomic_store_n(&flow->has_request_notice, true, __ATOMIC_RELEASE);
        break;
    default:
        __atomic_store_n(&flow->error, EPROTO, __ATOMIC_RELEASE);
        return;
    }
    __atomic_fetch_or(&channel->news, UINT32_C(1) << (flow->id - 1), __ATOMIC_RELEASE);
}

/* The Comch client's message callback. */
static void receive_message(void *owner, const uint8_t *message, size_t bytes)
{
    struct channel *channel = owner;
    struct dmesh_session_header header;
    const uint8_t *payload;

    if (dmesh_session_decode(message, bytes, &header, &payload) != 0) {
        fail_session(channel, EPROTO);
        return;
    }
    if (header.flow_id != 0) {
        struct channel_flow *flow = flow_of(channel, header.flow_id);

        /* A late reply to an earlier flow of this id has its generation. */
        if (flow->is_in_use && flow->generation == header.generation)
            receive_flow_message(channel, flow, &header, payload);
        return;
    }
    switch (header.type) {
    case DMESH_SESSION_REG_CHALLENGE:
        receive_challenge(channel, payload);
        break;
    case DMESH_SESSION_HELLO_ACK:
        channel->is_open = header.status == 0;
        if (header.status != 0)
            fail_session(channel, header.status);
        break;
    case DMESH_SESSION_LISTEN_ACK:
        channel->is_listen_answered = true;
        channel->listen_error = header.status;
        break;
    case DMESH_SESSION_BACKEND_REQUEST:
        receive_backend_request(channel, dmesh_session_get_u32(payload), header.generation);
        break;
    default:
        fail_session(channel, EPROTO);
        break;
    }
}

static void progress_registration(struct channel *channel)
{
    struct dmesh_registration_client *registration = &channel->registration;

    if (registration->state == DMESH_REGISTRATION_IDLE) {
        int error = dmesh_registration_client_begin(registration, channel->registration_nonce);
        if (error != 0) {
            fail_session(channel, error);
            return;
        }
    }
    int done = dmesh_registration_client_progress(registration);
    if (done < 0)
        fail_session(channel, -done);
    else if (done > 0 &&
             send_message(channel, DMESH_SESSION_REG_ASSERTION, 0, 0, 0,
                          &registration->assertion, sizeof(registration->assertion)) == 0)
        channel->is_registration_pending = false;
}

/* A rejection that does not fit the send queue goes with a later call. */
static void send_backend_rejections(struct channel *channel)
{
    for (uint32_t worker = 0;
         channel->rejected_backend_requests != 0 && worker < DMESH_SESSION_MAX_WORKERS;
         ++worker) {
        uint8_t payload[4];

        if (channel->backend_requests[worker].state != REQUEST_REJECTED)
            continue;
        dmesh_session_put_u32(payload, worker);
        if (send_message(channel, DMESH_SESSION_BACKEND_REJECT, 0,
                         channel->backend_requests[worker].token,
                         channel->backend_requests[worker].error, payload,
                         sizeof(payload)) != 0)
            continue;
        channel->backend_requests[worker].state = REQUEST_NONE;
        --channel->rejected_backend_requests;
    }
}

static int progress_session(struct channel *channel)
{
    (void)doca_pe_progress(channel->comch.engine);
    if (channel->is_registration_pending && channel->session_error == 0)
        progress_registration(channel);
    send_backend_rejections(channel);
    if (channel->comch.is_disconnected)
        fail_session(channel, ECONNRESET);
    if (channel->session_error != 0)
        return fail(channel->session_error);
    if (channel->is_open && dmesh_monotonic_ms() - channel->last_send_ms >= KEEPALIVE_MS)
        (void)send_message(channel, DMESH_SESSION_PING, 0, 0, 0, NULL, 0);
    return 0;
}

/* What wait_for waits for: 1 when it is there, 0 when not yet, -1 with errno
 * when it will not come. */
typedef int reply_check(const struct channel *channel, const struct channel_flow *flow);

static int is_session_open(const struct channel *channel, const struct channel_flow *flow)
{
    (void)flow;
    return channel->is_open;
}

static int is_listening(const struct channel *channel, const struct channel_flow *flow)
{
    (void)flow;
    if (channel->is_listen_answered && channel->listen_error != 0)
        return fail(channel->listen_error);
    return channel->is_listen_answered;
}

static int is_flow_open(const struct channel *channel, const struct channel_flow *flow)
{
    if (channel->session_error != 0)
        return fail(channel->session_error);
    if (flow->error != 0)
        return fail(flow->error);
    if (flow->is_closed)
        return fail(ECONNRESET);
    return flow->is_ready;
}

static int is_flow_closed(const struct channel *channel, const struct channel_flow *flow)
{
    if (flow->is_closed)
        return 1;
    if (flow->close_error != 0)
        return fail(flow->close_error);
    if (channel->session_error != 0)
        return fail(channel->session_error);
    return 0;
}

/* Progresses the session until the reply came. The lock is free during the
 * pauses, so other threads work on. */
static int wait_for(struct channel *channel, reply_check *check,
                    const struct channel_flow *flow)
{
    const struct timespec pause = {.tv_nsec = 10000};
    const uint64_t deadline_ms = dmesh_monotonic_ms() + CHANNEL_REPLY_MS;

    for (;;) {
        if (progress_session(channel) != 0)
            return -1;
        int result = check(channel, flow);
        if (result != 0)
            return result > 0 ? 0 : -1;
        if (dmesh_monotonic_ms() >= deadline_ms)
            return fail(ETIMEDOUT);
        pthread_mutex_unlock(&channel->session_lock);
        nanosleep(&pause, NULL);
        pthread_mutex_lock(&channel->session_lock);
    }
}

int channel_progress(struct channel *channel)
{
    pthread_mutex_lock(&channel->session_lock);
    int result = progress_session(channel);
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

uint32_t channel_take_news(struct channel *channel)
{
    return __atomic_exchange_n(&channel->news, 0, __ATOMIC_ACQUIRE);
}

static int engine_fd(const struct doca_pe *engine)
{
    doca_notification_handle_t handle;

    return doca_pe_get_notification_handle(engine, &handle) == DOCA_SUCCESS ? (int)handle : -1;
}

/* Every engine here runs in PROGRESS_ALL mode, where a new request also clears
 * the last notification. */
static int arm_engine(struct doca_pe *engine)
{
    doca_error_t result = doca_pe_request_notification(engine);

    return result == DOCA_SUCCESS ? 0 : fail(errno_of(result));
}

int channel_fd(struct channel *channel)
{
    return engine_fd(channel->comch.engine);
}

int channel_arm(struct channel *channel)
{
    pthread_mutex_lock(&channel->session_lock);
    int result = channel->session_error != 0 ? fail(channel->session_error)
                                             : arm_engine(channel->comch.engine);
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

/* ===== Server ===== */

int channel_listen(struct channel *channel, uint32_t ip, uint16_t port)
{
    uint8_t payload[8];

    dmesh_session_put_u32(payload, ip);
    dmesh_session_put_u32(payload + 4, port);
    pthread_mutex_lock(&channel->session_lock);
    channel->is_listen_answered = false;
    int result = send_message(channel, DMESH_SESSION_LISTEN, 0, 1, 0, payload, sizeof(payload));
    if (result == 0)
        result = wait_for(channel, is_listening, NULL);
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

bool channel_take_backend_request(struct channel *channel,
                                  struct channel_backend_request *request)
{
    bool is_found = false;

    pthread_mutex_lock(&channel->session_lock);
    if (channel->session_error == 0 && channel->waiting_backend_requests != 0) {
        uint32_t worker = 0;
        while (channel->backend_requests[worker].state != REQUEST_WAITS)
            ++worker;
        channel->backend_requests[worker].state = REQUEST_NONE;
        --channel->waiting_backend_requests;
        request->worker = worker;
        request->token = channel->backend_requests[worker].token;
        is_found = true;
    }
    pthread_mutex_unlock(&channel->session_lock);
    return is_found;
}

void channel_reject_backend_request(struct channel *channel,
                                    const struct channel_backend_request *request, int error)
{
    pthread_mutex_lock(&channel->session_lock);
    if (channel->backend_requests[request->worker].token == request->token) {
        channel->backend_requests[request->worker].state = REQUEST_REJECTED;
        channel->backend_requests[request->worker].error = error;
        ++channel->rejected_backend_requests;
    }
    pthread_mutex_unlock(&channel->session_lock);
}

/* ===== Opening and closing a flow ===== */

static int export_region(const struct channel *channel, const struct dmesh_region *region,
                         uint8_t export[DMESH_SESSION_EXPORT_MAX], uint64_t *export_bytes)
{
    const void *descriptor;
    size_t bytes;
    doca_error_t result =
        doca_mmap_export_pci(region->mmap, channel->device, &descriptor, &bytes);

    if (result != DOCA_SUCCESS)
        return fail(errno_of(result));
    if (bytes == 0 || bytes > DMESH_SESSION_EXPORT_MAX)
        return fail(EMSGSIZE);
    memcpy(export, descriptor, bytes);
    *export_bytes = bytes;
    return 0;
}

/* Takes the id for a new flow, whose messages are then told from those of the
 * id's earlier flows by the generation. Needs session_lock. */
static int claim_flow(struct channel *channel, struct channel_flow *flow)
{
    if (channel->session_error != 0)
        return fail(channel->session_error);
    if (flow->is_in_use)
        return fail(EBUSY);
    if (flow->generation == UINT32_MAX)
        return fail(EOVERFLOW);
    ++flow->generation;
    flow->is_in_use = true;
    flow->open_sent = flow->is_ready = false;
    flow->close_sent = flow->is_closed = flow->is_abandoned = false;
    flow->has_request_notice = flow->has_prepare = flow->has_scale = false;
    flow->error = flow->close_error = 0;
    return 0;
}

/* Empties the id's ring and window. Its last flow is closed, so the DPU uses
 * neither. */
static void reset_flow_memory(struct channel *channel, struct channel_flow *flow)
{
    const size_t index = flow->id - 1;
    uint8_t *window = channel_windows(channel) + index * DMESH_WINDOW_BYTES;

    flow->ring =
        (struct dmesh_forward_ring *)((uint8_t *)channel->rings.base + index * RING_STRIDE);
    memset(flow->ring, 0, sizeof(*flow->ring));
    flow->ring_tail = (volatile uint32_t *)channel->session_page.base + index;
    *flow->ring_tail = 0;
    flow->posted = 0;

    memset(window, 0, DMESH_WINDOW_DATA_OFFSET);
    flow->batches = (volatile struct dmesh_batch_descriptor *)window;
    flow->cursor = (volatile struct dmesh_window_cursor *)(window + DMESH_WINDOW_CURSOR_OFFSET);
    flow->cursor->magic = DMESH_WINDOW_CURSOR_MAGIC;
    flow->next_sequence = 1;
}

/* Sends OPEN, or BACKEND_OPEN for a request. Needs session_lock. */
static int send_open(struct channel *channel, struct channel_flow *flow,
                     const struct dmesh_flow_identity *identity,
                     const struct channel_backend_request *request)
{
    struct {
        uint8_t worker[4], token[4]; /* BACKEND_OPEN only */
        struct dmesh_open_message open;
    } payload;
    struct dmesh_open_message *open = &payload.open;

    _Static_assert(offsetof(__typeof__(payload), open) == 8, "the two words precede OPEN");
    memset(&payload, 0, sizeof(payload));
    open->type = DMESH_OPEN_MESSAGE_TYPE;
    open->flow = *identity;
    open->ring_address = (uintptr_t)flow->ring;
    open->ring_bytes = sizeof(*flow->ring);
    open->send_address = (uintptr_t)channel->send_memory.base;
    open->send_bytes = channel->send_memory.bytes;
    open->window_address = (uintptr_t)flow->batches;
    open->window_bytes = DMESH_WINDOW_BYTES;
    if (export_region(channel, &channel->rings, open->ring_export, &open->ring_export_bytes) !=
            0 ||
        export_region(channel, &channel->send_memory, open->send_export,
                      &open->send_export_bytes) != 0 ||
        export_region(channel, &channel->windows, open->window_export,
                      &open->window_export_bytes) != 0)
        return -1;

    int result;
    if (request != NULL) {
        dmesh_session_put_u32(payload.worker, request->worker);
        dmesh_session_put_u32(payload.token, request->token);
        result = send_flow_message(channel, flow, DMESH_SESSION_BACKEND_OPEN, &payload,
                                   sizeof(payload));
    } else {
        result = send_flow_message(channel, flow, DMESH_SESSION_OPEN, open, sizeof(*open));
    }
    if (result == 0) {
        flow->open_sent = true;
        flow->open_deadline_ms = dmesh_monotonic_ms() + CHANNEL_REPLY_MS;
    }
    return result;
}

static int open_flow(struct channel *channel, uint32_t flow_id,
                     const struct dmesh_flow_identity *identity,
                     const struct channel_backend_request *request, bool waits_for_ready)
{
    struct channel_flow *flow = flow_of(channel, flow_id);

    pthread_mutex_lock(&channel->session_lock);
    if (claim_flow(channel, flow) != 0) {
        pthread_mutex_unlock(&channel->session_lock);
        return -1;
    }
    reset_flow_memory(channel, flow);
    int result = send_open(channel, flow, identity, request);
    if (result == 0 && waits_for_ready)
        result = wait_for(channel, is_flow_open, flow);
    pthread_mutex_unlock(&channel->session_lock);
    if (result == 0)
        return 0;

    /* The DPU may still complete the OPEN: without its CLOSED the id and the
     * memory stay taken (channel_flow_is_free). */
    int error = errno;
    if (channel_flow_close(channel, flow_id) != 0) {
        pthread_mutex_lock(&channel->session_lock);
        flow->is_abandoned = true;
        pthread_mutex_unlock(&channel->session_lock);
    }
    return fail(error);
}

int channel_flow_open(struct channel *channel, uint32_t flow_id,
                      const struct dmesh_flow_identity *identity)
{
    return open_flow(channel, flow_id, identity, NULL, true);
}

int channel_flow_open_start(struct channel *channel, uint32_t flow_id,
                            const struct dmesh_flow_identity *identity,
                            const struct channel_backend_request *request)
{
    return open_flow(channel, flow_id, identity, request, false);
}

int channel_flow_open_finish(struct channel *channel, uint32_t flow_id)
{
    const struct channel_flow *flow = flow_of(channel, flow_id);

    pthread_mutex_lock(&channel->session_lock);
    int is_open = is_flow_open(channel, flow);
    if (is_open == 0 && dmesh_monotonic_ms() >= flow->open_deadline_ms)
        is_open = fail(ETIMEDOUT);
    pthread_mutex_unlock(&channel->session_lock);
    return is_open < 0 ? -1 : !is_open;
}

/* Sends CLOSE unless it is sent or there is nothing to close. Needs
 * session_lock. */
static int send_close(struct channel *channel, struct channel_flow *flow)
{
    if (!flow->open_sent || flow->is_closed || flow->close_sent)
        return 0;
    flow->close_error = 0;
    if (send_flow_message(channel, flow, DMESH_SESSION_CLOSE, NULL, 0) != 0)
        return -1;
    flow->close_sent = true;
    flow->close_deadline_ms = dmesh_monotonic_ms() + CHANNEL_REPLY_MS;
    return 0;
}

int channel_flow_close(struct channel *channel, uint32_t flow_id)
{
    struct channel_flow *flow = flow_of(channel, flow_id);

    pthread_mutex_lock(&channel->session_lock);
    if (flow->close_error != 0)
        flow->close_sent = false; /* a close that failed is asked for again */
    int result = send_close(channel, flow);
    if (result == 0 && flow->close_sent && !flow->is_closed)
        result = wait_for(channel, is_flow_closed, flow);
    if (result == 0)
        flow->is_in_use = false;
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

int channel_flow_close_start(struct channel *channel, uint32_t flow_id)
{
    pthread_mutex_lock(&channel->session_lock);
    int result = send_close(channel, flow_of(channel, flow_id));
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

int channel_flow_close_finish(struct channel *channel, uint32_t flow_id)
{
    struct channel_flow *flow = flow_of(channel, flow_id);

    pthread_mutex_lock(&channel->session_lock);
    int is_closed = flow->close_sent ? is_flow_closed(channel, flow) : 1;
    if (is_closed == 0 && dmesh_monotonic_ms() >= flow->close_deadline_ms)
        is_closed = fail(ETIMEDOUT);
    if (is_closed > 0)
        flow->is_in_use = false;
    pthread_mutex_unlock(&channel->session_lock);
    return is_closed < 0 ? -1 : !is_closed;
}

bool channel_flow_is_free(struct channel *channel, uint32_t flow_id)
{
    struct channel_flow *flow = flow_of(channel, flow_id);

    pthread_mutex_lock(&channel->session_lock);
    if (flow->is_in_use && flow->is_abandoned) {
        (void)send_close(channel, flow); /* if the send queue refused it before */
        flow->is_in_use = !flow->is_closed;
    }
    bool is_free = !flow->is_in_use;
    pthread_mutex_unlock(&channel->session_lock);
    return is_free;
}

int channel_flow_shutdown(struct channel *channel, uint32_t flow_id)
{
    struct channel_flow *flow = flow_of(channel, flow_id);
    uint8_t posted[8];

    dmesh_session_put_u64(posted, flow->posted);
    pthread_mutex_lock(&channel->session_lock);
    int result =
        send_flow_message(channel, flow, DMESH_SESSION_SHUTDOWN, posted, sizeof(posted));
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

/* ===== Flow state and data. No lock but the caller's. ===== */

/* The errno of a broken flow, or 0. */
static int flow_error(const struct channel *channel, const struct channel_flow *flow)
{
    int error = __atomic_load_n(&channel->session_error, __ATOMIC_ACQUIRE);

    if (__atomic_load_n(&flow->ring->control.error, __ATOMIC_ACQUIRE) != 0)
        return EIO;
    return error != 0 ? error : __atomic_load_n(&flow->error, __ATOMIC_ACQUIRE);
}

/* The next batch's descriptor, or NULL when the DPU did not store it yet. The
 * sequence is stored last, after the offset and the length. */
static const volatile struct dmesh_batch_descriptor *landed_batch(
    const struct channel_flow *flow)
{
    const volatile struct dmesh_batch_descriptor *batch =
        &flow->batches[flow->next_sequence % DMESH_WINDOW_BATCHES];

    return __atomic_load_n(&batch->sequence, __ATOMIC_ACQUIRE) == flow->next_sequence ? batch
                                                                                      : NULL;
}

int channel_flow_status(struct channel *channel, uint32_t flow_id)
{
    const struct channel_flow *flow = flow_of(channel, flow_id);
    int error = flow_error(channel, flow);

    return error != 0 ? fail(error) : __atomic_load_n(&flow->is_closed, __ATOMIC_ACQUIRE);
}

bool channel_flow_is_idle(struct channel *channel, uint32_t flow_id)
{
    const struct channel_flow *flow = flow_of(channel, flow_id);

    return landed_batch(flow) == NULL && flow_error(channel, flow) == 0 &&
           !__atomic_load_n(&flow->is_closed, __ATOMIC_ACQUIRE) &&
           !__atomic_load_n(&flow->has_request_notice, __ATOMIC_ACQUIRE);
}

uint64_t channel_flow_post(struct channel *channel, uint32_t flow_id, uint32_t offset,
                           uint32_t bytes)
{
    struct channel_flow *flow = flow_of(channel, flow_id);
    struct dmesh_forward_descriptor *descriptor =
        &flow->ring->descriptors[flow->posted % DMESH_FORWARD_RING_SIZE];

    descriptor->address = (uintptr_t)channel->send_memory.base + offset;
    descriptor->bytes = bytes;
    ++flow->posted;
    /* The descriptor before the tail that announces it, and the ring's own
     * tail before the session page's, which only says where to look. */
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
    flow->ring->control.producer_tail = flow->posted;
    __atomic_store_n(flow->ring_tail, (uint32_t)flow->posted, __ATOMIC_RELEASE);
    return flow->posted;
}

uint64_t channel_flow_completed(struct channel *channel, uint32_t flow_id)
{
    return __atomic_load_n(&flow_of(channel, flow_id)->ring->control.consumer_head,
                           __ATOMIC_ACQUIRE);
}

int channel_flow_next_batch(struct channel *channel, uint32_t flow_id,
                            struct channel_batch *batch)
{
    struct channel_flow *flow = flow_of(channel, flow_id);
    const volatile struct dmesh_batch_descriptor *landed = landed_batch(flow);

    if (landed == NULL)
        return 0;
    *batch = (struct channel_batch){flow->next_sequence, landed->offset, landed->bytes};
    /* No bytes mean end of stream. A batch outside the data ring cannot be
     * read, and neither can what follows it. */
    if (batch->bytes == 0 || (uint64_t)batch->offset + batch->bytes > DMESH_WINDOW_DATA_BYTES)
        return -1;
    ++flow->next_sequence;
    return 1;
}

void channel_flow_release(struct channel *channel, uint32_t flow_id, uint64_t sequence,
                          uint64_t bytes)
{
    volatile struct dmesh_window_cursor *cursor = flow_of(channel, flow_id)->cursor;

    cursor->consumed_sequence = sequence;
    cursor->consumed_bytes = bytes;
}

/* ===== Requests of the DPU ===== */

bool channel_flow_take_request_notice(struct channel *channel, uint32_t flow_id)
{
    struct channel_flow *flow = flow_of(channel, flow_id);

    return __atomic_load_n(&flow->has_request_notice, __ATOMIC_ACQUIRE) &&
           __atomic_exchange_n(&flow->has_request_notice, false, __ATOMIC_ACQ_REL);
}

bool channel_flow_take_request(struct channel *channel, uint32_t flow_id,
                               struct channel_flow_request *request)
{
    struct channel_flow *flow = flow_of(channel, flow_id);
    bool is_found = true;

    pthread_mutex_lock(&channel->session_lock);
    if (flow->has_prepare) {
        flow->has_prepare = false;
        *request = (struct channel_flow_request){.type = DMESH_SESSION_PREPARE};
    } else if (flow->has_scale) {
        flow->has_scale = false;
        *request = (struct channel_flow_request){DMESH_SESSION_SCALE, flow->scale_count,
                                                 flow->scale_token};
    } else {
        is_found = false;
    }
    pthread_mutex_unlock(&channel->session_lock);
    return is_found;
}

int channel_flow_spare_ready(struct channel *channel, uint32_t flow_id)
{
    pthread_mutex_lock(&channel->session_lock);
    int result = send_flow_message(channel, flow_of(channel, flow_id),
                                   DMESH_SESSION_SPARE_READY, NULL, 0);
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

int channel_flow_scale_ack(struct channel *channel, uint32_t flow_id, uint32_t token,
                           uint32_t applied)
{
    uint8_t payload[8];

    if (token == 0)
        return fail(EINVAL);
    dmesh_session_put_u32(payload, token);
    dmesh_session_put_u32(payload + 4, applied);
    pthread_mutex_lock(&channel->session_lock);
    int result = send_flow_message(channel, flow_of(channel, flow_id), DMESH_SESSION_SCALE_ACK,
                                   payload, sizeof(payload));
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

/* ===== Flow wake ===== */

/* The wait's completion, also when a stop flushes it. */
static void wait_ended(struct doca_sync_event_task_wait_neq *task, union doca_data task_data,
                       union doca_data context_data)
{
    struct flow_wake *wake = task_data.ptr;

    (void)context_data;
    wake->is_waiting = false;
    doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
}

static doca_error_t start_wake(struct channel *channel, struct channel_flow *flow)
{
    struct flow_wake *wake = &flow->wake;
    struct doca_ctx *context;
    enum doca_ctx_states state = DOCA_CTX_STATE_STARTING;

    wake->word =
        (uint64_t *)((uint8_t *)channel->session_page.base + DMESH_WAKE_WORD_OFFSET(flow->id));
    DOCA_TRY(doca_pe_create(&wake->engine), "create flow wake engine");
    DOCA_TRY(doca_pe_set_event_mode(wake->engine, DOCA_PE_EVENT_MODE_PROGRESS_ALL),
             "set flow wake event mode");
    DOCA_TRY(doca_sync_event_create(&wake->event), "create flow wake event");
    DOCA_TRY(doca_sync_event_add_publisher_location_remote_pci(wake->event),
             "add flow wake publisher");
    DOCA_TRY(doca_sync_event_add_subscriber_location_cpu(wake->event, channel->device),
             "add flow wake subscriber");
    DOCA_TRY(doca_sync_event_set_addr(wake->event, wake->word), "set flow wake address");
    context = doca_sync_event_as_ctx(wake->event);
    DOCA_TRY(doca_pe_connect_ctx(wake->engine, context), "connect flow wake engine");
    DOCA_TRY(doca_sync_event_task_wait_neq_set_conf(wake->event, wait_ended, wait_ended, 2),
             "configure flow wake wait");
    doca_error_t result = doca_ctx_start(context);
    if (result != DOCA_ERROR_IN_PROGRESS)
        DOCA_TRY(result, "start flow wake event");
    for (int i = 0; i < WAKE_START_LIMIT; ++i) {
        DOCA_TRY(doca_ctx_get_state(context, &state), "get flow wake state");
        if (state == DOCA_CTX_STATE_RUNNING)
            return DOCA_SUCCESS;
        (void)doca_pe_progress(wake->engine);
    }
    return DOCA_ERROR_TIME_OUT;
}

static doca_error_t stop_wake(struct flow_wake *wake)
{
    if (wake->event != NULL) {
        DOCA_TRY(dmesh_context_stop(doca_sync_event_as_ctx(wake->event), wake->engine),
                 "stop flow wake event");
        DOCA_TRY(doca_sync_event_destroy(wake->event), "destroy flow wake event");
        wake->event = NULL;
    }
    if (wake->engine != NULL)
        DOCA_TRY(doca_pe_destroy(wake->engine), "destroy flow wake engine");
    wake->engine = NULL;
    return DOCA_SUCCESS;
}

static int stop_wakes(struct channel *channel)
{
    int result = 0;

    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id)
        if (stop_wake(&flow_of(channel, id)->wake) != DOCA_SUCCESS)
            result = fail(EIO);
    return result;
}

static int start_wakes(struct channel *channel)
{
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id) {
        doca_error_t result = start_wake(channel, flow_of(channel, id));

        if (result != DOCA_SUCCESS)
            return fail(errno_of(result));
    }
    return 0;
}

int channel_flow_fd(struct channel *channel, uint32_t flow_id)
{
    return engine_fd(flow_of(channel, flow_id)->wake.engine);
}

int channel_flow_arm(struct channel *channel, uint32_t flow_id)
{
    struct flow_wake *wake = &flow_of(channel, flow_id)->wake;

    if (!wake->is_waiting) {
        struct doca_sync_event_task_wait_neq *wait;
        uint64_t current = __atomic_load_n(wake->word, __ATOMIC_ACQUIRE);
        doca_error_t result = doca_sync_event_task_wait_neq_alloc_init(
            wake->event, current, UINT64_MAX, (union doca_data){.ptr = wake}, &wait);

        if (result != DOCA_SUCCESS)
            return fail(errno_of(result));
        struct doca_task *task = doca_sync_event_task_wait_neq_as_doca_task(wait);
        result = doca_task_submit(task);
        if (result != DOCA_SUCCESS) {
            doca_task_free(task);
            return fail(errno_of(result));
        }
        wake->is_waiting = true;
    }
    return arm_engine(wake->engine);
}

void channel_flow_progress(struct channel *channel, uint32_t flow_id)
{
    struct doca_pe *engine = flow_of(channel, flow_id)->wake.engine;

    for (int i = 0; i < 4 && doca_pe_progress(engine) != 0; ++i) {
    }
}

/* ===== The channel ===== */

static int create_region(struct channel *channel, size_t bytes, uint32_t access,
                         struct dmesh_region *region)
{
    doca_error_t result = dmesh_region_create(channel->device, bytes, access, region);

    return result == DOCA_SUCCESS ? 0 : fail(errno_of(result));
}

static int open_device(struct channel *channel, const struct channel_config *config)
{
    static bool is_logging;
    doca_error_t result;

    if (!is_logging)
        (void)doca_log_backend_create_standard();
    is_logging = true;
    if (config->ibdev_name != NULL)
        result = dmesh_device_open_by_ibdev(config->ibdev_name, &channel->device);
    else
        result = dmesh_device_open_by_pci(config->pci_address, &channel->device);
    return result == DOCA_SUCCESS ? 0 : fail(errno_of(result));
}

/* Tells the DPU where the session page is. */
static int send_session_page(struct channel *channel)
{
    uint8_t export[DMESH_SESSION_EXPORT_MAX];
    uint64_t bytes;

    if (export_region(channel, &channel->session_page, export, &bytes) != 0)
        return -1;
    return send_message(channel, DMESH_SESSION_TAILS, 0, 0, 0, export, bytes);
}

/* Connects, and has the session page and every flow id's wake in place before
 * the first flow opens. */
static int open_session(struct channel *channel, const char *server_name)
{
    int result = -1;

    channel->comch.on_message = receive_message;
    channel->comch.owner = channel;
    pthread_mutex_lock(&channel->session_lock);
    doca_error_t connected =
        dmesh_comch_client_connect(&channel->comch, channel->device, server_name);
    if (connected != DOCA_SUCCESS)
        errno = errno_of(connected);
    else if (send_message(channel, DMESH_SESSION_HELLO, 0, 0, 0, NULL, 0) == 0 &&
             wait_for(channel, is_session_open, NULL) == 0 &&
             create_region(channel, DMESH_SESSION_PAGE_BYTES, DOCA_ACCESS_FLAG_PCI_READ_WRITE,
                           &channel->session_page) == 0 &&
             send_session_page(channel) == 0)
        result = start_wakes(channel);
    pthread_mutex_unlock(&channel->session_lock);
    return result;
}

static struct channel *allocate_channel(void)
{
    struct channel *channel = aligned_alloc(_Alignof(struct channel), sizeof(*channel));

    if (channel == NULL)
        return NULL;
    memset(channel, 0, sizeof(*channel));
    pthread_mutex_init(&channel->session_lock, NULL);
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id)
        flow_of(channel, id)->id = id;
    return channel;
}

int channel_open(const struct channel_config *config, struct channel **out)
{
    struct channel *channel = allocate_channel();

    if (channel == NULL)
        return fail(ENOMEM);
    if (open_device(channel, config) == 0 && open_session(channel, config->server_name) == 0 &&
        create_region(channel, config->send_bytes, FLOW_REGION_ACCESS, &channel->send_memory) ==
            0 &&
        create_region(channel, DMESH_MAX_FLOWS * (size_t)DMESH_WINDOW_BYTES, FLOW_REGION_ACCESS,
                      &channel->windows) == 0 &&
        create_region(channel, DMESH_MAX_FLOWS * RING_STRIDE, FLOW_REGION_ACCESS,
                      &channel->rings) == 0) {
        *out = channel;
        return 0;
    }
    int error = errno;
    (void)channel_close(channel);
    return fail(error);
}

int channel_close(struct channel *channel)
{
    for (uint32_t id = 1; id <= DMESH_MAX_FLOWS; ++id)
        if (flow_of(channel, id)->is_in_use && channel_flow_close(channel, id) != 0)
            return -1;
    if (stop_wakes(channel) != 0)
        return -1;
    if (dmesh_comch_client_close(&channel->comch) != DOCA_SUCCESS)
        return fail(EIO);
    dmesh_registration_client_close(&channel->registration);
    (void)dmesh_region_destroy(&channel->rings);
    (void)dmesh_region_destroy(&channel->windows);
    (void)dmesh_region_destroy(&channel->send_memory);
    (void)dmesh_region_destroy(&channel->session_page);
    if (channel->device != NULL)
        (void)doca_dev_close(channel->device);
    pthread_mutex_destroy(&channel->session_lock);
    free(channel);
    return 0;
}

uint8_t *channel_send_memory(const struct channel *channel)
{
    return channel->send_memory.base;
}

uint8_t *channel_windows(const struct channel *channel)
{
    return channel->windows.base;
}
