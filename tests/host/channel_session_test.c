/* Exercise the production host session and flow lifecycle with a fake Comch
 * peer. DOCA data-path branches link against the SDK but must not execute. */
#include <assert.h>
#include <stdio.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include "src/transport/host/channel.c"

static struct dmesh_comch_client *mock_control;
static int control_connected;
static unsigned client_creates, client_destroys;
static unsigned opens, closes;
static unsigned shared_progress_calls;
static int next_close_status;
/* A slow DPU: OPEN or CLOSE gets no answer; a refused CLOSE is not queued. */
static int silent_open, silent_close, refuse_close;
static uint8_t pending[DMESH_SESSION_MAX_FRAME];
static size_t pending_len;
/* Control wake: the control PE notification. */
static unsigned pings_seen, notify_requests, notify_clears;
/* The session's tail table: allocated once, exported once per session. */
static unsigned tails_allocs, tails_seen;
static char fake_page_mmap, fake_export[40];
static unsigned page_mmaps_live;
static doca_error_t send_result = DOCA_SUCCESS;
static int control_notify_fd = -1;
static struct channel *under_test;

/* Flow wakes: every slot's PE and sync event, running at once (the flow wake
 * test models their states). */
#define FLOW_OBJS (DMESH_MAX_FLOWS + 1)
static char fake_flow_pes[FLOW_OBJS], fake_events[FLOW_OBJS];
static unsigned flow_pes_live, events_live, next_flow_pe, next_event;
static int event_stopped[FLOW_OBJS];
static int is_flow_pe(const void *p)
{
    return (const char *)p >= fake_flow_pes && (const char *)p < fake_flow_pes + FLOW_OBJS;
}
static int is_event(const void *p)
{
    return (const char *)p >= fake_events && (const char *)p < fake_events + FLOW_OBJS;
}
doca_error_t doca_pe_create(struct doca_pe **pe)
{
    *pe = (struct doca_pe *)&fake_flow_pes[next_flow_pe++ % FLOW_OBJS];
    ++flow_pes_live;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_set_event_mode(struct doca_pe *pe, enum doca_pe_event_mode mode)
{
    assert(is_flow_pe(pe) && mode == DOCA_PE_EVENT_MODE_PROGRESS_ALL);
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_create(struct doca_sync_event **event)
{
    unsigned i = next_event++ % FLOW_OBJS;
    event_stopped[i] = 0;
    *event = (struct doca_sync_event *)&fake_events[i];
    ++events_live;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_add_publisher_location_remote_pci(struct doca_sync_event *event)
{
    assert(is_event(event));
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_add_subscriber_location_cpu(struct doca_sync_event *event,
                                                         struct doca_dev *dev)
{
    (void)dev;
    assert(is_event(event));
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_set_addr(struct doca_sync_event *event, uint64_t *addr)
{
    assert(is_event(event));
    const uint8_t *page = under_test->session_page.base;
    assert((uint8_t *)addr >= page + DMESH_WAKE_WORD_OFFSET(1) &&
           (uint8_t *)addr < page + DMESH_SESSION_PAGE_BYTES);
    return DOCA_SUCCESS;
}
struct doca_ctx *doca_sync_event_as_ctx(struct doca_sync_event *event)
{
    return (struct doca_ctx *)event;
}
doca_error_t doca_pe_connect_ctx(struct doca_pe *pe, struct doca_ctx *ctx)
{
    assert(is_flow_pe(pe) && is_event(ctx));
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_task_wait_neq_set_conf(
    struct doca_sync_event *event, doca_sync_event_task_wait_neq_completion_cb_t done,
    doca_sync_event_task_wait_neq_completion_cb_t failed, uint32_t n)
{
    (void)done;
    (void)failed;
    (void)n;
    assert(is_event(event));
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_start(struct doca_ctx *ctx)
{
    assert(is_event(ctx));
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_destroy(struct doca_sync_event *event)
{
    assert(is_event(event) && event_stopped[(char *)event - fake_events]);
    --events_live;
    return DOCA_SUCCESS;
}

static void reply(uint16_t type, uint32_t id, uint32_t generation, int status)
{
    assert(pending_len == 0);
    pending_len =
        dmesh_session_encode(pending, sizeof(pending), type, id, generation, status, NULL, 0);
    assert(pending_len != 0);
}

/* What the DPU checks and uses of an OPEN: each flow's own ring and window
 * inside the exported regions. */
static struct dmesh_flow_identity identity = {.src_ip = 1,
                                              .dst_ip = 2,
                                              .src_port = 7,
                                              .dst_port = 80,
                                              .mode = DMESH_FLOW_CLIENT,
                                              .src_workload = "unit"};
static void check_open(uint32_t id, const struct dmesh_open_message *open)
{
    assert(open->type == DMESH_OPEN_MESSAGE_TYPE);
    assert(memcmp(&open->flow, &identity, sizeof(identity)) == 0);
    assert(open->ring_address == (uintptr_t)under_test->rings.base + (id - 1) * RING_STRIDE);
    assert(open->ring_bytes == 65600);
    assert(open->send_address == (uintptr_t)under_test->send_memory.base &&
           open->send_bytes == under_test->send_memory.bytes);
    assert(open->window_address ==
           (uintptr_t)channel_windows(under_test) + (id - 1) * DMESH_WINDOW_BYTES);
    assert(open->window_bytes == DMESH_WINDOW_BYTES);
    assert(open->ring_export_bytes == sizeof(fake_export) &&
           open->send_export_bytes == sizeof(fake_export) &&
           open->window_export_bytes == sizeof(fake_export));
    assert(memcmp(open->ring_export, fake_export, sizeof(fake_export)) == 0);
}

doca_error_t dmesh_comch_client_connect(struct dmesh_comch_client *client,
                                        struct doca_dev *device, const char *server)
{
    (void)device;
    assert(strcmp(server, "unit-session") == 0);
    ++client_creates;
    mock_control = client;
    control_connected = 1;
    client->engine = (struct doca_pe *)client;
    return DOCA_SUCCESS;
}
doca_error_t dmesh_comch_client_close(struct dmesh_comch_client *client)
{
    assert(client == mock_control && control_connected);
    control_connected = 0;
    ++client_destroys;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_comch_client_send(struct dmesh_comch_client *client, const void *data,
                                     size_t len)
{
    struct dmesh_session_header h;
    const uint8_t *payload;
    assert(client == mock_control);
    assert(dmesh_session_decode(data, len, &h, &payload) == 0);
    if (send_result != DOCA_SUCCESS)
        return send_result;
    switch (h.type) {
    case DMESH_SESSION_HELLO:
        reply(DMESH_SESSION_HELLO_ACK, 0, 0, 0);
        break;
    case DMESH_SESSION_TAILS:
        assert(h.payload_len == sizeof(fake_export));
        assert(memcmp(payload, fake_export, sizeof(fake_export)) == 0);
        ++tails_seen;
        break;
    case DMESH_SESSION_PING:
        ++pings_seen;
        break;
    case DMESH_SESSION_LISTEN:
        assert(h.payload_len == 8);
        reply(DMESH_SESSION_LISTEN_ACK, 0, 1, 0);
        break;
    case DMESH_SESSION_BACKEND_REJECT:
        assert(h.status == ENOSPC && h.generation == 10);
        break;
    case DMESH_SESSION_OPEN:
        assert(h.payload_len == sizeof(struct dmesh_open_message));
        check_open(h.flow_id, (const struct dmesh_open_message *)payload);
        ++opens;
        if (!silent_open)
            reply(DMESH_SESSION_READY, h.flow_id, h.generation, 0);
        break;
    case DMESH_SESSION_BACKEND_OPEN:
        assert(h.payload_len == 8 + sizeof(struct dmesh_open_message));
        assert(dmesh_session_get_u32(payload) == 3 && dmesh_session_get_u32(payload + 4) == 11);
        check_open(h.flow_id, (const struct dmesh_open_message *)(payload + 8));
        ++opens;
        if (!silent_open)
            reply(DMESH_SESSION_READY, h.flow_id, h.generation, 0);
        break;
    case DMESH_SESSION_CLOSE:
        if (refuse_close)
            return DOCA_ERROR_AGAIN;
        assert(flow_of(under_test, h.flow_id)->is_in_use);
        ++closes;
        if (!silent_close)
            reply(DMESH_SESSION_CLOSED, h.flow_id, h.generation, next_close_status);
        next_close_status = 0;
        break;
    default:
        assert(!"unexpected host control message");
    }
    return DOCA_SUCCESS;
}

uint8_t doca_pe_progress(struct doca_pe *pe)
{
    if (is_flow_pe(pe))
        return 0;
    assert(pe == (struct doca_pe *)mock_control);
    ++shared_progress_calls;
    if (!pending_len)
        return 0;
    size_t len = pending_len;
    pending_len = 0;
    mock_control->on_message(mock_control->owner, pending, len);
    return 1;
}
doca_error_t doca_pe_request_notification(struct doca_pe *pe)
{
    if (is_flow_pe(pe))
        return DOCA_SUCCESS;
    assert(pe == (struct doca_pe *)mock_control);
    ++notify_requests;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_get_notification_handle(const struct doca_pe *pe,
                                             doca_notification_handle_t *handle)
{
    if (is_flow_pe(pe)) {
        *handle = (doca_notification_handle_t)-1;
        return DOCA_SUCCESS;
    }
    assert(pe == (const struct doca_pe *)mock_control && control_notify_fd >= 0);
    *handle = (doca_notification_handle_t)control_notify_fd;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_clear_notification(struct doca_pe *pe, doca_notification_handle_t handle)
{
    uint64_t v;
    assert(pe == (struct doca_pe *)mock_control && (int)handle == control_notify_fd);
    ++notify_clears;
    while (read(control_notify_fd, &v, sizeof(v)) > 0) {
    }
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_stop(struct doca_ctx *ctx)
{
    assert(is_event(ctx));
    event_stopped[(char *)ctx - fake_events] = 1;
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_get_state(const struct doca_ctx *ctx, enum doca_ctx_states *state)
{
    assert(is_event(ctx));
    *state = event_stopped[(const char *)ctx - fake_events] ? DOCA_CTX_STATE_IDLE
                                                            : DOCA_CTX_STATE_RUNNING;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_destroy(struct doca_pe *pe)
{
    assert(is_flow_pe(pe));
    --flow_pes_live;
    return DOCA_SUCCESS;
}

/* The session page is the only region the session registers here; the tests
 * give a channel its flow regions as plain memory (add_regions). */
doca_error_t doca_mmap_create(struct doca_mmap **mmap)
{
    *mmap = (struct doca_mmap *)&fake_page_mmap;
    ++tails_allocs;
    ++page_mmaps_live;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_add_dev(struct doca_mmap *mmap, struct doca_dev *dev)
{
    (void)mmap;
    (void)dev;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_set_permissions(struct doca_mmap *mmap, uint32_t access)
{
    (void)mmap;
    assert(access == DOCA_ACCESS_FLAG_PCI_READ_WRITE);
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_set_memrange(struct doca_mmap *mmap, void *addr, size_t len)
{
    (void)mmap;
    (void)addr;
    assert(len == DMESH_SESSION_PAGE_BYTES);
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_start(struct doca_mmap *mmap)
{
    (void)mmap;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_destroy(struct doca_mmap *mmap)
{
    assert(mmap == (struct doca_mmap *)&fake_page_mmap);
    --page_mmaps_live;
    return DOCA_SUCCESS;
}
doca_error_t doca_mmap_export_pci(struct doca_mmap *mmap, const struct doca_dev *dev,
                                  const void **desc, size_t *len)
{
    (void)mmap;
    (void)dev;
    *desc = fake_export;
    *len = sizeof(fake_export);
    return DOCA_SUCCESS;
}

/* A channel with an open session and plain memory for `flows` flows. */
static struct channel *open_channel(unsigned flows)
{
    struct channel *channel = under_test = allocate_channel();
    assert(channel && open_session(channel, "unit-session") == 0);
    channel->send_memory = (struct dmesh_region){.base = calloc(1, 8192), .bytes = 8192};
    channel->windows.base = calloc(flows, DMESH_WINDOW_BYTES);
    channel->rings.base = calloc(flows, RING_STRIDE);
    assert(channel->send_memory.base && channel->windows.base && channel->rings.base);
    return channel;
}
static void dispatch(struct channel *channel, uint16_t type, uint32_t id, uint32_t generation,
                     int status)
{
    uint8_t frame[DMESH_SESSION_MAX_FRAME];
    size_t len =
        dmesh_session_encode(frame, sizeof(frame), type, id, generation, status, NULL, 0);
    assert(len);
    pthread_mutex_lock(&channel->session_lock);
    receive_message(channel, frame, len);
    pthread_mutex_unlock(&channel->session_lock);
}

/* Receives raise their flow's fd: the control fd is armed for control
 * messages only, sends nothing and is not progressed (the caller's next drain
 * progresses it). */
static void test_control_wake(struct channel *channel)
{
    control_notify_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(control_notify_fd >= 0 && channel_fd(channel) == control_notify_fd);
    unsigned requests = notify_requests, progress = shared_progress_calls;
    assert(channel_arm(channel) == 0 && channel_arm(channel) == 0);
    assert(notify_requests == requests + 2 && shared_progress_calls == progress);

    /* A failed session cannot arm. */
    channel->session_error = ECONNRESET;
    assert(channel_arm(channel) == -1 && errno == ECONNRESET);
    channel->session_error = 0;
    close(control_notify_fd);
    control_notify_fd = -1;
}

static void test_checked_close(void)
{
    struct channel *channel = open_channel(2);

    /* Each flow's ring is its id's part of the region. A closed flow leaves
     * it there without closing a sibling; the id's next flow finds it empty. */
    struct channel_flow *a = flow_of(channel, 1), *b = flow_of(channel, 2);
    assert(channel_flow_open(channel, 1, &identity) == 0);
    assert(channel_flow_open(channel, 2, &identity) == 0);
    assert((void *)a->ring == channel->rings.base);
    assert((char *)b->ring == (char *)channel->rings.base + RING_STRIDE);
    assert(channel_flow_post(channel, 1, 128, 100) == 1);
    assert(a->ring->descriptors[0].address == (uintptr_t)channel->send_memory.base + 128 &&
           a->ring->descriptors[0].bytes == 100 && a->ring->control.producer_tail == 1 &&
           *a->ring_tail == 1);
    assert(channel_flow_completed(channel, 1) == 0);
    a->ring->control.consumer_head = 1;
    assert(channel_flow_completed(channel, 1) == 1);
    unsigned before_close = closes;
    assert(channel_flow_close(channel, 1) == 0);
    assert(!a->is_in_use && b->is_in_use && control_connected && closes == before_close + 1);
    assert(channel_flow_open(channel, 1, &identity) == 0);
    assert(a->ring->control.producer_tail == 0 && a->ring->control.consumer_head == 0 &&
           *a->ring_tail == 0);
    assert(channel_flow_completed(channel, 1) == 0);
    assert(channel_flow_close(channel, 1) == 0);
    /* The close of the channel closes the flow left. */
    before_close = closes;
    assert(channel_close(channel) == 0 && closes == before_close + 1);
}

/* Batches are read in order; one that ends the stream or leaves the data ring
 * is the last. */
static void test_receive(void)
{
    struct channel *channel = open_channel(1);
    struct channel_flow *flow = flow_of(channel, 1);
    struct channel_batch batch;
    assert(channel_flow_open(channel, 1, &identity) == 0);
    assert(flow->cursor->magic == DMESH_WINDOW_CURSOR_MAGIC &&
           flow->cursor->consumed_sequence == 0);
    assert(channel_flow_is_idle(channel, 1) &&
           channel_flow_next_batch(channel, 1, &batch) == 0);
    flow->batches[1].offset = 64;
    flow->batches[1].bytes = 200;
    flow->batches[1].sequence = 1;
    assert(!channel_flow_is_idle(channel, 1) &&
           channel_flow_next_batch(channel, 1, &batch) == 1);
    assert(batch.sequence == 1 && batch.offset == 64 && batch.bytes == 200);
    assert(channel_flow_is_idle(channel, 1) &&
           channel_flow_next_batch(channel, 1, &batch) == 0);
    channel_flow_release(channel, 1, 1, 200);
    assert(flow->cursor->consumed_sequence == 1 && flow->cursor->consumed_bytes == 200);
    flow->batches[2].offset = DMESH_WINDOW_DATA_BYTES - 100;
    flow->batches[2].bytes = 101;
    flow->batches[2].sequence = 2;
    assert(channel_flow_next_batch(channel, 1, &batch) == -1);
    flow->batches[2].bytes = 0;
    assert(channel_flow_next_batch(channel, 1, &batch) == -1);
    assert(channel_close(channel) == 0);
}

/* An OPEN the DPU answers only after the host stopped waiting: the
 * unconfirmed close keeps the id, which channel_flow_is_free releases for the
 * next open once CLOSED arrives. */
static void test_late_open(void)
{
    struct channel *channel = open_channel(1);
    struct channel_flow *flow = flow_of(channel, 1);

    silent_open = silent_close = 1;
    assert(channel_flow_open(channel, 1, &identity) == -1 && errno == ETIMEDOUT);
    assert(flow->is_in_use && flow->is_abandoned && flow->close_sent);
    assert(!channel_flow_is_free(channel, 1));
    assert(channel_flow_open(channel, 1, &identity) == -1 && errno == EBUSY);
    silent_open = silent_close = 0;
    dispatch(channel, DMESH_SESSION_READY, 1, flow->generation, 0);
    assert(!channel_flow_is_free(channel, 1));
    dispatch(channel, DMESH_SESSION_CLOSED, 1, flow->generation, 0);
    assert(channel_flow_is_free(channel, 1) && !flow->is_in_use);
    assert(channel_flow_open(channel, 1, &identity) == 0 && flow->is_ready);
    assert(channel_flow_close(channel, 1) == 0);

    /* A CLOSE the queue refused is sent by the next check. */
    silent_open = refuse_close = 1;
    assert(channel_flow_open(channel, 1, &identity) == -1 && errno == ETIMEDOUT);
    assert(flow->is_abandoned && !flow->close_sent);
    silent_open = refuse_close = 0;
    unsigned sent = closes;
    assert(!channel_flow_is_free(channel, 1) && flow->close_sent && closes == sent + 1);
    assert(channel_progress(channel) == 0);
    assert(channel_flow_is_free(channel, 1));

    assert(channel_close(channel) == 0);
}

static void test_backend_requests(struct channel *channel)
{
    unsigned before = opens;
    assert(channel_listen(channel, 0x0100510a, 8080) == 0);
    assert(opens == before); /* listener registration must not preallocate flows */
    uint8_t frame[DMESH_SESSION_HEADER_SIZE + 4], payload[4];
    dmesh_session_put_u32(payload, 3);
    size_t n = dmesh_session_encode(frame, sizeof(frame), DMESH_SESSION_BACKEND_REQUEST, 0, 10,
                                    0, payload, 4);
    receive_message(channel, frame, n);
    receive_message(channel, frame, n);
    struct channel_backend_request request;
    assert(channel_take_backend_request(channel, &request) && request.worker == 3 &&
           request.token == 10);
    assert(!channel_take_backend_request(channel, &request));
    channel_reject_backend_request(channel, &request, ENOSPC);
    assert(channel->rejected_backend_requests == 1);
    assert(channel_progress(channel) == 0 && channel->rejected_backend_requests == 0);
    /* A session silent for KEEPALIVE_MS PINGs once; a fresh send defers it. */
    unsigned pings = pings_seen;
    assert(channel_progress(channel) == 0 && pings_seen == pings);
    channel->last_send_ms -= KEEPALIVE_MS;
    assert(channel_progress(channel) == 0 && pings_seen == pings + 1);
    assert(channel_progress(channel) == 0 && pings_seen == pings + 1);
    receive_message(channel, frame, n);
    assert(!channel_take_backend_request(channel, &request)); /* replay cannot allocate again */

    /* The next request is answered by a flow that opens without waiting. */
    n = dmesh_session_encode(frame, sizeof(frame), DMESH_SESSION_BACKEND_REQUEST, 0, 11, 0,
                             payload, 4);
    receive_message(channel, frame, n);
    assert(channel_take_backend_request(channel, &request) && request.token == 11);
    identity.mode = DMESH_FLOW_BACKEND;
    assert(channel_flow_open_start(channel, 1, &identity, &request) == 0 &&
           opens == before + 1);
    assert(channel_flow_open_finish(channel, 1) == 1);
    assert(channel_progress(channel) == 0 && channel_flow_open_finish(channel, 1) == 0);
    assert(channel_flow_close_start(channel, 1) == 0 &&
           channel_flow_close_finish(channel, 1) == 1);
    assert(channel_progress(channel) == 0 && channel_flow_close_finish(channel, 1) == 0);
    identity.mode = DMESH_FLOW_CLIENT;
}

int main(void)
{
    struct channel *channel = open_channel(3);
    assert(client_creates == 1 && channel->is_open);
    assert(tails_allocs == 1 && tails_seen == 1);
    /* Every flow id has its wake once the session is open. */
    assert(flow_pes_live == DMESH_MAX_FLOWS && events_live == DMESH_MAX_FLOWS);
    test_backend_requests(channel);
    unsigned opens_before = opens, closes_before = closes;
    struct channel_flow *a = flow_of(channel, 1), *b = flow_of(channel, 2);
    assert(channel_flow_open(channel, 1, &identity) == 0);
    assert(channel_flow_open(channel, 2, &identity) == 0);
    assert(client_creates == 1 && opens == opens_before + 2 && a->is_ready && b->is_ready);
    /* Each flow publishes its tail in its own word of the session page. */
    uint32_t *tails = channel->session_page.base;
    assert(a->ring_tail == &tails[0] && b->ring_tail == &tails[1] && tails[1] == 0);
    test_control_wake(channel);

    /* One session progress delivers replies for all flows; status checks must
     * neither re-progress that shared engine nor hide a sibling's error. */
    unsigned progress_once = shared_progress_calls;
    reply(DMESH_SESSION_ERROR, 1, a->generation, EIO);
    assert(channel_progress(channel) == 0);
    assert(shared_progress_calls == progress_once + 1);
    assert(channel_flow_status(channel, 1) == -1 && errno == EIO);
    assert(channel_flow_status(channel, 2) == 0);
    assert(shared_progress_calls == progress_once + 1);
    assert(channel_take_news(channel) == 1 && channel_take_news(channel) == 0);
    a->error = 0;

    a->ring->control.error = 1;
    assert(channel_flow_status(channel, 1) == -1 && errno == EIO);
    assert(channel_flow_status(channel, 2) == 0);
    a->ring->control.error = 0; /* Test-only reset. */

    /* A reply to a different incarnation cannot change the live flow. */
    dispatch(channel, DMESH_SESSION_CLOSED, 1, a->generation + 1, 0);
    assert(!a->is_closed && !b->is_closed);
    dispatch(channel, DMESH_SESSION_ERROR, 1, a->generation, EIO);
    assert(a->error == EIO && !b->error);
    a->error = 0;

    uint32_t first_generation = a->generation;
    assert(channel_flow_close(channel, 1) == 0);
    assert(!a->is_in_use && b->is_in_use);
    assert(control_connected && client_destroys == 0);
    assert(channel_flow_open(channel, 1, &identity) == 0);
    assert(a->generation == first_generation + 1 && client_creates == 1);
    dispatch(channel, DMESH_SESSION_CLOSED, 1, first_generation, 0);
    assert(!a->is_closed);

    /* A failed session is observed independently by every flow's poller. */
    channel->comch.is_disconnected = true;
    unsigned progress_before = shared_progress_calls;
    assert(channel_progress(channel) == -1 && errno == ECONNRESET);
    assert(channel_flow_status(channel, 1) == -1 && errno == ECONNRESET);
    assert(channel_flow_status(channel, 2) == -1 && errno == ECONNRESET);
    assert(shared_progress_calls == progress_before + 1);
    channel->comch.is_disconnected = false;
    channel->session_error = 0; /* Test-only reset. */

    /* A failed close retains the flow and its ring, without closing siblings. */
    next_close_status = EBUSY;
    assert(channel_flow_close(channel, 2) == -1 && errno == EBUSY);
    assert(b->is_in_use && control_connected);
    assert(channel_flow_close(channel, 2) == 0);

    /* No wraparound to an old generation, and no window overwrite on reject. */
    flow_of(channel, 3)->generation = UINT32_MAX;
    uint8_t *window = channel_windows(channel) + 2 * (size_t)DMESH_WINDOW_BYTES;
    memset(window, 0xa5, 64);
    assert(channel_flow_open(channel, 3, &identity) == -1 && errno == EOVERFLOW);
    assert(!flow_of(channel, 3)->is_in_use && window[0] == 0xa5);

    /* Malformed control messages fail the session, not a random flow. */
    receive_message(channel, (const uint8_t *)"bad", 3);
    assert(channel->session_error == EPROTO);
    assert(channel_progress(channel) == -1 && errno == EPROTO);
    channel->session_error = 0; /* Test-only reset to finish teardown. */

    assert(closes == closes_before + 3 && page_mmaps_live == 1);
    assert(channel_close(channel) == 0);
    assert(closes == closes_before + 4 && client_destroys == 1);
    assert(flow_pes_live == 0 && events_live == 0 && page_mmaps_live == 0);
    test_checked_close();
    test_receive();
    test_late_open();
    puts("channel session: isolated flows, checked cleanup failures and retry verified");
    return 0;
}
