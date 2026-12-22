/* The flows of flow.h over a scripted channel.h: ids and ports, opens and closes
 * that do not wait, sends and their acknowledgement, held receive buffers, the
 * readiness arm, the DPU's requests, and the Pod's identity. */
#include <assert.h>
#include <stdio.h>

#include "src/core/flow.c"

#define FLOW_BIT(flow_id) (UINT32_C(1) << ((flow_id) - 1))

/* ---- The channel ---- */

static unsigned progress_calls, fd_arms, fd_progresses;
static int fd_arm_result;

int channel_progress(struct channel *channel)
{
    (void)channel;
    ++progress_calls;
    return 0;
}

uint32_t channel_take_news(struct channel *channel)
{
    (void)channel;
    return 0;
}

int channel_flow_arm(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    assert(flow_id == 1);
    ++fd_arms;
    return fd_arm_result;
}

void channel_flow_progress(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    assert(flow_id == 1);
    ++fd_progresses;
}

/* A worker's request, answered by a flow or by one rejection. */
static const struct channel_backend_request worker_request = {.worker = 3, .token = 7};
static unsigned waiting_requests;
static int rejection; /* its errno */

bool channel_take_backend_request(struct channel *channel,
                                  struct channel_backend_request *request)
{
    (void)channel;
    if (waiting_requests == 0)
        return false;
    --waiting_requests;
    *request = worker_request;
    return true;
}

void channel_reject_backend_request(struct channel *channel,
                                    const struct channel_backend_request *request, int error)
{
    (void)channel;
    assert(request->worker == 3 && request->token == 7 && rejection == 0 && error != 0);
    rejection = error;
}

/* Opens. A started one waits until open_result says otherwise. */
static uint32_t kept_ids; /* FLOW_BIT each: the channel still uses it */
static uint32_t opened_id;
static struct dmesh_flow_identity opened_identity;
static int open_error, open_result;

bool channel_flow_is_free(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    return (kept_ids & FLOW_BIT(flow_id)) == 0;
}

static int open_flow(uint32_t flow_id, const struct dmesh_flow_identity *identity)
{
    opened_id = flow_id;
    opened_identity = *identity;
    errno = open_error;
    return open_error != 0 ? -1 : 0;
}

int channel_flow_open(struct channel *channel, uint32_t flow_id,
                      const struct dmesh_flow_identity *identity)
{
    (void)channel;
    assert(identity->mode == DMESH_FLOW_CLIENT);
    return open_flow(flow_id, identity);
}

int channel_flow_open_start(struct channel *channel, uint32_t flow_id,
                            const struct dmesh_flow_identity *identity,
                            const struct channel_backend_request *request)
{
    (void)channel;
    assert(identity->mode == DMESH_FLOW_BACKEND);
    assert(request->worker == 3 && request->token == 7);
    return open_flow(flow_id, identity);
}

int channel_flow_open_finish(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    assert(flow_id == opened_id);
    errno = ETIMEDOUT;
    return open_result;
}

/* Closes. The channel sends CLOSE once, unless the session refuses it. */
static unsigned closes_sent, close_refusals;
static bool is_close_sent;
static int close_result, close_error;

int channel_flow_close_start(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    if (close_refusals > 0) {
        --close_refusals;
        errno = EAGAIN;
        return -1;
    }
    closes_sent += !is_close_sent;
    is_close_sent = true;
    return 0;
}

int channel_flow_close_finish(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    if (close_result == 0)
        is_close_sent = false;
    errno = close_error;
    return close_result;
}

int channel_flow_close(struct channel *channel, uint32_t flow_id)
{
    assert(channel_flow_close_start(channel, flow_id) == 0);
    return channel_flow_close_finish(channel, flow_id);
}

static bool is_channel_closed;

int channel_close(struct channel *channel)
{
    (void)channel;
    is_channel_closed = true;
    return 0;
}

/* The open flow. */
static int flow_status, flow_error;
static uint64_t posted, completed;
static struct {
    uint32_t offset, bytes;
} posts[8];
static uint64_t next_batch = 1, last_batch; /* of 100 bytes, 128 apart */
static bool has_ended_after_last_batch;
static uint64_t released_sequence, released_bytes;
static unsigned releases, shutdowns;

int channel_flow_status(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    errno = flow_error;
    return flow_status;
}

uint64_t channel_flow_post(struct channel *channel, uint32_t flow_id, uint32_t offset,
                           uint32_t bytes)
{
    (void)channel;
    (void)flow_id;
    posts[posted % 8].offset = offset;
    posts[posted % 8].bytes = bytes;
    return ++posted;
}

uint64_t channel_flow_completed(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    return completed;
}

int channel_flow_next_batch(struct channel *channel, uint32_t flow_id,
                            struct channel_batch *batch)
{
    (void)channel;
    (void)flow_id;
    if (next_batch > last_batch)
        return has_ended_after_last_batch ? -1 : 0;
    *batch = (struct channel_batch){next_batch, (uint32_t)(next_batch - 1) * 128, 100};
    ++next_batch;
    return 1;
}

void channel_flow_release(struct channel *channel, uint32_t flow_id, uint64_t sequence,
                          uint64_t bytes)
{
    (void)channel;
    (void)flow_id;
    ++releases;
    released_sequence = sequence;
    released_bytes = bytes;
}

int channel_flow_shutdown(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    ++shutdowns;
    return 0;
}

/* A request of the DPU to a client flow. */
static bool has_request_notice;
static uint32_t request_type; /* 0: none */
static unsigned spare_answers, scale_answers;

bool channel_flow_take_request_notice(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    bool has_notice = has_request_notice;
    has_request_notice = false;
    return has_notice;
}

bool channel_flow_is_idle(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    return next_batch > last_batch && !has_ended_after_last_batch && flow_status == 0 &&
           !has_request_notice;
}

bool channel_flow_take_request(struct channel *channel, uint32_t flow_id,
                               struct channel_flow_request *request)
{
    (void)channel;
    (void)flow_id;
    *request = (struct channel_flow_request){.type = request_type, .count = 3, .token = 9};
    request_type = 0;
    return request->type != 0;
}

int channel_flow_spare_ready(struct channel *channel, uint32_t flow_id)
{
    (void)channel;
    (void)flow_id;
    ++spare_answers;
    return 0;
}

int channel_flow_scale_ack(struct channel *channel, uint32_t flow_id, uint32_t token,
                           uint32_t applied)
{
    (void)channel;
    (void)flow_id;
    assert(token == 9 && applied == 2);
    ++scale_answers;
    return 0;
}

/* ---- The tests ---- */

static int service_id;

static struct dmesh_flows *new_flows(void)
{
    struct dmesh_flows *flows = calloc(1, sizeof(*flows));

    assert(flows != NULL);
    pthread_mutex_init(&flows->lock, NULL);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        pthread_mutex_init(&flows->flows[i].lock, NULL);
    flows->channel = (struct channel *)flows; /* only passed on */
    flows->pod_ip = htonl(0x0af40107);
    strcpy(flows->workload, "ns/pod");
    flows->service_id = service_id;
    flows->max_server_flows = DMESH_MAX_FLOWS;
    flows->next_client_port = 1;
    flows->next_server_port = DMESH_UPORT_BASE;

    kept_ids = 0;
    open_error = open_result = 0;
    close_result = close_error = 0;
    is_close_sent = false;
    flow_status = flow_error = 0;
    posted = completed = 0;
    next_batch = 1;
    last_batch = 0;
    has_ended_after_last_batch = false;
    releases = 0;
    rejection = 0;
    is_channel_closed = false;
    return flows;
}

/* An open client flow with id 1. */
static struct dmesh_flows *new_client_flow(void)
{
    struct dmesh_flows *flows = new_flows();

    assert(dmesh_flow_reserve(flows) == 1 && dmesh_flow_connect(flows, 1, service_id) == 0);
    return flows;
}

static enum flow_state state_of(struct dmesh_flows *flows, uint32_t flow_id)
{
    return flow_of(flows, flow_id)->state;
}

static bool is_received(const struct dmesh_flow_event *event, uint32_t batch_offset)
{
    return event->type == DMESH_FLOW_RECEIVED && event->received.bytes == 100 &&
           event->received.token == (int32_t)(DMESH_WINDOW_DATA_OFFSET + batch_offset);
}

static bool is_sent(const struct dmesh_flow_event *event, uint32_t sends, uint64_t end)
{
    return event->type == DMESH_FLOW_SENT && event->sent.sends == sends &&
           event->sent.end == end;
}

static void close_and_free(struct dmesh_flows *flows, uint32_t flow_id)
{
    struct dmesh_flow_event event;

    assert(dmesh_flow_close(flows, flow_id) == 0);
    assert(dmesh_flow_poll(flows, flow_id, &event, 1) == 1 && event.type == DMESH_FLOW_CLOSED);
    dmesh_flow_free(flows, flow_id);
}

/* Who the flow is goes to the DPU as it opens. */
static void test_identity(void)
{
    struct dmesh_flows *flows = new_client_flow();
    const struct dmesh_flow_identity *identity = &opened_identity;

    assert(opened_id == 1 && identity->src_ip == flows->pod_ip);
    assert(identity->src_port == 1 && dmesh_flow_port(flows, 1) == 1);
    assert(strcmp(identity->src_workload, "ns/pod") == 0);
    assert(identity->dst_ip == inet_addr("10.99.1.1") && identity->dst_port == 9000);
    assert(dmesh_flows_close(flows) == 0);
}

/* An id is taken from its reservation to dmesh_flow_free, open or not. */
static void test_ids_and_ports(void)
{
    struct dmesh_flows *flows = new_flows();
    uint16_t first_port;

    /* One that the channel still uses is skipped: its open timed out, and the
     * DPU did not confirm the close. */
    kept_ids = FLOW_BIT(1);
    assert(dmesh_flow_reserve(flows) == 2);
    first_port = dmesh_flow_port(flows, 2);
    kept_ids = 0;
    assert(dmesh_flow_reserve(flows) == 1);
    assert(dmesh_flow_port(flows, 1) != first_port);
    kept_ids = UINT32_MAX;
    errno = 0;
    assert(dmesh_flow_reserve(flows) == 0 && errno == ENOSPC);
    kept_ids = 0;

    /* A failed open leaves the reservation, which can be tried again. */
    open_error = ECONNREFUSED;
    assert(dmesh_flow_connect(flows, 1, service_id) == -1 && errno == ECONNREFUSED);
    assert(state_of(flows, 1) == FLOW_RESERVED && dmesh_flows_progress(flows) == 0);
    open_error = 0;
    assert(dmesh_flow_connect(flows, 1, service_id) == 0);
    assert(dmesh_flows_progress(flows) == FLOW_BIT(1));
    dmesh_flow_free(flows, 2);
    assert(dmesh_flow_reserve(flows) == 2 && dmesh_flow_port(flows, 2) == first_port + 2);

    /* A flow that carried nothing is closed at once, and the id stays. */
    unsigned closes = closes_sent;
    assert(dmesh_flow_disconnect(flows, 1) == 0 && closes_sent == closes + 1);
    assert(state_of(flows, 1) == FLOW_RESERVED && dmesh_flows_progress(flows) == 0);

    /* Ports go round past those in use. */
    flows->next_client_port = DMESH_UPORT_BASE - 1;
    assert(dmesh_flow_reserve(flows) == 3 && dmesh_flow_port(flows, 3) == DMESH_UPORT_BASE - 1);
    assert(dmesh_flow_reserve(flows) == 4 && dmesh_flow_port(flows, 4) == 1);
    assert(dmesh_flow_port(flows, 1) == 2 && dmesh_flow_port(flows, 2) == 3);
    assert(dmesh_flow_reserve(flows) == 5 && dmesh_flow_port(flows, 5) == 4);
    assert(dmesh_flows_close(flows) == 0);
}

/* A flow is polled until the DPU confirmed its close. */
static void test_closing_flow_is_polled(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event event;
    unsigned progressed = progress_calls;

    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    close_result = 1; /* not yet */
    assert(dmesh_flow_close(flows, 1) == 0 && state_of(flows, 1) == FLOW_CLOSING);
    assert(dmesh_flow_send(flows, 1, 64, 64, 128) == -1 && errno == EPIPE);
    assert(dmesh_flow_shutdown(flows, 1) == -1 && errno == EPIPE);
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 0);
    assert(dmesh_flows_progress(flows) == FLOW_BIT(1));
    close_result = 0;
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 1 && event.type == DMESH_FLOW_CLOSED);
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 0);
    assert(dmesh_flows_progress(flows) == 0 && progress_calls == progressed + 2);
    assert(state_of(flows, 1) == FLOW_RESERVED);
    dmesh_flow_free(flows, 1);
    assert(state_of(flows, 1) == FLOW_FREE);
    assert(dmesh_flows_close(flows) == 0);
}

/* A close that the DPU refuses for good keeps the id: the DPU may still read
 * the ring. */
static void test_failed_close_keeps_the_id(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event event;
    unsigned closes = closes_sent;

    close_result = -1;
    close_error = EIO;
    assert(dmesh_flow_close(flows, 1) == 0);
    for (int i = 0; i < 3; ++i)
        assert(dmesh_flow_poll(flows, 1, &event, 1) == 0 && state_of(flows, 1) == FLOW_CLOSING);
    assert(closes_sent == closes + 1 && dmesh_flow_reserve(flows) == 2);
    assert(dmesh_flows_close(flows) == 0);
}

/* An arm lasts until its fd was raised, and what is in flight is reported by no
 * fd, so the arm tells of it. */
static void test_arm(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event event;
    unsigned arms = fd_arms;

    for (int i = 0; i < 5; ++i)
        assert(!dmesh_flow_arm(flows, 1, false) && fd_arms == arms + 1);
    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    assert(dmesh_flow_arm(flows, 1, false));
    completed = 1;
    assert(dmesh_flow_arm(flows, 1, false)); /* as far as the last poll knows */
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 1 && is_sent(&event, 1, 64));
    assert(!dmesh_flow_arm(flows, 1, false) && fd_arms == arms + 1);

    /* A failed arm is tried again. */
    fd_arm_result = -1;
    assert(!dmesh_flow_arm(flows, 1, true) && !dmesh_flow_arm(flows, 1, false));
    assert(fd_arms == arms + 3 && !flow_of(flows, 1)->is_armed);
    fd_arm_result = 0;
    assert(!dmesh_flow_arm(flows, 1, false) && fd_arms == arms + 4);
    assert(!dmesh_flow_arm(flows, 1, false) && fd_arms == arms + 4);
    assert(dmesh_flows_close(flows) == 0);
}

/* The wait outlives its flow: what raised the fd as the flow closed is completed
 * and cleared by the next arm, whether the id is closing or free. */
static void test_arm_after_close(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event event;
    unsigned arms = fd_arms, progresses = fd_progresses;

    (void)dmesh_flow_arm(flows, 1, false);
    (void)dmesh_flow_arm(flows, 1, true);
    assert(fd_arms == arms + 2 && fd_progresses == progresses); /* that is the poll's */
    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    close_result = 1;
    assert(dmesh_flow_close(flows, 1) == 0);
    assert(!dmesh_flow_arm(flows, 1, true)); /* a closed flow waits for no copy */
    assert(fd_arms == arms + 3 && fd_progresses == progresses + 1);
    close_result = 0;
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 1);
    dmesh_flow_free(flows, 1);
    assert(!dmesh_flow_arm(flows, 1, true));
    assert(fd_arms == arms + 4 && fd_progresses == progresses + 2);
    assert(!dmesh_flow_arm(flows, 1, false) && fd_arms == arms + 4);
    assert(dmesh_flows_close(flows) == 0);
}

/* A send is one or two copies that the DPA accepts, and is reported once the
 * last of them is made. */
static void test_send(void)
{
    static const uint32_t firsts[][2] = {{1, 1},       {128, 128},   {129, 128},  {300, 256},
                                         {8064, 8064}, {8100, 8064}, {8192, 8064}};
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];

    for (size_t i = 0; i < sizeof(firsts) / sizeof(firsts[0]); ++i)
        assert(first_copy_bytes(firsts[i][0]) == firsts[i][1]);

    assert(dmesh_flow_send(flows, 1, 4096, 300, 4396) == 0 && posted == 2);
    assert(posts[0].offset == 4096 && posts[0].bytes == 256);
    assert(posts[1].offset == 4352 && posts[1].bytes == 44);
    assert(dmesh_flow_send(flows, 1, 8192, 128, 8320) == 0 && posted == 3);
    assert(dmesh_flow_send(flows, 1, 8320, 8064, 16384) == 0 && posted == 4);
    completed = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    completed = 3;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_sent(&events[0], 2, 8320));
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    completed = 4;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_sent(&events[0], 1, 16384));
    assert(dmesh_flows_close(flows) == 0);
}

/* A poll returns what was sent before what was received, and stops at max. */
static void test_poll(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];
    unsigned progresses = fd_progresses;

    assert(dmesh_flow_poll(flows, 1, events, 8) == 0 && fd_progresses == progresses + 1);
    for (uint32_t i = 0; i < 4; ++i)
        assert(dmesh_flow_send(flows, 1, i * 256, 200, (i + 1) * 256) == 0);
    completed = 7; /* the fourth send has two copies, and one is not made */
    last_batch = 3;
    assert(dmesh_flow_poll(flows, 1, events, 3) == 3);
    assert(is_sent(&events[0], 3, 768) && is_received(&events[1], 0) &&
           is_received(&events[2], 128));
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_received(&events[0], 256));
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    completed = 8;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_sent(&events[0], 1, 1024));
    for (int32_t offset = 0; offset < 3 * 128; offset += 128)
        dmesh_flow_release(flows, (int32_t)DMESH_WINDOW_DATA_OFFSET + offset);
    assert(dmesh_flows_close(flows) == 0);
}

/* The application releases in any order; the DPU gets the released prefix. */
static void test_release_order(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];
    const int32_t window = DMESH_WINDOW_DATA_OFFSET;

    last_batch = 3;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 3 && releases == 0);
    dmesh_flow_release(flows, window + 128);
    assert(releases == 0);
    dmesh_flow_release(flows, window);
    assert(releases == 1 && released_sequence == 2 && released_bytes == 200);
    dmesh_flow_release(flows, window + 999); /* no batch */
    dmesh_flow_release(flows, 0);            /* the end of stream has none */
    dmesh_flow_release(flows, -1);
    assert(releases == 1);
    dmesh_flow_release(flows, window + 256);
    assert(releases == 2 && released_sequence == 3 && released_bytes == 300);

    /* Batch slots are used over and over. */
    struct held_batches held = {0};
    for (uint64_t sequence = 1; sequence <= 3 * DMESH_WINDOW_BATCHES; ++sequence) {
        struct channel_batch batch = {sequence, (uint32_t)(sequence * 64 % 4096), 64};
        assert(hold_batch(&held, &batch) && release_batch(&held, batch.offset));
        assert(held.released == sequence && held.released_bytes == sequence * 64);
    }
    assert(dmesh_flows_close(flows) == 0);
}

/* A half close ends only the sending half: earlier sends are still reported and
 * receives go on. A batch that the application holds keeps the closed flow's id
 * and the channel. */
static void test_half_close_and_held_batch(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];
    unsigned closes = closes_sent;

    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    assert(dmesh_flow_shutdown(flows, 1) == 0 && shutdowns == 1 && closes_sent == closes);
    last_batch = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_received(&events[0], 0));
    int32_t held = events[0].received.token;
    completed = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_sent(&events[0], 1, 64));

    /* The end of stream comes once and holds nothing. */
    has_ended_after_last_batch = true;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && events[0].type == DMESH_FLOW_RECEIVED &&
           events[0].received.bytes == 0);
    dmesh_flow_release(flows, events[0].received.token);
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    assert(holds_batches(&flow_of(flows, 1)->held));

    close_and_free(flows, 1);
    assert(state_of(flows, 1) == FLOW_HELD && dmesh_flow_reserve(flows) == 2);
    assert(dmesh_flows_close(flows) == -1 && errno == EBUSY && !is_channel_closed);
    unsigned released = releases;
    dmesh_flow_release(flows, held);
    assert(state_of(flows, 1) == FLOW_FREE && releases == released); /* the DPU left it */
    assert(dmesh_flows_close(flows) == 0 && is_channel_closed);
}

/* The DPU closed the flow, or it broke: reported once, before the batches that
 * wait. What a broken flow sent stays in flight. */
static void test_closed_and_broken_flow(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];

    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    completed = 1;
    flow_status = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 2 && is_sent(&events[0], 1, 64) &&
           events[1].type == DMESH_FLOW_RECEIVED && events[1].received.bytes == 0);
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    assert(dmesh_flows_close(flows) == 0);

    flows = new_client_flow();
    assert(dmesh_flow_send(flows, 1, 0, 64, 64) == 0);
    completed = 1;
    flow_status = -1;
    flow_error = ECONNRESET;
    last_batch = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 2 && events[0].type == DMESH_FLOW_FAILED &&
           events[0].error == ECONNRESET && is_received(&events[1], 0));
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0 && dmesh_flow_arm(flows, 1, false));
    dmesh_flow_release(flows, events[1].received.token);
    assert(dmesh_flows_close(flows) == 0);
}

/* A server flow opens without a wait. The first poll after READY already reads
 * the batches that came with it. */
static void test_server_flow(void)
{
    struct dmesh_flows *flows = new_flows();
    struct dmesh_flow_event events[8];

    open_result = 1; /* no READY yet */
    waiting_requests = 1;
    assert(dmesh_flows_progress(flows) == FLOW_BIT(1));
    assert(state_of(flows, 1) == FLOW_OPENING && opened_id == 1);
    assert(dmesh_flow_port(flows, 1) == DMESH_UPORT_BASE);
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0 && state_of(flows, 1) == FLOW_OPENING);
    open_result = 0;
    last_batch = 1;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && is_received(&events[0], 0));
    assert(state_of(flows, 1) == FLOW_OPEN && rejection == 0);
    dmesh_flow_release(flows, events[0].received.token);

    /* What the flow cannot serve is answered with a rejection. */
    flows->max_server_flows = 1;
    waiting_requests = 1;
    assert(dmesh_flows_progress(flows) == FLOW_BIT(1) && rejection == ENOSPC);
    rejection = 0;
    flows->max_server_flows = 2;
    open_error = ECONNREFUSED;
    waiting_requests = 1;
    assert(dmesh_flows_progress(flows) == FLOW_BIT(1) && rejection == ECONNREFUSED);
    assert(state_of(flows, 2) == FLOW_FREE);
    assert(dmesh_flows_close(flows) == 0);
}

/* A server flow that did not open in time keeps its id until the DPU confirms
 * the close, however late: a refused CLOSE is sent again. */
static void test_server_flow_timeout(void)
{
    struct dmesh_flows *flows = new_flows();
    struct dmesh_flow_event event;
    unsigned closes = closes_sent;

    waiting_requests = 1;
    open_result = -1;
    close_refusals = 2;
    close_result = 1;
    (void)dmesh_flows_progress(flows);
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 0 && rejection == ETIMEDOUT);
    assert(state_of(flows, 1) == FLOW_CLOSING && closes_sent == closes); /* refused twice */
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 0 && closes_sent == closes + 1);
    close_result = -1;
    close_error = ETIMEDOUT;
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 0 && state_of(flows, 1) == FLOW_CLOSING);
    assert(!flow_of(flows, 1)->has_close_failed);
    close_result = 0; /* the late CLOSED */
    assert(dmesh_flow_poll(flows, 1, &event, 1) == 1 && event.type == DMESH_FLOW_CLOSED);
    dmesh_flow_free(flows, 1);
    assert(state_of(flows, 1) == FLOW_FREE && dmesh_flows_progress(flows) == 0);
    assert(closes_sent == closes + 1);
    assert(dmesh_flows_close(flows) == 0);
}

/* A request is announced once and taken once, with the flow's destination.
 * Answers go out on an open client flow only. */
static void test_requests(void)
{
    struct dmesh_flows *flows = new_client_flow();
    struct dmesh_flow_event events[8];
    struct dmesh_flow_request request;

    has_request_notice = true;
    request_type = DMESH_SESSION_SCALE;
    assert(dmesh_flow_poll(flows, 1, events, 8) == 1 && events[0].type == DMESH_FLOW_REQUESTED);
    assert(dmesh_flow_poll(flows, 1, events, 8) == 0);
    assert(dmesh_flow_take_request(flows, 1, &request));
    assert(request.type == DMESH_SESSION_SCALE && request.count == 3 && request.token == 9 &&
           request.ip == inet_addr("10.99.1.1") && request.port == 9000);
    assert(!dmesh_flow_take_request(flows, 1, &request));
    assert(dmesh_flow_scale_ack(flows, 1, 9, 2) == 0 && dmesh_flow_spare_ready(flows, 1) == 0);
    assert(scale_answers == 1 && spare_answers == 1);
    flow_of(flows, 1)->is_server = true;
    assert(dmesh_flow_spare_ready(flows, 1) == -1 && errno == ENOTCONN);
    flow_of(flows, 1)->is_server = false;
    assert(dmesh_flow_spare_ready(flows, 2) == -1 && errno == ENOTCONN);
    assert(dmesh_flow_close(flows, 1) == 0);
    assert(dmesh_flow_scale_ack(flows, 1, 9, 2) == -1 && errno == ENOTCONN);
    assert(scale_answers == 1 && spare_answers == 1);
    assert(dmesh_flows_close(flows) == 0);
}

/* A Pod needs neither DPUMESH_POD_IP nor DPUMESH_SERVICE: its address is the
 * source of the route toward KUBERNETES_SERVICE_HOST, and DPUMESH_PORT alone
 * makes it serve that address. */
static void test_pod_identity(void)
{
    struct dmesh_flows flows = {0};
    uint32_t ip;
    uint16_t port;

    unsetenv("DPUMESH_POD_IP");
    unsetenv("KUBERNETES_SERVICE_HOST");
    unsetenv("DPUMESH_SERVICE");
    unsetenv("DPUMESH_PORT");
    assert(read_pod_ip(&ip) == -1 && errno == EINVAL);
    setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1", 1);
    assert(read_pod_ip(&ip) == 0 && ip == htonl(INADDR_LOOPBACK));
    setenv("DPUMESH_POD_IP", "10.244.1.7", 1); /* wins */
    assert(read_pod_ip(&flows.pod_ip) == 0 && flows.pod_ip == htonl(0x0af40107));
    setenv("DPUMESH_POD_IP", "pod", 1);
    assert(read_pod_ip(&ip) == -1 && errno == EINVAL);
    unsetenv("DPUMESH_POD_IP");
    unsetenv("KUBERNETES_SERVICE_HOST");

    assert(resolve_service(&flows) == 0 && flows.service_id == DMESH_SVC_NONE);
    setenv("DPUMESH_SERVICE", "", 1);
    assert(resolve_service(&flows) == 0 && flows.service_id == DMESH_SVC_NONE);
    setenv("DPUMESH_PORT", "8080", 1);
    assert(resolve_service(&flows) == 0 &&
           dmesh_target_addr(flows.service_id, &ip, &port) == 0);
    assert(ip == flows.pod_ip && port == 8080);
    flows.pod_ip = htonl(UINT32_C(0xffffffff));
    setenv("DPUMESH_PORT", "65535", 1);
    assert(resolve_service(&flows) == 0 &&
           dmesh_target_addr(flows.service_id, &ip, &port) == 0);
    assert(ip == flows.pod_ip && port == 65535);
    setenv("DPUMESH_SERVICE", "10.99.1.1:80", 1); /* wins */
    assert(resolve_service(&flows) == 0 &&
           dmesh_target_addr(flows.service_id, &ip, &port) == 0);
    assert(ip == inet_addr("10.99.1.1") && port == 80);
}

int main(void)
{
    service_id = dmesh_target_resolve("10.99.1.1:9000");
    assert(service_id >= 0);
    test_identity();
    test_ids_and_ports();
    test_closing_flow_is_polled();
    test_failed_close_keeps_the_id();
    test_arm();
    test_arm_after_close();
    test_send();
    test_poll();
    test_release_order();
    test_half_close_and_held_batch();
    test_closed_and_broken_flow();
    test_server_flow();
    test_server_flow_timeout();
    test_requests();
    test_pod_identity();
    puts("flow_test: PASS");
    return 0;
}
