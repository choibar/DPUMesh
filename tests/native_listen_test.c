/* The channel as the listening socket, over flows in memory: dmesh_accept does
 * the channel's work and returns each inbound stream as a QP, whose own poll
 * returns its first bytes. A QP's poller drains its own flow and never touches
 * the session; the channel's leaves that flow alone and wakes the QP for what
 * only the session tells. */
#include <poll.h>
#include <stdio.h>

#include "src/core/dmesh_core.c"
#include "support/memory_flows.c"

static bool is_readable(int fd)
{
    struct pollfd poll_fd = {.fd = fd, .events = POLLIN};
    return poll(&poll_fd, 1, 0) == 1;
}

static bool is_woken(const dmesh_qp_t *qp)
{
    return is_readable(qp->eq->event_fd);
}

static uint32_t bit_of(const dmesh_qp_t *qp)
{
    return flow_bit(qp->eq->flow_id);
}

static dmesh_channel_t *open_channel(const char *service)
{
    if (service != NULL)
        setenv("DPUMESH_SERVICE", service, 1);
    dmesh_channel_t *channel = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    assert(channel != NULL && dmesh_channel_fd(channel) >= 0);
    /* Readable from the start, by a timer: a poller that sleeps before its
     * first accept wakes. */
    struct pollfd fd = {.fd = dmesh_channel_fd(channel), .events = POLLIN};
    assert(poll(&fd, 1, 1000) == 1);
    return channel;
}

static void settle(dmesh_qp_t *qp)
{
    clear_fd(qp->eq->event_fd);
}

static dmesh_qp_t *with_fd(dmesh_qp_t *qp)
{
    assert(qp != NULL && dmesh_qp_fd(qp) >= 0);
    settle(qp);
    return qp;
}

static void send_bytes(dmesh_qp_t *qp, uint32_t bytes)
{
    void *message = dmesh_alloc(qp, bytes);
    assert(message != NULL);
    memset(message, 1, bytes);
    assert(dmesh_post_send(qp, message, bytes) == 0 && dmesh_flush(qp) == 0);
}

static void poll_empty(dmesh_qp_t *qp)
{
    dmesh_event_t event;
    assert(dmesh_poll_qp(qp, &event, 1) == 0);
}

/* One receive of `bytes`, and nothing after it. */
static void expect_received(dmesh_channel_t *channel, dmesh_qp_t *qp, uint32_t bytes)
{
    dmesh_event_t event;
    assert(dmesh_poll_qp(qp, &event, 1) == 1);
    assert(event.type == DMESH_EVENT_RECV && event.qp == qp && event.len == bytes);
    dmesh_release_rx_buffer(channel, &event);
    poll_empty(qp);
}

static void accept_nothing(dmesh_channel_t *channel)
{
    assert(dmesh_accept(channel) == NULL && errno == EAGAIN);
}

static void test_streams(dmesh_channel_t *server, dmesh_channel_t *client, dmesh_qp_t *a,
                         dmesh_qp_t *b)
{
    /* A stream waits for the channel. */
    send_bytes(a, 32);
    dmesh_qp_t *accepted_a = with_fd(dmesh_accept(server));
    expect_received(server, accepted_a, 32);
    accept_nothing(server);

    /* What follows is left to its QP, which drains its own flow alone. */
    send_bytes(a, 16);
    (void)test_take(&test_polled_flows);
    accept_nothing(server);
    assert((test_take(&test_polled_flows) & bit_of(accepted_a)) == 0);
    unsigned progress = test_progress_count;
    expect_received(server, accepted_a, 16);
    assert(test_progress_count == progress &&
           test_take(&test_polled_flows) == bit_of(accepted_a));

    /* Bytes that come before the accept queue behind the first ones. */
    send_bytes(b, 8);
    send_bytes(b, 9);
    dmesh_qp_t *accepted_b = with_fd(dmesh_accept(server));
    poll_empty(accepted_a);
    dmesh_event_t events[4];
    assert(dmesh_poll_qp(accepted_b, events, 4) == 2 && events[0].len == 8 &&
           events[1].len == 9);
    dmesh_release_rx_buffer(server, &events[1]);
    dmesh_release_rx_buffer(server, &events[0]);

    /* A reply goes to its QP alone. The channel does not return it, nor does it
     * have to wake that QP. */
    send_bytes(accepted_b, 8);
    poll_empty(a);
    accept_nothing(client);
    assert(!is_woken(b));
    expect_received(client, b, 8);

    assert(dmesh_destroy_qp(accepted_a) == 0 && dmesh_destroy_qp(accepted_b) == 0);
    accept_nothing(server);
}

/* The DPU asks something of a client flow. The QP returns it, one event at a
 * time when it is polled for one, and answers on the flow. */
static void test_requests(dmesh_channel_t *client, dmesh_qp_t *a, dmesh_qp_t *b)
{
    dmesh_event_t event;
    struct dmesh_flows *flows = client->ctx->flows;

    settle(a);
    settle(b);
    test_request(flows, a->eq->flow_id, DMESH_SESSION_PREPARE, 0, 0);
    test_request(flows, a->eq->flow_id, DMESH_SESSION_SCALE, 2, 41);
    assert(is_readable(dmesh_channel_fd(client)));
    accept_nothing(client);
    assert(is_woken(a) && !is_woken(b));
    poll_empty(b);
    assert(dmesh_poll_qp(a, &event, 1) == 1 && event.type == DMESH_EVENT_PREPARE &&
           event.qp == a);
    assert(event.len == strlen(TEST_SERVICE) &&
           strcmp((const char *)event.buf, TEST_SERVICE) == 0);
    assert(dmesh_poll_qp(a, &event, 1) == 1 && event.type == DMESH_EVENT_SCALE &&
           event.qp == a);
    const dmesh_scale_t *scale = (const dmesh_scale_t *)event.buf;
    assert(event.len == sizeof(*scale) && scale->token == 41 && scale->count == 2 &&
           strcmp(scale->target, TEST_SERVICE) == 0);
    poll_empty(a);
    assert(dmesh_spare_ready(a) == 0 && test_spare_ready_flow == a->eq->flow_id);
    assert(dmesh_scale_ack(a, 41, 1) == 0 && test_scale_ack[0] == 41 && test_scale_ack[1] == 1);
}

/* An empty QP arms its own flow, never the session. The channel arms the session
 * and the flows without a QP. */
static void test_arms(dmesh_channel_t *client, dmesh_qp_t *a, dmesh_qp_t *b)
{
    int fd = dmesh_channel_fd(client);
    unsigned session_arms = test_session_arm_count;

    (void)test_take(&test_armed_flows);
    poll_empty(b);
    assert(test_session_arm_count == session_arms && test_take(&test_armed_flows) == bit_of(b));
    accept_nothing(client);
    assert(test_session_arm_count == session_arms + 1 &&
           test_take(&test_armed_flows) == ~(bit_of(a) | bit_of(b)));
    assert(!is_readable(fd));
    raise_fd(client->ctx->flows->session_fd);
    assert(is_readable(fd) && !is_readable(b->eq->epoll_fd));
    accept_nothing(client);
    assert(!is_readable(fd));
}

/* The channel serves flow ids for all the streams it can have, and one more
 * connect finds none until one is closed. */
static void test_limit(dmesh_channel_t *server, dmesh_channel_t *client)
{
    dmesh_qp_t *clients[DMESH_MAX_FLOWS], *accepted[DMESH_MAX_FLOWS];

    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i) {
        clients[i] = dmesh_create_qp(client, TEST_SERVICE);
        assert(clients[i] != NULL);
        send_bytes(clients[i], 1 + i);
    }
    assert(dmesh_create_qp(client, TEST_SERVICE) == NULL && errno == ENOSPC);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i) {
        accepted[i] = dmesh_accept(server);
        assert(accepted[i] != NULL);
        expect_received(server, accepted[i], 1 + i); /* in the order of arrival */
    }
    accept_nothing(server);
    assert(dmesh_destroy_qp(clients[3]) == 0);
    assert(dmesh_create_qp(client, TEST_SERVICE) == NULL && errno == ENOSPC);
    accept_nothing(client); /* sees that the flow is closed */
    clients[3] = dmesh_create_qp(client, TEST_SERVICE);
    assert(clients[3] != NULL);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        assert(dmesh_destroy_qp(clients[i]) == 0 && dmesh_destroy_qp(accepted[i]) == 0);
    accept_nothing(server);
    accept_nothing(client);
}

int main(void)
{
    dmesh_channel_t *server = open_channel(TEST_SERVICE), *client = open_channel(NULL);
    dmesh_qp_t *a = with_fd(dmesh_create_qp(client, TEST_SERVICE));
    dmesh_qp_t *b = with_fd(dmesh_create_qp(client, TEST_SERVICE));
    dmesh_event_t event;

    assert(bit_of(a) != bit_of(b) && a->local_port != b->local_port);
    test_requests(client, a, b);
    test_arms(client, a, b);
    test_streams(server, client, a, b);
    for (int i = 0; i < 2; ++i) {
        dmesh_qp_t *qp = i == 0 ? a : b;
        assert(dmesh_poll_qp(qp, &event, 1) == 1 && event.type == DMESH_EVENT_RECV_FIN);
        assert(dmesh_destroy_qp(qp) == 0);
    }
    accept_nothing(client);
    test_limit(server, client);

    /* Streams nobody accepts do not keep the channel. */
    a = dmesh_create_qp(client, TEST_SERVICE);
    send_bytes(a, 5);
    accept_nothing(client);
    drain_channel(server->ctx);
    assert(dmesh_destroy_qp(a) == 0);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
    puts("native_listen_test: PASS");
    return 0;
}
