/* A stream end to end over flows in memory: connect, accept, a message larger
 * than one unit, a partial one sent while earlier units are in flight, held
 * receive buffers, end of stream and teardown. */
#include <stdio.h>

#include "src/core/dmesh_core.c"
#include "support/memory_flows.c"

static dmesh_channel_t *server, *client;

static bool is_in_flight(dmesh_qp_t *qp)
{
    return send_stream_is_in_flight(&qp->eq->stream);
}

static uint8_t pattern(size_t position)
{
    return (uint8_t)(position * 17);
}

/* The next event of qp, while both channels are polled as each process does. */
static dmesh_event_t next_event(dmesh_qp_t *qp, dmesh_event_type_t type)
{
    dmesh_event_t event;

    for (int i = 0; i < 100; ++i) {
        assert(dmesh_accept(server) == NULL && errno == EAGAIN);
        assert(dmesh_accept(client) == NULL && errno == EAGAIN);
        int count = dmesh_poll_qp(qp, &event, 1);
        assert(count >= 0);
        if (count > 0) {
            assert(event.type == type && event.qp == qp);
            return event;
        }
    }
    assert(!"no event");
    return event;
}

static void test_stream(void)
{
    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    server = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    client = dmesh_create_channel();
    assert(server != NULL && client != NULL);
    dmesh_qp_t *qp = dmesh_create_qp(client, TEST_SERVICE);
    assert(qp != NULL && qp->role == DMESH_ROLE_CLIENT && qp->remote_pod == DMESH_POD_BLANK &&
           qp->remote_port == DMESH_PORT_BLANK && qp->local_port < DMESH_UPORT_BASE);
    assert(dmesh_destroy_channel(client) == -1 && errno == EBUSY);

    test_holds_sent = true;
    uint8_t *message = dmesh_alloc(qp, 16385);
    assert(message != NULL);
    for (size_t i = 0; i < 16385; ++i)
        message[i] = pattern(i);
    assert(dmesh_alloc(qp, 1) == NULL && errno == EDEADLK);
    assert(dmesh_post_send(qp, message, 16385) == 0);
    /* A short message goes out at once, though earlier units are in flight. */
    uint8_t *more = dmesh_alloc(qp, 7);
    assert(more != NULL);
    for (size_t i = 0; i < 7; ++i)
        more[i] = pattern(16385 + i);
    assert(dmesh_post_send(qp, more, 7) == 0);
    assert(is_in_flight(qp) && qp->eq->stream.submitted == qp->eq->stream.committed);

    dmesh_qp_t *accepted = dmesh_accept(server);
    assert(accepted != NULL && accepted->role == DMESH_ROLE_SERVER &&
           accepted->remote_pod == 0 && accepted->remote_port != DMESH_PORT_BLANK &&
           accepted->local_port >= DMESH_UPORT_BASE &&
           accepted->dst_service == qp->dst_service);
    dmesh_event_t held = {0};
    for (size_t received = 0; received < 16392;) {
        dmesh_event_t event = next_event(accepted, DMESH_EVENT_RECV);
        for (uint32_t i = 0; i < event.len; ++i)
            assert(event.buf[i] == pattern(received + i));
        received += event.len;
        if (held.buf == NULL)
            held = event;
        else
            dmesh_release_rx_buffer(server, &event);
    }

    /* That the bytes arrived does not say that the DPU is done with their
     * source. No thread learns of that in the background: it is polled. */
    dmesh_event_t event;
    assert(dmesh_poll_qp(qp, &event, 1) == 0 && is_in_flight(qp));
    test_release_sent();
    assert(is_in_flight(qp));
    assert(dmesh_poll_qp(qp, &event, 1) == 0 && !is_in_flight(qp));

    void *reply = dmesh_alloc(accepted, 4);
    assert(reply != NULL);
    memcpy(reply, "pong", 4);
    assert(dmesh_post_send(accepted, reply, 4) == 0);
    event = next_event(qp, DMESH_EVENT_RECV);
    assert(event.len == 4 && memcmp(event.buf, "pong", 4) == 0);
    dmesh_release_rx_buffer(client, &event);
    dmesh_release_rx_buffer(client, &event);

    /* A received buffer stays the application's after its QP is gone. */
    assert(dmesh_destroy_qp(accepted) == 0);
    for (uint32_t i = 0; i < held.len; ++i)
        assert(held.buf[i] == pattern(i));
    assert(next_event(qp, DMESH_EVENT_RECV_FIN).buf == NULL && qp->peer_closed);
    assert(dmesh_destroy_qp(qp) == 0);
    assert(dmesh_destroy_channel(client) == 0);
    assert(dmesh_destroy_channel(server) == -1 && errno == EBUSY);
    dmesh_release_rx_buffer(server, &held);
    dmesh_release_rx_buffer(server, &held);
    assert(dmesh_destroy_channel(server) == 0);
}

/* A half close waits for the copies, ends the sending half once, and leaves the
 * other half open. */
static void test_half_close(void)
{
    dmesh_event_t event;

    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    server = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    client = dmesh_create_channel();
    dmesh_qp_t *qp = dmesh_create_qp(client, TEST_SERVICE);
    void *request = dmesh_alloc(qp, 3);
    assert(dmesh_send_fin(qp) == -1 && errno == EDEADLK);
    memcpy(request, "ask", 3);
    assert(dmesh_post_send(qp, request, 3) == 0);
    assert(dmesh_send_fin(qp) == 0 && qp->fin_sent && !is_in_flight(qp));
    assert(dmesh_send_fin(qp) == 0);
    dmesh_qp_t *accepted = dmesh_accept(server);
    assert(accepted != NULL);
    event = next_event(accepted, DMESH_EVENT_RECV);
    dmesh_release_rx_buffer(server, &event);
    (void)next_event(accepted, DMESH_EVENT_RECV_FIN);
    assert(dmesh_poll_qp(accepted, &event, 1) == 0); /* one end of stream */
    void *reply = dmesh_alloc(accepted, 6);
    memcpy(reply, "answer", 6);
    assert(dmesh_post_send(accepted, reply, 6) == 0);
    event = next_event(qp, DMESH_EVENT_RECV);
    assert(event.len == 6 && memcmp(event.buf, "answer", 6) == 0);
    dmesh_release_rx_buffer(client, &event);
    assert(dmesh_destroy_qp(qp) == 0 && dmesh_destroy_qp(accepted) == 0);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
}

/* The blocks of a closed connection come back when its flow is closed, whatever
 * was in flight, and its flow id serves the next connection. */
static void test_reuse_after_abort(void)
{
    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    server = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    client = dmesh_create_channel();
    struct dmesh_context *context = client->ctx;
    test_holds_sent = true;
    for (int round = 0; round < 3 * (int)DMESH_MAX_FLOWS; ++round) {
        dmesh_qp_t *qp = dmesh_create_qp(client, TEST_SERVICE);
        assert(qp != NULL);
        for (int i = 0; i < 2; ++i) { /* a block each */
            void *message = dmesh_alloc(qp, 300 * 1024);
            assert(message != NULL && dmesh_post_send(qp, message, 300 * 1024) == 0);
        }
        struct dmesh_connection *connection = qp->eq;
        assert(dmesh_abort_qp(qp) == 0);
        assert(connection->state == CONNECTION_CLOSING);
        assert(dmesh_accept(client) == NULL && errno == EAGAIN);
        assert(connection->state == CONNECTION_FREE);
        dmesh_qp_t *accepted = dmesh_accept(server);
        assert(accepted != NULL && dmesh_abort_qp(accepted) == 0);
        assert(dmesh_accept(server) == NULL && errno == EAGAIN);
    }
    test_release_sent();
    uint32_t free_blocks = 0;
    for (uint32_t block = (uint32_t)context->pool.free_blocks; block != SEND_BLOCKS;
         block = context->pool.next_free[block])
        ++free_blocks;
    assert(free_blocks == SEND_BLOCKS);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
}

/* A shutdown of the transport that fails keeps the channel, so it can be tried
 * again. */
static void test_failed_destroy(void)
{
    dmesh_channel_t *channel = dmesh_create_channel();

    assert(channel != NULL);
    test_fails_close = true;
    assert(dmesh_destroy_channel(channel) == -1 && errno == EIO);
    test_fails_close = false;
    assert(dmesh_destroy_channel(channel) == 0);
}

int main(void)
{
    test_stream();
    test_half_close();
    test_reuse_after_abort();
    test_failed_destroy();
    puts("native_core_transport_test: PASS");
    return 0;
}
