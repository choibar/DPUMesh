/* What dmesh.h promises of single calls: errors, what they leave behind, and
 * events that come once. Over flows in memory. */
#include <stdio.h>

#include "src/core/dmesh_core.c"
#include "support/memory_flows.c"

static dmesh_channel_t *server, *client;

static bool fails_with(int result, int error)
{
    return result == -1 && errno == error;
}

/* An allocation opens the transmit call, and a post with its buffer ends it. */
static void test_transmit_call(dmesh_qp_t *qp)
{
    uint8_t *buffer = dmesh_alloc(qp, 32);

    assert(buffer != NULL);
    assert(dmesh_alloc(qp, 32) == NULL && errno == EDEADLK);
    assert(fails_with(dmesh_flush(qp), EDEADLK));
    /* A rejected post leaves the call open and sends nothing. */
    assert(fails_with(dmesh_post_send(qp, buffer + 1, 31), EINVAL));
    assert(fails_with(dmesh_post_send(qp, NULL, 32), EINVAL));
    assert(fails_with(dmesh_post_send(qp, buffer, 0), EINVAL));
    assert(fails_with(dmesh_post_send(qp, buffer, 33), EINVAL));
    assert(dmesh_alloc(qp, 32) == NULL && errno == EDEADLK && qp->seq == 0);
    assert(dmesh_post_send(qp, buffer, 20) == 0 && qp->seq == 1);
    assert(fails_with(dmesh_post_send(qp, buffer, 20), EINVAL));
    assert(dmesh_flush(qp) == 0 && qp->seq == 1);

    assert(dmesh_alloc(qp, 0) == NULL && errno == EINVAL);
    assert(dmesh_alloc(qp, (uint32_t)dmesh_post_max(client) + 1) == NULL && errno == EINVAL);
    assert(dmesh_alloc(NULL, 1) == NULL && errno == EINVAL);
    buffer = dmesh_alloc(qp, (uint32_t)dmesh_post_max(client));
    assert(buffer != NULL && dmesh_post_send(qp, buffer, 1) == 0);
}

/* The bytes of a post that failed go with the next flush. */
static void test_failed_post(dmesh_qp_t *qp, dmesh_qp_t *peer)
{
    dmesh_event_t event;
    uint8_t *buffer = dmesh_alloc(qp, 3);

    memcpy(buffer, "abc", 3);
    test_fails_send = true;
    assert(fails_with(dmesh_post_send(qp, buffer, 3), EBADMSG));
    assert(fails_with(dmesh_flush(qp), EBADMSG));
    test_fails_send = false;
    assert(dmesh_poll_qp(peer, &event, 1) == 0);
    assert(dmesh_flush(qp) == 0);
    assert(dmesh_poll_qp(peer, &event, 1) == 1 && event.type == DMESH_EVENT_RECV &&
           event.len == 3 && memcmp(event.buf, "abc", 3) == 0);
    dmesh_release_rx_buffer(server, &event);
}

/* A release invalidates the event's buffer, and a second one does nothing. */
static void test_release(dmesh_qp_t *peer)
{
    dmesh_event_t event;

    while (dmesh_poll_qp(peer, &event, 1) == 1) {
        assert(event.type == DMESH_EVENT_RECV && event._rx_token >= 0 && event.buf != NULL);
        uint32_t len = event.len;
        dmesh_release_rx_buffer(server, &event);
        assert(event.buf == NULL && event._rx_token == -1);
        assert(event.type == DMESH_EVENT_RECV && event.len == len);
        dmesh_release_rx_buffer(server, &event);
    }
    dmesh_release_rx_buffer(server, NULL);
}

/* A broken flow: one event, before any other, and an error that stays. */
static void test_flow_error(dmesh_qp_t *qp, dmesh_qp_t *peer)
{
    dmesh_event_t events[4];
    void *buffer = dmesh_alloc(peer, 4);

    assert(buffer != NULL && dmesh_post_send(peer, buffer, 4) == 0);
    test_break_flow(client->ctx->flows, qp->eq->flow_id, EIO);
    assert(dmesh_poll_qp(qp, events, 4) == 2);
    assert(events[0].type == DMESH_EVENT_TX_ERROR && events[0].qp == qp &&
           events[0].buf == NULL && events[0].len == 0 && events[0]._rx_token == -1);
    assert(events[1].type == DMESH_EVENT_RECV);
    dmesh_release_rx_buffer(client, &events[0]);
    dmesh_release_rx_buffer(client, &events[1]);
    assert(dmesh_poll_qp(qp, events, 4) == 0);
    assert(dmesh_alloc(qp, 1) == NULL && errno == EIO);
    assert(fails_with(dmesh_flush(qp), EIO));
}

int main(void)
{
    dmesh_event_t event;

    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    server = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    client = dmesh_create_channel();
    assert(server != NULL && client != NULL);
    dmesh_qp_t *qp = dmesh_create_qp(client, TEST_SERVICE);
    assert(qp != NULL && qp->ep == client && qp->user_data == NULL && qp->rx_slot == -1);

    test_transmit_call(qp);
    dmesh_qp_t *peer = dmesh_accept(server);
    assert(peer != NULL && peer->ep == server);
    test_release(peer);
    test_failed_post(qp, peer);
    assert(fails_with(dmesh_spare_ready(peer), EINVAL)); /* a client's calls */
    assert(fails_with(dmesh_scale_ack(peer, 1, 1), EINVAL));
    test_flow_error(qp, peer);

    assert(fails_with(dmesh_poll_qp(NULL, &event, 1), EINVAL));
    assert(fails_with(dmesh_poll_qp(qp, NULL, 1), EINVAL));
    assert(fails_with(dmesh_poll_qp(qp, &event, 0), EINVAL));
    assert(fails_with(dmesh_qp_fd(NULL), EINVAL) && fails_with(dmesh_channel_fd(NULL), EINVAL));
    assert(dmesh_accept(NULL) == NULL && errno == EINVAL);
    assert(dmesh_create_qp(client, NULL) == NULL && errno == EINVAL);
    assert(dmesh_create_qp(client, "no port") == NULL && errno == EINVAL);
    assert(dmesh_create_qp(NULL, TEST_SERVICE) == NULL && errno == EINVAL);
    assert(dmesh_destroy_qp(NULL) == 0 && dmesh_abort_qp(NULL) == 0);
    assert(dmesh_destroy_channel(NULL) == 0);

    assert(dmesh_abort_qp(qp) == 0 && dmesh_abort_qp(peer) == 0);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
    puts("native_api_contract_test: PASS");
    return 0;
}
