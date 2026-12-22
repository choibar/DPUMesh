/* How a QP's poller sleeps and wakes, over flows in memory: the backstop runs
 * from the hand-out of the fd, a send does not wake the sleeper, a receive does
 * and what comes between a drain and the arm is found, bytes in flight keep the
 * poller awake only while a sender waits for their space. Timer values are read
 * back, so nothing here depends on scheduling. */
#include <poll.h>
#include <stdio.h>

#include "src/core/dmesh_core.c"
#include "support/memory_flows.c"

static dmesh_channel_t *server, *client;
static dmesh_qp_t *qp, *accepted;

static bool is_readable(int fd)
{
    struct pollfd poll_fd = {.fd = fd, .events = POLLIN};
    return poll(&poll_fd, 1, 0) == 1;
}

static uint64_t next_look_ns(int timer_fd)
{
    struct itimerspec times;
    assert(timerfd_gettime(timer_fd, &times) == 0);
    return (uint64_t)times.it_value.tv_sec * 1000000000ull + (uint64_t)times.it_value.tv_nsec;
}

/* The backstop is periodic, with or without an earlier look before it. */
static bool has_backstop(const struct dmesh_connection *connection)
{
    struct itimerspec times;
    assert(timerfd_gettime(connection->timer_fd, &times) == 0);
    return times.it_interval.tv_sec == 0 && times.it_interval.tv_nsec == (long)BACKSTOP_NS;
}

static bool sleeps(const struct dmesh_connection *connection)
{
    return connection->is_asleep && !connection->is_repolling && has_backstop(connection) &&
           next_look_ns(connection->timer_fd) > REPOLL_NS;
}

static bool looks_again_soon(const struct dmesh_connection *connection)
{
    return !connection->is_asleep && connection->is_repolling && has_backstop(connection) &&
           next_look_ns(connection->timer_fd) <= REPOLL_NS;
}

static void poll_empty(dmesh_qp_t *polled)
{
    dmesh_event_t event;
    assert(dmesh_poll_qp(polled, &event, 1) == 0);
}

static void send_bytes(dmesh_qp_t *sender, uint32_t bytes)
{
    void *message = dmesh_alloc(sender, bytes);
    assert(message != NULL);
    memset(message, 7, bytes);
    assert(dmesh_post_send(sender, message, bytes) == 0);
}

static void expect_received(dmesh_channel_t *channel, dmesh_qp_t *receiver, uint32_t bytes)
{
    dmesh_event_t events[8];
    assert(dmesh_poll_qp(receiver, events, 8) == 1);
    assert(events[0].type == DMESH_EVENT_RECV && events[0].qp == receiver &&
           events[0].len == bytes);
    dmesh_release_rx_buffer(channel, &events[0]);
}

static void send_reply(void)
{
    send_bytes(accepted, 16);
}

int main(void)
{
    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    server = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    client = dmesh_create_channel();
    assert(server != NULL && client != NULL);
    qp = dmesh_create_qp(client, TEST_SERVICE);
    assert(qp != NULL);
    struct dmesh_connection *connection = qp->eq;

    /* Without the fd there is no sleep: no timer, no arm. */
    assert(next_look_ns(connection->timer_fd) == 0);
    poll_empty(qp);
    assert(!connection->is_asleep && test_armed_flows == 0);

    /* The fd starts readable and brings the backstop. An empty poll settles it
     * and arms the QP's own flow alone; the session is the channel's. */
    int fd = dmesh_qp_fd(qp);
    assert(fd >= 0 && is_readable(fd) && has_backstop(connection));
    unsigned session_arms = test_session_arm_count;
    poll_empty(qp);
    assert(sleeps(connection) && !is_readable(fd));
    assert(test_session_arm_count == session_arms);
    assert(test_take(&test_armed_flows) == flow_bit(connection->flow_id));

    /* A send leaves its sleeping poller asleep, also with bytes in flight: the
     * next wake finds that they were copied. */
    test_holds_sent = true;
    send_bytes(qp, 64);
    assert(!is_readable(fd) && sleeps(connection));
    poll_empty(qp);
    assert(sleeps(connection));

    /* A sender that waits for the space of those bytes wakes the poller, which
     * then looks again soon, until nobody waits. */
    struct send_shortage shortage = {.freed = connection->stream.freed + 1};
    wait_for_space(connection, &shortage);
    assert(client->ctx->waiting_senders == 1 && is_readable(fd));
    poll_empty(qp);
    assert(looks_again_soon(connection));
    cancel_space_wait(connection);
    assert(client->ctx->waiting_senders == 0);
    wake(connection);
    poll_empty(qp);
    assert(sleeps(connection));

    /* The first poll of an accepted stream returns its first bytes without
     * another wake, so the sleep after it is not cut short. */
    accepted = dmesh_accept(server);
    assert(accepted != NULL && dmesh_qp_fd(accepted) >= 0);
    clear_fd(accepted->eq->event_fd);
    expect_received(server, accepted, 64);
    assert(!is_readable(accepted->eq->epoll_fd));
    poll_empty(accepted);
    assert(sleeps(accepted->eq));

    /* A receive raises the fd of the QP it is for and no other, and polling
     * returns it. */
    send_bytes(accepted, 32);
    assert(is_readable(fd) && !is_readable(accepted->eq->epoll_fd));
    expect_received(client, qp, 32);

    /* What arrives after the drain of an empty poll and before its arm raises
     * nothing; the same poll returns it. */
    test_on_flow_arm = send_reply;
    expect_received(client, qp, 16);
    assert(!is_readable(fd));
    poll_empty(qp);
    assert(sleeps(connection));

    test_release_sent();
    poll_empty(qp);
    assert(!send_stream_is_in_flight(&connection->stream));
    assert(dmesh_destroy_qp(accepted) == 0 && dmesh_abort_qp(qp) == 0);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
    puts("native_polling_test: PASS");
    return 0;
}
