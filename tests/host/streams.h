/* Small steps that several tests of the library take on its QPs. Include after
 * memory_flows.c. */
#ifndef DMESH_TEST_STREAMS_H
#define DMESH_TEST_STREAMS_H

#include <poll.h>

static inline bool is_readable(int fd)
{
    struct pollfd poll_fd = {.fd = fd, .events = POLLIN};
    return poll(&poll_fd, 1, 0) == 1;
}

/* A channel that serves `service`. */
static inline dmesh_channel_t *open_server(const char *service)
{
    setenv("DPUMESH_SERVICE", service, 1);
    dmesh_channel_t *channel = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    assert(channel != NULL);
    return channel;
}

static inline void send_bytes(dmesh_qp_t *qp, uint32_t bytes)
{
    void *message = dmesh_alloc(qp, bytes);
    assert(message != NULL);
    memset(message, 7, bytes);
    assert(dmesh_post_send(qp, message, bytes) == 0);
}

static inline void poll_empty(dmesh_qp_t *qp)
{
    dmesh_event_t event;
    assert(dmesh_poll_qp(qp, &event, 1) == 0);
}

/* One receive of `bytes`, and nothing after it. */
static inline void expect_received(dmesh_channel_t *channel, dmesh_qp_t *qp, uint32_t bytes)
{
    dmesh_event_t events[2];
    assert(dmesh_poll_qp(qp, events, 2) == 1);
    assert(events[0].type == DMESH_EVENT_RECV && events[0].qp == qp && events[0].len == bytes);
    dmesh_release_rx_buffer(channel, &events[0]);
}

#endif
