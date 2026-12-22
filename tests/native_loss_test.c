/* A lost session: by default the process ends as soon as its channel's poller
 * sees the loss. With DPUMESH_EXIT_ON_LOSS=0 every fd stays readable, accepts
 * and polls report the error after what arrived before it, and connects fail. */
#include <poll.h>
#include <stdio.h>
#include <sys/wait.h>

#include "src/core/dmesh_core.c"
#include "support/memory_flows.c"

static bool is_readable(int fd)
{
    struct pollfd poll_fd = {.fd = fd, .events = POLLIN};
    return poll(&poll_fd, 1, 0) == 1;
}

/* A server that sleeps with nothing to accept. */
static dmesh_channel_t *idle_server(void)
{
    setenv("DPUMESH_SERVICE", TEST_SERVICE, 1);
    dmesh_channel_t *channel = dmesh_create_channel();
    unsetenv("DPUMESH_SERVICE");
    assert(channel != NULL);
    assert(dmesh_accept(channel) == NULL && errno == EAGAIN);
    return channel;
}

static void test_exit(void)
{
    int status = 0;
    pid_t child = fork();

    assert(child >= 0);
    if (child == 0) {
        dmesh_channel_t *channel = idle_server();
        test_session_error = ECONNRESET;
        (void)dmesh_accept(channel);
        _exit(0); /* not reached */
    }
    assert(waitpid(child, &status, 0) == child);
    assert(WIFEXITED(status) && WEXITSTATUS(status) == DMESH_EXIT_LOST);
}

int main(void)
{
    dmesh_event_t events[4];

    test_exit();

    setenv("DPUMESH_EXIT_ON_LOSS", "0", 1);
    dmesh_channel_t *server = idle_server();
    dmesh_channel_t *client = dmesh_create_channel();
    assert(client != NULL);
    dmesh_qp_t *qp = dmesh_create_qp(client, TEST_SERVICE);
    assert(qp != NULL && dmesh_qp_fd(qp) >= 0);
    void *request = dmesh_alloc(qp, 8);
    assert(request != NULL && dmesh_post_send(qp, request, 8) == 0);
    dmesh_qp_t *accepted = dmesh_accept(server);
    assert(accepted != NULL);
    while (dmesh_poll_qp(qp, events, 4) != 0)
        ;

    test_session_error = ECONNRESET;
    errno = 0;
    assert(dmesh_accept(server) == NULL && errno == ECONNRESET);
    /* A sleeper comes back for the error. */
    struct pollfd fd = {.fd = dmesh_channel_fd(server), .events = POLLIN};
    assert(poll(&fd, 1, 1000) == 1);
    errno = 0;
    assert(dmesh_accept(server) == NULL && errno == ECONNRESET); /* sticky */
    /* What arrived before the loss is received first. */
    assert(dmesh_poll_qp(accepted, events, 4) == 1 && events[0].type == DMESH_EVENT_RECV);
    dmesh_release_rx_buffer(server, &events[0]);
    errno = 0;
    assert(dmesh_poll_qp(accepted, events, 4) == -1 && errno == ECONNRESET);

    /* A connect meets the loss even before the channel's poller does. */
    errno = 0;
    assert(dmesh_create_qp(client, TEST_SERVICE) == NULL && errno == ECONNRESET);
    assert(is_readable(qp->eq->epoll_fd));
    errno = 0;
    assert(dmesh_accept(client) == NULL && errno == ECONNRESET);
    errno = 0;
    assert(dmesh_poll_qp(qp, events, 4) == -1 && errno == ECONNRESET);
    assert(is_readable(qp->eq->epoll_fd));
    (void)dmesh_abort_qp(qp);
    (void)dmesh_abort_qp(accepted);
    assert(dmesh_destroy_channel(client) == 0 && dmesh_destroy_channel(server) == 0);
    puts("native_loss_test: PASS");
    return 0;
}
