/* A DPUmesh client: sends one message to an echo service and prints the reply.
 * It waits for the QP and for the channel, whose work dmesh_accept() does: every
 * process does that, also one that accepts nothing. */
#include <errno.h>
#include <poll.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <dpumesh/dmesh.h>

#define EVENT_BATCH     16
#define MESSAGE_MAX     4096
#define WAIT_TIMEOUT_MS 5000

struct reply {
    char bytes[MESSAGE_MAX];
    size_t length;
};

static bool add_to_reply(struct reply *reply, const dmesh_event_t *event)
{
    if (event->len > sizeof(reply->bytes) - reply->length)
        return false;
    memcpy(reply->bytes + reply->length, event->buf, event->len);
    reply->length += event->len;
    return true;
}

/* Waits for work and does it. Returns false when the stream or the channel
 * failed, or nothing came in time. */
static bool make_progress(dmesh_channel_t *channel, dmesh_qp_t *qp, struct reply *reply)
{
    struct pollfd fds[] = {
        {.fd = dmesh_channel_fd(channel), .events = POLLIN},
        {.fd = dmesh_qp_fd(qp), .events = POLLIN},
    };
    dmesh_event_t events[EVENT_BATCH];
    bool is_ok = true;
    int count;

    do {
        count = poll(fds, 2, WAIT_TIMEOUT_MS);
    } while (count < 0 && errno == EINTR);
    if (count <= 0)
        return false;
    if (dmesh_accept(channel) != NULL || errno != EAGAIN)
        return false;
    /* Until it returns 0: only then does the fd wait for new events. */
    while ((count = dmesh_poll_qp(qp, events, EVENT_BATCH)) > 0) {
        for (int i = 0; i < count; ++i) {
            if (events[i].type == DMESH_EVENT_RECV)
                is_ok &= add_to_reply(reply, &events[i]);
            else if (events[i].type == DMESH_EVENT_RECV_FIN ||
                     events[i].type == DMESH_EVENT_TX_ERROR)
                is_ok = false;
            dmesh_release_rx_buffer(channel, &events[i]);
        }
    }
    return is_ok && count == 0;
}

static bool exchange(dmesh_channel_t *channel, dmesh_qp_t *qp, const char *message)
{
    uint32_t length = (uint32_t)strlen(message);
    struct reply reply = {.length = 0};
    void *buffer;

    while ((buffer = dmesh_alloc(qp, length)) == NULL)
        if (errno != EAGAIN || !make_progress(channel, qp, &reply))
            return false;
    memcpy(buffer, message, length);
    if (dmesh_post_send(qp, buffer, length) != 0)
        return false;
    while (reply.length < length)
        if (!make_progress(channel, qp, &reply))
            return false;
    if (reply.length != length || memcmp(reply.bytes, message, length) != 0) {
        fprintf(stderr, "the reply is not the message\n");
        return false;
    }
    fwrite(reply.bytes, 1, reply.length, stdout);
    return true;
}

int main(int argc, char **argv)
{
    const char *target = argc > 1 ? argv[1] : "echo-dpumesh:9095";
    const char *message = argc > 2 ? argv[2] : "hello from DPUmesh\n";
    size_t length = strlen(message);

    if (getenv("DPUMESH_SERVICE") != NULL || length == 0 || length > MESSAGE_MAX) {
        fprintf(stderr, "usage: env -u DPUMESH_SERVICE %s [host:port] [message]\n", argv[0]);
        return 2;
    }
    dmesh_channel_t *channel = dmesh_create_channel();
    dmesh_qp_t *qp = channel != NULL ? dmesh_create_qp(channel, target) : NULL;
    bool is_ok = qp != NULL && exchange(channel, qp, message);
    if (!is_ok)
        fprintf(stderr, "no echo from %s: %s\n", target, strerror(errno));
    dmesh_destroy_qp(qp);
    dmesh_destroy_channel(channel);
    return is_ok ? 0 : 1;
}
