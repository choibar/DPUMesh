/* A DPUmesh echo server. The channel is its listening socket: dmesh_accept()
 * returns each inbound stream as a QP with its own fd. For clarity it serves one
 * stream at a time and closes those that come meanwhile. */
#include <errno.h>
#include <poll.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <dpumesh/dmesh.h>

#define EVENT_BATCH 16
#define PENDING_MAX 4096

/* The stream it serves, and what it has to send back. */
struct stream {
    dmesh_qp_t *qp; /* NULL while there is none */
    uint8_t pending[PENDING_MAX];
    size_t pending_length;
};

static void end_stream(struct stream *stream)
{
    dmesh_destroy_qp(stream->qp);
    *stream = (struct stream){.qp = NULL};
}

/* Returns false when the channel is gone. */
static bool accept_streams(dmesh_channel_t *channel, struct stream *stream)
{
    dmesh_qp_t *qp;

    while ((qp = dmesh_accept(channel)) != NULL) {
        if (stream->qp != NULL)
            dmesh_destroy_qp(qp);
        else
            stream->qp = qp;
    }
    return errno == EAGAIN;
}

/* Returns false at the end of the stream. */
static bool receive(dmesh_channel_t *channel, struct stream *stream)
{
    dmesh_event_t events[EVENT_BATCH];
    bool is_open = true;
    int count;

    /* Until it returns 0: only then does the fd wait for new events. */
    while ((count = dmesh_poll_qp(stream->qp, events, EVENT_BATCH)) > 0) {
        for (int i = 0; i < count; ++i) {
            const dmesh_event_t *event = &events[i];
            if (event->type == DMESH_EVENT_RECV &&
                event->len <= PENDING_MAX - stream->pending_length) {
                memcpy(stream->pending + stream->pending_length, event->buf, event->len);
                stream->pending_length += event->len;
            } else if (event->type != DMESH_EVENT_TX_READY) {
                is_open = false;
            }
            dmesh_release_rx_buffer(channel, &events[i]);
        }
    }
    return is_open && count == 0;
}

/* Returns false when the stream is broken. Without space to send, the bytes wait
 * for DMESH_EVENT_TX_READY. */
static bool send_back(struct stream *stream)
{
    uint32_t length = (uint32_t)stream->pending_length;

    if (length == 0)
        return true;
    void *buffer = dmesh_alloc(stream->qp, length);
    if (buffer == NULL)
        return errno == EAGAIN;
    memcpy(buffer, stream->pending, length);
    stream->pending_length = 0;
    return dmesh_post_send(stream->qp, buffer, length) == 0;
}

int main(void)
{
    const char *service = getenv("DPUMESH_SERVICE");
    struct stream stream = {.qp = NULL};

    if (service == NULL) {
        fprintf(stderr, "DPUMESH_SERVICE must be this server's Service target (host:port)\n");
        return 2;
    }
    dmesh_channel_t *channel = dmesh_create_channel();
    if (channel == NULL) {
        perror("dmesh_create_channel");
        return 1;
    }
    fprintf(stderr, "hello server ready as %s\n", service);
    do {
        struct pollfd fds[] = {
            {.fd = dmesh_channel_fd(channel), .events = POLLIN},
            {.fd = stream.qp != NULL ? dmesh_qp_fd(stream.qp) : -1, .events = POLLIN},
        };
        if (poll(fds, 2, -1) < 0 && errno != EINTR)
            break;
        if (stream.qp != NULL && !(receive(channel, &stream) && send_back(&stream)))
            end_stream(&stream);
    } while (accept_streams(channel, &stream));
    perror("dmesh_accept");
    end_stream(&stream);
    dmesh_destroy_channel(channel);
    return 1;
}
