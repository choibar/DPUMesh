#ifndef DMESH_CHANNEL_H
#define DMESH_CHANNEL_H

/*
 * A process's session with the DPU: its control connection, the memory it
 * shares (shared_memory.h) and its flows. src/core uses the transport through
 * this file only, so no DOCA type appears here.
 *
 * A flow is named by its id, 1..DMESH_MAX_FLOWS, which is also its place in
 * the shared memory. The caller serializes the calls on one flow; calls on
 * different flows and on the channel may run in parallel.
 *
 * Functions that return int give 0, or -1 with errno, unless they say
 * otherwise. A failed session (its errno, sticky) fails every flow.
 */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "session_protocol.h"

struct channel;

struct channel_config {
    /* The device: an IB device name, which a host SF given to the Pod is known
     * by (it reports its parent's PCI address), or if NULL a PCI address. */
    const char *ibdev_name;
    const char *pci_address;
    const char *server_name; /* the DPU's Comch server */
    size_t send_bytes;
};

/* Opens the device, connects to the DPU and registers the shared memory. */
int channel_open(const struct channel_config *config, struct channel **out);
/* Closes the flows left and frees the channel. No other call may be running.
 * On failure the DPU may still access the shared memory, so it stays, and the
 * close can be tried again. */
int channel_close(struct channel *channel);

/* The session's send memory. */
uint8_t *channel_send_memory(const struct channel *channel);
/* Flow id's window is the DMESH_WINDOW_BYTES at (id - 1) * DMESH_WINDOW_BYTES. */
uint8_t *channel_windows(const struct channel *channel);

/* Receives and handles the control messages that arrived, and keeps an idle
 * session honest with a PING. */
int channel_progress(struct channel *channel);
/* The flows, bit (id - 1) each, that got CLOSED, ERROR or a request since the
 * last call. Those are not what a flow's own fd reports. */
uint32_t channel_take_news(struct channel *channel);
/* The channel's readiness fd. After channel_arm the next control message makes
 * it readable; arming also clears it. Call channel_progress after the arm: a
 * message that came before raises nothing. */
int channel_fd(struct channel *channel);
int channel_arm(struct channel *channel);

/* Registers this process as the server of ip:port (network, host order). */
int channel_listen(struct channel *channel, uint32_t ip, uint16_t port);

/* A worker of the proxy asks for a connection to this server. It is answered
 * by a flow opened for it, or by a rejection. */
struct channel_backend_request {
    uint32_t worker;
    uint32_t token; /* never 0 */
};
/* Takes one that waits, if any. */
bool channel_take_backend_request(struct channel *channel,
                                  struct channel_backend_request *request);
void channel_reject_backend_request(struct channel *channel,
                                    const struct channel_backend_request *request, int error);

/* Whether a flow can open under this id: also completes a failed open whose
 * CLOSED came late. */
bool channel_flow_is_free(struct channel *channel, uint32_t flow_id);
/* Opens a client flow and waits for the DPU's READY. */
int channel_flow_open(struct channel *channel, uint32_t flow_id,
                      const struct dmesh_flow_identity *identity);
/* Opens a flow without waiting: start sends OPEN, or for a backend flow the
 * answer to `request`; finish returns 0 once READY arrived, 1 before, or -1
 * when the open failed or timed out, and then the flow has to be closed.
 * channel_progress receives READY. */
int channel_flow_open_start(struct channel *channel, uint32_t flow_id,
                            const struct dmesh_flow_identity *identity,
                            const struct channel_backend_request *request);
int channel_flow_open_finish(struct channel *channel, uint32_t flow_id);
/* Closes a flow and waits for CLOSED: from then on the DPU does not access its
 * ring or window. After a failure the flow is still open and can be closed
 * again. */
int channel_flow_close(struct channel *channel, uint32_t flow_id);
/* The same without waiting; start can be repeated until it succeeds. */
int channel_flow_close_start(struct channel *channel, uint32_t flow_id);
int channel_flow_close_finish(struct channel *channel, uint32_t flow_id);
/* Ends the sending half: the proxy reads end of stream after every descriptor
 * posted so far. */
int channel_flow_shutdown(struct channel *channel, uint32_t flow_id);
/* 0 while the flow is open, 1 once the DPU closed it, -1 when it is broken. */
int channel_flow_status(struct channel *channel, uint32_t flow_id);
/* Whether status, request and next_batch would all report nothing. */
bool channel_flow_is_idle(struct channel *channel, uint32_t flow_id);

/* Sends one descriptor, bytes at an offset of the send memory, which has to
 * stay unchanged until the DPU copied it. Needs a free ring entry. Returns the
 * number of descriptors posted on the flow so far. */
uint64_t channel_flow_post(struct channel *channel, uint32_t flow_id, uint32_t offset,
                           uint32_t bytes);
/* Descriptors copied so far, in the order they were posted. */
uint64_t channel_flow_completed(struct channel *channel, uint32_t flow_id);

struct channel_batch {
    uint64_t sequence; /* 1, 2, ... on a flow */
    uint32_t offset;   /* in the window's data ring */
    uint32_t bytes;
};
/* Returns 1 with the flow's next received batch, 0 when none waits, -1 at the
 * end of the stream. */
int channel_flow_next_batch(struct channel *channel, uint32_t flow_id,
                            struct channel_batch *batch);
/* Tells the DPU that the batches up to `sequence`, `bytes` in all, are read. */
void channel_flow_release(struct channel *channel, uint32_t flow_id, uint64_t sequence,
                          uint64_t bytes);

/* A flow id's readiness fd, the same for all its flows. After arm the next
 * received batch makes it readable; arming also clears it. progress completes
 * the wait that a batch ended. */
int channel_flow_fd(struct channel *channel, uint32_t flow_id);
int channel_flow_arm(struct channel *channel, uint32_t flow_id);
void channel_flow_progress(struct channel *channel, uint32_t flow_id);

/* What the DPU asks of the clients of a flow's destination. */
struct channel_flow_request {
    uint32_t type;  /* DMESH_SESSION_PREPARE or DMESH_SESSION_SCALE */
    uint32_t count; /* SCALE: connections each client should keep */
    uint32_t token; /* SCALE: goes into the answer */
};
/* Whether a request arrived since the last call. */
bool channel_flow_take_request_notice(struct channel *channel, uint32_t flow_id);
/* Takes the flow's next request, if any. */
bool channel_flow_take_request(struct channel *channel, uint32_t flow_id,
                               struct channel_flow_request *request);
/* The answers: this flow is the spare a PREPARE asked for, and how many clients
 * took a SCALE. */
int channel_flow_spare_ready(struct channel *channel, uint32_t flow_id);
int channel_flow_scale_ack(struct channel *channel, uint32_t flow_id, uint32_t token,
                           uint32_t applied);

#endif
