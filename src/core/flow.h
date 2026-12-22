#ifndef DMESH_FLOW_H
#define DMESH_FLOW_H

/*
 * The flows of the channel as the core uses them: which flow ids are taken, how
 * a flow opens and closes, which sent bytes the DPU has copied, and which
 * received batches the application holds. Tests put a transport in memory
 * behind this interface.
 *
 * A flow id is 1..DMESH_MAX_FLOWS. One thread at a time polls a flow and one
 * sends on it. Those two and dmesh_flow_release may run in parallel. Functions
 * that return int give 0, or -1 with errno, unless they say otherwise.
 */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct dmesh_flows;

/* Opens the channel as the environment describes it (design/HOST.md) and, when
 * the environment names a service or a port, starts to serve that. */
int dmesh_flows_open(size_t send_bytes, struct dmesh_flows **out);
/* EBUSY while the application holds a received batch. After a failure the DPU
 * may still access the shared memory, so it stays; the close can be tried
 * again. */
int dmesh_flows_close(struct dmesh_flows *flows);
uint8_t *dmesh_flows_send_memory(const struct dmesh_flows *flows);
/* Where received bytes are: a batch's token is its offset here. */
const uint8_t *dmesh_flows_receive_memory(const struct dmesh_flows *flows);
/* The id of the service this process provides, or DMESH_SVC_NONE. */
int dmesh_flows_service(const struct dmesh_flows *flows);

/* Does the session's work and returns the flows, bit (id - 1) each, that have
 * to be polled. */
uint32_t dmesh_flows_progress(struct dmesh_flows *flows);
/* The flows that the DPU closed or broke or raised a request on since the last
 * call: a flow's own fd does not tell. */
uint32_t dmesh_flows_take_news(struct dmesh_flows *flows);
/* The errno of a failed session, or 0. A failed session never recovers. */
int dmesh_flows_error(const struct dmesh_flows *flows);
/* The session's fd is readable, once armed, when dmesh_flows_progress has work.
 * Progress after the arm: what arrived before raises nothing. */
int dmesh_flows_fd(struct dmesh_flows *flows);
int dmesh_flows_arm(struct dmesh_flows *flows);

/* Takes a flow id for a client flow; 0 with ENOSPC when there is none. The id
 * stays taken until dmesh_flow_free. */
uint32_t dmesh_flow_reserve(struct dmesh_flows *flows);
/* Opens a client flow under a reserved id and waits for the DPU. */
int dmesh_flow_connect(struct dmesh_flows *flows, uint32_t flow_id, int service_id);
/* Closes a flow that carried nothing, and waits for the DPU. */
int dmesh_flow_disconnect(struct dmesh_flows *flows, uint32_t flow_id);
/* Starts to close a flow. Sent bytes the DPU has not copied yet are lost. Poll
 * the flow until DMESH_FLOW_CLOSED. */
int dmesh_flow_close(struct dmesh_flows *flows, uint32_t flow_id);
/* Gives the id back once no flow is open under it. It is used again only after
 * the application released every batch it holds. */
void dmesh_flow_free(struct dmesh_flows *flows, uint32_t flow_id);
/* The connection's local port. */
uint16_t dmesh_flow_port(const struct dmesh_flows *flows, uint32_t flow_id);

/* Sends 1..SEND_UNIT_BYTES bytes at an offset of the send memory. They have to
 * stay unchanged until DMESH_FLOW_SENT, which brings back `end`. At most
 * SEND_UNITS_IN_FLIGHT sends may wait for that. */
int dmesh_flow_send(struct dmesh_flows *flows, uint32_t flow_id, uint32_t offset,
                    uint32_t bytes, uint64_t end);
/* Ends the sending half: the peer reads end of stream after everything sent so
 * far, and the flow receives on. */
int dmesh_flow_shutdown(struct dmesh_flows *flows, uint32_t flow_id);

enum dmesh_flow_event_type {
    DMESH_FLOW_RECEIVED = 1,
    DMESH_FLOW_SENT, /* the DPU copied the oldest sends */
    DMESH_FLOW_FAILED,
    DMESH_FLOW_REQUESTED, /* dmesh_flow_take_request has something */
    DMESH_FLOW_CLOSED     /* a flow whose close was started; nothing follows */
};

struct dmesh_flow_event {
    enum dmesh_flow_event_type type;
    union {
        struct {
            int32_t token;  /* of the batch, for dmesh_flow_release */
            uint32_t bytes; /* 0 = end of stream, with nothing to release */
        } received;
        struct {
            uint32_t sends;
            uint64_t end; /* of the last of them */
        } sent;
        int error;
    };
};

/* Fills in up to max_events events and returns their number. */
int dmesh_flow_poll(struct dmesh_flows *flows, uint32_t flow_id,
                    struct dmesh_flow_event *events, int max_events);
void dmesh_flow_release(struct dmesh_flows *flows, int32_t token);
/* The fd of a flow id, the same for all its flows, is readable, once armed, when
 * a batch arrived; was_raised tells the arm that it was. Poll after the arm.
 * Returns whether the DPU still has sent bytes to copy, which raises no fd. */
int dmesh_flow_fd(struct dmesh_flows *flows, uint32_t flow_id);
bool dmesh_flow_arm(struct dmesh_flows *flows, uint32_t flow_id, bool was_raised);

/* What the DPU asks of the clients of a flow's destination. */
struct dmesh_flow_request {
    uint32_t type;  /* DMESH_SESSION_PREPARE or DMESH_SESSION_SCALE */
    uint32_t count; /* SCALE: connections each client should keep */
    uint32_t token; /* SCALE: goes into the answer */
    uint32_t ip;    /* the destination, network byte order */
    uint16_t port;
};
bool dmesh_flow_take_request(struct dmesh_flows *flows, uint32_t flow_id,
                             struct dmesh_flow_request *request);
/* The answers: this flow is the spare a PREPARE asked for, and how many clients
 * took a SCALE. */
int dmesh_flow_spare_ready(struct dmesh_flows *flows, uint32_t flow_id);
int dmesh_flow_scale_ack(struct dmesh_flows *flows, uint32_t flow_id, uint32_t token,
                         uint32_t applied);

#endif
