#ifndef DMESH_SESSION_H
#define DMESH_SESSION_H

/*
 * The Comch endpoints that host processes connect to, and the session each of
 * them has: who the process is, and what it was told about its flows. Only the
 * dispatcher's thread uses them. session.c brings sessions up and down;
 * dispatcher.c serves what an accepted session asks for.
 */
#include <stdbool.h>
#include <stdint.h>

#include <doca_comch.h>

#include "doca_util.h"
#include "session_protocol.h"

struct dmesh_dispatcher;

#define DMESH_MAX_SESSIONS 64u /* per endpoint */

enum dmesh_session_state {
    DMESH_SESSION_STATE_FREE,
    DMESH_SESSION_STATE_CONNECTED,   /* its HELLO is awaited */
    DMESH_SESSION_STATE_CHALLENGED,  /* its Pod's identity is awaited */
    DMESH_SESSION_STATE_REGISTERING, /* the identity is not in the topology yet; retried */
    DMESH_SESSION_STATE_ACCEPTED,    /* usable; HELLO_ACK is still to be sent */
    DMESH_SESSION_STATE_OPEN,
    DMESH_SESSION_STATE_CLOSING, /* kept until its flows and sends are done */
};

/* A flow id's last flow, once it left the dispatcher's table. */
struct dmesh_session_flow {
    uint32_t generation;
    bool closed, closed_unsent;
};

/* A connection that a worker needs to the session's server. */
struct dmesh_backend_request {
    uint32_t token; /* 0: neither requested nor open */
    bool sent;
};

struct dmesh_session {
    struct dmesh_endpoint *endpoint;
    uint64_t id;    /* of the record, the same for each of its sessions */
    uint64_t epoch; /* tells those apart */
    enum dmesh_session_state state;
    struct doca_comch_connection *connection; /* NULL once the host is gone */
    unsigned sends_pending;

    uint64_t accept_deadline_ms, register_again_ms;
    bool challenge_unsent;
    uint8_t nonce[DMESH_SESSION_NONCE_SIZE];
    uint8_t assertion[DMESH_SESSION_REG_ASSERTION_SIZE];

    uint32_t session_page_export_bytes; /* TAILS */
    uint8_t session_page_export[DMESH_SESSION_EXPORT_MAX];

    uint32_t listen_ip;
    uint16_t listen_port; /* 0: the process does not listen */
    bool listen_unanswered;
    int32_t listen_status;

    struct dmesh_session_flow flows[DMESH_MAX_FLOWS];                 /* by flow id - 1 */
    struct dmesh_backend_request backends[DMESH_SESSION_MAX_WORKERS]; /* by worker */
};

/* A Comch server on one host function. */
struct dmesh_endpoint {
    struct dmesh_dispatcher *dispatcher;
    /* The host function was given to one Pod, whose identity its sessions take. */
    bool is_dedicated;
    uint16_t vhca_id;
    struct doca_dev *device;
    struct doca_dev_rep *representor;
    struct doca_pe *engine;
    struct doca_comch_server *server;
    struct dmesh_session sessions[DMESH_MAX_SESSIONS];
};

/* Starts serving host processes under `server_name`, as the endpoint `index` of
 * the dispatcher. The host function is the one at `representor_pci`, or the
 * dedicated one with `vhca_id`: a host SF reports its parent's PCI address. */
doca_error_t dmesh_endpoint_start(struct dmesh_endpoint *endpoint, unsigned index,
                                  const char *device_pci, const char *representor_pci,
                                  const char *server_name);
/* Takes what arrived, and arms the engine for the next poll. */
void dmesh_endpoint_progress(struct dmesh_endpoint *endpoint);
/* Sends the replies the sessions are owed, and moves their set-up and end on. */
void dmesh_endpoint_advance(struct dmesh_endpoint *endpoint);

/* Whether the session is past its registration and not closing. */
static inline bool dmesh_session_usable(const struct dmesh_session *session)
{
    return session->state == DMESH_SESSION_STATE_ACCEPTED ||
           session->state == DMESH_SESSION_STATE_OPEN;
}

/* Sends one message. A caller that must get it through keeps it and tries again
 * while dmesh_send_again says so. */
doca_error_t dmesh_session_send(struct dmesh_session *session, uint16_t type, uint32_t flow_id,
                                uint32_t generation, int32_t status, const void *payload,
                                size_t payload_bytes);
static inline bool dmesh_send_again(doca_error_t result)
{
    return result == DOCA_ERROR_AGAIN || result == DOCA_ERROR_NO_MEMORY ||
           result == DOCA_ERROR_IN_PROGRESS;
}

/* Ends the session: its flows close, then the host is disconnected. */
void dmesh_session_fail(struct dmesh_session *session);

#endif
