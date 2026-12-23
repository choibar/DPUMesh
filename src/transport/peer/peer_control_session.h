#ifndef DMESH_PEER_CONTROL_SESSION_H
#define DMESH_PEER_CONTROL_SESSION_H
#include "peer_control_protocol.h"
#include "peer_tls.h"
#include "peer_carrier.h"

/* One DPU-to-DPU control connection: mutual TLS, a peer key pinned to the held
 * topology, HELLO, and a lease renewed by PING. Its owner (the peer manager or
 * the node pool) drives it from one thread. It carries no data frames. Paired-host
 * control is in local_control_session.h. */
struct peer_control_session;

struct peer_control_session_config {
    struct peer_sec_hello local; /* the nonce is replaced by a fresh one */
    char remote_node[PEER_SEC_NAME_MAX];
    uint8_t remote_key[32]; /* from a held, verified authority snapshot */
    uint64_t authority_deadline_ns;
    uint64_t setup_timeout_ns;
    uint64_t control_lease_ns;
    /* 0 accepted, 1 retry without side effects, -1 protocol or authorization
     * fault. The body is borrowed for the call only. */
    int (*message)(void *, const struct peer_sec_header *, const uint8_t *);
    void *message_ctx;
    /* An inbound connection does not know its peer until TLS authenticates the
     * peer's key. With remote_node empty, this is called once after the
     * handshake: 1 names the node the held authority snapshot binds to `key`,
     * and that name and key become the pin; anything else refuses the
     * connection. */
    int (*resolve)(void *, const uint8_t key[32], char node[PEER_SEC_NAME_MAX]);
    void *resolve_ctx;
};

/* Borrows the TLS context and, on success, owns the carrier connection. The
 * caller progresses the carrier context, which can serve many peers. */
int peer_control_session_new(const struct peer_control_session_config *, struct peer_tls_ctx *,
                             int initiator, const struct peer_carrier_ops *, void *carrier_conn,
                             uint64_t now_ns, struct peer_control_session **out);
/* Associations borrow this connection's TLS object: fence and release them
 * first, also after a fault. */
void peer_control_session_free(struct peer_control_session *);

/* 0, or -1 once the session faulted; a fault is permanent. */
int peer_control_session_progress(struct peer_control_session *, uint64_t now_ns);
int peer_control_session_faulted(const struct peer_control_session *);
/* HELLO is done and both the control lease and the authority still hold. */
int peer_control_session_ready(const struct peer_control_session *, uint64_t now_ns);

/* NULL before HELLO is done. */
const uint8_t *peer_control_session_id(const struct peer_control_session *);
const struct peer_sec_hello *peer_control_session_remote(const struct peer_control_session *);
/* NULL unless ready. */
struct peer_tls_conn *peer_control_session_tls(struct peer_control_session *, uint64_t now_ns);
/* The lease as last renewed; 0 before HELLO is done or after a fault. */
uint64_t peer_control_session_lease_deadline(const struct peer_control_session *);
/* Whether the binding names this session and its two ends. */
int peer_control_session_binding_valid(const struct peer_control_session *,
                                       const struct peer_sec_binding *, unsigned local_endpoint,
                                       uint64_t now_ns);

/* 1 queued, 0 queue full, -1 not ready or invalid. The body is copied. */
int peer_control_session_send(struct peer_control_session *, uint16_t type,
                              const uint8_t association[16], uint64_t epoch, const void *body,
                              size_t len, uint64_t now_ns);
/* Extends the authority deadline. Only a newer verified snapshot may do so, and
 * an expired session cannot be revived. */
int peer_control_session_authority(struct peer_control_session *, uint64_t generation,
                                   uint64_t deadline_ns, uint64_t now_ns);
#endif
