#include "peer_control_session.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#define DIGEST_LEN      32u /* SHA-256 */
#define CHALLENGE_LEN   16u
#define HELLO_BODY_MAX  1024u
#define FRAMES_PER_STEP 16u

struct frame {
    size_t len;
    uint8_t bytes[PEER_SEC_FRAME_MAX];
};

struct peer_control_session {
    struct peer_control_session_config config;
    struct peer_sec_hello remote;
    struct peer_tls_conn *tls;
    const struct peer_carrier_ops *ops;
    void *carrier_conn;
    int faulted, hello_sent, ready;
    uint8_t id[16];

    uint64_t last_now, setup_deadline, lease_deadline, authority_generation;
    uint64_t next_ping;
    int ping_pending;
    uint8_t challenge[CHALLENGE_LEN];

    /* Operations number the frames of each direction from 1. The receiver
     * accepts a repeat of the last one only when it is byte for byte the same. */
    uint64_t sent_operations, received_operations;
    uint8_t last_digest[DIGEST_LEN];

    struct frame queue[PEER_CONTROL_SESSION_QUEUE_CAP];
    unsigned queue_head, queue_count;
    /* A record the wire refused is kept and sent again as it is: encrypting it
     * twice would break the TLS sequence. */
    uint8_t ciphertext[PEER_CARRIER_MSG_MAX];
    size_t ciphertext_len;

    uint8_t plaintext[PEER_SEC_FRAME_MAX];
    size_t plaintext_len;
    int rx_blocked; /* the owner asked for a retry of the first frame there */
};

static uint64_t after(uint64_t now, uint64_t delta)
{
    return delta > UINT64_MAX - now ? UINT64_MAX : now + delta;
}

static int fault_at(struct peer_control_session *session, unsigned line)
{
    if (!session->faulted)
        fprintf(stderr,
                "[node control] FIRST_FAULT peer=%s caller_line=%u ready=%d sent=%llu "
                "received=%llu queued=%u plain_len=%zu\n",
                session->config.remote_node, line, session->ready,
                (unsigned long long)session->sent_operations,
                (unsigned long long)session->received_operations, session->queue_count,
                session->plaintext_len);
    session->faulted = 1;
    return -1;
}

/* The line tells which check failed. */
#define fault(session) fault_at((session), __LINE__)

/* ---- State ----------------------------------------------------------------- */

static int is_transport_faulted(const struct peer_control_session *session)
{
    return peer_tls_faulted(session->tls) || session->ops->faulted(session->carrier_conn);
}

int peer_control_session_faulted(const struct peer_control_session *session)
{
    return session->faulted || is_transport_faulted(session);
}

static int is_expired(const struct peer_control_session *session, uint64_t now)
{
    uint64_t deadline = session->ready ? session->lease_deadline : session->setup_deadline;
    return now < session->last_now || now >= deadline ||
           now >= session->config.authority_deadline_ns;
}

int peer_control_session_ready(const struct peer_control_session *session, uint64_t now)
{
    return session->ready && !peer_control_session_faulted(session) &&
           !is_expired(session, now);
}

const uint8_t *peer_control_session_id(const struct peer_control_session *session)
{
    return session->ready ? session->id : NULL;
}

const struct peer_sec_hello *peer_control_session_remote(
    const struct peer_control_session *session)
{
    return session->ready ? &session->remote : NULL;
}

struct peer_tls_conn *peer_control_session_tls(struct peer_control_session *session,
                                               uint64_t now)
{
    return peer_control_session_ready(session, now) ? session->tls : NULL;
}

uint64_t peer_control_session_lease_deadline(const struct peer_control_session *session)
{
    return session->ready && !session->faulted ? session->lease_deadline : 0;
}

int peer_control_session_binding_valid(const struct peer_control_session *session,
                                       const struct peer_sec_binding *binding, unsigned local,
                                       uint64_t now)
{
    if (!peer_control_session_ready(session, now) || !peer_sec_binding_valid(binding) ||
        strcmp(binding->cluster, session->config.local.cluster) ||
        memcmp(binding->session, session->id, sizeof(session->id)))
        return 0;

    for (unsigned i = 0; i < 2; i++) {
        const struct peer_sec_endpoint *endpoint = &binding->endpoint[i];
        const struct peer_sec_hello *hello =
            i == local ? &session->config.local : &session->remote;
        if (strcmp(endpoint->node, hello->node) ||
            memcmp(endpoint->public_key, hello->public_key, sizeof(hello->public_key)) ||
            memcmp(endpoint->boot, hello->boot, sizeof(hello->boot)))
            return 0;
    }
    return 1;
}

int peer_control_session_authority(struct peer_control_session *session, uint64_t generation,
                                   uint64_t deadline, uint64_t now)
{
    if (peer_control_session_faulted(session) || is_expired(session, now) ||
        generation <= session->authority_generation || deadline <= now)
        return -1;

    session->authority_generation = generation;
    session->config.authority_deadline_ns = deadline;
    session->last_now = now;
    return 0;
}

/* ---- Life cycle ------------------------------------------------------------- */

int peer_control_session_new(const struct peer_control_session_config *config,
                             struct peer_tls_ctx *tls, int initiator,
                             const struct peer_carrier_ops *ops, void *carrier_conn,
                             uint64_t now, struct peer_control_session **out)
{
    *out = NULL;

    struct peer_sec_hello local = config->local;
    uint8_t public_key[32];
    peer_tls_ctx_public_key(tls, public_key);
    if (RAND_bytes(local.nonce, sizeof(local.nonce)) != 1 || !peer_sec_hello_valid(&local) ||
        CRYPTO_memcmp(public_key, local.public_key, sizeof(public_key)) ||
        config->authority_deadline_ns <= now ||
        (config->remote_node[0] &&
         (!strcmp(config->remote_node, local.node) ||
          dmesh_is_zero(config->remote_key, sizeof(config->remote_key)))))
        return -1;

    struct peer_control_session *session = calloc(1, sizeof(*session));
    if (!session)
        return -1;
    if (peer_tls_conn_new(tls, initiator, &session->tls)) {
        free(session);
        return -1;
    }
    session->config = *config;
    session->config.local = local;
    session->ops = ops;
    session->carrier_conn = carrier_conn;
    session->last_now = now;
    session->setup_deadline = after(now, config->setup_timeout_ns);
    *out = session;
    return 0;
}

void peer_control_session_free(struct peer_control_session *session)
{
    if (!session)
        return;
    session->ops->close(session->carrier_conn);
    peer_tls_conn_free(session->tls);
    OPENSSL_cleanse(session, sizeof(*session));
    free(session);
}

/* ---- Sending ----------------------------------------------------------------- */

static int enqueue(struct peer_control_session *session, uint16_t type,
                   const uint8_t *association, uint64_t epoch, const void *body, size_t len)
{
    if (len > PEER_SEC_BODY_MAX || session->sent_operations == UINT64_MAX)
        return -1;
    if (session->queue_count == PEER_CONTROL_SESSION_QUEUE_CAP)
        return 0;

    struct peer_sec_header header = {.type = type,
                                     .body_len = (uint32_t)len,
                                     .operation = session->sent_operations + 1,
                                     .epoch = epoch};
    if (type != PEER_SEC_HELLO)
        memcpy(header.session, session->id, sizeof(header.session));
    if (association)
        memcpy(header.association, association, sizeof(header.association));

    unsigned tail =
        (session->queue_head + session->queue_count) % PEER_CONTROL_SESSION_QUEUE_CAP;
    struct frame *frame = &session->queue[tail];
    if (peer_sec_header_encode(&header, frame->bytes))
        return -1;
    if (len)
        memcpy(frame->bytes + PEER_SEC_HEADER_LEN, body, len);
    frame->len = PEER_SEC_HEADER_LEN + len;
    session->queue_count++;
    session->sent_operations++;
    return 1;
}

int peer_control_session_send(struct peer_control_session *session, uint16_t type,
                              const uint8_t association[16], uint64_t epoch, const void *body,
                              size_t len, uint64_t now)
{
    if (!peer_control_session_ready(session, now))
        return -1;

    /* Telemetry is expendable. Reserve queue space for lease and retirement
     * messages; the node pool retries only its latest snapshot. */
    if (type == PEER_SEC_WORKER_LOAD &&
        session->queue_count >= PEER_CONTROL_SESSION_QUEUE_CAP / 2)
        return 0;
    return enqueue(session, type, association, epoch, body, len);
}

/* Hands the pending ciphertext to the wire, then the next frame to TLS. */
static int flush(struct peer_control_session *session)
{
    if (!session->ciphertext_len) {
        long len = peer_tls_out(session->tls, session->ciphertext, sizeof(session->ciphertext));
        if (len < 0)
            return fault(session);
        session->ciphertext_len = (size_t)len;
    }
    if (session->ciphertext_len) {
        int rc = session->ops->send_msg(session->carrier_conn, session->ciphertext,
                                        session->ciphertext_len);
        if (rc < 0)
            return fault(session);
        if (rc == 0)
            return 0;
        session->ciphertext_len = 0;
    }

    if (peer_tls_established(session->tls) && !peer_tls_out_pending(session->tls) &&
        session->queue_count) {
        const struct frame *frame = &session->queue[session->queue_head];
        if (peer_tls_write(session->tls, frame->bytes, frame->len))
            return fault(session);
        session->queue_head = (session->queue_head + 1) % PEER_CONTROL_SESSION_QUEUE_CAP;
        session->queue_count--;
    }
    return 0;
}

/* ---- Receiving: 0 taken, 1 retry later, -1 refused ----------------------------- */

/* The id both ends derive from the two HELLOs, inside the authenticated TLS. */
static int derive_session_id(const struct peer_sec_hello *a, const struct peer_sec_hello *b,
                             uint8_t id[16])
{
    static const char DOMAIN[] = "DPUmesh-control-session-v2";
    uint8_t bytes[sizeof(DOMAIN) + 2 * HELLO_BODY_MAX], digest[DIGEST_LEN];
    const struct peer_sec_hello *hellos[2] = {a, b};
    if (strcmp(a->node, b->node) > 0) {
        hellos[0] = b;
        hellos[1] = a;
    }

    size_t len = sizeof(DOMAIN);
    memcpy(bytes, DOMAIN, sizeof(DOMAIN));
    for (unsigned i = 0; i < 2; i++) {
        size_t hello_len;
        if (peer_sec_hello_encode(hellos[i], bytes + len, HELLO_BODY_MAX, &hello_len))
            return -1;
        len += hello_len;
    }
    if (EVP_Digest(bytes, len, digest, NULL, EVP_sha256(), NULL) != 1)
        return -1;
    memcpy(id, digest, 16);
    return 0;
}

static int receive_hello(struct peer_control_session *session,
                         const struct peer_sec_header *header, const uint8_t *body,
                         uint64_t now)
{
    const struct peer_sec_hello *local = &session->config.local;
    struct peer_sec_hello *remote = &session->remote;
    if (header->type != PEER_SEC_HELLO ||
        peer_sec_hello_decode(body, header->body_len, remote) ||
        strcmp(remote->cluster, local->cluster) ||
        strcmp(remote->node, session->config.remote_node) ||
        !strcmp(remote->node, local->node) ||
        CRYPTO_memcmp(remote->public_key, session->config.remote_key,
                      sizeof(remote->public_key)) ||
        remote->node_h2_version != local->node_h2_version ||
        (remote->node_h2_version && remote->workers != local->workers) ||
        derive_session_id(local, remote, session->id))
        return -1;

    session->ready = 1;
    session->lease_deadline = after(now, session->config.control_lease_ns);
    session->next_ping = now;
    return 0;
}

static int receive_frame(struct peer_control_session *session,
                         const struct peer_sec_header *header, const uint8_t *body,
                         uint64_t now)
{
    if (!session->ready)
        return receive_hello(session, header, body, now);
    if (header->type == PEER_SEC_HELLO ||
        CRYPTO_memcmp(header->session, session->id, sizeof(session->id)))
        return -1;

    if (header->type == PEER_SEC_PING) {
        int rc = enqueue(session, PEER_SEC_PONG, NULL, 0, body, CHALLENGE_LEN);
        return rc < 0 ? -1 : rc == 0;
    }
    if (header->type == PEER_SEC_PONG) {
        if (!session->ping_pending || CRYPTO_memcmp(body, session->challenge, CHALLENGE_LEN))
            return -1;
        session->ping_pending = 0;
        session->lease_deadline = after(now, session->config.control_lease_ns);
        session->next_ping = after(now, session->config.control_lease_ns / 3);
        return 0;
    }
    return session->config.message(session->config.message_ctx, header, body);
}

static int consume_frames(struct peer_control_session *session, uint64_t now)
{
    for (unsigned i = 0; i < FRAMES_PER_STEP; i++) {
        struct peer_sec_header header;
        int rc = peer_sec_header_decode(session->plaintext, session->plaintext_len, &header);
        if (rc < 0)
            return -1;
        size_t len = PEER_SEC_HEADER_LEN + header.body_len;
        if (rc > 0 || session->plaintext_len < len)
            return 0;

        uint8_t digest[DIGEST_LEN];
        if (EVP_Digest(session->plaintext, len, digest, NULL, EVP_sha256(), NULL) != 1)
            return -1;
        if (header.operation == session->received_operations) {
            if (CRYPTO_memcmp(digest, session->last_digest, sizeof(digest)))
                return -1;
        } else {
            if (session->received_operations == UINT64_MAX ||
                header.operation != session->received_operations + 1)
                return -1;
            rc = receive_frame(session, &header, session->plaintext + PEER_SEC_HEADER_LEN, now);
            if (rc)
                return rc;
            session->received_operations = header.operation;
            memcpy(session->last_digest, digest, sizeof(digest));
        }

        session->plaintext_len -= len;
        memmove(session->plaintext, session->plaintext + len, session->plaintext_len);
    }
    return 0;
}

/* ---- One step ------------------------------------------------------------------- */

/* One wire message per step bounds both the TLS buffer and the owner's work. */
static int receive_ciphertext(struct peer_control_session *session)
{
    uint8_t message[PEER_CARRIER_MSG_MAX];
    if (session->rx_blocked || peer_tls_in_pending(session->tls) ||
        session->plaintext_len == sizeof(session->plaintext))
        return 0;
    long len = session->ops->recv_msg(session->carrier_conn, message, sizeof(message));
    if (len < 0 || (len > 0 && peer_tls_in(session->tls, message, (size_t)len)))
        return fault(session);
    return 0;
}

static int authenticate(struct peer_control_session *session)
{
    struct peer_control_session_config *config = &session->config;
    int rc = peer_tls_handshake(session->tls);
    if (rc < 0)
        return fault(session);
    if (rc == 0)
        return 0;

    if (!config->remote_node[0]) {
        /* The authenticated key names the peer, and the pin below checks the
         * same key: only a key the snapshot binds gets a session. */
        if (peer_tls_peer_key(session->tls, config->remote_key) ||
            config->resolve(config->resolve_ctx, config->remote_key, config->remote_node) !=
                1 ||
            !config->remote_node[0] || !strcmp(config->remote_node, config->local.node))
            return fault(session);
    }
    return peer_tls_pin(session->tls, config->remote_key) ? fault(session) : 0;
}

static int send_hello(struct peer_control_session *session)
{
    uint8_t body[HELLO_BODY_MAX];
    size_t len;
    if (peer_sec_hello_encode(&session->config.local, body, sizeof(body), &len) ||
        enqueue(session, PEER_SEC_HELLO, NULL, 0, body, len) != 1)
        return fault(session);
    session->hello_sent = 1;
    return 0;
}

static int receive_plaintext(struct peer_control_session *session, uint64_t now)
{
    int rc = consume_frames(session, now);
    if (rc == 0 && session->plaintext_len < sizeof(session->plaintext)) {
        long len = peer_tls_read(session->tls, session->plaintext + session->plaintext_len,
                                 sizeof(session->plaintext) - session->plaintext_len);
        if (len < 0)
            return fault(session);
        session->plaintext_len += (size_t)len;
        rc = consume_frames(session, now);
    }
    if (rc < 0)
        return fault(session);
    session->rx_blocked = rc;
    return 0;
}

static int renew_lease(struct peer_control_session *session, uint64_t now)
{
    if (!session->ready || session->ping_pending || now < session->next_ping ||
        session->queue_count == PEER_CONTROL_SESSION_QUEUE_CAP)
        return 0;
    if (RAND_bytes(session->challenge, CHALLENGE_LEN) != 1 ||
        enqueue(session, PEER_SEC_PING, NULL, 0, session->challenge, CHALLENGE_LEN) != 1)
        return fault(session);
    session->ping_pending = 1;
    return 0;
}

int peer_control_session_progress(struct peer_control_session *session, uint64_t now)
{
    if (peer_control_session_faulted(session) || is_expired(session, now)) {
        if (!session->faulted)
            fprintf(stderr,
                    "[node control] SESSION_FAULT peer=%s ready=%d now_ns=%llu "
                    "authority_deadline_ns=%llu lease_deadline_ns=%llu setup_deadline_ns=%llu "
                    "transport_fault=%d\n",
                    session->config.remote_node, session->ready, (unsigned long long)now,
                    (unsigned long long)session->config.authority_deadline_ns,
                    (unsigned long long)session->lease_deadline,
                    (unsigned long long)session->setup_deadline, is_transport_faulted(session));
        return fault(session);
    }
    session->last_now = now;
    if (!session->ops->established(session->carrier_conn))
        return 0;

    if (receive_ciphertext(session))
        return -1;
    if (!peer_tls_established(session->tls) && authenticate(session))
        return -1;
    if (peer_tls_established(session->tls) &&
        ((!session->hello_sent && send_hello(session)) || receive_plaintext(session, now) ||
         renew_lease(session, now)))
        return -1;
    return flush(session);
}
