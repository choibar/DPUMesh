#ifndef DMESH_PEER_TLS_H
#define DMESH_PEER_TLS_H

#include <stddef.h>
#include <stdint.h>

/* The node-to-node handshake: mutual TLS 1.3, with no wire underneath it. The
 * caller moves ciphertext between this module and whatever carries it.
 *
 * Authentication is mutual and certificate-based, but a certificate chain is
 * not why a peer is believed: every node self-signs over its own static key, so
 * a chain proves only that the presenter holds the key it presented. The caller
 * pins that key to the one the held topology generation binds to the peer's
 * node, and the pin is the decision. A man in the middle completes a handshake
 * with its own key and is refused at the pin.
 *
 * Session resumption is off: every connection performs a fresh key agreement,
 * so a pairwise key is never reused across connections and never outlives one.
 */

struct peer_tls_ctx;
struct peer_tls_conn;

/* The node credential and the certificate that carries it. `seed` is the 32-byte
 * private half of the node key. `node_name` is the certificate's subject and
 * descriptive only: a peer's name comes from its key. On failure `error`, unless
 * NULL, says what failed. */
int peer_tls_ctx_new(const uint8_t seed[32], const char *node_name, struct peer_tls_ctx **out,
                     char *error, size_t error_len);
void peer_tls_ctx_free(struct peer_tls_ctx *ctx);
/* Makes every later connection of this context a node-H2 one: both ends must
 * select its ALPN, or the handshake fails. */
int peer_tls_ctx_node_h2(struct peer_tls_ctx *ctx);

/* The public half this context presents. */
void peer_tls_ctx_public_key(const struct peer_tls_ctx *ctx, uint8_t key[32]);

/* `initiator` is the end that dialled; it speaks first. */
int peer_tls_conn_new(struct peer_tls_ctx *ctx, int initiator, struct peer_tls_conn **out);
void peer_tls_conn_free(struct peer_tls_conn *conn);

/* Advance the handshake as far as the ciphertext on hand allows. 1 when it
 * completed, 0 while it needs more bytes in either direction, -1 on a fault.
 * A fault is permanent: every later call on this connection returns one. */
int peer_tls_handshake(struct peer_tls_conn *conn);
int peer_tls_established(const struct peer_tls_conn *conn);
/* No connection (NULL) counts as a faulted one, here and in every call below. */
int peer_tls_faulted(const struct peer_tls_conn *conn);

/* The peer's authenticated raw Ed25519 public key. -1 before the handshake
 * completed. */
int peer_tls_peer_key(const struct peer_tls_conn *conn, uint8_t key[32]);

/* Pin only after the mutual handshake, against a trusted topology snapshot.
 * A mismatch permanently faults this connection. Exporting is impossible
 * before pinning; merely completing TLS does not authorize key derivation. */
int peer_tls_pin(struct peer_tls_conn *conn, const uint8_t expected[32]);
int peer_tls_local_key(const struct peer_tls_conn *conn, uint8_t key[32]);
#define PEER_TLS_IPSEC_MATERIAL_LEN 20u /* AES-128 key followed by 4 salt bytes */
#define PEER_TLS_IPSEC_CONTEXT_MAX  4096u
/* TLS exporter with a fixed label. `context` must be the canonical binding both
 * ends compute, not a local tx/rx string. The caller cleanses the output; on
 * failure it is already cleansed. */
int peer_tls_export_ipsec(struct peer_tls_conn *conn, const void *context, size_t context_len,
                          uint8_t out[PEER_TLS_IPSEC_MATERIAL_LEN]);

/* Plaintext in: 0 when the whole buffer was accepted, -1 on a fault. There is no
 * backpressure here; the ciphertext buffer grows. */
int peer_tls_write(struct peer_tls_conn *conn, const void *buf, size_t len);
/* Plaintext out: bytes copied, 0 when none are ready, -1 on a fault. */
long peer_tls_read(struct peer_tls_conn *conn, void *buf, size_t cap);

/* Ciphertext for the wire: bytes copied, 0 when none, -1 on a fault. */
long peer_tls_out(struct peer_tls_conn *conn, void *buf, size_t cap);
/* Ciphertext from the wire, in order; the split into calls does not matter.
 * 0 or -1 on a fault. */
int peer_tls_in(struct peer_tls_conn *conn, const void *buf, size_t len);
size_t peer_tls_out_pending(struct peer_tls_conn *conn);
size_t peer_tls_in_pending(struct peer_tls_conn *conn);

#endif /* DMESH_PEER_TLS_H */
