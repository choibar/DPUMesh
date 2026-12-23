#include "peer_tls.h"

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

/* The credential is a key, not a name or a date, so the certificate carries a
 * hundred-year life rather than a renewal schedule. A node whose key is
 * withdrawn stops being believed when the generation stops binding it, which
 * is a control-plane event and not an expiry. */
#define PEER_TLS_CERT_DAYS 36525
/* X.509 bounds a common name at 64 characters and a Kubernetes node name may
 * be longer. The name is descriptive, so it is truncated rather than refused. */
#define PEER_TLS_CN_MAX 64

struct peer_tls_ctx {
    SSL_CTX *ssl_ctx;
    uint8_t public_key[32];
    int node_h2;
};

struct peer_tls_conn {
    SSL *ssl;
    BIO *rbio; /* ciphertext in; owned by ssl */
    BIO *wbio; /* ciphertext out; owned by ssl */
    uint8_t peer_key[32];
    uint8_t local_key[32];
    int established;
    int faulted;
    int pinned;
    int node_h2; /* the node-H2 ALPN is mandatory */
};

/* ALPN protocol list with one entry: its length, then its name. */
static const unsigned char NODE_H2_ALPN[] = "\017dmesh-node-h2/3";
#define NODE_H2_ALPN_LEN (sizeof(NODE_H2_ALPN) - 1)

static int fault(struct peer_tls_conn *conn)
{
    conn->faulted = 1;
    return -1;
}

/* Whether TLS only needs more bytes to continue after `result`. */
static int is_waiting(const struct peer_tls_conn *conn, int result)
{
    int error = SSL_get_error(conn->ssl, result);
    return error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE;
}

/* ---- Node credential ------------------------------------------------------ */

/* The chain and certificate lifetime are not the reason to believe a peer, so
 * a self-signed certificate and clock skew are not errors here. Every other
 * failure still is: a malformed or unusable certificate cannot produce the
 * key the caller needs to pin. CertificateVerify proves possession, and the
 * caller pins that key against the held topology generation. */
static int accept_self_signed(int preverified, X509_STORE_CTX *store)
{
    if (preverified)
        return 1;

    switch (X509_STORE_CTX_get_error(store)) {
    case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
    case X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN:
    case X509_V_ERR_CERT_NOT_YET_VALID:
    case X509_V_ERR_CERT_HAS_EXPIRED:
        return 1;
    default:
        return 0;
    }
}

static X509 *self_sign(EVP_PKEY *key, const char *node_name)
{
    X509 *cert = X509_new();
    if (!cert)
        return NULL;

    char cn[PEER_TLS_CN_MAX + 1];
    snprintf(cn, sizeof(cn), "%s", node_name);

    X509_NAME *subject = X509_get_subject_name(cert);

    /* A serial distinguishes certificates issued by one authority; there is no
     * authority here and nothing consults it. */
    if (!X509_set_version(cert, 2) || !ASN1_INTEGER_set(X509_get_serialNumber(cert), 1) ||
        !X509_gmtime_adj(X509_getm_notBefore(cert), 0) ||
        !X509_time_adj_ex(X509_getm_notAfter(cert), PEER_TLS_CERT_DAYS, 0, NULL) ||
        !X509_set_pubkey(cert, key) ||
        !X509_NAME_add_entry_by_txt(subject, "CN", MBSTRING_ASC, (const unsigned char *)cn, -1,
                                    -1, 0) ||
        !X509_set_issuer_name(cert, subject) ||
        /* Ed25519 signs the message itself; OpenSSL wants a NULL digest. */
        X509_sign(cert, key, NULL) == 0) {
        X509_free(cert);
        return NULL;
    }

    return cert;
}

/* Fills `ctx`. Returns NULL, or what failed. */
static const char *load_credential(struct peer_tls_ctx *ctx, EVP_PKEY *key,
                                   const char *node_name)
{
    size_t len = sizeof(ctx->public_key);
    if (EVP_PKEY_get_raw_public_key(key, ctx->public_key, &len) != 1 ||
        len != sizeof(ctx->public_key))
        return "cannot derive the node public key";

    ctx->ssl_ctx = SSL_CTX_new(TLS_method());
    if (!ctx->ssl_ctx)
        return "cannot create the TLS context";
    if (!SSL_CTX_set_min_proto_version(ctx->ssl_ctx, TLS1_3_VERSION) ||
        !SSL_CTX_set_max_proto_version(ctx->ssl_ctx, TLS1_3_VERSION))
        return "cannot restrict the context to TLS 1.3";

    X509 *cert = self_sign(key, node_name);
    if (!cert)
        return "cannot self-sign the node certificate";
    int is_loaded = SSL_CTX_use_certificate(ctx->ssl_ctx, cert) == 1 &&
                    SSL_CTX_use_PrivateKey(ctx->ssl_ctx, key) == 1 &&
                    SSL_CTX_check_private_key(ctx->ssl_ctx) == 1;
    X509_free(cert);
    return is_loaded ? NULL : "the node credential does not match its certificate";
}

int peer_tls_ctx_new(const uint8_t seed[32], const char *node_name, struct peer_tls_ctx **out,
                     char *error, size_t error_len)
{
    ERR_clear_error();
    *out = NULL;

    struct peer_tls_ctx *ctx = calloc(1, sizeof(*ctx));
    EVP_PKEY *key = EVP_PKEY_new_raw_private_key(EVP_PKEY_ED25519, NULL, seed, 32);
    const char *failure =
        ctx && key ? load_credential(ctx, key, node_name) : "cannot load the node credential";
    EVP_PKEY_free(key);
    if (failure) {
        if (error)
            snprintf(error, error_len, "%s", failure);
        peer_tls_ctx_free(ctx);
        return -1;
    }

    /* Both ends present a certificate: this is the mutual half. The verdict is
     * the caller's, from the key peer_tls_peer_key hands back. */
    SSL_CTX_set_verify(ctx->ssl_ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT,
                       accept_self_signed);

    /* No resumption: a channel that reconnects agrees a new key rather than
     * reviving the one a previous incarnation used. */
    SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_TICKET);
    SSL_CTX_set_session_cache_mode(ctx->ssl_ctx, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_num_tickets(ctx->ssl_ctx, 0);
    *out = ctx;
    return 0;
}

void peer_tls_ctx_free(struct peer_tls_ctx *ctx)
{
    if (!ctx)
        return;
    SSL_CTX_free(ctx->ssl_ctx);
    free(ctx);
}

static int select_node_alpn(SSL *ssl, const unsigned char **out, unsigned char *len,
                            const unsigned char *offered, unsigned offered_len, void *arg)
{
    (void)ssl;
    (void)arg;
    unsigned char *selected;
    if (SSL_select_next_proto(&selected, len, NODE_H2_ALPN, NODE_H2_ALPN_LEN, offered,
                              offered_len) != OPENSSL_NPN_NEGOTIATED)
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    *out = selected;
    return SSL_TLSEXT_ERR_OK;
}

int peer_tls_ctx_node_h2(struct peer_tls_ctx *ctx)
{
    ctx->node_h2 = 1;
    SSL_CTX_set_alpn_select_cb(ctx->ssl_ctx, select_node_alpn, NULL);
    return 0;
}

void peer_tls_ctx_public_key(const struct peer_tls_ctx *ctx, uint8_t key[32])
{
    memcpy(key, ctx->public_key, sizeof(ctx->public_key));
}

/* ---- Connection ------------------------------------------------------------ */

int peer_tls_conn_new(struct peer_tls_ctx *ctx, int initiator, struct peer_tls_conn **out)
{
    ERR_clear_error();
    *out = NULL;

    struct peer_tls_conn *conn = calloc(1, sizeof(*conn));
    if (!conn)
        return -1;
    memcpy(conn->local_key, ctx->public_key, sizeof(conn->local_key));
    conn->node_h2 = ctx->node_h2;
    conn->ssl = SSL_new(ctx->ssl_ctx);
    conn->rbio = BIO_new(BIO_s_mem());
    conn->wbio = BIO_new(BIO_s_mem());
    if (!conn->ssl || !conn->rbio || !conn->wbio) {
        BIO_free(conn->rbio);
        BIO_free(conn->wbio);
        peer_tls_conn_free(conn);
        return -1;
    }

    /* An empty memory BIO reads as end-of-file by default, which TLS would take
     * for a closed peer. Saying "retry" instead is what makes an incomplete
     * arrival a pause rather than a fault. */
    BIO_set_mem_eof_return(conn->rbio, -1);
    SSL_set_bio(conn->ssl, conn->rbio, conn->wbio); /* ssl owns them now */
    if (initiator && ctx->node_h2 &&
        SSL_set_alpn_protos(conn->ssl, NODE_H2_ALPN, NODE_H2_ALPN_LEN)) {
        peer_tls_conn_free(conn);
        return -1;
    }

    if (initiator)
        SSL_set_connect_state(conn->ssl);
    else
        SSL_set_accept_state(conn->ssl);
    *out = conn;
    return 0;
}

void peer_tls_conn_free(struct peer_tls_conn *conn)
{
    if (!conn)
        return;
    SSL_free(conn->ssl); /* frees both BIOs */
    free(conn);
}

/* The peer's key is read once, when the handshake completes. A certificate
 * that cannot yield a raw Ed25519 key is a fault rather than a refusal: the
 * caller has nothing to pin, so there is no decision left to make. */
static int capture_peer_key(struct peer_tls_conn *conn)
{
    X509 *cert = SSL_get1_peer_certificate(conn->ssl);
    if (!cert)
        return -1;

    EVP_PKEY *pkey = X509_get0_pubkey(cert);
    size_t len = sizeof(conn->peer_key);
    int ok = pkey && EVP_PKEY_get_base_id(pkey) == EVP_PKEY_ED25519 &&
             EVP_PKEY_get_raw_public_key(pkey, conn->peer_key, &len) == 1 &&
             len == sizeof(conn->peer_key);
    X509_free(cert);

    return ok ? 0 : -1;
}

static int is_node_h2_selected(const struct peer_tls_conn *conn)
{
    const unsigned char *selected;
    unsigned int len;
    SSL_get0_alpn_selected(conn->ssl, &selected, &len);
    return len == NODE_H2_ALPN[0] && !memcmp(selected, NODE_H2_ALPN + 1, len);
}

int peer_tls_handshake(struct peer_tls_conn *conn)
{
    if (peer_tls_faulted(conn))
        return -1;
    if (conn->established)
        return 1;

    ERR_clear_error();
    int rc = SSL_do_handshake(conn->ssl);
    if (rc != 1)
        return is_waiting(conn, rc) ? 0 : fault(conn);
    if ((conn->node_h2 && !is_node_h2_selected(conn)) || capture_peer_key(conn))
        return fault(conn);
    conn->established = 1;
    return 1;
}

int peer_tls_established(const struct peer_tls_conn *conn)
{
    return !peer_tls_faulted(conn) && conn->established;
}

int peer_tls_faulted(const struct peer_tls_conn *conn)
{
    return !conn || conn->faulted;
}

int peer_tls_peer_key(const struct peer_tls_conn *conn, uint8_t key[32])
{
    if (!peer_tls_established(conn))
        return -1;
    memcpy(key, conn->peer_key, sizeof(conn->peer_key));
    return 0;
}

int peer_tls_local_key(const struct peer_tls_conn *conn, uint8_t key[32])
{
    if (peer_tls_faulted(conn))
        return -1;
    memcpy(key, conn->local_key, sizeof(conn->local_key));
    return 0;
}

int peer_tls_pin(struct peer_tls_conn *conn, const uint8_t expected[32])
{
    if (!peer_tls_established(conn))
        return -1;
    if (CRYPTO_memcmp(conn->peer_key, expected, sizeof(conn->peer_key)))
        return fault(conn);
    conn->pinned = 1;
    return 0;
}

int peer_tls_export_ipsec(struct peer_tls_conn *conn, const void *context, size_t context_len,
                          uint8_t out[PEER_TLS_IPSEC_MATERIAL_LEN])
{
    static const char LABEL[] = "EXPORTER-DPUmesh-IPsec-v1";
    if (peer_tls_established(conn) && conn->pinned && context_len > 0 &&
        context_len <= PEER_TLS_IPSEC_CONTEXT_MAX) {
        ERR_clear_error();
        if (SSL_export_keying_material(conn->ssl, out, PEER_TLS_IPSEC_MATERIAL_LEN, LABEL,
                                       sizeof(LABEL) - 1, context, context_len, 1) == 1)
            return 0;
    }
    OPENSSL_cleanse(out, PEER_TLS_IPSEC_MATERIAL_LEN);
    return -1;
}

/* ---- Bytes ------------------------------------------------------------------ */

int peer_tls_write(struct peer_tls_conn *conn, const void *buf, size_t len)
{
    if (!peer_tls_established(conn) || len == 0 || len > INT_MAX)
        return -1;
    ERR_clear_error();
    return SSL_write(conn->ssl, buf, (int)len) == (int)len ? 0 : fault(conn);
}

long peer_tls_read(struct peer_tls_conn *conn, void *buf, size_t cap)
{
    if (peer_tls_faulted(conn))
        return -1;
    if (!conn->established || cap == 0)
        return 0;

    ERR_clear_error();
    int got = SSL_read(conn->ssl, buf, cap > INT_MAX ? INT_MAX : (int)cap);
    if (got > 0)
        return got;
    /* A clean close is a fault too: the caller sees a lost peer as a lost
     * channel, and there is no half-open state above this. */
    return is_waiting(conn, got) ? 0 : fault(conn);
}

long peer_tls_out(struct peer_tls_conn *conn, void *buf, size_t cap)
{
    if (peer_tls_faulted(conn))
        return -1;
    int got = BIO_read(conn->wbio, buf, cap > INT_MAX ? INT_MAX : (int)cap);
    return got > 0 ? got : 0;
}

int peer_tls_in(struct peer_tls_conn *conn, const void *buf, size_t len)
{
    if (peer_tls_faulted(conn))
        return -1;
    if (len > INT_MAX || BIO_write(conn->rbio, buf, (int)len) != (int)len)
        return fault(conn);
    return 0;
}

size_t peer_tls_out_pending(struct peer_tls_conn *conn)
{
    return peer_tls_faulted(conn) ? 0 : BIO_ctrl_pending(conn->wbio);
}

size_t peer_tls_in_pending(struct peer_tls_conn *conn)
{
    if (peer_tls_faulted(conn))
        return 0;
    return BIO_ctrl_pending(conn->rbio) + (size_t)SSL_pending(conn->ssl);
}
