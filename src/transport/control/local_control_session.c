#include "local_control_session.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define HANDSHAKE_LIMIT_SEC  3u
#define IDLE_LIMIT_SEC       15u
#define TOPOLOGY_PERIOD_MS   1000u
#define TOPOLOGY_LIFETIME_MS 3000u

/* The paired host's connection; one at a time. */
struct host_connection {
    int fd;
    SSL *ssl; /* NULL while no host is connected */
    bool is_authenticated;
    uint64_t last_activity_sec;
    uint8_t session[DMESH_CONTROL_SESSION_SIZE]; /* fresh for every connection */
    struct dmesh_local_request request;          /* being received */
    size_t received_bytes;
    struct dmesh_local_request last_request; /* the last one answered */
    uint64_t last_sequence;
    struct dmesh_local_response response; /* to the last request */
    size_t unsent_bytes;
};

struct local_control_session {
    struct peer_authority *authority;
    char *topology_path, *key_dir;
    uint64_t next_refresh_ms, verified_ms;

    char *host_uri; /* the one certificate name that may connect */
    char *ca_path, *certificate_path, *private_key_path;
    int listener;
    struct host_connection host;
};

static uint64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

/* ---- Requests ------------------------------------------------------------ */

/* Reads the connection_id of a FUNCTION_* request. */
static bool parse_function_id(const uint8_t id[DMESH_REG_NONCE_SIZE], uint16_t *vhca,
                              char pod_uid[DMESH_POD_UID_MAX])
{
    const uint8_t *uid = id + 2;
    if (dmesh_is_zero(uid, 16) || !dmesh_is_zero(uid + 16, DMESH_REG_NONCE_SIZE - 18))
        return false;
    *vhca = (uint16_t)dmesh_wire_get_le(id, 2);
    snprintf(pod_uid, DMESH_POD_UID_MAX,
             "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x", uid[0],
             uid[1], uid[2], uid[3], uid[4], uid[5], uid[6], uid[7], uid[8], uid[9], uid[10],
             uid[11], uid[12], uid[13], uid[14], uid[15]);
    return true;
}

static enum dmesh_local_status run_request(struct peer_authority *authority,
                                           const struct dmesh_local_request *request)
{
    const uint8_t *id = request->connection_id;
    uint16_t vhca;
    char pod_uid[DMESH_POD_UID_MAX];

    switch (request->operation) {
    case DMESH_LOCAL_PING:
        return dmesh_is_zero(id, sizeof(request->connection_id)) ? DMESH_LOCAL_OK
                                                                 : DMESH_LOCAL_INVALID;
    case DMESH_LOCAL_UNREGISTER:
        peer_authority_retire_nonce(authority, id);
        /* fall through */
    case DMESH_LOCAL_STATUS:
        /* The registration is present until the dispatcher has both the flow and
         * the RDMA retirement acknowledgments. */
        return peer_authority_nonce_present(authority, id) ? DMESH_LOCAL_PENDING
                                                           : DMESH_LOCAL_OK;
    case DMESH_LOCAL_FUNCTION_RELEASE:
        if (!parse_function_id(id, &vhca, pod_uid))
            return DMESH_LOCAL_INVALID;
        return peer_authority_release_function(authority, vhca, pod_uid) ? DMESH_LOCAL_OK
                                                                         : DMESH_LOCAL_PENDING;
    case DMESH_LOCAL_FUNCTION_READY:
        if (!parse_function_id(id, &vhca, pod_uid))
            return DMESH_LOCAL_INVALID;
        return peer_authority_function_ready(authority, vhca, pod_uid) ? DMESH_LOCAL_OK
                                                                       : DMESH_LOCAL_PENDING;
    default:
        return DMESH_LOCAL_INVALID;
    }
}

/* ---- Paired-host connection ---------------------------------------------- */

/* The outcome of one non-blocking step. */
enum step { STEP_DROP, STEP_WAIT, STEP_DONE };

static enum step tls_step(const SSL *ssl, int result)
{
    if (result > 0)
        return STEP_DONE;
    int error = SSL_get_error(ssl, result);
    return error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE ? STEP_WAIT
                                                                         : STEP_DROP;
}

static void drop_host(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    /* Seals verify only under the lost session. A function's binding does not
     * depend on it, and the DRA driver may reconnect at any time. */
    if (host->is_authenticated)
        peer_authority_retire_sealed(control->authority);
    SSL_free(host->ssl);
    if (host->fd >= 0)
        close(host->fd);
    OPENSSL_cleanse(host, sizeof(*host));
    host->fd = -1;
}

/* From the files as they are now: another program renews the certificate. */
static SSL_CTX *create_tls_context(const struct local_control_session *control)
{
    SSL_CTX *tls = SSL_CTX_new(TLS_server_method());
    if (!tls || !SSL_CTX_set_min_proto_version(tls, TLS1_3_VERSION) ||
        !SSL_CTX_load_verify_locations(tls, control->ca_path, NULL) ||
        !SSL_CTX_use_certificate_chain_file(tls, control->certificate_path) ||
        !SSL_CTX_use_PrivateKey_file(tls, control->private_key_path, SSL_FILETYPE_PEM) ||
        !SSL_CTX_check_private_key(tls)) {
        SSL_CTX_free(tls);
        return NULL;
    }
    SSL_CTX_set_verify(tls, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
    /* No resumption and no early data: every connection proves the key again. */
    SSL_CTX_set_session_cache_mode(tls, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_num_tickets(tls, 0);
    SSL_CTX_set_max_early_data(tls, 0);
    return tls;
}

/* A new session waits until nothing sealed under the last one remains. */
static bool is_accepting(const struct local_control_session *control)
{
    return !peer_authority_sealed_retiring(control->authority);
}

static void accept_host(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    int fd = accept4(control->listener, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd < 0)
        return;
    if (host->ssl || !is_accepting(control)) {
        close(fd);
        return;
    }

    host->fd = fd;
    SSL_CTX *tls = create_tls_context(control);
    host->ssl = tls ? SSL_new(tls) : NULL;
    SSL_CTX_free(tls); /* the connection holds it from here on */
    if (!host->ssl || !SSL_set_fd(host->ssl, fd)) {
        drop_host(control);
        return;
    }
    SSL_set_accept_state(host->ssl);
    host->last_activity_sec = monotonic_ms() / 1000;
}

/* The certificate must carry exactly one URI name, the configured one. */
static bool is_trusted_host(const SSL *ssl, const char *host_uri)
{
    X509 *certificate = SSL_get1_peer_certificate(ssl);
    if (!certificate || SSL_get_verify_result(ssl) != X509_V_OK) {
        X509_free(certificate);
        return false;
    }

    GENERAL_NAMES *names = X509_get_ext_d2i(certificate, NID_subject_alt_name, NULL, NULL);
    int uri_count = 0;
    bool is_match = false;
    for (int i = 0; names && i < sk_GENERAL_NAME_num(names); i++) {
        const GENERAL_NAME *name = sk_GENERAL_NAME_value(names, i);
        if (name->type != GEN_URI)
            continue;
        const ASN1_STRING *uri = name->d.uniformResourceIdentifier;
        uri_count++;
        is_match = ASN1_STRING_length(uri) == (int)strlen(host_uri) &&
                   !memcmp(ASN1_STRING_get0_data(uri), host_uri, strlen(host_uri));
    }
    GENERAL_NAMES_free(names);
    X509_free(certificate);
    return uri_count == 1 && is_match;
}

static void queue_response(struct host_connection *host, uint64_t sequence,
                           enum dmesh_local_status status)
{
    struct dmesh_local_response *response = &host->response;
    memcpy(response->magic, DMESH_LOCAL_MAGIC, sizeof(response->magic));
    memcpy(response->session, host->session, sizeof(response->session));
    dmesh_wire_put_le(response->sequence, sizeof(response->sequence), sequence);
    dmesh_wire_put_le(response->status, sizeof(response->status), status);
    host->unsent_bytes = sizeof(*response);
}

static enum step authenticate_host(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    enum step step = tls_step(host->ssl, SSL_accept(host->ssl));
    if (step != STEP_DONE)
        return step;
    if (!is_trusted_host(host->ssl, control->host_uri) || !is_accepting(control) ||
        RAND_bytes(host->session, sizeof(host->session)) != 1)
        return STEP_DROP;

    host->is_authenticated = true;
    host->last_activity_sec = monotonic_ms() / 1000;
    queue_response(host, 0, DMESH_LOCAL_OK);
    return STEP_DONE;
}

static enum step send_response(struct host_connection *host)
{
    const uint8_t *end = (const uint8_t *)(&host->response + 1);
    int sent = SSL_write(host->ssl, end - host->unsent_bytes, (int)host->unsent_bytes);
    enum step step = tls_step(host->ssl, sent);
    if (step == STEP_DONE)
        host->unsent_bytes -= (size_t)sent;
    return step;
}

static enum step answer_request(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    const struct dmesh_local_request *request = &host->request;
    uint64_t sequence = dmesh_wire_get_le(request->sequence, sizeof(request->sequence));
    if (memcmp(request->session, host->session, sizeof(host->session)) ||
        !dmesh_is_zero(request->reserved, sizeof(request->reserved)))
        return STEP_DROP;

    host->last_activity_sec = monotonic_ms() / 1000;
    if (!memcmp(request, &host->last_request, sizeof(*request))) {
        host->unsent_bytes = sizeof(host->response);
        return STEP_DONE;
    }
    if (sequence <= host->last_sequence)
        return STEP_DROP;
    host->last_request = *request;
    host->last_sequence = sequence;
    queue_response(host, sequence, run_request(control->authority, request));
    return STEP_DONE;
}

static enum step receive_request(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    int received = SSL_read(host->ssl, (uint8_t *)&host->request + host->received_bytes,
                            (int)(sizeof(host->request) - host->received_bytes));
    enum step step = tls_step(host->ssl, received);
    if (step != STEP_DONE)
        return step;

    host->received_bytes += (size_t)received;
    if (host->received_bytes < sizeof(host->request))
        return STEP_DONE;
    host->received_bytes = 0;
    return answer_request(control);
}

static enum step advance_host(struct local_control_session *control)
{
    struct host_connection *host = &control->host;
    uint64_t limit_sec = host->is_authenticated ? IDLE_LIMIT_SEC : HANDSHAKE_LIMIT_SEC;
    if (monotonic_ms() / 1000 - host->last_activity_sec >= limit_sec)
        return STEP_DROP;

    /* An error another caller left in this thread's queue reads as ours. */
    ERR_clear_error();
    if (!host->is_authenticated) {
        enum step step = authenticate_host(control);
        if (step != STEP_DONE)
            return step;
    }
    return host->unsent_bytes ? send_response(host) : receive_request(control);
}

/* ---- Topology file -------------------------------------------------------- */

/* Reads the whole file, or returns NULL. */
static char *read_topology(const char *path, size_t *length)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return NULL;

    struct stat status;
    char *document = NULL;
    if (!fstat(fd, &status) && S_ISREG(status.st_mode) && status.st_size > 0 &&
        status.st_size <= DMESH_TOPOLOGY_MAX_BYTES)
        document = malloc((size_t)status.st_size);
    if (!document) {
        close(fd);
        return NULL;
    }

    size_t size = (size_t)status.st_size, offset = 0;
    while (offset < size) {
        ssize_t got = read(fd, document + offset, size - offset);
        if (got < 0 && errno == EINTR)
            continue;
        if (got <= 0)
            break;
        offset += (size_t)got;
    }
    char extra;
    bool is_whole = offset == size && read(fd, &extra, 1) == 0;
    close(fd);
    if (!is_whole) {
        fprintf(stderr, "[peer authority] topology rejected: %s\n",
                dmesh_topology_result_name(DMESH_TOPOLOGY_UNREADABLE));
        free(document);
        return NULL;
    }
    *length = size;
    return document;
}

static bool refresh_topology(struct local_control_session *control)
{
    size_t length;
    char *document = read_topology(control->topology_path, &length);
    if (!document)
        return false;

    enum dmesh_topology_result result =
        peer_authority_adopt(control->authority, document, length, control->key_dir);
    free(document);
    if (result != DMESH_TOPOLOGY_ADOPTED && result != DMESH_TOPOLOGY_SAME_VERSION) {
        fprintf(stderr, "[peer authority] topology rejected: %s\n",
                dmesh_topology_result_name(result));
        return false;
    }
    control->verified_ms = monotonic_ms();
    return true;
}

/* ---- Life cycle ----------------------------------------------------------- */

/* Returns a listening socket or -1. */
static int listen_on(const char *address, uint16_t port)
{
    struct sockaddr_in name = {.sin_family = AF_INET, .sin_port = htons(port)};
    if (inet_pton(AF_INET, address, &name.sin_addr) != 1)
        return -1;

    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0), one = 1;
    if (fd >= 0 && (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) ||
                    bind(fd, (struct sockaddr *)&name, sizeof(name)) || listen(fd, 8))) {
        close(fd);
        return -1;
    }
    return fd;
}

static const char *required_setting(const char *name)
{
    const char *value = getenv(name);
    if (value && *value)
        return value;
    fprintf(stderr, "[peer authority] %s is required\n", name);
    return NULL;
}

int local_control_session_new(unsigned capacity, struct local_control_session **out)
{
    *out = NULL;
    const char *enabled = getenv("DMESH_PEER_REGISTRATION");
    if (!enabled || !strcmp(enabled, "0"))
        return 0;
    if (strcmp(enabled, "1"))
        return EINVAL;

    const char *cluster = required_setting("DPUMESH_CLUSTER_ID");
    const char *node = required_setting("DPUMESH_NODE_NAME");
    const char *topology_path = required_setting("DPUMESH_TOPOLOGY_FILE");
    const char *key_dir = required_setting("DPUMESH_CONTROLLER_KEY_DIR");
    const char *address = required_setting("DPUMESH_LOCAL_ADDRESS");
    const char *port_text = required_setting("DPUMESH_LOCAL_PORT");
    const char *ca = required_setting("DPUMESH_LOCAL_CA");
    const char *certificate = required_setting("DPUMESH_LOCAL_CERT");
    const char *key = required_setting("DPUMESH_LOCAL_KEY");
    const char *host_uri = required_setting("DPUMESH_LOCAL_HOST_URI");
    if (!cluster || !node || !topology_path || !key_dir || !address || !port_text || !ca ||
        !certificate || !key || !host_uri)
        return EINVAL;

    char *end;
    errno = 0;
    unsigned long port = strtoul(port_text, &end, 10);
    if (errno || *end || !port || port > UINT16_MAX)
        return EINVAL;

    struct local_control_session *control = calloc(1, sizeof(*control));
    if (!control)
        return ENOMEM;
    int error = peer_authority_new(cluster, node, capacity, &control->authority);
    if (error) {
        free(control);
        return error;
    }
    control->listener = control->host.fd = -1;
    control->topology_path = strdup(topology_path);
    control->key_dir = strdup(key_dir);
    control->host_uri = strdup(host_uri);
    control->ca_path = strdup(ca);
    control->certificate_path = strdup(certificate);
    control->private_key_path = strdup(key);
    if (!control->topology_path || !control->key_dir || !control->host_uri ||
        !control->ca_path || !control->certificate_path || !control->private_key_path ||
        !refresh_topology(control)) {
        local_control_session_free(control);
        return EINVAL;
    }

    /* Refuse to start with files no host could be accepted with. */
    SSL_CTX *tls = create_tls_context(control);
    control->listener = tls ? listen_on(address, (uint16_t)port) : -1;
    SSL_CTX_free(tls);
    if (control->listener < 0) {
        local_control_session_free(control);
        return EIO;
    }
    *out = control;
    return 0;
}

int local_control_session_free(struct local_control_session *control)
{
    if (!control)
        return 0;

    drop_host(control);
    if (control->listener >= 0)
        close(control->listener);
    control->listener = -1;

    int error = peer_authority_free(control->authority);
    if (error)
        return error;
    free(control->topology_path);
    free(control->key_dir);
    free(control->host_uri);
    free(control->ca_path);
    free(control->certificate_path);
    free(control->private_key_path);
    free(control);
    return 0;
}

void local_control_session_progress(struct local_control_session *control)
{
    accept_host(control);
    if (control->host.ssl && advance_host(control) == STEP_DROP)
        drop_host(control);

    uint64_t now_ms = monotonic_ms();
    if (now_ms >= control->next_refresh_ms) {
        control->next_refresh_ms = now_ms + TOPOLOGY_PERIOD_MS;
        (void)refresh_topology(control);
    }
}

int local_control_session_healthy(struct local_control_session *control)
{
    return control->host.is_authenticated &&
           monotonic_ms() - control->verified_ms <= TOPOLOGY_LIFETIME_MS;
}

struct peer_authority *local_control_session_authority(struct local_control_session *control)
{
    return control ? control->authority : NULL;
}

int local_control_session_register(struct local_control_session *control, uint64_t session_id,
                                   uint64_t session_epoch,
                                   const uint8_t nonce[DMESH_REG_NONCE_SIZE],
                                   const struct dmesh_registration_assertion_msg *assertion)
{
    if (!control->host.is_authenticated)
        return EACCES;
    return peer_authority_register(control->authority, session_id, session_epoch,
                                   control->host.session, nonce, (uint64_t)time(NULL),
                                   assertion);
}
