#include "session.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#include <openssl/rand.h>

#include "local_control_session.h"
#include "dispatcher.h"
#include "dpa_runtime.h"

DOCA_LOG_REGISTER(SESSION);

#define SEND_TASKS          1024
#define RECEIVE_QUEUE       1024
#define HELLO_TIMEOUT_MS    5000u
#define REGISTER_TIMEOUT_MS 15000u /* includes a signed topology on its way */
#define REGISTER_RETRY_MS   100u

/* ------------------------------------------------------------------------
 * Sending
 * ------------------------------------------------------------------------ */

struct outgoing {
    struct dmesh_session *session; /* stays while sends are pending */
    uint8_t frame[];
};

static void finish_send(struct doca_comch_task_send *task, union doca_data task_data)
{
    struct outgoing *outgoing = task_data.ptr;

    outgoing->session->sends_pending--;
    doca_task_free(doca_comch_task_send_as_task(task));
    free(outgoing);
}

static void on_sent(struct doca_comch_task_send *task, union doca_data task_data,
                    union doca_data context_data)
{
    (void)context_data;
    finish_send(task, task_data);
}

static void on_send_failed(struct doca_comch_task_send *task, union doca_data task_data,
                           union doca_data context_data)
{
    (void)context_data;
    dmesh_session_fail(((struct outgoing *)task_data.ptr)->session);
    finish_send(task, task_data);
}

doca_error_t dmesh_session_send(struct dmesh_session *session, uint16_t type, uint32_t flow_id,
                                uint32_t generation, int32_t status, const void *payload,
                                size_t payload_bytes)
{
    const size_t capacity = DMESH_SESSION_HEADER_SIZE + payload_bytes;
    struct doca_comch_task_send *task;

    if (session->connection == NULL || !(session->state > DMESH_SESSION_STATE_FREE &&
                                         session->state < DMESH_SESSION_STATE_CLOSING))
        return DOCA_ERROR_BAD_STATE;
    struct outgoing *outgoing = malloc(sizeof(*outgoing) + capacity);
    if (outgoing == NULL)
        return DOCA_ERROR_NO_MEMORY;
    outgoing->session = session;
    const size_t bytes = dmesh_session_encode(outgoing->frame, capacity, type, flow_id,
                                              generation, status, payload, payload_bytes);
    doca_error_t result = bytes == 0 ? DOCA_ERROR_INVALID_VALUE
                                     : doca_comch_server_task_send_alloc_init(
                                           session->endpoint->server, session->connection,
                                           outgoing->frame, (uint32_t)bytes, &task);
    if (result != DOCA_SUCCESS) {
        free(outgoing);
        return result;
    }
    doca_task_set_user_data(doca_comch_task_send_as_task(task),
                            (union doca_data){.ptr = outgoing});
    session->sends_pending++;
    result = doca_task_submit(doca_comch_task_send_as_task(task));
    if (result != DOCA_SUCCESS)
        finish_send(task, (union doca_data){.ptr = outgoing});
    return result;
}

/* ------------------------------------------------------------------------
 * Set-up and end
 * ------------------------------------------------------------------------ */

static struct dmesh_endpoint *endpoint_of(struct doca_comch_connection *connection)
{
    union doca_data data = {0};

    (void)doca_ctx_get_user_data(
        doca_comch_server_as_ctx(doca_comch_server_get_server_ctx(connection)), &data);
    return data.ptr;
}

static struct dmesh_session *find_session(struct dmesh_endpoint *endpoint,
                                          const struct doca_comch_connection *connection)
{
    for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i)
        if (endpoint->sessions[i].connection == connection)
            return &endpoint->sessions[i];
    return NULL;
}

/* Empties a record for its next session. */
static void reset_session(struct dmesh_session *session)
{
    *session = (struct dmesh_session){
        .endpoint = session->endpoint, .id = session->id, .epoch = session->epoch};
}

void dmesh_session_fail(struct dmesh_session *session)
{
    if (session->state == DMESH_SESSION_STATE_CLOSING)
        return;
    session->state = DMESH_SESSION_STATE_CLOSING;
    dmesh_dispatcher_session_lost(session);
}

static void on_connected(struct doca_comch_event_connection_status_changed *event,
                         struct doca_comch_connection *connection, uint8_t success)
{
    struct dmesh_endpoint *endpoint = endpoint_of(connection);

    (void)event;
    if (!success) {
        DOCA_LOG_ERR("A host process failed to connect");
        return;
    }
    for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
        struct dmesh_session *session = &endpoint->sessions[i];

        if (session->state != DMESH_SESSION_STATE_FREE)
            continue;
        session->epoch++;
        session->state = DMESH_SESSION_STATE_CONNECTED;
        session->connection = connection;
        session->accept_deadline_ms = dmesh_monotonic_ms() + HELLO_TIMEOUT_MS;
        return;
    }
    DOCA_LOG_ERR("Refusing a host process: %u sessions are open", DMESH_MAX_SESSIONS);
    (void)doca_comch_server_disconnect(endpoint->server, connection);
}

static void on_disconnected(struct doca_comch_event_connection_status_changed *event,
                            struct doca_comch_connection *connection, uint8_t success)
{
    struct dmesh_session *session = find_session(endpoint_of(connection), connection);

    (void)event;
    if (session == NULL)
        return;
    dmesh_session_fail(session);
    /* The SDK may use the connection's address again before the flows are gone. */
    if (success)
        session->connection = NULL;
}

/* Gives the session its Pod's identity: the one its dedicated function belongs
 * to, or the one its assertion proves. Returns an errno; EAGAIN while the signed
 * topology does not have it yet. */
static int register_session(struct dmesh_session *session)
{
    const struct dmesh_endpoint *endpoint = session->endpoint;
    struct local_control_session *control = endpoint->dispatcher->local_control;
    struct dmesh_registration_assertion_msg assertion;

    if (endpoint->is_dedicated)
        return peer_authority_register_function(local_control_session_authority(control),
                                                session->id, session->epoch, endpoint->vhca_id,
                                                session->nonce);
    _Static_assert(sizeof(assertion) == sizeof(session->assertion), "REG_ASSERTION's payload");
    memcpy(&assertion, session->assertion, sizeof(assertion));
    return local_control_session_register(control, session->id, session->epoch, session->nonce,
                                          &assertion);
}

static void log_identity(const struct dmesh_session *session)
{
    struct peer_local_registration registration;

    if (!peer_authority_session(
            local_control_session_authority(session->endpoint->dispatcher->local_control),
            session->id, session->epoch, &registration))
        return;
    DOCA_LOG_INFO("Session %llu is Pod %s (uid %s, service account %s, service %s, %s)",
                  (unsigned long long)session->id, registration.identity.workload,
                  registration.identity.pod_uid, registration.identity.service_account,
                  registration.identity.service_name, registration.identity.pod_ip);
}

static void try_register(struct dmesh_session *session)
{
    const int error = register_session(session);

    if (error == EAGAIN) {
        session->state = DMESH_SESSION_STATE_REGISTERING;
        session->register_again_ms = dmesh_monotonic_ms() + REGISTER_RETRY_MS;
    } else if (error != 0) {
        DOCA_LOG_WARN("Refusing a Pod's registration: %s", strerror(error));
        dmesh_session_fail(session);
    } else {
        session->state = DMESH_SESSION_STATE_ACCEPTED;
        log_identity(session);
    }
}

static void on_hello(struct dmesh_session *session)
{
    if (session->endpoint->dispatcher->local_control == NULL) {
        session->state = DMESH_SESSION_STATE_ACCEPTED;
        return;
    }
    if (RAND_bytes(session->nonce, sizeof(session->nonce)) != 1) {
        dmesh_session_fail(session);
        return;
    }
    session->accept_deadline_ms = dmesh_monotonic_ms() + REGISTER_TIMEOUT_MS;
    if (session->endpoint->is_dedicated) {
        try_register(session); /* the function names the Pod: nothing to ask */
        return;
    }
    session->state = DMESH_SESSION_STATE_CHALLENGED;
    session->challenge_unsent = true;
}

static void on_message(struct doca_comch_event_msg_recv *event, uint8_t *frame, uint32_t bytes,
                       struct doca_comch_connection *connection)
{
    struct dmesh_session *session = find_session(endpoint_of(connection), connection);
    struct dmesh_session_header header;
    const uint8_t *payload;

    (void)event;
    if (session == NULL || session->state == DMESH_SESSION_STATE_CLOSING)
        return;
    if (dmesh_session_decode(frame, bytes, &header, &payload) != 0) {
        DOCA_LOG_WARN("Closing a session with a malformed or incompatible message");
        dmesh_session_fail(session);
    } else if (header.type == DMESH_SESSION_HELLO &&
               session->state == DMESH_SESSION_STATE_CONNECTED) {
        on_hello(session);
    } else if (header.type == DMESH_SESSION_REG_ASSERTION &&
               session->state == DMESH_SESSION_STATE_CHALLENGED) {
        memcpy(session->assertion, payload, sizeof(session->assertion));
        try_register(session);
    } else if (!dmesh_session_usable(session)) {
        dmesh_session_fail(session);
    } else if (header.type == DMESH_SESSION_TAILS && session->session_page_export_bytes == 0) {
        memcpy(session->session_page_export, payload, header.payload_len);
        session->session_page_export_bytes = header.payload_len;
    } else if (header.type != DMESH_SESSION_PING) {
        dmesh_dispatcher_request(session, &header, payload);
    }
}

/* ------------------------------------------------------------------------
 * Endpoints
 * ------------------------------------------------------------------------ */

static doca_error_t open_representor(struct dmesh_endpoint *endpoint, const char *pci_address)
{
    struct doca_devinfo_rep **functions;
    uint32_t count;
    doca_error_t result = DOCA_ERROR_NOT_FOUND;

    DOCA_TRY(doca_devinfo_rep_create_list(endpoint->device, DOCA_DEVINFO_REP_FILTER_NET,
                                          &functions, &count),
             "list the host functions");
    for (uint32_t i = 0; i < count && result != DOCA_SUCCESS; ++i) {
        uint8_t is_at_address = 0;
        uint16_t vhca_id;
        const bool is_wanted =
            endpoint->is_dedicated
                ? doca_devinfo_rep_get_vhca_id(functions[i], &vhca_id) == DOCA_SUCCESS &&
                      vhca_id == endpoint->vhca_id
                : doca_devinfo_rep_is_equal_pci_addr(functions[i], pci_address,
                                                     &is_at_address) == DOCA_SUCCESS &&
                      is_at_address;
        if (is_wanted)
            result = doca_dev_rep_open(functions[i], &endpoint->representor);
    }
    doca_devinfo_rep_destroy_list(functions);
    return result;
}

doca_error_t dmesh_endpoint_start(struct dmesh_endpoint *endpoint, unsigned index,
                                  const char *device_pci, const char *representor_pci,
                                  const char *server_name)
{
    struct doca_ctx *context;
    uint32_t max_message_bytes;

    for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
        endpoint->sessions[i].endpoint = endpoint;
        endpoint->sessions[i].id = 1 + (uint64_t)index * DMESH_MAX_SESSIONS + i;
    }
    DOCA_TRY(dmesh_device_open_by_pci(device_pci, &endpoint->device), "open the DPU's device");
    DOCA_TRY(open_representor(endpoint, representor_pci), "open the host function");
    DOCA_TRY(doca_pe_create(&endpoint->engine), "create progress engine");
    /* By default an armed engine progresses only contexts that had an event. */
    DOCA_TRY(doca_pe_set_event_mode(endpoint->engine, DOCA_PE_EVENT_MODE_PROGRESS_ALL),
             "set progress engine event mode");
    DOCA_TRY(doca_comch_server_create(endpoint->device, endpoint->representor, server_name,
                                      &endpoint->server),
             "create Comch server");
    context = doca_comch_server_as_ctx(endpoint->server);
    DOCA_TRY(doca_pe_connect_ctx(endpoint->engine, context),
             "connect Comch server to its engine");
    DOCA_TRY(doca_comch_server_task_send_set_conf(endpoint->server, on_sent, on_send_failed,
                                                  SEND_TASKS),
             "configure Comch sends");
    DOCA_TRY(doca_comch_server_event_msg_recv_register(endpoint->server, on_message),
             "register Comch receive callback");
    DOCA_TRY(doca_comch_server_event_connection_status_changed_register(
                 endpoint->server, on_connected, on_disconnected),
             "register Comch connection callbacks");
    DOCA_TRY(doca_comch_cap_get_max_msg_size(doca_dev_as_devinfo(endpoint->device),
                                             &max_message_bytes),
             "get Comch message size");
    DOCA_TRY(doca_comch_server_set_max_msg_size(endpoint->server, max_message_bytes),
             "set Comch message size");
    DOCA_TRY(doca_comch_server_set_recv_queue_size(endpoint->server, RECEIVE_QUEUE),
             "set Comch receive queue size");
    DOCA_TRY(doca_ctx_set_user_data(context, (union doca_data){.ptr = endpoint}),
             "set Comch server user data");
    DOCA_TRY(DMESH_DPA_CALL(doca_ctx_start(context)), "start Comch server");
    DOCA_LOG_INFO("Started DOCA comch server %s (awaiting host connection)", server_name);
    return DOCA_SUCCESS;
}

void dmesh_endpoint_progress(struct dmesh_endpoint *endpoint)
{
    (void)doca_pe_request_notification(endpoint->engine);
    while (doca_pe_progress(endpoint->engine) != 0)
        ;
}

static bool host_disconnected(struct dmesh_session *session)
{
    if (session->connection == NULL)
        return true;
    const doca_error_t result =
        doca_comch_server_disconnect(session->endpoint->server, session->connection);
    /* Any other failure is tried again on the next turn. */
    if (result != DOCA_SUCCESS && result != DOCA_ERROR_NOT_CONNECTED)
        return false;
    session->connection = NULL;
    return true;
}

static void send_owed_replies(struct dmesh_session *session)
{
    if (session->challenge_unsent &&
        dmesh_session_send(session, DMESH_SESSION_REG_CHALLENGE, 0, 0, 0, session->nonce,
                           sizeof(session->nonce)) == DOCA_SUCCESS)
        session->challenge_unsent = false;
    if (session->state == DMESH_SESSION_STATE_ACCEPTED &&
        dmesh_dispatcher_accepting(session->endpoint->dispatcher) &&
        dmesh_session_send(session, DMESH_SESSION_HELLO_ACK, 0, 0, 0, NULL, 0) == DOCA_SUCCESS)
        session->state = DMESH_SESSION_STATE_OPEN;
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        if (session->flows[i].closed_unsent &&
            dmesh_session_send(session, DMESH_SESSION_CLOSED, i + 1,
                               session->flows[i].generation, 0, NULL, 0) == DOCA_SUCCESS)
            session->flows[i].closed_unsent = false;
}

static void advance_session(struct dmesh_session *session)
{
    const uint64_t now = dmesh_monotonic_ms();

    if (session->state == DMESH_SESSION_STATE_FREE)
        return;
    if (session->state < DMESH_SESSION_STATE_OPEN && now >= session->accept_deadline_ms) {
        DOCA_LOG_WARN("Session %llu was not set up in time", (unsigned long long)session->id);
        dmesh_session_fail(session);
    }
    if (session->state == DMESH_SESSION_STATE_REGISTERING && now >= session->register_again_ms)
        try_register(session);
    if (session->state != DMESH_SESSION_STATE_CLOSING)
        send_owed_replies(session);
    else if (!dmesh_dispatcher_session_busy(session) && session->sends_pending == 0 &&
             host_disconnected(session))
        reset_session(session);
}

void dmesh_endpoint_advance(struct dmesh_endpoint *endpoint)
{
    for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i)
        advance_session(&endpoint->sessions[i]);
}
