/* The sessions of host processes on a Comch endpoint, without a device: the SDK
 * calls that session.c makes are played here, and the dispatcher's part is
 * recorded. */
#include <assert.h>
#include <stdio.h>

#include "src/transport/dpu/session.c"

/* ------------------------------------------------------------------------
 * The SDK: two connections of one server, and sends that complete when told
 * ------------------------------------------------------------------------ */

static struct dmesh_endpoint *endpoint;
static struct dmesh_dispatcher dispatcher;
static char connections[2], server, task_storage;
#define CONNECTION(i) ((struct doca_comch_connection *)&connections[i])

static struct dmesh_session_header sent;
static unsigned sent_count, disconnects;
static doca_error_t send_result, disconnect_result;
static union doca_data task_data;

struct doca_comch_server *doca_comch_server_get_server_ctx(
    const struct doca_comch_connection *connection)
{
    assert(connection != NULL);
    return (struct doca_comch_server *)&server;
}

struct doca_ctx *doca_comch_server_as_ctx(struct doca_comch_server *context)
{
    return (struct doca_ctx *)context;
}

doca_error_t doca_ctx_get_user_data(const struct doca_ctx *context, union doca_data *data)
{
    assert(context == (struct doca_ctx *)&server);
    data->ptr = endpoint;
    return DOCA_SUCCESS;
}

doca_error_t doca_comch_server_task_send_alloc_init(struct doca_comch_server *context,
                                                    struct doca_comch_connection *connection,
                                                    const void *frame, uint32_t bytes,
                                                    struct doca_comch_task_send **task)
{
    const uint8_t *payload;

    assert(context == endpoint->server && connection != NULL);
    assert(dmesh_session_decode(frame, bytes, &sent, &payload) == 0);
    if (send_result != DOCA_SUCCESS)
        return send_result;
    sent_count++;
    *task = (struct doca_comch_task_send *)&task_storage;
    return DOCA_SUCCESS;
}

struct doca_task *doca_comch_task_send_as_task(struct doca_comch_task_send *task)
{
    return (struct doca_task *)task;
}

void doca_task_set_user_data(struct doca_task *task, union doca_data data)
{
    (void)task;
    task_data = data;
}

doca_error_t doca_task_submit(struct doca_task *task)
{
    (void)task;
    return DOCA_SUCCESS;
}

void doca_task_free(struct doca_task *task)
{
    (void)task;
}

static void complete_send(void)
{
    on_sent((struct doca_comch_task_send *)&task_storage, task_data, (union doca_data){0});
}

doca_error_t doca_comch_server_disconnect(struct doca_comch_server *context,
                                          struct doca_comch_connection *connection)
{
    assert(context == endpoint->server && connection != NULL);
    disconnects++;
    return disconnect_result;
}

/* ------------------------------------------------------------------------
 * The dispatcher, and the Pods' identities
 * ------------------------------------------------------------------------ */

static unsigned requests, lost_sessions;
static uint16_t last_request;
static bool has_flows;
static int registration_error;
static uint16_t registered_function;

void dmesh_dispatcher_request(struct dmesh_session *session,
                              const struct dmesh_session_header *header, const uint8_t *payload)
{
    (void)payload;
    requests++;
    last_request = header->type;
    if (header->type == DMESH_SESSION_TAILS)
        dmesh_session_fail(session);
}

void dmesh_dispatcher_session_lost(struct dmesh_session *session)
{
    assert(session->state == DMESH_SESSION_STATE_CLOSING);
    lost_sessions++;
}

bool dmesh_dispatcher_session_busy(const struct dmesh_session *session)
{
    (void)session;
    return has_flows;
}

bool dmesh_dispatcher_accepting(const struct dmesh_dispatcher *of)
{
    assert(of == &dispatcher);
    return true;
}

struct peer_authority *local_control_session_authority(struct local_control_session *control)
{
    return (struct peer_authority *)control;
}

int local_control_session_register(struct local_control_session *control, uint64_t session_id,
                                   uint64_t session_epoch, const uint8_t nonce[32],
                                   const struct dmesh_registration_assertion_msg *assertion)
{
    assert(control != NULL && session_id == 1 && session_epoch != 0);
    assert(((const uint8_t *)assertion)[0] == 0x42);
    (void)nonce;
    return registration_error;
}

int peer_authority_register_function(struct peer_authority *authority, uint64_t session_id,
                                     uint64_t session_epoch, uint16_t vhca_id,
                                     const uint8_t nonce[32])
{
    assert(authority != NULL && session_id == 1 && session_epoch != 0);
    (void)nonce;
    registered_function = vhca_id;
    return registration_error;
}

int peer_authority_session(struct peer_authority *authority, uint64_t session_id,
                           uint64_t session_epoch, struct peer_local_registration *registration)
{
    (void)authority;
    (void)session_id;
    (void)session_epoch;
    (void)registration;
    return 0;
}

/* ------------------------------------------------------------------------ */

static void new_endpoint(bool verifies_pods)
{
    free(endpoint);
    endpoint = calloc(1, sizeof(*endpoint));
    assert(endpoint != NULL);
    dispatcher = (struct dmesh_dispatcher){
        .local_control = verifies_pods ? (struct local_control_session *)&server : NULL};
    endpoint->dispatcher = &dispatcher;
    endpoint->server = (struct doca_comch_server *)&server;
    for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
        endpoint->sessions[i].endpoint = endpoint;
        endpoint->sessions[i].id = i + 1;
    }
    send_result = disconnect_result = DOCA_SUCCESS;
    sent_count = disconnects = requests = lost_sessions = 0;
    registration_error = 0;
    has_flows = false;
}

static void deliver(unsigned connection, uint16_t type, uint32_t flow_id, uint32_t generation,
                    const void *payload, size_t payload_bytes)
{
    uint8_t buffer[DMESH_SESSION_MAX_FRAME + 1];
    uint8_t *frame = buffer + 1; /* a received frame need not be aligned */
    const size_t bytes = dmesh_session_encode(frame, sizeof(buffer) - 1, type, flow_id,
                                              generation, 0, payload, payload_bytes);

    assert(bytes != 0);
    on_message(NULL, frame, (uint32_t)bytes, CONNECTION(connection));
}

static struct dmesh_session *connect_host(unsigned connection)
{
    on_connected(NULL, CONNECTION(connection), 1);
    return find_session(endpoint, CONNECTION(connection));
}

static struct dmesh_session *open_session(unsigned connection)
{
    struct dmesh_session *session = connect_host(connection);

    deliver(connection, DMESH_SESSION_HELLO, 0, 0, NULL, 0);
    advance_session(session);
    assert(session->state == DMESH_SESSION_STATE_OPEN && sent.type == DMESH_SESSION_HELLO_ACK);
    complete_send();
    return session;
}

static void message_test(void)
{
    const uint8_t page_export[3] = {0x5a, 0x00, 0xa5};
    uint8_t garbage[DMESH_SESSION_HEADER_SIZE] = {0};

    new_endpoint(false);
    struct dmesh_session *first = connect_host(0);
    assert(first->state == DMESH_SESSION_STATE_CONNECTED && first->epoch == 1);

    /* HELLO_ACK waits for room in the send queue. */
    send_result = DOCA_ERROR_NO_MEMORY;
    deliver(0, DMESH_SESSION_HELLO, 0, 0, NULL, 0);
    dmesh_endpoint_advance(endpoint);
    assert(first->state == DMESH_SESSION_STATE_ACCEPTED && first->sends_pending == 0);
    send_result = DOCA_SUCCESS;
    dmesh_endpoint_advance(endpoint);
    assert(first->state == DMESH_SESSION_STATE_OPEN && first->sends_pending == 1);
    complete_send();
    assert(first->sends_pending == 0);

    /* PING says nothing, TAILS is kept, the rest is the dispatcher's. */
    deliver(0, DMESH_SESSION_PING, 0, 0, NULL, 0);
    deliver(0, DMESH_SESSION_TAILS, 0, 0, page_export, sizeof(page_export));
    assert(requests == 0 && first->session_page_export_bytes == 3 &&
           memcmp(first->session_page_export, page_export, 3) == 0);
    deliver(0, DMESH_SESSION_CLOSE, 1, 1, NULL, 0);
    assert(requests == 1 && last_request == DMESH_SESSION_CLOSE);

    /* CLOSED is owed until it was sent. */
    first->flows[4] =
        (struct dmesh_session_flow){.generation = 9, .closed = true, .closed_unsent = true};
    send_result = DOCA_ERROR_AGAIN;
    dmesh_endpoint_advance(endpoint);
    assert(first->flows[4].closed_unsent);
    send_result = DOCA_SUCCESS;
    dmesh_endpoint_advance(endpoint);
    assert(!first->flows[4].closed_unsent && sent.type == DMESH_SESSION_CLOSED &&
           sent.flow_id == 5 && sent.generation == 9);
    complete_send();

    /* Whatever goes wrong with one session leaves the others alone: a second
     * TAILS, a frame that is no message, a request before HELLO. */
    struct dmesh_session *second = open_session(1);
    assert(second != first && second->session_page_export_bytes == 0);
    deliver(0, DMESH_SESSION_TAILS, 0, 0, page_export, sizeof(page_export));
    assert(first->state == DMESH_SESSION_STATE_CLOSING && lost_sessions == 1 &&
           second->state == DMESH_SESSION_STATE_OPEN);
    const unsigned requests_before = requests;
    deliver(0, DMESH_SESSION_CLOSE, 1, 1, NULL, 0); /* closing: not heard */
    assert(requests == requests_before);
    dmesh_endpoint_advance(endpoint);
    assert(first->state == DMESH_SESSION_STATE_FREE && disconnects == 1);

    on_message(NULL, garbage, sizeof(garbage), CONNECTION(1));
    assert(second->state == DMESH_SESSION_STATE_CLOSING && lost_sessions == 2);
    first = connect_host(0);
    assert(first->epoch == 2);
    deliver(0, DMESH_SESSION_LISTEN, 0, 1, (uint8_t[8]){1}, 8);
    assert(first->state == DMESH_SESSION_STATE_CLOSING && requests == requests_before);
}

static void disconnect_test(void)
{
    new_endpoint(false);
    struct dmesh_session *session = open_session(0);

    /* The host is gone. Its record stays while flows or sends refer to it. */
    has_flows = true;
    session->sends_pending = 1;
    on_disconnected(NULL, CONNECTION(0), 1);
    assert(session->state == DMESH_SESSION_STATE_CLOSING && session->connection == NULL);
    dmesh_endpoint_advance(endpoint);
    has_flows = false;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_CLOSING);
    session->sends_pending = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_FREE && disconnects == 0);

    /* A late message belongs to no session, and the address may serve another. */
    deliver(0, DMESH_SESSION_HELLO, 0, 0, NULL, 0);
    assert(find_session(endpoint, CONNECTION(0)) == NULL);
    session = open_session(0);
    assert(session->epoch == 2);

    /* A disconnect that fails is tried again; one that finds the host gone is
     * done. */
    dmesh_session_fail(session);
    disconnect_result = DOCA_ERROR_AGAIN;
    dmesh_endpoint_advance(endpoint);
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_CLOSING && disconnects == 2);
    disconnect_result = DOCA_ERROR_NOT_CONNECTED;
    dmesh_endpoint_advance(endpoint);
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_FREE && disconnects == 3);

    /* A send that fails ends the session; nothing more is sent on it. */
    session = open_session(0);
    assert(dmesh_session_send(session, DMESH_SESSION_READY, 1, 1, 0, NULL, 0) == DOCA_SUCCESS);
    on_send_failed((struct doca_comch_task_send *)&task_storage, task_data,
                   (union doca_data){0});
    assert(session->state == DMESH_SESSION_STATE_CLOSING && session->sends_pending == 0);
    assert(dmesh_session_send(session, DMESH_SESSION_READY, 1, 1, 0, NULL, 0) ==
           DOCA_ERROR_BAD_STATE);

    /* A process that says nothing does not keep its place. */
    dmesh_endpoint_advance(endpoint);
    session = connect_host(1);
    session->accept_deadline_ms = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_FREE);
}

static void registration_test(void)
{
    const uint8_t assertion[DMESH_SESSION_REG_ASSERTION_SIZE] = {0x42};

    /* HELLO is answered with a challenge, and the assertion with HELLO_ACK as
     * soon as the signed topology has the Pod. */
    new_endpoint(true);
    struct dmesh_session *session = connect_host(0);
    deliver(0, DMESH_SESSION_HELLO, 0, 0, NULL, 0);
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_CHALLENGED && !session->challenge_unsent &&
           sent.type == DMESH_SESSION_REG_CHALLENGE);
    complete_send();
    registration_error = EAGAIN;
    deliver(0, DMESH_SESSION_REG_ASSERTION, 0, 0, assertion, sizeof(assertion));
    assert(session->state == DMESH_SESSION_STATE_REGISTERING && !dmesh_session_usable(session));
    session->register_again_ms = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_REGISTERING && sent_count == 1);
    registration_error = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_REGISTERING); /* not due yet */
    session->register_again_ms = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_OPEN && sent.type == DMESH_SESSION_HELLO_ACK);
    complete_send();

    /* A refused assertion ends the session, at once or on a later try. */
    dmesh_session_fail(session);
    dmesh_endpoint_advance(endpoint);
    session = connect_host(0);
    session->state = DMESH_SESSION_STATE_CHALLENGED;
    registration_error = EACCES;
    deliver(0, DMESH_SESSION_REG_ASSERTION, 0, 0, assertion, sizeof(assertion));
    assert(session->state == DMESH_SESSION_STATE_CLOSING);
    dmesh_endpoint_advance(endpoint);

    /* Waiting for the topology has an end too. */
    session = connect_host(0);
    session->state = DMESH_SESSION_STATE_CHALLENGED;
    registration_error = EAGAIN;
    deliver(0, DMESH_SESSION_REG_ASSERTION, 0, 0, assertion, sizeof(assertion));
    session->accept_deadline_ms = 0;
    dmesh_endpoint_advance(endpoint);
    assert(session->state == DMESH_SESSION_STATE_FREE);

    /* A process may not skip the challenge. */
    session = connect_host(0);
    deliver(0, DMESH_SESSION_REG_ASSERTION, 0, 0, assertion, sizeof(assertion));
    assert(session->state == DMESH_SESSION_STATE_CLOSING);
    dmesh_endpoint_advance(endpoint);

    /* On a function that was given to a Pod the function names it: nothing is
     * asked. */
    endpoint->is_dedicated = true;
    endpoint->vhca_id = 77;
    registration_error = 0;
    sent_count = 0;
    session = open_session(0);
    assert(registered_function == 77 && sent_count == 1);
}

int main(void)
{
    message_test();
    disconnect_test();
    registration_test();
    free(endpoint);
    puts("session_test: PASS");
    return 0;
}
