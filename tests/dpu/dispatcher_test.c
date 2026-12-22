/* The dispatcher without a device: what it answers a host, where it places
 * flows, and how it moves and scales them. Sessions and mailboxes are real;
 * messages to the host are recorded, and the workers' replies come from here. */
#include <assert.h>
#include <stdio.h>
#include <unistd.h>

#include "src/transport/dpu/dispatcher.c"
#include "src/transport/dpu/flow_balance.c"

/* ------------------------------------------------------------------------
 * What the dispatcher uses of the other parts
 * ------------------------------------------------------------------------ */

struct sent_message {
    uint16_t type;
    uint32_t flow_id, generation;
    int32_t status;
    uint8_t payload[8];
    size_t payload_bytes;
};
static struct sent_message sent[64];
static unsigned sent_count;
static bool host_is_busy; /* nothing can be sent */

doca_error_t dmesh_session_send(struct dmesh_session *session, uint16_t type, uint32_t flow_id,
                                uint32_t generation, int32_t status, const void *payload,
                                size_t payload_bytes)
{
    struct sent_message *message = &sent[sent_count];

    (void)session;
    if (host_is_busy)
        return DOCA_ERROR_AGAIN;
    assert(sent_count < 64 && payload_bytes <= sizeof(message->payload));
    *message = (struct sent_message){.type = type,
                                     .flow_id = flow_id,
                                     .generation = generation,
                                     .status = status,
                                     .payload_bytes = payload_bytes};
    if (payload_bytes != 0)
        memcpy(message->payload, payload, payload_bytes);
    sent_count++;
    return DOCA_SUCCESS;
}

void dmesh_session_fail(struct dmesh_session *session)
{
    session->state = DMESH_SESSION_STATE_CLOSING;
    dmesh_dispatcher_session_lost(session);
}

/* The peer runtime: whether the service has endpoints on other nodes, and the
 * worker that lost its connections to them. */
static bool service_is_remote;
static int worker_without_peers = -1;
static unsigned publications;
static uint64_t published_period_ns;

bool peer_node_filter_workers(struct peer_node *peer, const struct dmesh_flow_spec *flow,
                              struct dmesh_worker_load *workers, size_t count)
{
    (void)peer;
    (void)flow;
    if (worker_without_peers >= 0 && (size_t)worker_without_peers < count)
        workers[worker_without_peers].eligible = false;
    return service_is_remote;
}

void peer_node_load_publish(struct peer_node *peer, const struct dmesh_worker_load *workers,
                            size_t count, uint64_t period_ns)
{
    (void)peer;
    (void)workers;
    (void)count;
    publications++;
    published_period_ns = period_ns;
}

/* ------------------------------------------------------------------------
 * A dispatcher, and a host that talks to it
 * ------------------------------------------------------------------------ */

static struct dmesh_dispatcher *new_dispatcher(unsigned workers, const char *policy)
{
    struct dmesh_dispatcher *dispatcher = calloc(1, sizeof(*dispatcher));

    assert(dispatcher != NULL);
    dispatcher->worker_count = dispatcher->endpoint_count = workers;
    assert(allocate_tables(dispatcher) == DOCA_SUCCESS);
    dispatcher->wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    dispatcher->place = dmesh_placement_by_name(policy);
    assert(dmesh_balance_init(dispatcher) == DOCA_SUCCESS);
    for (unsigned w = 0; w < workers; ++w) {
        dispatcher->endpoints[w].dispatcher = dispatcher;
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            dispatcher->endpoints[w].sessions[i].endpoint = &dispatcher->endpoints[w];
            dispatcher->endpoints[w].sessions[i].id = 1 + w * DMESH_MAX_SESSIONS + i;
        }
        dispatcher->workers[w] = calloc(1, sizeof(struct dmesh_worker));
        assert(dmesh_mailbox_init(&dispatcher->mailboxes[w], dispatcher->wake_fd) ==
               DOCA_SUCCESS);
        dispatcher->mailboxes[w].cpu_clock = CLOCK_THREAD_CPUTIME_ID;
        atomic_store(&dispatcher->mailboxes[w].ready, true);
        dispatcher->loads[w].capacity = DMESH_MAX_CONNECTIONS;
        dispatcher->watches[w].instruction_counter = -1;
    }
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        dispatcher->flows[i].worker = i / DMESH_MAX_CONNECTIONS;
        dispatcher->flows[i].slot = i % DMESH_MAX_CONNECTIONS;
    }
    sent_count = 0;
    return dispatcher;
}

static void delete_dispatcher(struct dmesh_dispatcher *dispatcher)
{
    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        struct dmesh_mailbox_message command;

        while (dmesh_mailbox_peek(&dispatcher->mailboxes[w].commands, &command)) {
            dmesh_mailbox_pop(&dispatcher->mailboxes[w].commands);
            free(command.request);
        }
        close(dispatcher->mailboxes[w].worker_fd);
        free(dispatcher->workers[w]);
    }
    close(dispatcher->wake_fd);
    free(dispatcher->poll_fds);
    free(dispatcher->endpoints);
    free(dispatcher->workers);
    free(dispatcher->mailboxes);
    free(dispatcher->loads);
    free(dispatcher->watches);
    free(dispatcher->flows);
    free(dispatcher);
}

static struct dmesh_session *new_session(struct dmesh_dispatcher *dispatcher, unsigned endpoint)
{
    struct dmesh_session *session = &dispatcher->endpoints[endpoint].sessions[0];

    session->epoch++;
    session->state = DMESH_SESSION_STATE_OPEN;
    return session;
}

static void host_sends(struct dmesh_session *session, uint16_t type, uint32_t flow_id,
                       uint32_t generation, const void *payload, size_t payload_bytes)
{
    const struct dmesh_session_header header = {.type = type,
                                                .flow_id = flow_id,
                                                .generation = generation,
                                                .payload_len = (uint32_t)payload_bytes};

    dmesh_dispatcher_request(session, &header, payload);
}

static struct dmesh_placed_flow *open_client(struct dmesh_session *session, uint32_t flow_id,
                                             uint32_t generation, uint32_t ip, uint16_t port)
{
    const struct dmesh_open_message open = {
        .type = DMESH_OPEN_MESSAGE_TYPE,
        .flow = {.mode = DMESH_FLOW_CLIENT, .dst_ip = ip, .dst_port = port}};

    host_sends(session, DMESH_SESSION_OPEN, flow_id, generation, &open, sizeof(open));
    return dmesh_dispatcher_find_flow(session->endpoint->dispatcher, session, flow_id);
}

static void worker_replies(struct dmesh_dispatcher *dispatcher,
                           const struct dmesh_placed_flow *flow,
                           enum dmesh_mailbox_message_type type, int32_t status)
{
    const unsigned worker = flow->worker;

    assert(dmesh_mailbox_send_reply(
        &dispatcher->mailboxes[worker],
        &(struct dmesh_mailbox_message){
            .type = type, .status = status, .slot = flow->slot, .key = flow->key}));
    take_replies(dispatcher, worker);
}

static struct dmesh_placed_flow *open_ready_client(struct dmesh_session *session,
                                                   uint32_t flow_id, uint32_t generation,
                                                   uint32_t ip, uint16_t port)
{
    struct dmesh_dispatcher *dispatcher = session->endpoint->dispatcher;
    struct dmesh_placed_flow *flow = open_client(session, flow_id, generation, ip, port);

    assert(flow != NULL);
    worker_replies(dispatcher, flow, DMESH_REPLY_READY, 0);
    assert(flow->is_ready && sent[sent_count - 1].type == DMESH_SESSION_READY &&
           sent[sent_count - 1].flow_id == flow_id);
    return flow;
}

/* The newest command in a worker's queue. */
static struct dmesh_mailbox_message last_command(struct dmesh_dispatcher *dispatcher,
                                                 unsigned worker)
{
    const struct dmesh_mailbox_queue *queue = &dispatcher->mailboxes[worker].commands;

    assert(queue->count != 0);
    return queue->messages[(queue->head + queue->count - 1) % DMESH_MAILBOX_QUEUE_SIZE];
}

/* ------------------------------------------------------------------------ */

static void flow_lifetime_test(void)
{
    struct dmesh_dispatcher *dispatcher = new_dispatcher(2, "least-flows");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *flow = open_ready_client(session, 1, 7, 0x0109630a, 9000);
    const unsigned worker = flow->worker;
    uint8_t descriptors[8];

    assert(last_command(dispatcher, worker).type == DMESH_COMMAND_OPEN);
    assert(dispatcher->loads[worker].assigned == 1);

    /* The host asks again: READY again. A flow id is taken until it closed. */
    open_client(session, 1, 7, 0x0109630a, 9000);
    assert(sent[sent_count - 1].type == DMESH_SESSION_READY);
    open_client(session, 1, 6, 0x0109630a, 9000);
    assert(sent[sent_count - 1].type == DMESH_SESSION_ERROR &&
           sent[sent_count - 1].status == ESTALE);
    open_client(session, 1, 8, 0x0109630a, 9000);
    assert(sent[sent_count - 1].status == EBUSY && flow->key.generation == 7);

    /* The end of the host's stream reaches the worker; that of an older flow of
     * the same id does not. */
    dmesh_session_put_u64(descriptors, 5);
    host_sends(session, DMESH_SESSION_SHUTDOWN, 1, 6, descriptors, sizeof(descriptors));
    assert(!flow->end_unsent);
    host_sends(session, DMESH_SESSION_SHUTDOWN, 1, 7, descriptors, sizeof(descriptors));
    send_commands(dispatcher, flow);
    assert(last_command(dispatcher, worker).type == DMESH_COMMAND_HOST_ENDED &&
           last_command(dispatcher, worker).value == 5 && !flow->end_unsent);

    /* Closing an older flow of the id is answered at once; closing this one is
     * the worker's to do. */
    host_sends(session, DMESH_SESSION_CLOSE, 1, 6, NULL, 0);
    assert(sent[sent_count - 1].type == DMESH_SESSION_CLOSED &&
           sent[sent_count - 1].generation == 6 && !flow->close_unsent);
    host_sends(session, DMESH_SESSION_CLOSE, 1, 7, NULL, 0);
    send_commands(dispatcher, flow);
    assert(last_command(dispatcher, worker).type == DMESH_COMMAND_CLOSE);
    worker_replies(dispatcher, flow, DMESH_REPLY_CLOSE_FAILED, EIO);
    assert(sent[sent_count - 1].type == DMESH_SESSION_CLOSED &&
           sent[sent_count - 1].status == EIO && flow->session == session);
    worker_replies(dispatcher, flow, DMESH_REPLY_RETIRED, 0);
    assert(flow->session == NULL && dispatcher->loads[worker].assigned == 0);
    assert(session->flows[0].closed && session->flows[0].closed_unsent);

    /* The id is free once CLOSED went out, for a newer generation only. */
    open_client(session, 1, 8, 0x0109630a, 9000);
    assert(sent[sent_count - 1].status == EBUSY);
    session->flows[0].closed_unsent = false;
    open_client(session, 1, 7, 0x0109630a, 9000);
    assert(sent[sent_count - 1].status == ESTALE);
    flow = open_client(session, 1, 8, 0x0109630a, 9000);
    assert(flow != NULL);

    /* A close that overtakes its OPEN is remembered. */
    host_sends(session, DMESH_SESSION_CLOSE, 2, 3, NULL, 0);
    assert(session->flows[1].closed && session->flows[1].closed_unsent &&
           session->flows[1].generation == 3);

    /* A lost session takes its flows with it; nobody is told. */
    const unsigned sent_before = sent_count;
    dmesh_session_fail(session);
    assert(flow->lost_unsent && dmesh_dispatcher_session_busy(session));
    send_commands(dispatcher, flow);
    assert(last_command(dispatcher, flow->worker).type == DMESH_COMMAND_SESSION_LOST);
    worker_replies(dispatcher, flow, DMESH_REPLY_RETIRED, 0);
    assert(!dmesh_dispatcher_session_busy(session) && !session->flows[0].closed_unsent &&
           sent_count == sent_before);

    /* A message that only the DPU sends ends the session. */
    session = new_session(dispatcher, 1);
    host_sends(session, DMESH_SESSION_READY, 1, 1, NULL, 0);
    assert(session->state == DMESH_SESSION_STATE_CLOSING);
    delete_dispatcher(dispatcher);
}

static void request_backend_of(struct dmesh_dispatcher *dispatcher, unsigned worker,
                               uint32_t ip, uint16_t port)
{
    assert(dmesh_mailbox_send_reply(
        &dispatcher->mailboxes[worker],
        &(struct dmesh_mailbox_message){.type = DMESH_REPLY_BACKEND_REQUEST,
                                        .value = (uint64_t)ip << 32 | port}));
    take_replies(dispatcher, worker);
}

static void open_backend(struct dmesh_session *session, uint32_t flow_id, uint32_t worker,
                         uint32_t token)
{
    const struct dmesh_open_message open = {.type = DMESH_OPEN_MESSAGE_TYPE,
                                            .flow = {.mode = DMESH_FLOW_BACKEND,
                                                     .dst_ip = session->listen_ip,
                                                     .dst_port = session->listen_port}};
    uint8_t payload[8 + sizeof(open)];

    dmesh_session_put_u32(payload, worker);
    dmesh_session_put_u32(payload + 4, token);
    memcpy(payload + 8, &open, sizeof(open));
    host_sends(session, DMESH_SESSION_BACKEND_OPEN, flow_id, 1, payload, sizeof(payload));
}

static void listener_test(void)
{
    const uint32_t ip = 0x0100510a;
    struct dmesh_dispatcher *dispatcher = new_dispatcher(2, "least-flows");
    struct dmesh_session *session = new_session(dispatcher, 0);
    uint8_t address[8];

    dmesh_session_put_u32(address, ip);
    dmesh_session_put_u32(address + 4, 8080);
    host_sends(session, DMESH_SESSION_LISTEN, 0, 1, address, sizeof(address));
    assert(session->listen_port == 8080 && dmesh_listener_known(ip, 8080));
    serve_listener(dispatcher, session);
    assert(sent_count == 1 && sent[0].type == DMESH_SESSION_LISTEN_ACK && sent[0].status == 0);

    /* A worker asks for a connection: one request, however often it asks, and
     * kept while the host takes no message. */
    host_is_busy = true;
    request_backend_of(dispatcher, 1, ip, 8080);
    serve_listener(dispatcher, session);
    assert(sent_count == 1 && !session->backends[1].sent);
    host_is_busy = false;
    for (int i = 0; i < 3; ++i) {
        serve_listener(dispatcher, session);
        request_backend_of(dispatcher, 1, ip, 8080);
    }
    assert(sent_count == 2 && sent[1].type == DMESH_SESSION_BACKEND_REQUEST &&
           dmesh_session_get_u32(sent[1].payload) == 1 && sent[1].generation != 0);
    const uint32_t token = sent[1].generation;

    /* The answer goes to that worker, though the other has fewer flows, and
     * only once. */
    dispatcher->loads[1].assigned = 1;
    open_backend(session, 3, 1, token);
    struct dmesh_placed_flow *flow = &dispatcher->flows[DMESH_MAX_CONNECTIONS];
    assert(flow->session == session && flow->backend_token == token &&
           dispatcher->loads[1].assigned == 2 && dispatcher->loads[0].assigned == 0);
    open_backend(session, 4, 1, token);
    assert(sent[sent_count - 1].status == EBUSY && dispatcher->loads[1].assigned == 2);

    /* Once it closed, the next request has a new token; the old one is void. */
    worker_replies(dispatcher, flow, DMESH_REPLY_RETIRED, 0);
    assert(session->backends[1].token == 0);
    request_backend_of(dispatcher, 1, ip, 8080);
    assert(session->backends[1].token != 0 && session->backends[1].token != token);
    open_backend(session, 4, 1, token);
    assert(sent[sent_count - 1].status == ESTALE && dispatcher->loads[1].assigned == 1);

    /* Each worker has its own connection, and a full one takes none: another
     * worker would not be the one that asked. */
    request_backend_of(dispatcher, 0, ip, 8080);
    serve_listener(dispatcher, session);
    assert(session->backends[0].sent && session->backends[1].token != 0);
    for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        dispatcher->flows[slot].session = &dispatcher->endpoints[1].sessions[9];
    open_backend(session, 5, 0, session->backends[0].token);
    assert(sent[sent_count - 1].status == ENOSPC && dispatcher->loads[1].assigned == 1);
    host_sends(session, DMESH_SESSION_BACKEND_REJECT, 0, session->backends[0].token,
               (uint8_t[4]){0}, 4);
    assert(session->backends[0].token == 0);

    /* The address outlives its listener by the grace period. A new listener
     * takes it over, and the old session's end does not retire it. */
    dmesh_session_fail(session);
    assert(find_listener(dispatcher, ip, 8080) == NULL && !dmesh_listener_live(ip, 8080) &&
           dmesh_listener_known(ip, 8080));
    struct dmesh_session *next = new_session(dispatcher, 1);
    host_sends(next, DMESH_SESSION_LISTEN, 0, 1, address, sizeof(address));
    assert(next->listen_status == 0 && find_listener(dispatcher, ip, 8080) == next);
    usleep(80000);
    assert(dmesh_listener_known(ip, 8080));
    dmesh_session_fail(next);
    assert(dmesh_listener_known(ip, 8080));
    usleep(80000);
    assert(!dmesh_listener_known(ip, 8080));
    delete_dispatcher(dispatcher);
}

static void placement_test(void)
{
    struct dmesh_dispatcher *dispatcher = new_dispatcher(3, "least-instr");
    struct dmesh_session *session = new_session(dispatcher, 0);
    unsigned owners[3];

    /* At the last sample worker 0 retired 100 M instructions per second, the
     * others 300 M, and the mean flow 150 M. Of three flows placed before the
     * next sample two fit on worker 0; the third would bring it to 400 M. */
    dispatcher->loads[0].flow_instr_ps = 100000000;
    dispatcher->loads[1].flow_instr_ps = dispatcher->loads[2].flow_instr_ps = 300000000;
    dispatcher->mean_flow_load = 150000000;
    for (uint32_t i = 0; i < 3; ++i) /* different services: no pair rule */
        owners[i] = open_client(session, i + 1, 1, 0x0109630a, (uint16_t)(8000 + i))->worker;
    assert(owners[0] == 0 && owners[1] == 0 && owners[2] == 1);
    assert(dispatcher->loads[0].pending_instr_ps == 2 * dispatcher->mean_flow_load);

    /* A flow counts by its measurement as soon as it has one. */
    dmesh_dispatcher_find_flow(dispatcher, session, 1)->is_measured = true;
    dmesh_dispatcher_find_flow(dispatcher, session, 2)->is_measured = true;
    dmesh_balance_estimate_pending(dispatcher);
    assert(dispatcher->loads[0].pending_instr_ps == 0 &&
           dispatcher->loads[1].pending_instr_ps == dispatcher->mean_flow_load);

    /* A pair spreads over the workers before any of them gets its second flow. */
    unsigned pair_flows[3] = {0};
    for (uint32_t i = 0; i < 3; ++i)
        pair_flows[open_client(session, 10 + i, 1, 0x0209630a, 9000)->worker]++;
    assert(pair_flows[0] == 1 && pair_flows[1] == 1 && pair_flows[2] == 1);

    /* No worker is eligible: the host hears of it. */
    for (unsigned w = 0; w < 3; ++w)
        atomic_store(&dispatcher->mailboxes[w].ready, false);
    assert(open_client(session, 20, 1, 0x0309630a, 9000) == NULL &&
           sent[sent_count - 1].type == DMESH_SESSION_ERROR &&
           sent[sent_count - 1].status == ENOSPC);
    delete_dispatcher(dispatcher);
}

static void scale_test(void)
{
    const uint32_t ip = 0x0109630a;
    struct dmesh_dispatcher *dispatcher = new_dispatcher(3, "least-instr");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *first = open_ready_client(session, 1, 3, ip, 9000);
    struct dmesh_placed_flow *second = open_ready_client(session, 2, 5, ip, 9000);
    uint8_t answer[8];

    /* SCALE travels on a client flow to the service, and asks for no more
     * connections than there are workers. */
    sent_count = 0;
    assert(ask_to_scale(dispatcher, session, ip, 9000, 9));
    dmesh_balance_advance(dispatcher);
    assert(sent_count == 1 && sent[0].type == DMESH_SESSION_SCALE && sent[0].flow_id == 1 &&
           sent[0].generation == 3 && dmesh_session_get_u32(sent[0].payload) == 3);
    const uint32_t token = dmesh_session_get_u32(sent[0].payload + 4);

    /* Without an answer it is sent again; that flow may have closed under it. */
    struct dmesh_scale *scale = find_scale(dispatcher, session, ip, 9000);
    first->close_unsent = true;
    dmesh_balance_advance(dispatcher);
    assert(sent_count == 1);
    scale->sent_ms -= SCALE_RESEND_MS;
    dmesh_balance_advance(dispatcher);
    assert(sent_count == 2 && sent[1].flow_id == 2 &&
           dmesh_session_get_u32(sent[1].payload + 4) == token);
    dmesh_session_put_u32(answer, token);
    dmesh_session_put_u32(answer + 4, 1);
    host_sends(session, DMESH_SESSION_SCALE_ACK, 2, 5, answer, sizeof(answer));
    assert(scale->is_answered && scale->clients == 1);

    /* The service's next connection goes to the worker without one, whatever
     * the policy prefers, but never to one that lost its peers. */
    const unsigned free_worker = 3 - first->worker - second->worker;
    first->close_unsent = false;
    dispatcher->loads[free_worker].flow_instr_ps = 1000000000;
    worker_without_peers = (int)free_worker;
    assert(open_client(session, 3, 1, ip, 9000)->worker != free_worker);
    worker_without_peers = -1;
    assert(open_client(session, 4, 1, ip, 9000)->worker == free_worker);

    /* With no flow to the service left, SCALE waits for one. */
    first->close_unsent = second->close_unsent = true;
    assert(ask_to_scale(dispatcher, session, ip, 9000, 1));
    dmesh_balance_advance(dispatcher);
    assert(sent_count == 2 && scale->is_unsent);
    second->close_unsent = false;
    dmesh_balance_advance(dispatcher);
    assert(sent_count == 3 && sent[2].flow_id == 2 &&
           dmesh_session_get_u32(sent[2].payload) == 1 && !scale->is_unsent);
    delete_dispatcher(dispatcher);
}

/* A worker's load report. */
static void report_load(struct dmesh_dispatcher *dispatcher, unsigned worker, uint64_t load)
{
    dispatcher->watches[worker].reported_load = load;
    dispatcher->watches[worker].reported_ms = dmesh_monotonic_ms();
}

/* The worker that waits for the flow's successor, -1 without one. */
static int steered_to(const struct dmesh_dispatcher *dispatcher, uint32_t service_ip)
{
    for (unsigned i = 0; i < DMESH_MAX_STEERS; ++i)
        if (dispatcher->steers[i].session != NULL &&
            dispatcher->steers[i].service_ip == service_ip)
            return (int)dispatcher->steers[i].worker;
    return -1;
}

static void migration_target_test(void)
{
    struct dmesh_dispatcher *dispatcher = new_dispatcher(3, "least-instr");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *flows[2];
    const uint64_t now_ms = dmesh_monotonic_ms();

    dispatcher->loads[1].flow_instr_ps = dispatcher->loads[2].flow_instr_ps = 1;
    for (uint32_t i = 0; i < 2; ++i) {
        flows[i] = open_ready_client(session, 10 + i, 1, 0x0109630a + i, 9000);
        assert(flows[i]->worker == 0);
    }
    report_load(dispatcher, 1, 300000000);
    report_load(dispatcher, 2, 100000000);

    /* A worker must stay below the threshold with the flow. Worker 2 is full,
     * and worker 1 would reach it. */
    dispatcher->settings.overload_threshold = 550000000;
    dispatcher->loads[2].assigned += DMESH_MAX_CONNECTIONS;
    assert(!migrate(dispatcher, flows[0], 250000000, now_ms) && !flows[0]->is_moving);
    dispatcher->loads[2].assigned -= DMESH_MAX_CONNECTIONS;

    /* The least loaded worker gets the first, and is no longer that for the
     * second: a flow on its way counts. */
    assert(migrate(dispatcher, flows[0], 250000000, now_ms));
    dispatcher->settings.overload_threshold = 800000000;
    assert(migrate(dispatcher, flows[1], 250000000, now_ms));
    assert(steered_to(dispatcher, flows[0]->service_ip) == 2 &&
           steered_to(dispatcher, flows[1]->service_ip) == 1);

    /* Without a spare the client is told to leave at once, and its next
     * connection finds the worker. */
    send_commands(dispatcher, flows[0]);
    assert(last_command(dispatcher, 0).type == DMESH_COMMAND_MIGRATE);
    const struct dmesh_placed_flow *successor =
        open_client(session, 20, 1, flows[0]->service_ip, 9000);
    assert(successor->worker == 2 && successor->moved_ms != 0 &&
           steered_to(dispatcher, flows[0]->service_ip) == -1);
    delete_dispatcher(dispatcher);
}

static void spare_test(void)
{
    const uint32_t ip = 0x0209630a;
    const uint64_t cost = 250;
    struct dmesh_dispatcher *dispatcher = new_dispatcher(2, "least-flows");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *flow = open_ready_client(session, 3, 7, ip, 9000);
    const int other_worker = 1 - (int)flow->worker;

    /* A service on other nodes: the flow leaves only when its spare is ready. */
    service_is_remote = true;
    dispatcher->settings.overload_threshold = 1000;
    sent_count = 0;
    worker_without_peers = other_worker;
    assert(!migrate(dispatcher, flow, cost, dmesh_monotonic_ms()) && sent_count == 0);
    worker_without_peers = -1;
    host_is_busy = true;
    assert(!migrate(dispatcher, flow, cost, dmesh_monotonic_ms()) && !flow->is_moving);
    host_is_busy = false;
    assert(migrate(dispatcher, flow, cost, dmesh_monotonic_ms()));
    assert(sent_count == 1 && sent[0].type == DMESH_SESSION_PREPARE && sent[0].flow_id == 3 &&
           sent[0].generation == 7 && flow->awaits_spare && !flow->migrate_unsent);

    /* The target fails before the spare opens: the spare goes elsewhere, and the
     * flow stays. */
    worker_without_peers = other_worker;
    struct dmesh_placed_flow *spare = open_ready_client(session, 4, 9, ip, 9000);
    assert(spare->worker == flow->worker && !flow->is_moving);
    host_sends(session, DMESH_SESSION_SPARE_READY, 4, 9, NULL, 0);
    assert(!flow->migrate_unsent);

    /* It fails after the spare opened: likewise. */
    worker_without_peers = -1;
    assert(migrate(dispatcher, flow, cost, dmesh_monotonic_ms()));
    spare = open_client(session, 5, 11, ip, 9000);
    assert((int)spare->worker == other_worker);
    host_sends(session, DMESH_SESSION_SPARE_READY, 5, 11, NULL, 0);
    assert(flow->awaits_spare); /* the spare itself is not ready */
    worker_replies(dispatcher, spare, DMESH_REPLY_READY, 0);
    worker_without_peers = other_worker;
    host_sends(session, DMESH_SESSION_SPARE_READY, 5, 11, NULL, 0);
    assert(!flow->is_moving && !flow->migrate_unsent && spare->replaces.flow == NULL);
    worker_without_peers = -1;

    /* The spare is late: likewise, also when it reports after all. */
    assert(migrate(dispatcher, flow, cost, dmesh_monotonic_ms()));
    spare = open_ready_client(session, 6, 13, ip, 9000);
    flow->spare_deadline_ms = dmesh_monotonic_ms();
    expire_spares(dispatcher, dmesh_monotonic_ms());
    assert(!flow->is_moving && spare->replaces.flow == NULL);
    host_sends(session, DMESH_SESSION_SPARE_READY, 6, 13, NULL, 0);
    assert(!flow->migrate_unsent);

    /* Everything in time: the first connection after PREPARE is the spare. Its
     * worker's report for it, not an older generation's, frees the flow to go. */
    assert(migrate(dispatcher, flow, cost, dmesh_monotonic_ms()));
    spare = open_ready_client(session, 7, 15, ip, 9000);
    struct dmesh_placed_flow *unrelated = open_ready_client(session, 8, 17, ip, 9000);
    assert(!migrate(dispatcher, unrelated, cost, dmesh_monotonic_ms())); /* one at a time */
    host_sends(session, DMESH_SESSION_SPARE_READY, 7, 14, NULL, 0);
    host_sends(session, DMESH_SESSION_SPARE_READY, 8, 17, NULL, 0);
    assert(flow->awaits_spare && !flow->migrate_unsent);
    host_sends(session, DMESH_SESSION_SPARE_READY, 7, 15, NULL, 0);
    assert(flow->migrate_unsent && !flow->awaits_spare);
    flow->migrate_unsent = false;
    host_sends(session, DMESH_SESSION_SPARE_READY, 7, 15, NULL, 0);
    assert(!flow->migrate_unsent);
    service_is_remote = false;
    delete_dispatcher(dispatcher);
}

/* A worker over the threshold sheds the cheapest flow that suffices, and splits
 * a service when no worker could take the flow whole. */
static void overload_test(void)
{
    setenv("DMESH_AUTOSCALE", "1", 1);
    setenv("DMESH_SATURATION_INSTR_PS", "1000", 1);
    setenv("DMESH_OVERLOAD_PCT", "100", 1);
    setenv("DMESH_MIGRATE_SPARE", "0", 1);
    struct dmesh_dispatcher *dispatcher = new_dispatcher(2, "least-flows");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *flows[3];

    atomic_store(&dispatcher->mailboxes[1].ready, false);
    for (uint32_t i = 0; i < 3; ++i) {
        flows[i] = open_ready_client(session, i + 1, 1, 0x0109630a + i, 9000);
        flows[i]->is_measured = true;
        flows[i]->rates.requests_per_second = (unsigned[]){1, 3, 8}[i];
        flows[i]->rates.instructions = 100;
    }
    atomic_store(&dispatcher->mailboxes[1].ready, true);
    dispatcher->mean_flow_load = 400;

    dmesh_balance_take_load(dispatcher, 0, 1200); /* one period is not enough */
    assert(!flows[0]->is_moving && !flows[1]->is_moving && !flows[2]->is_moving);
    dmesh_balance_take_load(dispatcher, 0, 1200);
    assert(!flows[0]->is_moving && flows[1]->is_moving && !flows[2]->is_moving);
    dmesh_balance_take_load(dispatcher, 0, 1200); /* it cools down */
    assert(!flows[2]->is_moving);

    /* Worker 1 has room for a part of the large flow only. */
    dispatcher->watches[0].act_after_ms = 0;
    dispatcher->steers[0] = (struct dmesh_steer){0};
    report_load(dispatcher, 1, 900);
    dmesh_balance_take_load(dispatcher, 0, 1200);
    const struct dmesh_scale *scale =
        find_scale(dispatcher, session, flows[2]->service_ip, flows[2]->service_port);
    assert(!flows[2]->is_moving && scale != NULL && scale->connections == 2);

    unsetenv("DMESH_AUTOSCALE");
    unsetenv("DMESH_SATURATION_INSTR_PS");
    unsetenv("DMESH_OVERLOAD_PCT");
    unsetenv("DMESH_MIGRATE_SPARE");
    delete_dispatcher(dispatcher);
}

/* Counters become rates over the sample period, and other nodes hear of the
 * loads in that period too. */
static void sampling_test(void)
{
    struct dmesh_dispatcher *dispatcher = new_dispatcher(1, "least-instr");
    struct dmesh_session *session = new_session(dispatcher, 0);
    struct dmesh_placed_flow *flow = open_ready_client(session, 1, 1, 0x0109630a, 9000);
    struct dmesh_flow_counters *counters = &dispatcher->workers[0]->conns[flow->slot].counters;

    publications = 0;
    dispatcher->settings.sample_period_ms = 0;
    dmesh_balance_advance(dispatcher);
    assert(publications == 0);
    dispatcher->settings.sample_period_ms = 250;
    dmesh_balance_advance(dispatcher);
    assert(publications == 1 && published_period_ns == 250000000 && !flow->is_measured);
    dmesh_balance_advance(dispatcher);
    assert(publications == 1);

    *counters = (struct dmesh_flow_counters){.requests = 100,
                                             .cpu_ns = 1000000,
                                             .residence_ns = 5000000,
                                             .backend_ns = 2000000,
                                             .instructions = 20000000};
    flow->sampled_ns -= NS_PER_SECOND;
    assert(sample_flow(dispatcher, flow, flow->sampled_ns + NS_PER_SECOND));
    assert(flow->rates.requests_per_second == 100 && flow->rates.cpu_permille == 1 &&
           flow->rates.cpu_ns == 10000 && flow->rates.residence_us == 50 &&
           flow->rates.backend_us == 20 && flow->rates.instructions == 200000);

    /* An idle flow costs nothing, but what a request costs is remembered. */
    assert(sample_flow(dispatcher, flow, flow->sampled_ns + NS_PER_SECOND));
    assert(flow->rates.requests_per_second == 0 && flow->rates.instructions == 200000);
    delete_dispatcher(dispatcher);
}

static void *check_cpu(void *cpu)
{
    assert(sched_getcpu() == *(const int *)cpu);
    return NULL;
}

static void control_cpu_test(void)
{
    pthread_attr_t attributes;
    pthread_t thread;
    cpu_set_t allowed;
    char text[16];
    int cpu = 0;

    assert(sched_getaffinity(0, sizeof(allowed), &allowed) == 0);
    while (!CPU_ISSET(cpu, &allowed))
        cpu++;
    snprintf(text, sizeof(text), "%d", cpu);
    setenv("DPUMESH_PEER_POOL", "node-h2", 1);
    setenv("DMESH_CONTROL_CPU", text, 1);
    assert(pthread_attr_init(&attributes) == 0 && bind_control_thread(&attributes) == 0);
    assert(pthread_create(&thread, &attributes, check_cpu, &cpu) == 0);
    assert(pthread_join(thread, NULL) == 0);
    setenv("DMESH_CONTROL_CPU", "99999", 1);
    assert(bind_control_thread(&attributes) == EINVAL);
    unsetenv("DMESH_CONTROL_CPU");
    unsetenv("DPUMESH_PEER_POOL");
    pthread_attr_destroy(&attributes);
}

int main(void)
{
    setenv("DMESH_LISTENER_GRACE_MS", "50", 1);
    flow_lifetime_test();
    listener_test();
    placement_test();
    scale_test();
    migration_target_test();
    spare_test();
    overload_test();
    sampling_test();
    control_cpu_test();
    puts("dispatcher_test: PASS");
    return 0;
}
