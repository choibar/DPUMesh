#include "dispatcher.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>

#include "local_control_session.h"
#include "peer_node.h"
#include "listeners.h"
#include "settings.h"

DOCA_LOG_REGISTER(DISPATCHER);

#define MAX_FUNCTIONS 64u /* host functions given to Pods */
#define TURN_MS       10  /* sends that did not fit are tried again this soon */

unsigned long long dmesh_unix_ns(void)
{
    struct timespec now;

    clock_gettime(CLOCK_REALTIME, &now);
    return (unsigned long long)now.tv_sec * 1000000000ull + (unsigned long long)now.tv_nsec;
}

/* ------------------------------------------------------------------------
 * Lookups
 * ------------------------------------------------------------------------ */

struct dmesh_placed_flow *dmesh_dispatcher_find_flow(struct dmesh_dispatcher *dispatcher,
                                                     const struct dmesh_session *session,
                                                     uint32_t flow_id)
{
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i)
        if (dispatcher->flows[i].session == session &&
            dispatcher->flows[i].key.flow_id == flow_id)
            return &dispatcher->flows[i];
    return NULL;
}

/* The flow a session opened for a backend request. */
static struct dmesh_placed_flow *find_backend_flow(struct dmesh_dispatcher *dispatcher,
                                                   uint32_t worker,
                                                   const struct dmesh_session *session,
                                                   uint32_t token)
{
    struct dmesh_placed_flow *flows = &dispatcher->flows[worker * DMESH_MAX_CONNECTIONS];

    for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        if (flows[slot].session == session && flows[slot].backend_token == token)
            return &flows[slot];
    return NULL;
}

static struct dmesh_session *find_listener(struct dmesh_dispatcher *dispatcher, uint32_t ip,
                                           uint16_t port)
{
    for (unsigned e = 0; e < dispatcher->endpoint_count; ++e)
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            struct dmesh_session *session = &dispatcher->endpoints[e].sessions[i];

            if (dmesh_session_usable(session) && session->listen_ip == ip &&
                session->listen_port == port)
                return session;
        }
    return NULL;
}

bool dmesh_dispatcher_session_busy(const struct dmesh_session *session)
{
    const struct dmesh_dispatcher *dispatcher = session->endpoint->dispatcher;

    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i)
        if (dispatcher->flows[i].session == session)
            return true;
    return false;
}

bool dmesh_dispatcher_accepting(const struct dmesh_dispatcher *dispatcher)
{
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        if (atomic_load(&dispatcher->mailboxes[w].ready))
            return true;
    return false;
}

bool dmesh_dispatcher_mark_eligible(struct dmesh_dispatcher *dispatcher,
                                    const struct dmesh_flow_spec *flow)
{
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        dispatcher->loads[w].eligible = atomic_load(&dispatcher->mailboxes[w].ready);
    return peer_node_filter_workers(dispatcher->peer, flow, dispatcher->loads,
                                    dispatcher->worker_count);
}

/* ------------------------------------------------------------------------
 * Placing a flow
 * ------------------------------------------------------------------------ */

/* The source workload and the service, hashed (FNV-1a). Client flows of a pair
 * are spread over workers, so that scaling a pair out gives it more cores. */
static uint64_t hash_pair(const struct dmesh_flow_identity *flow)
{
    const uint8_t service[6] = {(uint8_t)(flow->dst_ip >> 24),  (uint8_t)(flow->dst_ip >> 16),
                                (uint8_t)(flow->dst_ip >> 8),   (uint8_t)flow->dst_ip,
                                (uint8_t)(flow->dst_port >> 8), (uint8_t)flow->dst_port};
    uint64_t hash = 1469598103934665603ull;

    for (size_t i = 0; i < sizeof(flow->src_workload) && flow->src_workload[i] != '\0'; ++i)
        hash = (hash ^ (uint8_t)flow->src_workload[i]) * 1099511628211ull;
    for (size_t i = 0; i < sizeof(service); ++i)
        hash = (hash ^ service[i]) * 1099511628211ull;
    return hash;
}

/* Counts the pair's flows on every worker, and returns the fewest that a worker
 * with room has. */
static unsigned count_pair_flows(struct dmesh_dispatcher *dispatcher, uint64_t pair)
{
    unsigned fewest = UINT_MAX;

    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        dispatcher->loads[w].pair_flows = 0;
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        const struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (flow->session != NULL && flow->mode == DMESH_FLOW_CLIENT && flow->pair == pair)
            dispatcher->loads[flow->worker].pair_flows++;
    }
    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        const struct dmesh_worker_load *load = &dispatcher->loads[w];

        if (load->eligible && load->assigned < load->capacity && load->pair_flows < fewest)
            fewest = load->pair_flows;
    }
    return fewest;
}

/* A pair never doubles up on a worker while another has room and fewer of its
 * flows; among the rest the policy chooses. */
static int place_by_policy(struct dmesh_dispatcher *dispatcher, unsigned fewest_pair_flows)
{
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        if (dispatcher->loads[w].pair_flows > fewest_pair_flows)
            dispatcher->loads[w].eligible = false;
    return dispatcher->place(dispatcher->loads, dispatcher->worker_count,
                             dispatcher->next_worker);
}

/* Asks a listener for a connection on the worker, unless one is requested or
 * open there. True when it did. */
static bool request_backend(struct dmesh_dispatcher *dispatcher, unsigned worker,
                            struct dmesh_session *listener)
{
    struct dmesh_backend_request *request = &listener->backends[worker];

    /* Tokens are never used twice: a late answer must not match a new request. */
    if (request->token != 0 || !atomic_load(&dispatcher->mailboxes[worker].ready) ||
        dispatcher->loads[worker].assigned >= DMESH_MAX_CONNECTIONS ||
        dispatcher->last_backend_token == UINT32_MAX)
        return false;
    *request = (struct dmesh_backend_request){.token = ++dispatcher->last_backend_token};
    return true;
}

/* A pair that other workers serve already has its first flow here: request the
 * connections to servers that those workers have, so that the first requests do
 * not wait for them. The workers' connections stand for what the pair uses. */
static void request_backends_of_pair(struct dmesh_dispatcher *dispatcher, unsigned worker)
{
    unsigned requested = 0;

    for (unsigned e = 0; e < dispatcher->endpoint_count; ++e)
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            struct dmesh_session *listener = &dispatcher->endpoints[e].sessions[i];

            if (!dmesh_session_usable(listener) || listener->listen_port == 0)
                continue;
            for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
                if (w == worker || dispatcher->loads[w].pair_flows == 0 ||
                    listener->backends[w].token == 0)
                    continue;
                requested += request_backend(dispatcher, worker, listener);
                break;
            }
        }
    if (requested != 0)
        DMESH_DISPATCHER_EVENT("backend-follow worker=%u listeners=%u", worker, requested);
}

static struct dmesh_placed_flow *free_slot(struct dmesh_dispatcher *dispatcher, unsigned worker)
{
    struct dmesh_placed_flow *flows = &dispatcher->flows[worker * DMESH_MAX_CONNECTIONS];

    for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        if (flows[slot].session == NULL)
            return &flows[slot];
    return NULL;
}

/* Reserves a slot for the flow and hands its request to the worker. A BACKEND
 * flow goes to the worker that asked for it. Returns an errno. */
static int place_flow(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session,
                      const struct dmesh_session_header *header,
                      struct dmesh_flow_request *request, uint32_t backend_worker,
                      uint32_t backend_token)
{
    const struct dmesh_flow_identity *identity = &request->open.flow;
    const bool is_client = identity->mode == DMESH_FLOW_CLIENT;
    const struct dmesh_flow_spec spec = {.mode = identity->mode,
                                         .service_ip = identity->dst_ip,
                                         .service_port = identity->dst_port};
    const uint64_t pair = is_client ? hash_pair(identity) : 0;
    struct dmesh_flow_reference replaces = {0};
    unsigned fewest_pair_flows = 0;
    bool is_steered = false;
    int worker = (int)backend_worker;

    (void)dmesh_dispatcher_mark_eligible(dispatcher, &spec);
    if (is_client) {
        dmesh_balance_estimate_pending(dispatcher);
        fewest_pair_flows = count_pair_flows(dispatcher, pair);
        worker = dmesh_balance_steered_worker(dispatcher, session, &spec, &replaces);
        is_steered = worker >= 0;
        if (worker < 0)
            worker = dmesh_balance_scaled_worker(dispatcher, session, &spec);
        if (worker < 0)
            worker = place_by_policy(dispatcher, fewest_pair_flows);
    }
    if (worker < 0 || !dispatcher->loads[worker].eligible)
        return ENOSPC;

    struct dmesh_placed_flow *flow = free_slot(dispatcher, (unsigned)worker);
    if (flow == NULL)
        return ENOSPC;
    const struct dmesh_flow_key key = {.session_id = session->id,
                                       .session_epoch = session->epoch,
                                       .flow_id = header->flow_id,
                                       .generation = header->generation};
    if (!dmesh_mailbox_send_command(&dispatcher->mailboxes[worker],
                                    &(struct dmesh_mailbox_message){.type = DMESH_COMMAND_OPEN,
                                                                    .slot = flow->slot,
                                                                    .key = key,
                                                                    .request = request}))
        return EAGAIN;
    *flow = (struct dmesh_placed_flow){
        .session = session,
        .key = key,
        .worker = flow->worker,
        .slot = flow->slot,
        .mode = spec.mode,
        .service_ip = spec.service_ip,
        .service_port = spec.service_port,
        .backend_token = backend_token,
        .pair = pair,
        .replaces = replaces,
        .moved_ms = is_steered ? dmesh_monotonic_ms() : 0,
    };
    dispatcher->loads[worker].assigned++;
    if (is_client) {
        dispatcher->next_worker = ((unsigned)worker + 1) % dispatcher->worker_count;
        request_backends_of_pair(dispatcher, (unsigned)worker);
    }
    DMESH_DISPATCHER_EVENT(
        "session=%llu/%llu flow=%u/%u owner=%d slot=%u backend=%d steered=%d "
        "pair=%016llx pair_on_owner=%u pair_fewest=%u",
        (unsigned long long)key.session_id, (unsigned long long)key.session_epoch, key.flow_id,
        key.generation, worker, flow->slot, !is_client, is_steered, (unsigned long long)pair,
        is_client ? dispatcher->loads[worker].pair_flows : 0, fewest_pair_flows);
    return 0;
}

/* ------------------------------------------------------------------------
 * What hosts ask
 * ------------------------------------------------------------------------ */

/* OPEN and BACKEND_OPEN. Returns an errno. `verified` is the session's Pod, NULL
 * when the DPU verifies none. */
static int open_flow(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session,
                     const struct dmesh_session_header *header, const uint8_t *payload,
                     const struct peer_local_registration *verified)
{
    const bool is_backend = header->type == DMESH_SESSION_BACKEND_OPEN;
    const struct dmesh_session_flow *last = &session->flows[header->flow_id - 1];
    uint32_t worker = 0, token = 0;

    if (header->payload_len != sizeof(struct dmesh_open_message) + (is_backend ? 8 : 0))
        return EINVAL;
    if (header->generation < last->generation ||
        (header->generation == last->generation && last->closed))
        return ESTALE;
    if (last->closed_unsent ||
        dmesh_dispatcher_find_flow(dispatcher, session, header->flow_id) != NULL)
        return EBUSY;
    if (is_backend) {
        worker = dmesh_session_get_u32(payload);
        token = dmesh_session_get_u32(payload + 4);
        payload += 8;
        if (worker >= dispatcher->worker_count || token == 0 ||
            session->backends[worker].token != token)
            return ESTALE;
        if (find_backend_flow(dispatcher, worker, session, token) != NULL)
            return EBUSY;
    }

    struct dmesh_flow_request *request = malloc(sizeof(*request));
    if (request == NULL)
        return ENOMEM;
    memcpy(&request->open, payload, sizeof(request->open));
    request->session_page_export_bytes = session->session_page_export_bytes;
    memcpy(request->session_page_export, session->session_page_export,
           sizeof(request->session_page_export));

    struct dmesh_flow_identity *identity = &request->open.flow;
    int error = 0;

    if (verified != NULL) {
        /* What a host says about its workload is no evidence. The proxy asks for
         * the verified identity (dmesh_conn_get_origin). */
        memset(identity->src_workload, 0, sizeof(identity->src_workload));
        identity->src_ip = htonl(verified->pod_ip);
    }
    if (is_backend
            ? identity->mode != DMESH_FLOW_BACKEND || identity->dst_ip != session->listen_ip ||
                  identity->dst_port != session->listen_port
            : identity->mode != DMESH_FLOW_CLIENT)
        error = EINVAL;
    if (error == 0)
        error = place_flow(dispatcher, session, header, request, worker, token);
    if (error != 0)
        free(request);
    else
        session->flows[header->flow_id - 1] =
            (struct dmesh_session_flow){.generation = header->generation};
    return error;
}

static void close_flow(struct dmesh_session *session, struct dmesh_placed_flow *flow,
                       const struct dmesh_session_header *header)
{
    struct dmesh_session_flow *last = &session->flows[header->flow_id - 1];

    if (flow != NULL && flow->key.generation == header->generation)
        flow->close_unsent = true;
    else if (flow == NULL && header->generation >= last->generation)
        *last = (struct dmesh_session_flow){
            .generation = header->generation, .closed = true, .closed_unsent = true};
    else /* a flow id's earlier flow has nothing left to close */
        (void)dmesh_session_send(session, DMESH_SESSION_CLOSED, header->flow_id,
                                 header->generation, 0, NULL, 0);
}

static int32_t listen_on(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session,
                         uint32_t ip, uint32_t port,
                         const struct peer_local_registration *verified)
{
    if (ip == 0 || port == 0 || port > UINT16_MAX)
        return EINVAL;
    if (verified != NULL && ip != htonl(verified->pod_ip))
        return EACCES;

    const struct dmesh_session *listener = find_listener(dispatcher, ip, (uint16_t)port);
    if (listener == session)
        return 0;
    if (listener != NULL || session->listen_port != 0) /* a session listens on one address */
        return EADDRINUSE;
    if (!dmesh_listener_add(ip, (uint16_t)port))
        return ENOMEM;
    session->listen_ip = ip;
    session->listen_port = (uint16_t)port;
    return 0;
}

static void reject_backend(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session,
                           uint32_t worker, uint32_t token)
{
    if (worker < dispatcher->worker_count && session->backends[worker].token == token &&
        find_backend_flow(dispatcher, worker, session, token) == NULL)
        session->backends[worker].token = 0;
}

void dmesh_dispatcher_request(struct dmesh_session *session,
                              const struct dmesh_session_header *header, const uint8_t *payload)
{
    struct dmesh_dispatcher *dispatcher = session->endpoint->dispatcher;
    struct dmesh_placed_flow *flow =
        dmesh_dispatcher_find_flow(dispatcher, session, header->flow_id);
    const bool is_current = flow != NULL && flow->key.generation == header->generation;
    struct peer_local_registration registration;
    const struct peer_local_registration *verified = NULL;
    int error;

    if (dispatcher->local_control != NULL) {
        if (!peer_authority_session(local_control_session_authority(dispatcher->local_control),
                                    session->id, session->epoch, &registration)) {
            dmesh_session_fail(session);
            return;
        }
        verified = &registration;
    }

    switch (header->type) {
    case DMESH_SESSION_OPEN:
    case DMESH_SESSION_BACKEND_OPEN:
        if (is_current) { /* the host asks again */
            if (flow->is_ready)
                (void)dmesh_session_send(session, DMESH_SESSION_READY, header->flow_id,
                                         header->generation, 0, NULL, 0);
            break;
        }
        error = open_flow(dispatcher, session, header, payload, verified);
        /* Nothing was reserved. If this does not fit, the host's OPEN times out. */
        if (error != 0)
            (void)dmesh_session_send(session, DMESH_SESSION_ERROR, header->flow_id,
                                     header->generation, error, NULL, 0);
        break;
    case DMESH_SESSION_SHUTDOWN:
        if (is_current) {
            flow->host_descriptors = dmesh_session_get_u64(payload);
            flow->end_unsent = true;
        }
        break;
    case DMESH_SESSION_CLOSE:
        close_flow(session, flow, header);
        break;
    case DMESH_SESSION_LISTEN:
        session->listen_status = listen_on(dispatcher, session, dmesh_session_get_u32(payload),
                                           dmesh_session_get_u32(payload + 4), verified);
        session->listen_unanswered = true;
        break;
    case DMESH_SESSION_BACKEND_REJECT:
        reject_backend(dispatcher, session, dmesh_session_get_u32(payload), header->generation);
        break;
    case DMESH_SESSION_SPARE_READY:
        if (is_current)
            dmesh_balance_spare_ready(dispatcher, flow);
        break;
    case DMESH_SESSION_SCALE_ACK:
        dmesh_balance_scale_answered(dispatcher, session, dmesh_session_get_u32(payload),
                                     dmesh_session_get_u32(payload + 4));
        break;
    default: /* a message that only the DPU sends */
        dmesh_session_fail(session);
    }
}

void dmesh_dispatcher_session_lost(struct dmesh_session *session)
{
    struct dmesh_dispatcher *dispatcher = session->endpoint->dispatcher;

    peer_authority_retire_session(local_control_session_authority(dispatcher->local_control),
                                  session->id, session->epoch);
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i)
        if (dispatcher->flows[i].session == session)
            dispatcher->flows[i].lost_unsent = true;
    if (session->listen_port != 0)
        dmesh_listener_retire(session->listen_ip, session->listen_port);
}

/* ------------------------------------------------------------------------
 * The thread
 * ------------------------------------------------------------------------ */

/* Refreshes the signed topology, and ends the sessions of Pods that it revoked:
 * a registration is given back once no flow or send of the session is left. */
static void advance_identities(struct dmesh_dispatcher *dispatcher)
{
    struct peer_authority *authority =
        local_control_session_authority(dispatcher->local_control);
    struct peer_local_registration revoked;
    unsigned cursor = 0;

    if (dispatcher->local_control == NULL)
        return;
    local_control_session_progress(dispatcher->local_control);
    if (dispatcher->peer != NULL)
        peer_node_control_progress(dispatcher->peer);
    while (peer_authority_retiring(authority, &cursor, &revoked)) {
        const unsigned record = (unsigned)(revoked.session_id - 1);
        struct dmesh_session *session = &dispatcher->endpoints[record / DMESH_MAX_SESSIONS]
                                             .sessions[record % DMESH_MAX_SESSIONS];
        bool is_busy = false;

        if (session->state != DMESH_SESSION_STATE_FREE &&
            session->epoch == revoked.session_epoch) {
            dmesh_session_fail(session);
            is_busy = session->sends_pending != 0 || dmesh_dispatcher_session_busy(session);
        }
        if (!is_busy)
            (void)peer_authority_retired_done(authority, revoked.session_id,
                                              revoked.session_epoch);
    }
}

/* The worker is done with the flow: its slot is free, and the host may use the
 * flow id again. */
static void retire_flow(struct dmesh_dispatcher *dispatcher, struct dmesh_placed_flow *flow)
{
    struct dmesh_session *session = flow->session;
    struct dmesh_session_flow *last = &session->flows[flow->key.flow_id - 1];
    struct dmesh_backend_request *request = &session->backends[flow->worker];

    last->closed = true;
    last->closed_unsent = dmesh_session_usable(session);
    if (flow->backend_token != 0 && request->token == flow->backend_token)
        request->token = 0;
    dispatcher->loads[flow->worker].assigned--;
    *flow = (struct dmesh_placed_flow){.worker = flow->worker, .slot = flow->slot};
}

/* Tells the host what became of its flow. False when the message did not fit. */
static bool forward_reply(struct dmesh_placed_flow *flow,
                          const struct dmesh_mailbox_message *reply)
{
    const uint16_t type = reply->type == DMESH_REPLY_READY   ? DMESH_SESSION_READY
                          : reply->type == DMESH_REPLY_ERROR ? DMESH_SESSION_ERROR
                                                             : DMESH_SESSION_CLOSED;

    if (!dmesh_session_usable(flow->session))
        return true;
    const doca_error_t result = dmesh_session_send(
        flow->session, type, flow->key.flow_id, flow->key.generation, reply->status, NULL, 0);
    if (dmesh_send_again(result))
        return false;
    if (result != DOCA_SUCCESS) {
        dmesh_session_fail(flow->session);
    } else if (reply->type == DMESH_REPLY_READY) {
        flow->is_ready = true;
        flow->ready_ms = dmesh_monotonic_ms();
    }
    return true;
}

static void take_replies(struct dmesh_dispatcher *dispatcher, unsigned worker)
{
    struct dmesh_mailbox_queue *replies = &dispatcher->mailboxes[worker].replies;
    struct dmesh_mailbox_message reply;

    for (; dmesh_mailbox_peek(replies, &reply); dmesh_mailbox_pop(replies)) {
        struct dmesh_placed_flow *flow =
            &dispatcher->flows[worker * DMESH_MAX_CONNECTIONS + reply.slot];

        if (reply.type == DMESH_REPLY_LOAD) {
            dmesh_balance_take_load(dispatcher, worker, reply.value);
        } else if (reply.type == DMESH_REPLY_BACKEND_REQUEST) {
            struct dmesh_session *listener =
                find_listener(dispatcher, (uint32_t)(reply.value >> 32), (uint16_t)reply.value);

            if (listener != NULL)
                (void)request_backend(dispatcher, worker, listener);
        } else if (flow->session == NULL || !dmesh_flow_same_key(&flow->key, &reply.key)) {
            continue;
        } else if (reply.type == DMESH_REPLY_RETIRED) {
            retire_flow(dispatcher, flow);
        } else if (!forward_reply(flow, &reply)) {
            break; /* it stays first in the queue */
        }
    }
}

/* A lost session or a close makes what the host sent before it moot. What the
 * worker's queue does not take stays for the next turn. */
static void send_commands(struct dmesh_dispatcher *dispatcher, struct dmesh_placed_flow *flow)
{
    struct dmesh_mailbox *mailbox = &dispatcher->mailboxes[flow->worker];
    struct dmesh_mailbox_message command = {.slot = flow->slot, .key = flow->key};

    if (flow->migrate_unsent) {
        command.type = DMESH_COMMAND_MIGRATE;
        flow->migrate_unsent = !dmesh_mailbox_send_command(mailbox, &command);
    }
    if (flow->lost_unsent)
        command.type = DMESH_COMMAND_SESSION_LOST;
    else if (flow->close_unsent)
        command.type = DMESH_COMMAND_CLOSE;
    else if (flow->end_unsent)
        command.type = DMESH_COMMAND_HOST_ENDED;
    else
        return;
    command.value = flow->host_descriptors;
    if (dmesh_mailbox_send_command(mailbox, &command))
        flow->lost_unsent = flow->close_unsent = flow->end_unsent = false;
}

/* The listeners' LISTEN_ACKs and the workers' requests for connections. */
static void serve_listener(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session)
{
    if (session->listen_unanswered &&
        dmesh_session_send(session, DMESH_SESSION_LISTEN_ACK, 0, 1, session->listen_status,
                           NULL, 0) == DOCA_SUCCESS)
        session->listen_unanswered = false;
    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        struct dmesh_backend_request *request = &session->backends[w];
        uint8_t payload[4];

        if (request->token == 0 || request->sent)
            continue;
        dmesh_session_put_u32(payload, w);
        request->sent =
            dmesh_session_send(session, DMESH_SESSION_BACKEND_REQUEST, 0, request->token, 0,
                               payload, sizeof(payload)) == DOCA_SUCCESS;
    }
}

static void run_turn(struct dmesh_dispatcher *dispatcher)
{
    dmesh_wake_clear(dispatcher->wake_fd);
    advance_identities(dispatcher);
    for (unsigned e = 0; e < dispatcher->endpoint_count; ++e)
        dmesh_endpoint_progress(&dispatcher->endpoints[e]);
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        take_replies(dispatcher, w);
    dmesh_balance_advance(dispatcher);
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i)
        if (dispatcher->flows[i].session != NULL)
            send_commands(dispatcher, &dispatcher->flows[i]);
    for (unsigned e = 0; e < dispatcher->endpoint_count; ++e) {
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i)
            if (dmesh_session_usable(&dispatcher->endpoints[e].sessions[i]))
                serve_listener(dispatcher, &dispatcher->endpoints[e].sessions[i]);
        dmesh_endpoint_advance(&dispatcher->endpoints[e]);
    }
}

static void *run_dispatcher(void *dispatcher_pointer)
{
    struct dmesh_dispatcher *dispatcher = dispatcher_pointer;

    pthread_setname_np(pthread_self(), "dmesh-control");
    for (;;) {
        run_turn(dispatcher);
        (void)poll(dispatcher->poll_fds, dispatcher->endpoint_count + 1, TURN_MS);
    }
    return NULL;
}

/* ------------------------------------------------------------------------
 * Creation
 * ------------------------------------------------------------------------ */

/* The peer runtime's node pool polls on the workers' cores, so there the thread
 * is bound to DMESH_CONTROL_CPU (0). Returns an errno. */
static int bind_control_thread(pthread_attr_t *attributes)
{
    const char *pool = getenv("DPUMESH_PEER_POOL");
    const uint64_t cpu = dmesh_setting("DMESH_CONTROL_CPU", 0);
    cpu_set_t cpus;

    if (pool == NULL || strcmp(pool, "node-h2") != 0)
        return 0;
    if (cpu >= CPU_SETSIZE)
        return EINVAL;
    CPU_ZERO(&cpus);
    CPU_SET(cpu, &cpus);
    return pthread_attr_setaffinity_np(attributes, sizeof(cpus), &cpus);
}

static doca_error_t start_thread(struct dmesh_dispatcher *dispatcher)
{
    pthread_attr_t attributes;
    pthread_t thread;
    int error = pthread_attr_init(&attributes);

    if (error == 0)
        error = pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED);
    if (error == 0)
        error = bind_control_thread(&attributes);
    if (error == 0)
        error = pthread_create(&thread, &attributes, run_dispatcher, dispatcher);
    if (error == 0)
        return DOCA_SUCCESS;
    DOCA_LOG_ERR("Cannot start the dispatcher's thread: %s", strerror(error));
    return DOCA_ERROR_INITIALIZATION;
}

static doca_error_t start_logging(void)
{
    static bool is_started;
    struct doca_log_backend *sdk;

    if (is_started)
        return DOCA_SUCCESS;
    is_started = true;
    DOCA_TRY(doca_log_backend_create_standard(), "create log");
    DOCA_TRY(doca_log_backend_create_with_file_sdk(stderr, &sdk), "create the SDK's log");
    return doca_log_backend_set_sdk_level(sdk, DOCA_LOG_LEVEL_WARNING);
}

/* The SFs of the host, without the DPU's own (their VUID says "EC"). */
static doca_error_t list_host_sfs(const char *device_pci, uint16_t *vhca_ids, unsigned *found)
{
    struct doca_dev *device;
    struct doca_devinfo_rep **functions;
    uint32_t count;

    DOCA_TRY(dmesh_device_open_by_pci(device_pci, &device), "open the DPU's device");
    DOCA_TRY(
        doca_devinfo_rep_create_list(device, DOCA_DEVINFO_REP_FILTER_NET, &functions, &count),
        "list the host functions");
    for (uint32_t i = 0; i < count && *found < MAX_FUNCTIONS; ++i) {
        enum doca_pci_func_type type;
        char vuid[DOCA_DEVINFO_REP_VUID_SIZE] = "";

        if (doca_devinfo_rep_get_pci_func_type(functions[i], &type) == DOCA_SUCCESS &&
            type == DOCA_PCI_FUNC_TYPE_SF &&
            doca_devinfo_rep_get_vuid(functions[i], vuid, sizeof(vuid)) == DOCA_SUCCESS &&
            strstr(vuid, "EC") == NULL &&
            doca_devinfo_rep_get_vhca_id(functions[i], &vhca_ids[*found]) == DOCA_SUCCESS)
            ++*found;
    }
    doca_devinfo_rep_destroy_list(functions);
    return doca_dev_close(device);
}

/* DMESH_FUNCTIONS: "host-sf", or vhca ids separated by commas. */
static doca_error_t list_dedicated_functions(const char *device_pci, uint16_t *vhca_ids,
                                             unsigned *found)
{
    const char *text = getenv("DMESH_FUNCTIONS");

    *found = 0;
    if (text != NULL && strcmp(text, "host-sf") == 0)
        return list_host_sfs(device_pci, vhca_ids, found);
    while (text != NULL && *text != '\0') {
        char *end;
        const unsigned long id = strtoul(text, &end, 10);

        if (end == text || id > UINT16_MAX || *found == MAX_FUNCTIONS ||
            (*end != '\0' && *end != ','))
            return DOCA_ERROR_INVALID_VALUE;
        vhca_ids[(*found)++] = (uint16_t)id;
        text = *end == ',' ? end + 1 : end;
    }
    return DOCA_SUCCESS;
}

static doca_error_t start_endpoints(struct dmesh_dispatcher *dispatcher, const char *device_pci,
                                    const char *representor_pci, const char *server_name,
                                    const uint16_t *function_ids)
{
    for (unsigned e = 0; e < dispatcher->endpoint_count; ++e) {
        struct dmesh_endpoint *endpoint = &dispatcher->endpoints[e];
        char name[32];

        endpoint->dispatcher = dispatcher;
        endpoint->is_dedicated = e >= dispatcher->worker_count;
        if (endpoint->is_dedicated)
            endpoint->vhca_id = function_ids[e - dispatcher->worker_count];
        /* DPUMesh0 is what the host library dials unless it is told otherwise. */
        snprintf(name, sizeof(name), "DPUMesh%u", endpoint->is_dedicated ? 0 : e);
        DOCA_TRY(dmesh_endpoint_start(endpoint, e, device_pci, representor_pci,
                                      dispatcher->worker_count == 1 && !endpoint->is_dedicated
                                          ? server_name
                                          : name),
                 "start a Comch endpoint");

        doca_notification_handle_t handle;
        DOCA_TRY(doca_pe_get_notification_handle(endpoint->engine, &handle),
                 "get progress engine handle");
        dispatcher->poll_fds[e + 1] = (struct pollfd){.fd = (int)handle, .events = POLLIN};
    }
    return DOCA_SUCCESS;
}

static doca_error_t create_workers(struct dmesh_dispatcher *dispatcher, const char *device_pci)
{
    const uint64_t load_period_ms =
        dispatcher->settings.is_automatic ? dispatcher->settings.load_period_ms : 0;

    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        struct dmesh_mailbox *mailbox = &dispatcher->mailboxes[w];
        struct dmesh_worker *worker;

        DOCA_TRY(dmesh_mailbox_init(mailbox, dispatcher->wake_fd), "create a worker's mailbox");
        mailbox->load_period_ms = load_period_ms;
        DOCA_TRY(dmesh_worker_create(device_pci, w, dispatcher->worker_count, &worker),
                 "create a worker");
        worker->mailbox = mailbox;
        worker->authority = local_control_session_authority(dispatcher->local_control);
        dispatcher->workers[w] = worker;
        dispatcher->loads[w].capacity = DMESH_MAX_CONNECTIONS;
        dispatcher->watches[w].instruction_counter = -1;
    }
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        dispatcher->flows[i].worker = i / DMESH_MAX_CONNECTIONS;
        dispatcher->flows[i].slot = i % DMESH_MAX_CONNECTIONS;
    }
    return DOCA_SUCCESS;
}

/* The runtime that carries requests to other nodes, when it is configured. */
static doca_error_t start_peer(struct dmesh_dispatcher *dispatcher)
{
    struct doca_dev *devices[DMESH_SESSION_MAX_WORKERS];

    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        devices[w] = dispatcher->workers[w]->device;
    if (peer_node_new(dispatcher->local_control, devices, dispatcher->worker_count,
                      dmesh_listener_live, &dispatcher->peer) != 0)
        return DOCA_ERROR_INITIALIZATION;
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        dispatcher->workers[w]->peer = peer_node_worker(dispatcher->peer, w);
    return DOCA_SUCCESS;
}

static doca_error_t allocate_tables(struct dmesh_dispatcher *dispatcher)
{
    dispatcher->poll_fds =
        calloc(dispatcher->endpoint_count + 1, sizeof(*dispatcher->poll_fds));
    dispatcher->endpoints = calloc(dispatcher->endpoint_count, sizeof(*dispatcher->endpoints));
    dispatcher->workers = calloc(dispatcher->worker_count, sizeof(struct dmesh_worker *));
    dispatcher->mailboxes = calloc(dispatcher->worker_count, sizeof(*dispatcher->mailboxes));
    dispatcher->loads = calloc(dispatcher->worker_count, sizeof(*dispatcher->loads));
    dispatcher->watches = calloc(dispatcher->worker_count, sizeof(*dispatcher->watches));
    dispatcher->flows = calloc(dmesh_dispatcher_slots(dispatcher), sizeof(*dispatcher->flows));
    return dispatcher->poll_fds != NULL && dispatcher->endpoints != NULL &&
                   dispatcher->workers != NULL && dispatcher->mailboxes != NULL &&
                   dispatcher->loads != NULL && dispatcher->watches != NULL &&
                   dispatcher->flows != NULL
               ? DOCA_SUCCESS
               : DOCA_ERROR_NO_MEMORY;
}

doca_error_t dmesh_workers_create(const char *device_pci, const char *representor_pci,
                                  const char *server_name, uint32_t count,
                                  struct dmesh_worker **workers)
{
    struct dmesh_dispatcher *dispatcher = calloc(1, sizeof(*dispatcher));
    uint16_t function_ids[MAX_FUNCTIONS];
    unsigned functions;

    if (dispatcher == NULL)
        return DOCA_ERROR_NO_MEMORY;
    if (count == 0 || count > DMESH_SESSION_MAX_WORKERS)
        return DOCA_ERROR_INVALID_VALUE;
    DOCA_TRY(start_logging(), "start logging");
    DOCA_TRY(list_dedicated_functions(device_pci, function_ids, &functions),
             "read DMESH_FUNCTIONS");
    dispatcher->worker_count = count;
    dispatcher->endpoint_count = count + functions;
    DOCA_TRY(allocate_tables(dispatcher), "allocate the dispatcher's tables");

    dispatcher->place = dmesh_placement_by_name(getenv("DMESH_FLOW_PLACEMENT"));
    if (dispatcher->place == NULL)
        return DOCA_ERROR_INVALID_VALUE;
    DOCA_TRY(dmesh_balance_init(dispatcher), "read the balancing settings");
    if (local_control_session_new(dispatcher->endpoint_count * DMESH_MAX_SESSIONS,
                                  &dispatcher->local_control) != 0)
        return DOCA_ERROR_INITIALIZATION;
    if (functions != 0 && dispatcher->local_control == NULL) {
        DOCA_LOG_ERR("DMESH_FUNCTIONS needs DMESH_PEER_REGISTRATION=1: the sessions of a "
                     "dedicated function have no identity but the signed one");
        return DOCA_ERROR_INVALID_VALUE;
    }

    dispatcher->wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (dispatcher->wake_fd < 0)
        return DOCA_ERROR_OPERATING_SYSTEM;
    dispatcher->poll_fds[0] = (struct pollfd){.fd = dispatcher->wake_fd, .events = POLLIN};
    DOCA_TRY(
        start_endpoints(dispatcher, device_pci, representor_pci, server_name, function_ids),
        "start the Comch endpoints");
    DOCA_TRY(create_workers(dispatcher, device_pci), "create the workers");
    DOCA_TRY(start_peer(dispatcher), "start the inter-node runtime");
    DOCA_TRY(start_thread(dispatcher), "start the dispatcher");
    memcpy(workers, dispatcher->workers, count * sizeof(*workers));
    return DOCA_SUCCESS;
}
