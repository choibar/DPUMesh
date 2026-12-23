/*
 * Measuring the flows and workers, and acting on it: moving a client flow to
 * another worker, and asking clients to spread a service over more connections.
 *
 * A flow never moves while it lives. The proxy tells its client to leave
 * (GOAWAY), and the connection the client opens instead is placed on the new
 * worker: a steer remembers which.
 */
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <linux/perf_event.h>

#include "peer_node.h"
#include "peer_p2c.h"
#include "dispatcher.h"
#include "settings.h"

#define NS_PER_SECOND 1000000000ull
#define SCALE_RESEND_MS                                                                        \
    1000u /* the flow it was sent on may have closed; a host
                               * applies a count any number of times */

/* ------------------------------------------------------------------------
 * Settings
 * ------------------------------------------------------------------------ */

/* Whether requests to other nodes choose between two workers there by their
 * load (DPUMESH_PEER_MAPPING=p2c), which needs the workers' instructions. */
static bool peers_compare_workers(void)
{
    const char *device = getenv("DPUMESH_PEER_RDMA_DEVICE");
    const char *pool = getenv("DPUMESH_PEER_POOL");

    return device != NULL && *device != '\0' && pool != NULL && strcmp(pool, "node-h2") == 0 &&
           peer_p2c_mode() == 1;
}

doca_error_t dmesh_balance_init(struct dmesh_dispatcher *dispatcher)
{
    const bool is_automatic = dmesh_setting("DMESH_AUTOSCALE", 0) != 0;
    struct dmesh_balance_settings *settings = &dispatcher->settings;

    *settings = (struct dmesh_balance_settings){
        .sample_period_ms = dmesh_setting("DMESH_FLOWSTAT_MS", 1000),
        .log_samples = dmesh_setting("DMESH_FLOWSTAT_LOG", 0) != 0,
        .count_worker_instructions =
            dmesh_setting("DMESH_WORKER_INSTR", peers_compare_workers()) != 0,
        .is_automatic = is_automatic,
        .may_migrate = dmesh_setting("DMESH_AUTOSCALE_MIGRATE", 1) != 0,
        .may_scale = dmesh_setting("DMESH_AUTOSCALE_SCALE", 1) != 0,
        .overload_threshold = dmesh_setting("DMESH_SATURATION_INSTR_PS", 2200000000ull) / 100 *
                              dmesh_setting("DMESH_OVERLOAD_PCT", 80),
        .load_period_ms = dmesh_setting("DMESH_LOAD_MS", 1000),
        .overload_periods = (unsigned)dmesh_setting("DMESH_OVERLOAD_PERIODS", 2),
        .worker_cooldown_ms = dmesh_setting("DMESH_AUTOSCALE_COOLDOWN_MS", 3000),
        .flow_cooldown_ms = dmesh_setting("DMESH_FLOW_COOLDOWN_MS", 30000),
        .steer_timeout_ms = dmesh_setting("DMESH_MIGRATE_STEER_MS", 5000),
        .prepare_spare = dmesh_setting("DMESH_MIGRATE_SPARE", is_automatic) != 0,
        .scale_out_after_ms = dmesh_setting("DMESH_SCALE_AFTER_MS", 0),
        .scale_in_after_ms = dmesh_setting("DMESH_SCALE_IN_AFTER_MS", 0),
        .scale_connections = (unsigned)dmesh_setting("DMESH_SCALE_COUNT", 2),
    };
    if (is_automatic && (settings->load_period_ms == 0 || settings->overload_threshold == 0))
        return DOCA_ERROR_INVALID_VALUE;
    if (is_automatic)
        DMESH_DISPATCHER_EVENT(
            "autoscale threshold=%llu instr/s periods=%u load_ms=%llu "
            "cooldown=%llums flow_cooldown=%llums spare=%d",
            (unsigned long long)settings->overload_threshold, settings->overload_periods,
            (unsigned long long)settings->load_period_ms,
            (unsigned long long)settings->worker_cooldown_ms,
            (unsigned long long)settings->flow_cooldown_ms, settings->prepare_spare);
    return DOCA_SUCCESS;
}

/* ------------------------------------------------------------------------
 * Flows
 * ------------------------------------------------------------------------ */

static bool is_client(const struct dmesh_placed_flow *flow)
{
    return flow->session != NULL && flow->mode == DMESH_FLOW_CLIENT;
}

static bool is_to_service(const struct dmesh_placed_flow *flow, uint32_t ip, uint16_t port)
{
    return flow->service_ip == ip && flow->service_port == port;
}

/* A client flow that may be moved, or asked about its clients, now. */
static bool is_settled(const struct dmesh_placed_flow *flow)
{
    return is_client(flow) && flow->is_ready && !flow->is_moving && !flow->close_unsent &&
           dmesh_session_usable(flow->session);
}

/* What a measured client flow costs its worker: instructions per second or,
 * while the proxy counts none, CPU time. */
static uint64_t measured_cost(const struct dmesh_dispatcher *dispatcher,
                              const struct dmesh_placed_flow *flow)
{
    if (!is_client(flow) || !flow->is_ready || !flow->is_measured)
        return 0;
    return dispatcher->mean_flow_load != 0
               ? (uint64_t)flow->rates.requests_per_second * flow->rates.instructions
               : flow->rates.cpu_permille;
}

static bool steer_is_live(const struct dmesh_steer *steer, uint64_t now_ms)
{
    return steer->session != NULL && now_ms < steer->expires_ms;
}

/* The load a worker reported last, 0 when that is three periods ago: an idle
 * worker sleeps and reports nothing. */
static uint64_t recent_load(const struct dmesh_dispatcher *dispatcher, unsigned worker,
                            uint64_t now_ms)
{
    const struct dmesh_worker_watch *watch = &dispatcher->watches[worker];

    return watch->reported_ms != 0 &&
                   now_ms - watch->reported_ms <= 3 * dispatcher->settings.load_period_ms
               ? watch->reported_load
               : 0;
}

/* ------------------------------------------------------------------------
 * Measuring
 * ------------------------------------------------------------------------ */

static struct dmesh_flow_counters read_counters(const struct dmesh_dispatcher *dispatcher,
                                                const struct dmesh_placed_flow *flow)
{
    const struct dmesh_flow_counters *from =
        &dispatcher->workers[flow->worker]->conns[flow->slot].counters;

    return (struct dmesh_flow_counters){
        .requests = __atomic_load_n(&from->requests, __ATOMIC_RELAXED),
        .cpu_ns = __atomic_load_n(&from->cpu_ns, __ATOMIC_RELAXED),
        .residence_ns = __atomic_load_n(&from->residence_ns, __ATOMIC_RELAXED),
        .backend_ns = __atomic_load_n(&from->backend_ns, __ATOMIC_RELAXED),
        .instructions = __atomic_load_n(&from->instructions, __ATOMIC_RELAXED),
    };
}

/* Turns the flow's counters into rates over the time since its last sample.
 * False for a flow's first sample, which only is where the next one starts. */
static bool sample_flow(const struct dmesh_dispatcher *dispatcher,
                        struct dmesh_placed_flow *flow, uint64_t now_ns)
{
    const struct dmesh_flow_counters now = read_counters(dispatcher, flow);
    const struct dmesh_flow_counters last = flow->sampled;
    const uint64_t elapsed_ns = now_ns - flow->sampled_ns;
    const bool is_first = flow->sampled_ns == 0;

    flow->sampled = now;
    flow->sampled_ns = now_ns;
    if (is_first || elapsed_ns == 0 || now.requests < last.requests || now.cpu_ns < last.cpu_ns)
        return false;

    const uint64_t requests = now.requests - last.requests;
    const uint64_t cpu_ns = now.cpu_ns - last.cpu_ns;
    struct dmesh_flow_rates rates = {
        .requests_per_second = (unsigned)(requests * NS_PER_SECOND / elapsed_ns),
        .cpu_permille = (unsigned)(cpu_ns * 1000 / elapsed_ns),
        .instructions = flow->rates.instructions,
    };
    if (requests != 0) {
        rates.cpu_ns = (unsigned)(cpu_ns / requests);
        rates.residence_us =
            (unsigned)((now.residence_ns - last.residence_ns) / requests / 1000);
        rates.backend_us = (unsigned)((now.backend_ns - last.backend_ns) / requests / 1000);
        rates.instructions = (unsigned)((now.instructions - last.instructions) / requests);
    }
    flow->rates = rates;
    flow->is_measured = true;
    return true;
}

static void log_flow(const struct dmesh_placed_flow *flow)
{
    const struct dmesh_flow_rates *rates = &flow->rates;

    DMESH_DISPATCHER_EVENT(
        "flowstat worker=%u slot=%u flow=%u/%u session=%llu/%llu pair=%016llx rps=%u "
        "cpu_permille=%u cpu_ns_per_req=%u residence_us=%u backend_us=%u instr_per_req=%u",
        flow->worker, flow->slot, flow->key.flow_id, flow->key.generation,
        (unsigned long long)flow->key.session_id, (unsigned long long)flow->key.session_epoch,
        (unsigned long long)flow->pair, rates->requests_per_second, rates->cpu_permille,
        rates->cpu_ns, rates->residence_us, rates->backend_us, rates->instructions);
}

/* Counts the instructions that a worker's thread retires, in user and kernel
 * mode: the event of the proxy's per-flow counter, so that the two compare. */
static int open_instruction_counter(unsigned worker, pid_t thread_id)
{
    struct perf_event_attr attributes = {
        .type = PERF_TYPE_RAW,
        .size = sizeof(attributes),
        .config = 0x08, /* INST_RETIRED */
        .exclude_hv = 1,
    };
    const int counter =
        (int)syscall(SYS_perf_event_open, &attributes, thread_id, -1, -1, PERF_FLAG_FD_CLOEXEC);

    if (counter < 0)
        DMESH_DISPATCHER_EVENT("worker=%u instruction counter: %s", worker, strerror(errno));
    return counter;
}

/* Fills the load's whole-thread values: CPU time, which includes backend
 * connections and the DMA driver, and instructions. */
static void sample_worker(struct dmesh_dispatcher *dispatcher, unsigned worker,
                          uint64_t elapsed_ns)
{
    const struct dmesh_mailbox *mailbox = &dispatcher->mailboxes[worker];
    struct dmesh_worker_watch *watch = &dispatcher->watches[worker];
    struct dmesh_worker_load *load = &dispatcher->loads[worker];
    struct timespec cpu_time;
    uint64_t instructions = 0;

    load->busy_permille = 0;
    load->worker_instr_ps = 0;
    load->busy_valid = load->worker_instr_valid = false;
    if (!atomic_load(&mailbox->ready) || clock_gettime(mailbox->cpu_clock, &cpu_time) != 0)
        return;
    if (!watch->is_sampled && dispatcher->settings.count_worker_instructions)
        watch->instruction_counter = open_instruction_counter(worker, mailbox->thread_id);

    const uint64_t cpu_ns =
        (uint64_t)cpu_time.tv_sec * NS_PER_SECOND + (uint64_t)cpu_time.tv_nsec;
    const bool is_counted = watch->instruction_counter >= 0 &&
                            read(watch->instruction_counter, &instructions,
                                 sizeof(instructions)) == (ssize_t)sizeof(instructions);

    if (watch->is_sampled && elapsed_ns != 0) {
        load->busy_permille = (unsigned)((cpu_ns - watch->cpu_ns) * 1000 / elapsed_ns);
        load->busy_valid = true;
        if (is_counted) {
            load->worker_instr_ps =
                (instructions - watch->instructions) * NS_PER_SECOND / elapsed_ns;
            load->worker_instr_valid = true;
        }
    }
    watch->cpu_ns = cpu_ns;
    watch->instructions = instructions;
    watch->is_sampled = true;
}

struct worker_totals {
    unsigned flows, requests_per_second, cpu_permille;
};

/* Measures every flow and worker. What placement reads is up to date after it,
 * and the other nodes hear of it. */
static void sample_all(struct dmesh_dispatcher *dispatcher)
{
    const uint64_t now_ns = dmesh_monotonic_ns();
    const uint64_t elapsed_ns =
        dispatcher->sampled_ns != 0 ? now_ns - dispatcher->sampled_ns : 0;
    const bool is_logged = dispatcher->settings.log_samples;
    struct worker_totals totals[DMESH_SESSION_MAX_WORKERS] = {0};
    uint64_t all_flows_load = 0;
    unsigned measured = 0;

    dispatcher->sampled_ns = now_ns;
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        dispatcher->loads[w].flow_instr_ps = 0;
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (!is_client(flow) || !flow->is_ready || !sample_flow(dispatcher, flow, now_ns))
            continue;
        const uint64_t load =
            (uint64_t)flow->rates.requests_per_second * flow->rates.instructions;
        struct worker_totals *total = &totals[flow->worker];

        total->flows++;
        total->requests_per_second += flow->rates.requests_per_second;
        total->cpu_permille += flow->rates.cpu_permille;
        dispatcher->loads[flow->worker].flow_instr_ps += load;
        all_flows_load += load;
        measured++;
        if (is_logged)
            log_flow(flow);
    }
    dispatcher->mean_flow_load = measured != 0 ? all_flows_load / measured : 0;

    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        const struct dmesh_worker_load *load = &dispatcher->loads[w];

        sample_worker(dispatcher, w, elapsed_ns);
        if (is_logged && elapsed_ns != 0)
            DMESH_DISPATCHER_EVENT(
                "workerstat worker=%u flows=%u rps=%u flow_cpu_permille=%u busy_permille=%u "
                "flow_instr_ps=%llu worker_instr_ps=%llu",
                w, totals[w].flows, totals[w].requests_per_second, totals[w].cpu_permille,
                load->busy_permille, (unsigned long long)load->flow_instr_ps,
                (unsigned long long)load->worker_instr_ps);
    }
    dmesh_balance_estimate_pending(dispatcher);
    peer_node_load_publish(dispatcher->peer, dispatcher->loads, dispatcher->worker_count,
                           dispatcher->settings.sample_period_ms * 1000000ull);
}

/* Without this, every flow placed between two samples would go to the worker
 * that looked least loaded at the last one. */
void dmesh_balance_estimate_pending(struct dmesh_dispatcher *dispatcher)
{
    const uint64_t now_ms = dmesh_monotonic_ms();

    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        dispatcher->loads[w].pending_instr_ps = 0;
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        const struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (is_client(flow) && !flow->is_measured)
            dispatcher->loads[flow->worker].pending_instr_ps += dispatcher->mean_flow_load;
    }
    for (unsigned i = 0; i < DMESH_MAX_STEERS; ++i) {
        const struct dmesh_steer *steer = &dispatcher->steers[i];

        if (steer_is_live(steer, now_ms))
            dispatcher->loads[steer->worker].pending_instr_ps += steer->load;
    }
}

/* ------------------------------------------------------------------------
 * Migration
 * ------------------------------------------------------------------------ */

/* The flow stays where it is, and nothing under way replaces it any more. */
static void cancel_migration(struct dmesh_dispatcher *dispatcher,
                             struct dmesh_placed_flow *flow)
{
    for (unsigned i = 0; i < DMESH_MAX_STEERS; ++i)
        if (dmesh_flow_resolve(&dispatcher->steers[i].replaces) == flow)
            dispatcher->steers[i] = (struct dmesh_steer){0};
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i)
        if (dmesh_flow_resolve(&dispatcher->flows[i].replaces) == flow)
            dispatcher->flows[i].replaces = (struct dmesh_flow_reference){0};
    flow->is_moving = flow->awaits_spare = flow->migrate_unsent = false;
}

/* The worker that has the least load with the flow added, among the others that
 * then stay below the overload threshold; -1 without one. */
static int choose_new_worker(struct dmesh_dispatcher *dispatcher,
                             const struct dmesh_placed_flow *flow, uint64_t cost,
                             uint64_t now_ms)
{
    uint64_t least = dispatcher->settings.overload_threshold;
    int chosen = -1;

    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        const struct dmesh_worker_load *load = &dispatcher->loads[w];
        uint64_t expected = recent_load(dispatcher, w, now_ms) + cost;

        if (w == flow->worker || !load->eligible || load->assigned >= load->capacity)
            continue;
        for (unsigned i = 0; i < DMESH_MAX_STEERS; ++i)
            if (steer_is_live(&dispatcher->steers[i], now_ms) &&
                dispatcher->steers[i].worker == w)
                expected += dispatcher->steers[i].load;
        if (expected < least) {
            least = expected;
            chosen = (int)w;
        }
    }
    return chosen;
}

/* Another flow of the session to the same service waits for a spare already: an
 * OPEN could not tell which of the two it replaces. */
static bool spare_is_ambiguous(const struct dmesh_dispatcher *dispatcher,
                               const struct dmesh_placed_flow *flow)
{
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        const struct dmesh_placed_flow *other = &dispatcher->flows[i];

        if (other->awaits_spare && other->session == flow->session &&
            is_to_service(other, flow->service_ip, flow->service_port))
            return true;
    }
    return false;
}

/* Moves a client flow that costs its worker `cost`. With a spare, the client is
 * asked to connect to the new worker first, and leaves the old one when that
 * connection is ready; otherwise it is told to leave at once. A flow to other
 * nodes moves only with a spare. False when the flow stays. */
static bool migrate(struct dmesh_dispatcher *dispatcher, struct dmesh_placed_flow *flow,
                    uint64_t cost, uint64_t now_ms)
{
    const struct dmesh_balance_settings *settings = &dispatcher->settings;
    const struct dmesh_flow_spec spec = {
        .mode = flow->mode, .service_ip = flow->service_ip, .service_port = flow->service_port};
    struct dmesh_steer *steer = NULL;

    for (unsigned i = 0; i < DMESH_MAX_STEERS && steer == NULL; ++i)
        if (!steer_is_live(&dispatcher->steers[i], now_ms))
            steer = &dispatcher->steers[i];
    if (steer == NULL)
        return false;

    const bool is_remote = dmesh_dispatcher_mark_eligible(dispatcher, &spec);
    const int worker = choose_new_worker(dispatcher, flow, cost, now_ms);
    if (worker < 0 || (is_remote && spare_is_ambiguous(dispatcher, flow)))
        return false;

    const bool has_spare =
        (is_remote || settings->prepare_spare) &&
        dmesh_session_send(flow->session, DMESH_SESSION_PREPARE, flow->key.flow_id,
                           flow->key.generation, 0, NULL, 0) == DOCA_SUCCESS;
    if (is_remote && !has_spare)
        return false;

    *steer = (struct dmesh_steer){
        .session = flow->session,
        .session_epoch = flow->session->epoch,
        .expires_ms = now_ms + settings->steer_timeout_ms,
        .service_ip = flow->service_ip,
        .service_port = flow->service_port,
        .worker = (uint32_t)worker,
        .load = cost,
    };
    flow->is_moving = true;
    if (has_spare) {
        steer->replaces = (struct dmesh_flow_reference){.flow = flow, .key = flow->key};
        flow->awaits_spare = true;
        flow->spare_is_needed = is_remote;
        flow->spare_worker = (uint32_t)worker;
        flow->spare_deadline_ms = steer->expires_ms;
    } else {
        flow->migrate_unsent = true;
    }
    DMESH_DISPATCHER_EVENT("migrate session=%llu/%llu flow=%u/%u from=%u slot=%u to=%d",
                           (unsigned long long)flow->key.session_id,
                           (unsigned long long)flow->key.session_epoch, flow->key.flow_id,
                           flow->key.generation, flow->worker, flow->slot, worker);
    return true;
}

int dmesh_balance_steered_worker(struct dmesh_dispatcher *dispatcher,
                                 const struct dmesh_session *session,
                                 const struct dmesh_flow_spec *flow,
                                 struct dmesh_flow_reference *replaces)
{
    const uint64_t now_ms = dmesh_monotonic_ms();

    for (unsigned i = 0; i < DMESH_MAX_STEERS; ++i) {
        const struct dmesh_steer steer = dispatcher->steers[i];

        if (!steer_is_live(&steer, now_ms) || steer.session != session ||
            steer.session_epoch != session->epoch || steer.service_ip != flow->service_ip ||
            steer.service_port != flow->service_port)
            continue;
        dispatcher->steers[i] = (struct dmesh_steer){0};

        const struct dmesh_worker_load *load = &dispatcher->loads[steer.worker];
        if (load->eligible && load->assigned < load->capacity) {
            *replaces = steer.replaces;
            return (int)steer.worker;
        }
        struct dmesh_placed_flow *replaced = dmesh_flow_resolve(&steer.replaces);
        if (replaced != NULL && replaced->awaits_spare && replaced->spare_is_needed)
            cancel_migration(dispatcher, replaced);
        return -1;
    }
    return -1;
}

/* Whether a spare still can take over from a flow that needs one. The state of
 * the connections to other nodes may have changed since it was placed. */
static bool spare_can_replace(struct dmesh_dispatcher *dispatcher,
                              const struct dmesh_placed_flow *spare,
                              const struct dmesh_placed_flow *replaced)
{
    const struct dmesh_flow_spec spec = {.mode = replaced->mode,
                                         .service_ip = replaced->service_ip,
                                         .service_port = replaced->service_port};

    (void)dmesh_dispatcher_mark_eligible(dispatcher, &spec);
    return dmesh_monotonic_ms() < replaced->spare_deadline_ms &&
           spare->worker == replaced->spare_worker && dispatcher->loads[spare->worker].eligible;
}

void dmesh_balance_spare_ready(struct dmesh_dispatcher *dispatcher,
                               struct dmesh_placed_flow *spare)
{
    struct dmesh_placed_flow *replaced = dmesh_flow_resolve(&spare->replaces);

    if (replaced != NULL && replaced->awaits_spare) {
        if (replaced->spare_is_needed) {
            if (!is_settled(spare) || replaced->close_unsent)
                return;
            if (!spare_can_replace(dispatcher, spare, replaced)) {
                cancel_migration(dispatcher, replaced);
                return;
            }
        }
        replaced->awaits_spare = false;
        replaced->migrate_unsent = true;
        DMESH_DISPATCHER_EVENT("spare-ready flow=%u/%u owner=%u replaces=%u/%u",
                               spare->key.flow_id, spare->key.generation, spare->worker,
                               replaced->key.flow_id, replaced->key.generation);
    }
    spare->replaces = (struct dmesh_flow_reference){0};
}

static void expire_spares(struct dmesh_dispatcher *dispatcher, uint64_t now_ms)
{
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (!flow->awaits_spare || now_ms < flow->spare_deadline_ms)
            continue;
        if (flow->spare_is_needed) {
            cancel_migration(dispatcher, flow);
        } else {
            flow->awaits_spare = false;
            flow->migrate_unsent = true;
        }
        DMESH_DISPATCHER_EVENT("spare-timeout flow=%u/%u", flow->key.flow_id,
                               flow->key.generation);
    }
}

/* ------------------------------------------------------------------------
 * Scaling a service out
 * ------------------------------------------------------------------------ */

static bool scale_is_live(const struct dmesh_scale *scale)
{
    return scale->session != NULL && dmesh_session_usable(scale->session) &&
           scale->session->epoch == scale->session_epoch;
}

static struct dmesh_scale *find_scale(struct dmesh_dispatcher *dispatcher,
                                      const struct dmesh_session *session, uint32_t ip,
                                      uint16_t port)
{
    for (unsigned i = 0; i < DMESH_MAX_SCALES; ++i) {
        struct dmesh_scale *scale = &dispatcher->scales[i];

        if (scale->session == session && scale->session_epoch == session->epoch &&
            scale->service_ip == ip && scale->service_port == port)
            return scale;
    }
    return NULL;
}

static unsigned ready_workers(const struct dmesh_dispatcher *dispatcher)
{
    unsigned ready = 0;

    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        ready += atomic_load(&dispatcher->mailboxes[w].ready);
    return ready;
}

/* Asks the session's clients of a service to keep `connections` connections to
 * it, at most one per worker. The message travels on a client flow to the
 * service. False when no entry is free. */
static bool ask_to_scale(struct dmesh_dispatcher *dispatcher, struct dmesh_session *session,
                         uint32_t ip, uint16_t port, unsigned connections)
{
    const unsigned workers = ready_workers(dispatcher);
    struct dmesh_scale *scale = find_scale(dispatcher, session, ip, port);

    for (unsigned i = 0; i < DMESH_MAX_SCALES && scale == NULL; ++i)
        if (!scale_is_live(&dispatcher->scales[i]))
            scale = &dispatcher->scales[i];
    if (scale == NULL)
        return false;
    if (connections > workers)
        connections = workers;
    if (++dispatcher->last_scale_token == 0)
        ++dispatcher->last_scale_token;
    *scale = (struct dmesh_scale){
        .session = session,
        .session_epoch = session->epoch,
        .service_ip = ip,
        .service_port = port,
        .connections = connections != 0 ? connections : 1,
        .token = dispatcher->last_scale_token,
        .is_unsent = true,
    };
    return true;
}

void dmesh_balance_scale_answered(struct dmesh_dispatcher *dispatcher,
                                  const struct dmesh_session *session, uint32_t token,
                                  uint32_t clients)
{
    for (unsigned i = 0; i < DMESH_MAX_SCALES; ++i) {
        struct dmesh_scale *scale = &dispatcher->scales[i];

        if (scale->session != session || scale->session_epoch != session->epoch ||
            scale->token != token)
            continue;
        scale->is_answered = true;
        scale->clients = clients;
        DMESH_DISPATCHER_EVENT("scale-ack session=%llu/%llu dst=%08x:%u count=%u applied=%u",
                               (unsigned long long)session->id,
                               (unsigned long long)session->epoch, scale->service_ip,
                               scale->service_port, scale->connections, clients);
    }
}

static void send_scale(struct dmesh_dispatcher *dispatcher, struct dmesh_scale *scale,
                       uint64_t now_ms)
{
    const struct dmesh_placed_flow *carrier = NULL;
    uint8_t payload[8];

    if (!scale_is_live(scale) || scale->is_answered ||
        (!scale->is_unsent && now_ms - scale->sent_ms < SCALE_RESEND_MS))
        return;
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher) && carrier == NULL; ++i) {
        const struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (flow->session == scale->session && is_settled(flow) &&
            is_to_service(flow, scale->service_ip, scale->service_port))
            carrier = flow;
    }
    if (carrier == NULL)
        return; /* it waits for one */
    dmesh_session_put_u32(payload, scale->connections);
    dmesh_session_put_u32(payload + 4, scale->token);
    if (dmesh_session_send(scale->session, DMESH_SESSION_SCALE, carrier->key.flow_id,
                           carrier->key.generation, 0, payload,
                           sizeof(payload)) != DOCA_SUCCESS)
        return;
    scale->is_unsent = false;
    scale->sent_ms = now_ms;
    DMESH_DISPATCHER_EVENT("scale session=%llu/%llu flow=%u/%u dst=%08x:%u count=%u token=%u",
                           (unsigned long long)scale->session->id,
                           (unsigned long long)scale->session_epoch, carrier->key.flow_id,
                           carrier->key.generation, scale->service_ip, scale->service_port,
                           scale->connections, scale->token);
}

/* DMESH_SCALE_AFTER_MS and DMESH_SCALE_IN_AFTER_MS. */
static void scale_by_age(struct dmesh_dispatcher *dispatcher, uint64_t now_ms)
{
    const struct dmesh_balance_settings *settings = &dispatcher->settings;

    if (settings->scale_out_after_ms == 0)
        return;
    for (unsigned i = 0; settings->scale_in_after_ms != 0 && i < DMESH_MAX_SCALES; ++i) {
        struct dmesh_scale *scale = &dispatcher->scales[i];

        if (scale_is_live(scale) && !scale->is_unsent && scale->connections > 1 &&
            now_ms - scale->sent_ms >= settings->scale_in_after_ms)
            (void)ask_to_scale(dispatcher, scale->session, scale->service_ip,
                               scale->service_port, 1);
    }
    for (unsigned i = 0; i < dmesh_dispatcher_slots(dispatcher); ++i) {
        const struct dmesh_placed_flow *flow = &dispatcher->flows[i];

        if (is_settled(flow) && now_ms - flow->ready_ms >= settings->scale_out_after_ms &&
            find_scale(dispatcher, flow->session, flow->service_ip, flow->service_port) == NULL)
            (void)ask_to_scale(dispatcher, flow->session, flow->service_ip, flow->service_port,
                               settings->scale_connections);
    }
}

/* Whether the worker already serves a connection of the session to the service
 * that is not about to leave. */
static bool serves(const struct dmesh_dispatcher *dispatcher, unsigned worker,
                   const struct dmesh_session *session, const struct dmesh_flow_spec *service)
{
    const struct dmesh_placed_flow *flows = &dispatcher->flows[worker * DMESH_MAX_CONNECTIONS];

    for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        if (flows[slot].session == session && is_client(&flows[slot]) &&
            !flows[slot].is_moving &&
            is_to_service(&flows[slot], service->service_ip, service->service_port))
            return true;
    return false;
}

/* The least loaded worker that does not serve the service to the session yet or,
 * when all with room do, the least loaded one. */
int dmesh_balance_scaled_worker(struct dmesh_dispatcher *dispatcher,
                                const struct dmesh_session *session,
                                const struct dmesh_flow_spec *flow)
{
    const struct dmesh_scale *scale =
        find_scale(dispatcher, session, flow->service_ip, flow->service_port);
    const uint64_t now_ms = dmesh_monotonic_ms();
    uint64_t least = 0;
    bool chosen_serves = false;
    int chosen = -1;

    if (scale == NULL || scale->connections < 2)
        return -1;
    for (unsigned w = 0; w < dispatcher->worker_count; ++w) {
        const struct dmesh_worker_load *worker = &dispatcher->loads[w];
        const uint64_t load = recent_load(dispatcher, w, now_ms) + worker->pending_instr_ps;

        if (!worker->eligible || worker->assigned >= worker->capacity)
            continue;
        const bool does_serve = serves(dispatcher, w, session, flow);
        if (chosen < 0 || (chosen_serves && !does_serve) ||
            (chosen_serves == does_serve && load < least)) {
            chosen = (int)w;
            chosen_serves = does_serve;
            least = load;
        }
    }
    return chosen;
}

/* ------------------------------------------------------------------------
 * An overloaded worker
 * ------------------------------------------------------------------------ */

/* The flow to move next: the cheapest that alone brings the worker below the
 * threshold or, when none does, the most expensive. */
static int choose_flow_to_move(const bool *may_move, const uint64_t *cost, uint64_t excess)
{
    int chosen = -1;

    for (int slot = 0; slot < (int)DMESH_MAX_CONNECTIONS; ++slot) {
        if (!may_move[slot])
            continue;
        const bool is_enough = cost[slot] >= excess;
        const bool chosen_is_enough = chosen >= 0 && cost[chosen] >= excess;

        if (chosen < 0 || (is_enough && (!chosen_is_enough || cost[slot] < cost[chosen])) ||
            (!is_enough && !chosen_is_enough && cost[slot] > cost[chosen]))
            chosen = slot;
    }
    return chosen;
}

/* Splits the service of `flow`, NULL when no flow is left, over one more
 * connection. Returns NULL when it was asked for, or why it was not. */
static const char *scale_out(struct dmesh_dispatcher *dispatcher,
                             const struct dmesh_placed_flow *flow, uint64_t now_ms)
{
    bool has_room = false;

    if (!dispatcher->settings.may_scale)
        return "scale-out is off";
    if (flow == NULL)
        return "no flow left to move or split";
    for (unsigned w = 0; w < dispatcher->worker_count; ++w)
        has_room |=
            w != flow->worker && atomic_load(&dispatcher->mailboxes[w].ready) &&
            recent_load(dispatcher, w, now_ms) < dispatcher->settings.overload_threshold;
    if (!has_room)
        return "no worker below the threshold";

    const struct dmesh_scale *scale =
        find_scale(dispatcher, flow->session, flow->service_ip, flow->service_port);
    const unsigned connections = scale != NULL ? scale->connections : 1;

    if (scale != NULL && !scale->is_answered)
        return "scale in flight";
    if (scale != NULL && scale->clients == 0)
        return "clients do not scale";
    if (connections >= ready_workers(dispatcher))
        return "on every worker";
    return ask_to_scale(dispatcher, flow->session, flow->service_ip, flow->service_port,
                        connections + 1)
               ? NULL
               : "no scale entry";
}

/* Moves flows away until the worker is below the threshold. If they do not
 * suffice, the service of its most expensive remaining flow is scaled out, so
 * that a flow which no worker could take whole is split. */
static void relieve(struct dmesh_dispatcher *dispatcher, unsigned worker, uint64_t load,
                    uint64_t now_ms)
{
    const struct dmesh_balance_settings *settings = &dispatcher->settings;
    struct dmesh_placed_flow *flows = &dispatcher->flows[worker * DMESH_MAX_CONNECTIONS];
    const uint64_t excess = load - settings->overload_threshold + 1;
    uint64_t cost[DMESH_MAX_CONNECTIONS], total = 0, moved = 0;
    bool may_move[DMESH_MAX_CONNECTIONS];
    unsigned measured = 0, moved_flows = 0;
    const char *why_not_scaled = "";
    bool is_scaled = false;
    int slot;

    for (unsigned s = 0; s < DMESH_MAX_CONNECTIONS; ++s) {
        cost[s] = measured_cost(dispatcher, &flows[s]);
        total += cost[s];
        measured += cost[s] != 0;
        may_move[s] = settings->may_migrate && cost[s] != 0 && is_settled(&flows[s]) &&
                      (flows[s].moved_ms == 0 ||
                       now_ms - flows[s].moved_ms >= settings->flow_cooldown_ms);
    }
    /* The flows and the reported load were measured over different periods: what
     * counts is each flow's share of the load. */
    for (unsigned s = 0; total != 0 && s < DMESH_MAX_CONNECTIONS; ++s)
        cost[s] = (uint64_t)((double)cost[s] / (double)total * (double)load);

    while (moved < excess &&
           (slot = choose_flow_to_move(may_move, cost, excess - moved)) >= 0) {
        may_move[slot] = false;
        if (migrate(dispatcher, &flows[slot], cost[slot], now_ms)) {
            moved += cost[slot];
            moved_flows++;
        }
    }
    if (moved < excess) {
        const struct dmesh_placed_flow *largest = NULL;

        for (unsigned s = 0; s < DMESH_MAX_CONNECTIONS; ++s)
            if (cost[s] != 0 && is_settled(&flows[s]) &&
                (largest == NULL || cost[s] > cost[largest->slot]))
                largest = &flows[s];
        why_not_scaled = scale_out(dispatcher, largest, now_ms);
        is_scaled = why_not_scaled == NULL;
    }
    if (is_scaled || moved_flows != 0)
        dispatcher->watches[worker].act_after_ms = now_ms + settings->worker_cooldown_ms;
    DMESH_DISPATCHER_EVENT("overload worker=%u instr_ps=%llu threshold=%llu flows=%u action=%s "
                           "moved=%u why=\"%s\"",
                           worker, (unsigned long long)load,
                           (unsigned long long)settings->overload_threshold, measured,
                           is_scaled ? (moved_flows != 0 ? "migrate+scale" : "scale")
                                     : (moved_flows != 0 ? "migrate" : "none"),
                           moved_flows, is_scaled ? "" : why_not_scaled);
}

void dmesh_balance_take_load(struct dmesh_dispatcher *dispatcher, unsigned worker,
                             uint64_t load)
{
    struct dmesh_worker_watch *watch = &dispatcher->watches[worker];
    const uint64_t now_ms = dmesh_monotonic_ms();

    watch->reported_load = load;
    watch->reported_ms = now_ms;
    if (load < dispatcher->settings.overload_threshold)
        watch->overloaded_periods = 0;
    else if (++watch->overloaded_periods >= dispatcher->settings.overload_periods &&
             now_ms >= watch->act_after_ms)
        relieve(dispatcher, worker, load, now_ms);
}

/* ------------------------------------------------------------------------ */

void dmesh_balance_advance(struct dmesh_dispatcher *dispatcher)
{
    const uint64_t now_ms = dmesh_monotonic_ms();
    const uint64_t period_ms = dispatcher->settings.sample_period_ms;

    if (period_ms != 0 && now_ms >= dispatcher->next_sample_ms) {
        dispatcher->next_sample_ms = now_ms + period_ms;
        sample_all(dispatcher);
    }
    expire_spares(dispatcher, now_ms);
    scale_by_age(dispatcher, now_ms);
    for (unsigned i = 0; i < DMESH_MAX_SCALES; ++i)
        send_scale(dispatcher, &dispatcher->scales[i], now_ms);
}
