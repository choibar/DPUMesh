#ifndef DMESH_DISPATCHER_H
#define DMESH_DISPATCHER_H

/*
 * The dispatcher: one thread that serves every host process's session and
 * decides which worker each flow goes to.
 *
 *   session.c       the sessions' set-up and end, and sending to a host
 *   dispatcher.c    what a host asks: flows opened and closed, servers listening
 *   flow_balance.c  flows measured, moved and scaled out while they run
 *   placement.c     the policies that choose a worker for a new flow
 *
 * Its state belongs to its thread. Workers are reached through their mailboxes
 * only.
 */
#include <poll.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include "mailbox.h"
#include "placement.h"
#include "session.h"
#include "worker.h"

struct local_control_session;
struct peer_node;
struct dmesh_placed_flow;

/* A flow that may have ended since: dmesh_flow_resolve tells. */
struct dmesh_flow_reference {
    struct dmesh_placed_flow *flow;
    struct dmesh_flow_key key;
};

/* What a client flow did over the last period that measured it. */
struct dmesh_flow_rates {
    unsigned requests_per_second;
    unsigned cpu_permille; /* of a core */
    /* Per request. The instructions are kept through idle periods, and 0 unless
     * the proxy counts them. */
    unsigned cpu_ns, residence_us, backend_us, instructions;
};

/* A flow and the worker's slot it has, from OPEN until the worker retired it. */
struct dmesh_placed_flow {
    struct dmesh_session *session; /* NULL: the slot is free */
    struct dmesh_flow_key key;
    uint32_t worker, slot;
    uint32_t mode, service_ip;
    uint16_t service_port;
    uint32_t backend_token; /* of the request that a BACKEND flow answers, else 0 */
    uint64_t pair;          /* CLIENT: the source workload and service, hashed */
    bool is_ready;          /* the host was told READY */
    uint64_t ready_ms;

    /* Commands the worker's queue has not taken yet. */
    bool migrate_unsent, end_unsent, close_unsent, lost_unsent;
    uint64_t host_descriptors; /* the end of the host's stream */

    /* Statistics: the counters at the last sample, and the rates between the
     * last two. */
    uint64_t sampled_ns;
    struct dmesh_flow_counters sampled;
    bool is_measured;
    struct dmesh_flow_rates rates;

    /* Migration, of the flow that leaves its worker: */
    bool is_moving;
    bool awaits_spare;    /* until SPARE_READY or the deadline */
    bool spare_is_needed; /* its peers are on other nodes: without one it stays */
    uint32_t spare_worker;
    uint64_t spare_deadline_ms;
    /* ... and of the flow that replaces it: */
    struct dmesh_flow_reference replaces;
    uint64_t moved_ms; /* when a migration placed this flow here, else 0 */
};

/* A migration's other half: the session's next OPEN to the service goes to
 * `worker`. */
struct dmesh_steer {
    struct dmesh_session *session; /* NULL: unused */
    uint64_t session_epoch, expires_ms;
    uint32_t service_ip, worker;
    uint16_t service_port;
    struct dmesh_flow_reference replaces; /* a flow that awaits this one, if any */
    uint64_t load;                        /* what the migrating flow costs its worker */
};

/* How many connections a session's clients of a service were asked to keep. It
 * stays after the host's answer, so that a count is asked for once. */
struct dmesh_scale {
    struct dmesh_session *session; /* NULL: unused */
    uint64_t session_epoch;
    uint32_t service_ip;
    uint16_t service_port;
    unsigned connections;
    uint32_t token;
    bool is_unsent, is_answered;
    uint32_t clients; /* the answer: how many clients took it */
    uint64_t sent_ms;
};

/* What the dispatcher knows of a worker besides its load. */
struct dmesh_worker_watch {
    /* CPU time of its thread, and with DMESH_WORKER_INSTR its instructions. */
    bool is_sampled;
    uint64_t cpu_ns, instructions;
    int instruction_counter; /* perf event; -1: not opened, or not available */
    /* DMESH_AUTOSCALE: the instructions per second of its client flows as it
     * last reported them, and how often in a row that was too much. */
    uint64_t reported_load, reported_ms;
    unsigned overloaded_periods;
    uint64_t act_after_ms;
};

#define DMESH_MAX_STEERS 64u
#define DMESH_MAX_SCALES 64u

struct dmesh_balance_settings {
    /* DMESH_FLOWSTAT_MS (1000; 0 = off): how often flows and workers are
     * measured. DMESH_FLOWSTAT_LOG=1 logs each measurement. */
    uint64_t sample_period_ms;
    bool log_samples;
    /* DMESH_WORKER_INSTR=1: count the instructions of whole worker threads. */
    bool count_worker_instructions;

    /* DMESH_AUTOSCALE=1. A worker is overloaded once its client flows retired
     * more than DMESH_OVERLOAD_PCT (80) percent of DMESH_SATURATION_INSTR_PS
     * (2.2e9) instructions per second for DMESH_OVERLOAD_PERIODS (2) periods of
     * DMESH_LOAD_MS (1000) in a row. Flows then move to other workers until it is
     * under that, and when that is not enough the service of its largest flow is
     * scaled out. DMESH_AUTOSCALE_MIGRATE=0 and DMESH_AUTOSCALE_SCALE=0 leave
     * either half out. */
    bool is_automatic, may_migrate, may_scale;
    uint64_t overload_threshold, load_period_ms;
    unsigned overload_periods;
    /* DMESH_AUTOSCALE_COOLDOWN_MS (3000): between two actions for a worker.
     * DMESH_FLOW_COOLDOWN_MS (30000): between two migrations of a flow. */
    uint64_t worker_cooldown_ms, flow_cooldown_ms;

    /* DMESH_MIGRATE_STEER_MS (5000): how long a migration waits for the client
     * to reconnect. DMESH_MIGRATE_SPARE=1 (the default with DMESH_AUTOSCALE): the
     * client connects to the new worker before it leaves the old one. */
    uint64_t steer_timeout_ms;
    bool prepare_spare;

    /* DMESH_SCALE_AFTER_MS (0 = never): ask for DMESH_SCALE_COUNT (2) connections
     * once a client flow has run this long, and DMESH_SCALE_IN_AFTER_MS (0 =
     * never) later for one again. It tests the mechanism; DMESH_AUTOSCALE is the
     * policy. */
    uint64_t scale_out_after_ms, scale_in_after_ms;
    unsigned scale_connections;
};

struct dmesh_dispatcher {
    int wake_fd;
    struct pollfd *poll_fds; /* wake_fd, then every endpoint's engine */
    /* One endpoint per worker, then one per dedicated host function. */
    unsigned endpoint_count;
    struct dmesh_endpoint *endpoints;

    unsigned worker_count;
    struct dmesh_worker **workers;
    struct dmesh_mailbox *mailboxes;
    struct dmesh_worker_load *loads;
    struct dmesh_worker_watch *watches;
    struct dmesh_placed_flow *flows; /* DMESH_MAX_CONNECTIONS per worker */

    /* With DMESH_PEER_REGISTRATION=1, the verified identities; else NULL. */
    struct local_control_session *local_control;
    struct peer_node *peer; /* the RDMA runtime, NULL without one */

    dmesh_placement_policy *place;
    unsigned next_worker; /* where the policy starts to look */
    uint32_t last_backend_token;

    struct dmesh_balance_settings settings;
    uint64_t next_sample_ms, sampled_ns;
    uint64_t mean_flow_load; /* of the client flows measured last */
    uint32_t last_scale_token;
    struct dmesh_steer steers[DMESH_MAX_STEERS];
    struct dmesh_scale scales[DMESH_MAX_SCALES];
};

/* One line per decision, for the scripts that follow them. */
#define DMESH_DISPATCHER_EVENT(format, ...)                                                    \
    fprintf(stderr, "[dispatcher] " format " unix_ns=%llu\n", __VA_ARGS__, dmesh_unix_ns())
unsigned long long dmesh_unix_ns(void);

static inline unsigned dmesh_dispatcher_slots(const struct dmesh_dispatcher *dispatcher)
{
    return dispatcher->worker_count * DMESH_MAX_CONNECTIONS;
}

static inline struct dmesh_placed_flow *dmesh_flow_resolve(
    const struct dmesh_flow_reference *reference)
{
    struct dmesh_placed_flow *flow = reference->flow;

    return flow != NULL && flow->session != NULL &&
                   dmesh_flow_same_key(&flow->key, &reference->key)
               ? flow
               : NULL;
}

/* ------------------------------------------------------------------------
 * dispatcher.c
 * ------------------------------------------------------------------------ */

/* A message on a usable session, other than its set-up. */
void dmesh_dispatcher_request(struct dmesh_session *session,
                              const struct dmesh_session_header *header,
                              const uint8_t *payload);
void dmesh_dispatcher_session_lost(struct dmesh_session *session);
/* Whether flows of the session still hold slots. */
bool dmesh_dispatcher_session_busy(const struct dmesh_session *session);
/* Whether a worker takes flows. */
bool dmesh_dispatcher_accepting(const struct dmesh_dispatcher *dispatcher);

struct dmesh_placed_flow *dmesh_dispatcher_find_flow(struct dmesh_dispatcher *dispatcher,
                                                     const struct dmesh_session *session,
                                                     uint32_t flow_id);
/* Marks the workers that take a flow now, leaving out those whose connections to
 * the service's remote nodes failed. True when the service has endpoints on
 * other nodes. */
bool dmesh_dispatcher_mark_eligible(struct dmesh_dispatcher *dispatcher,
                                    const struct dmesh_flow_spec *flow);

/* ------------------------------------------------------------------------
 * flow_balance.c
 * ------------------------------------------------------------------------ */

/* Reads the settings above from the environment. */
doca_error_t dmesh_balance_init(struct dmesh_dispatcher *dispatcher);
/* Every turn of the dispatcher: the measurements and time-outs that are due. */
void dmesh_balance_advance(struct dmesh_dispatcher *dispatcher);
/* Fills every worker's pending_instr_ps: what flows not measured yet, and
 * migrations under way, are expected to cost it. */
void dmesh_balance_estimate_pending(struct dmesh_dispatcher *dispatcher);

/* A worker's report of its client flows' instructions per second. */
void dmesh_balance_take_load(struct dmesh_dispatcher *dispatcher, unsigned worker,
                             uint64_t load);

/* The worker that a scaled-out service's next connection of the session goes to;
 * -1 when the service is not scaled out, or no worker is eligible. */
int dmesh_balance_scaled_worker(struct dmesh_dispatcher *dispatcher,
                                const struct dmesh_session *session,
                                const struct dmesh_flow_spec *flow);
/* The worker a migration keeps for the session's next connection to the service,
 * -1 without one. *replaces is the flow that waits for it, if any. */
int dmesh_balance_steered_worker(struct dmesh_dispatcher *dispatcher,
                                 const struct dmesh_session *session,
                                 const struct dmesh_flow_spec *flow,
                                 struct dmesh_flow_reference *replaces);

/* SPARE_READY and SCALE_ACK. */
void dmesh_balance_spare_ready(struct dmesh_dispatcher *dispatcher,
                               struct dmesh_placed_flow *spare);
void dmesh_balance_scale_answered(struct dmesh_dispatcher *dispatcher,
                                  const struct dmesh_session *session, uint32_t token,
                                  uint32_t clients);

#endif
