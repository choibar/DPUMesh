#ifndef DMESH_DISPATCHER_H
#define DMESH_DISPATCHER_H

#include <doca_error.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <pthread.h>
#include "session_protocol.h"

struct objects;
struct dmesh_conn;
struct dmesh_session;
struct dmesh_dispatcher;
struct dmesh_worker_mailbox;
struct local_control_session;
struct peer_flow_origin;
struct dmesh_worker_load;
struct dmesh_flow_spec;
/* Optional inter-node runtime. Installed before group initialization. Tests
 * and single-node apps do not need to link the RDMA SDK. */
struct dmesh_dispatch_peer_ops {
    int (*start)(struct local_control_session *, struct objects **, size_t, void **);
    void (*progress)(void *);
    int (*free)(void **);
    void (*load_publish)(void *, const struct dmesh_worker_load *, size_t, uint64_t period_ns);
    int (*load_select)(void *, const struct dmesh_flow_spec *, const struct dmesh_worker_load *,
                       size_t, size_t cursor); /* -2: local-policy fallback */
    /* Apply lane health and return whether the destination has any remote endpoint. */
    bool (*filter_workers)(void *, const struct dmesh_flow_spec *, struct dmesh_worker_load *, size_t);
};
int dmesh_dispatcher_set_peer_ops(const struct dmesh_dispatch_peer_ops *);

/* Stable identity and execution location are deliberately separate. Ownership
 * epoch is currently 1: changing owners/migrating live flows is NOT supported. */
struct dmesh_flow_key {
    uint64_t session_id, session_epoch;
    uint32_t flow_id, generation;
};
struct dmesh_flow_location {
    uint64_t ownership_epoch;
    uint32_t worker, slot;
};

/* Takes ownership of controls only on success. Workers retain their own
 * device handles and all data resources. No worker pointer is used by the
 * dispatcher thread after attachment. */
doca_error_t dmesh_dispatcher_start(struct objects **controls, struct objects **workers,
                                  size_t count, struct dmesh_dispatcher **out);
/* As dmesh_dispatcher_start, plus function_count control endpoints, each on
 * the representor of one dedicated host function (objects->dedicated_function).
 * Their sessions register from the signed topology's function= binding, which
 * needs DMESH_PEER_REGISTRATION=1; without it the start is refused. */
doca_error_t dmesh_dispatcher_start_functions(struct objects **controls, struct objects **workers,
                                            size_t count, struct objects **functions,
                                            size_t function_count, struct dmesh_dispatcher **out);
void dmesh_dispatcher_request(struct objects *, struct dmesh_session *,
                              const struct dmesh_session_header *, const void *);
void dmesh_dispatcher_session_lost(struct objects *, struct dmesh_session *);
bool dmesh_dispatcher_session_busy(struct objects *, struct dmesh_session *);
bool dmesh_dispatcher_accepting(struct objects *);
int dmesh_dispatcher_registration_required(struct objects *);
int dmesh_dispatcher_register(struct objects *, struct dmesh_session *, const void *, size_t);
/* A session on a dedicated function's control endpoint takes that function's
 * Pod. Returns an errno; EAGAIN until the topology binds and places it. */
int dmesh_dispatcher_register_function(struct objects *, struct dmesh_session *);
struct peer_authority;
struct peer_authority *dmesh_dispatch_worker_authority(struct objects *);
/* 1 verified/current; 0 legacy mode; negative errno when retired/invalid. */
int dmesh_dispatch_flow_origin(struct objects *, unsigned slot, struct peer_flow_origin *);
/* Workers of the worker's dispatcher; 1 without a dispatcher. */
unsigned dmesh_dispatch_worker_count(struct objects *);
/* Worker control request; no SDK access, copied into the dispatcher's mailbox. */
int dmesh_dispatch_backend_request(struct objects *, uint32_t ip, uint16_t port);
/* Thread-safe membership only; no SDK or live session pointers escape. */
int dmesh_dispatch_listener_known(uint32_t ip, uint16_t port);
int dmesh_dispatch_listener_live(uint32_t ip, uint16_t port);

int dmesh_dispatch_worker_fd(struct objects *);
void dmesh_dispatch_worker_arm(struct objects *);
void dmesh_dispatch_worker_drain(struct objects *);
void dmesh_dispatch_worker_flush(struct objects *);
/* Slots the dispatcher asked to drain for migration (GOAWAY); each is
 * returned once. Returns the count written to slots (at most max). */
int dmesh_dispatch_worker_take_migrations(struct objects *, int32_t *slots, int max);
/* DMESH_AUTOSCALE report period (0 = disabled) and the combined instructions
 * per second of this worker's client flows over that period. */
uint64_t dmesh_dispatch_worker_load_period_ms(struct objects *);
void dmesh_dispatch_worker_load(struct objects *, uint64_t instr_ps);
/* The proxy's statistics of the client connection on slot, DMESH_FLOW_STATS
 * cumulative counters: requests, CPU ns, residence ns, backend ns,
 * instructions. Sampled by the dispatcher every DMESH_FLOWSTAT_MS for flow
 * placement. */
void dmesh_dispatch_worker_flow_stats(struct objects *, int slot, const uint64_t *counters);
void dmesh_dispatch_worker_ready(struct objects *);
void dmesh_dispatch_worker_depart(struct objects *);
bool dmesh_dispatch_worker_stop_admission(struct objects *);
doca_error_t dmesh_dispatch_reply(struct dmesh_conn *, uint16_t, const void *, size_t, int32_t);
/* Held by the dispatcher while it progresses the control PEs and sends; a
 * worker takes it around the Comch calls that go through a session's
 * connection (fast-path producer create/start/stop/destroy). NULL without a
 * dispatcher. */
pthread_mutex_t *dmesh_dispatch_sdk_lock(struct objects *);

/* Dispatcher-only helpers implemented alongside the Comch callbacks. */
doca_error_t dmesh_session_send(struct objects *, struct dmesh_session *, uint16_t,
                              uint32_t, uint32_t, const void *, size_t, int32_t);
void dmesh_sessions_advance(struct objects *);

#endif
