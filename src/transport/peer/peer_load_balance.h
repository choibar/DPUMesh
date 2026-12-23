#ifndef DMESH_PEER_LOAD_BALANCE_H
#define DMESH_PEER_LOAD_BALANCE_H
#include "peer_config.h"
#include "../dpu/placement.h"

/* Control-owner only. No QP, worker-thread polling or clock synchronization.
 * Wire: version/count/reserved/sequence/period_ns (24 B), then 32 B/worker.
 * The authenticated control envelope supplies session + association identity. */
#define PEER_LB_HEADER 24u
#define PEER_LB_WORKER 32u
#define PEER_LB_MAX (PEER_LB_HEADER + PEER_LB_WORKER * PEER_RDMA_MAX_WORKERS)
#define PEER_LB_VERSION 2u
#define PEER_LB_BUSY 1u
#define PEER_LB_INSTR 2u
/* Outgoing copies retain the dispatcher's local metric meanings. */
struct peer_lb_local_worker {
    uint64_t flow_instr_ps, pending_instr_ps, worker_instr_ps;
    uint32_t busy_permille, valid;
};
struct peer_lb_local_snapshot {
    uint64_t sequence, period_ns;
    unsigned count;
    struct peer_lb_local_worker worker[PEER_RDMA_MAX_WORKERS];
};
/* Received metrics never overwrite or get folded into dmesh_worker_load.
 * remote_flow_instr_ps is the peer's client-flow accounting, NOT this flow's
 * server-side cost. remote_worker_instr_ps includes its backend/driver work. */
struct peer_lb_remote_worker {
    uint64_t remote_flow_instr_ps, remote_pending_instr_ps, remote_worker_instr_ps;
    uint32_t remote_busy_permille, remote_valid;
};
struct peer_lb_remote_snapshot {
    uint64_t remote_sequence, remote_period_ns;
    unsigned count;
    struct peer_lb_remote_worker remote_worker[PEER_RDMA_MAX_WORKERS];
};
struct peer_lb_remote_cache {
    struct peer_lb_remote_snapshot remote_sample;
    uint64_t remote_received_ns;
};
uint64_t peer_lb_add(uint64_t, uint64_t);
int peer_lb_snapshot(struct peer_lb_local_snapshot *, const struct dmesh_worker_load *,
                     size_t count, uint64_t period_ns, uint64_t sequence);
int peer_lb_encode(const struct peer_lb_local_snapshot *, void *, size_t, size_t *);
int peer_lb_receive(struct peer_lb_remote_cache *, const void *, size_t, unsigned count, uint64_t now);
int peer_lb_fresh(const struct peer_lb_remote_cache *, uint64_t now, uint64_t local_period_ns);
#endif
