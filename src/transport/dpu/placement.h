#ifndef DMESH_PLACEMENT_H
#define DMESH_PLACEMENT_H

/* How a worker is chosen for a new client flow. A policy sees only these
 * snapshots; the dispatcher decides which workers may be chosen at all and
 * reserves the slot. */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* The flow, as far as it matters for the workers' connections to other nodes. */
struct dmesh_flow_spec {
    uint32_t mode, service_ip;
    uint16_t service_port;
};

/* A worker's load. The measured values are those of the last period
 * (DMESH_FLOWSTAT_MS). Loads of workers on other nodes are kept apart, in
 * peer_load_balance.h. */
struct dmesh_worker_load {
    bool eligible;
    unsigned capacity, assigned; /* flows, those being opened included */
    /* The client flows of the placed flow's pair (source workload and service)
     * on this worker. */
    unsigned pair_flows;
    /* Instructions per second of its client flows: measured, and expected of the
     * flows not measured yet. 0 when the proxy does not count instructions. */
    uint64_t flow_instr_ps, pending_instr_ps;
    /* Of its whole thread, which also serves backend connections and the DMA
     * driver: instructions per second and CPU time, when they were measured. */
    uint64_t worker_instr_ps;
    unsigned busy_permille;
    bool busy_valid, worker_instr_valid;
};

/* Returns the chosen worker, or -1 when none is eligible and has room. `first`
 * is where to start looking, so that equal workers take turns. */
typedef int dmesh_placement_policy(const struct dmesh_worker_load *workers, size_t count,
                                   size_t first);

/* DMESH_FLOW_PLACEMENT by its name, least-instr when it is unset; NULL for an
 * unknown name. */
dmesh_placement_policy *dmesh_placement_by_name(const char *name);

#endif
