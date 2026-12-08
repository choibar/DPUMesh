#ifndef DMESH_PEER_NODE_POOL_H
#define DMESH_PEER_NODE_POOL_H
#include "peer_authority.h"
#include "peer_crypto.h"
#include "peer_pair_transport.h"
#include "peer_load_balance.h"

/* One or two raw QP/H2 lanes per (worker, required node). Control functions run
 * on the dispatcher; worker functions run on Wi only. Only bounded copied
 * commands/completions cross those owners. No Pod registration creates a QP. */
struct peer_node_pool;
struct peer_node_pool_worker;
bool peer_node_pool_filter_workers(struct peer_node_pool *, const struct dmesh_flow_spec *,
                                   struct dmesh_worker_load *, size_t);
struct peer_node_pool_config {
    struct peer_authority *authority;
    char node[DMESH_K8S_NAME_MAX], cluster[PEER_SEC_CLUSTER_MAX];
    const uint8_t *seed;
    uint8_t boot[16];
    unsigned workers;
    bool p2c;
    unsigned p2c_alpha_bps;
    uint16_t mtu;
    const struct peer_carrier_ops *control;
    void *control_ctx;
    struct peer_crypto_adapter crypto;
    struct peer_pair_driver drivers[PEER_RDMA_MAX_WORKERS];
    uint64_t (*now_ns)(void *);
    void *now_ctx;
};
struct peer_node_lane_info {
    uint64_t instance, revision;
    uint32_t slot;
    uint16_t worker, workers;
    uint8_t client;
    char peer[DMESH_K8S_NAME_MAX], node[DMESH_K8S_NAME_MAX], cluster[PEER_SEC_CLUSTER_MAX];
    uint16_t remote_worker;
};
/* Ownership of control/driver transfers on success only. */
int peer_node_pool_new(const struct peer_node_pool_config *, struct peer_node_pool **);
int peer_node_pool_progress(struct peer_node_pool *, uint64_t authority_deadline_ns);
/* Dispatcher/control owner only; period is exactly DMESH_FLOWSTAT_MS. */
void peer_node_pool_load_publish(struct peer_node_pool *, const struct dmesh_worker_load *,
                                 size_t count, uint64_t period_ns);
int peer_node_pool_load_select(struct peer_node_pool *, const struct dmesh_flow_spec *,
                               const struct dmesh_worker_load *, size_t count, size_t cursor);
int peer_node_pool_free(struct peer_node_pool **); /* EBUSY while any fence is unresolved */
struct peer_node_pool_worker *peer_node_pool_worker(struct peer_node_pool *, unsigned worker);
int peer_node_pool_worker_progress(struct peer_node_pool_worker *);
int peer_node_pool_worker_stop(struct peer_node_pool_worker *);
int peer_node_pool_worker_fd(struct peer_node_pool_worker *);
int peer_node_pool_lane_next(struct peer_node_pool_worker *, unsigned *cursor,
                             struct peer_node_lane_info *);
int peer_node_pool_prefer_sub(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
int peer_node_pool_lane_attach(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
int peer_node_pool_lane_ready(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
int peer_node_pool_lane_detach(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
long peer_node_pool_lane_read(struct peer_node_pool_worker *, unsigned, uint64_t, void *, size_t);
long peer_node_pool_lane_write(struct peer_node_pool_worker *, unsigned, uint64_t, const void *, size_t);
int peer_node_pool_transport_ready(struct peer_node_pool *);
int peer_node_pool_lane_valid(struct peer_node_pool_worker *, unsigned, uint64_t);
struct peer_node_rpc_workload {
    uint32_t ip;
    char uid[DMESH_POD_UID_MAX], node[DMESH_K8S_NAME_MAX];
    char namespace_name[DMESH_K8S_NAMESPACE_MAX], service_account[DMESH_K8S_NAME_MAX];
    char name[DMESH_K8S_NAME_MAX];
};
/* Immutable per-request authority pin, never a Pod-pair transport context.
 * The local registration watch keeps authority alive until RPC/IO retirement. */
struct peer_node_rpc {
    uint64_t session, epoch, generation;
    uint32_t vip;
    uint16_t port, vip_port, worker;
    uint8_t outgoing;
    const _Atomic unsigned *active;
    struct peer_authority *authority;
    const _Atomic unsigned *source_active;
    uint64_t source_session, source_epoch;
    struct peer_node_rpc_workload source, destination;
    char service_key[DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX];
    char service_uid[DMESH_POD_UID_MAX];
};
_Static_assert(sizeof(struct peer_node_rpc)==2064,"node RPC Rust/C ABI");
int peer_node_pool_rpc_source(struct peer_node_pool_worker *, unsigned, uint64_t,
    const struct peer_flow_origin *, uint32_t original_ip, uint16_t original_port,
    uint32_t endpoint_ip, uint16_t endpoint_port, struct peer_node_rpc *);
int peer_node_pool_rpc_destination(struct peer_node_pool_worker *, unsigned, uint64_t,
    const char *source_uid, const char *destination_uid, uint16_t port, struct peer_node_rpc *);
int peer_node_pool_rpc_active(const struct peer_node_rpc *);
/* Zero means revoked/no authority. Check on every cached validation hit;
 * registration revocation does not require a topology generation change. */
uint64_t peer_node_pool_rpc_authority_generation(const struct peer_node_rpc *);
/* Full validation returns the generation of the snapshot actually checked,
 * not a later publication. Zero means invalid. */
uint64_t peer_node_pool_rpc_validate(const struct peer_node_rpc *);
int peer_node_pool_rpc_local(struct peer_node_pool_worker *, const struct peer_flow_origin *,
    uint32_t original_ip, uint16_t original_port, uint32_t endpoint_ip, uint16_t endpoint_port,
    struct peer_node_rpc *);
int peer_node_pool_rpc_backend(const struct peer_node_rpc *, struct peer_node_rpc *);
void peer_node_pool_rpc_release(struct peer_node_rpc *);
/* Stage-B fixture only: topology placement + exact local registration. This
 * does not implement Linkerd request policy; production adapters must add it. */
struct peer_node_fixture_destination {
    uint64_t session, epoch, generation;
    uint32_t ip;
    uint16_t worker, port;
    const _Atomic unsigned *active;
    struct peer_authority *authority;
    char namespace_name[DMESH_K8S_NAMESPACE_MAX], service_account[DMESH_K8S_NAME_MAX];
};
int peer_node_pool_fixture_destination(struct peer_node_pool_worker *, unsigned, uint64_t,
    const char *source_uid, const char *destination_uid, uint16_t port,
    struct peer_node_fixture_destination *);
int peer_node_pool_fixture_active(const struct peer_node_fixture_destination *);
void peer_node_pool_fixture_release(struct peer_node_fixture_destination *);
#endif
