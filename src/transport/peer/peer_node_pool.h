#ifndef DMESH_PEER_NODE_POOL_H
#define DMESH_PEER_NODE_POOL_H
#include "peer_authority.h"
#include "peer_crypto.h"
#include "peer_pair_transport.h"

/* Stage B: one worker, one raw QP/H2 per required node. Control functions run
 * on the dispatcher; worker functions run on Wi only. Only bounded copied
 * commands/completions cross those owners. No Pod registration creates a QP. */
struct peer_node_pool;
struct peer_node_pool_worker;
struct peer_node_pool_config {
    struct peer_authority *authority;
    char node[DMESH_K8S_NAME_MAX], cluster[PEER_SEC_CLUSTER_MAX];
    const uint8_t *seed;
    uint8_t boot[16];
    unsigned workers;
    uint16_t mtu;
    const struct peer_carrier_ops *control;
    void *control_ctx;
    struct peer_crypto_adapter crypto;
    struct peer_pair_driver driver;
    uint64_t (*now_ns)(void *);
    void *now_ctx;
};
struct peer_node_lane_info {
    uint64_t instance, revision;
    uint32_t slot;
    uint16_t worker, workers;
    uint8_t client;
    char peer[DMESH_K8S_NAME_MAX], node[DMESH_K8S_NAME_MAX], cluster[PEER_SEC_CLUSTER_MAX];
};
/* Ownership of control/driver transfers on success only. */
int peer_node_pool_new(const struct peer_node_pool_config *, struct peer_node_pool **);
int peer_node_pool_progress(struct peer_node_pool *, uint64_t authority_deadline_ns);
int peer_node_pool_free(struct peer_node_pool **); /* EBUSY while any fence is unresolved */
struct peer_node_pool_worker *peer_node_pool_worker(struct peer_node_pool *);
int peer_node_pool_worker_progress(struct peer_node_pool_worker *);
int peer_node_pool_worker_stop(struct peer_node_pool_worker *);
int peer_node_pool_worker_fd(struct peer_node_pool_worker *);
int peer_node_pool_lane_next(struct peer_node_pool_worker *, unsigned *cursor,
                             struct peer_node_lane_info *);
int peer_node_pool_lane_attach(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
int peer_node_pool_lane_ready(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
int peer_node_pool_lane_detach(struct peer_node_pool_worker *, unsigned slot, uint64_t instance);
long peer_node_pool_lane_read(struct peer_node_pool_worker *, unsigned, uint64_t, void *, size_t);
long peer_node_pool_lane_write(struct peer_node_pool_worker *, unsigned, uint64_t, const void *, size_t);
int peer_node_pool_transport_ready(struct peer_node_pool *);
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
