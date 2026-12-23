#ifndef DMESH_PEER_TOPOLOGY_H
#define DMESH_PEER_TOPOLOGY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "peer_config.h"

/* The controller's signed topology document: its signature and its records.
 * control/controller/dpumesh_controller.py writes it. Every IPv4 address in these
 * tables is in host byte order. */

struct dmesh_gen_node {
    char name[DMESH_K8S_NAME_MAX];
    uint32_t rdma_ip;
    uint16_t rdma_port;
    uint8_t dpu_static_public_key[32];
};

struct dmesh_gen_service {
    char key[DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX]; /* "namespace/name" */
    char uid[DMESH_POD_UID_MAX]; /* empty when the record has none; node RPCs need it */
    uint32_t cluster_ip;
    uint16_t port;
    uint32_t endpoint_first; /* this Service's run in the endpoint table */
    uint32_t endpoint_count;
};

struct dmesh_gen_pod {
    char uid[DMESH_POD_UID_MAX];
    char name[DMESH_K8S_NAME_MAX]; /* empty when the record has none */
    char node_name[DMESH_K8S_NAME_MAX];
    char namespace_name[DMESH_K8S_NAMESPACE_MAX];
    char service_account[DMESH_K8S_NAME_MAX];
    uint32_t ip;
};

struct dmesh_gen_endpoint {
    uint32_t service; /* index into tables->services */
    uint32_t pod;     /* index into tables->pods */
};

/* One contract per unordered node pair, independent of Pods and Services.
 * Source and destination set the primary lane direction. */
struct dmesh_gen_node_pool {
    char source[DMESH_K8S_NAME_MAX], destination[DMESH_K8S_NAME_MAX];
    bool bidirectional;
    uint64_t revision;
    uint16_t workers;
};

/* A host function (an SF of the node's PF) the cluster allocated to one Pod
 * through its DRA ResourceClaim. A DPU names the Pod of every Comch session
 * that arrives on that function's representor from this record alone. */
struct dmesh_gen_function {
    char node_name[DMESH_K8S_NAME_MAX];
    uint16_t vhca;
    char pod_uid[DMESH_POD_UID_MAX];
    char pod_name[DMESH_K8S_NAME_MAX];
    char service_name[DMESH_SVC_NAME_MAX]; /* empty: the Pod serves no Service */
};

/* One generation; immutable once parsed. */
struct dmesh_topology_tables {
    uint64_t version;
    struct dmesh_gen_node *nodes;
    size_t node_count;
    struct dmesh_gen_service *services; /* sorted by key */
    size_t service_count;
    struct dmesh_gen_pod *pods; /* sorted by uid */
    size_t pod_count;
    struct dmesh_gen_endpoint *endpoints; /* sorted by service, then pod */
    size_t endpoint_count;
    struct dmesh_gen_node_pool *node_pools;
    size_t node_pool_count;
    struct dmesh_gen_function *functions; /* sorted by node, then vhca */
    size_t function_count;
};

/* What became of a document. Each step of an adoption (verify, parse, compare
 * with the generation held) returns ADOPTED when it finds nothing to refuse. */
enum dmesh_topology_result {
    DMESH_TOPOLOGY_ADOPTED,
    DMESH_TOPOLOGY_SAME_VERSION, /* the generation already held */
    DMESH_TOPOLOGY_UNREADABLE,
    DMESH_TOPOLOGY_MALFORMED,
    DMESH_TOPOLOGY_ROLLBACK,
    DMESH_TOPOLOGY_OVERFLOW,
    DMESH_TOPOLOGY_UNSIGNED,
    DMESH_TOPOLOGY_BAD_KEY_ID,
    DMESH_TOPOLOGY_BAD_SIG,
};

const char *dmesh_topology_result_name(enum dmesh_topology_result result);

/* Checks the document's last line, `signature=<key-id>,<128 hex digits>`: the
 * Ed25519 signature of every byte before it, by the public key in
 * `key_dir`/<key-id>.key. `signed_length` is the length of that prefix, the only
 * part a caller may parse. */
enum dmesh_topology_result dmesh_topology_verify(const char *document, size_t length,
                                                 const char *key_dir, size_t *signed_length);

/* Parses a verified prefix into newly allocated tables. */
enum dmesh_topology_result dmesh_topology_parse(const char *document, size_t length,
                                                struct dmesh_topology_tables **out);
void dmesh_topology_tables_free(struct dmesh_topology_tables *tables);

/* Lookups in the sorted tables; NULL when there is no such record. */
const struct dmesh_gen_pod *dmesh_topology_pod(const struct dmesh_topology_tables *tables,
                                               const char *uid);
const struct dmesh_gen_service *dmesh_topology_service(
    const struct dmesh_topology_tables *tables, const char *key);
const struct dmesh_gen_function *dmesh_topology_function(
    const struct dmesh_topology_tables *tables, const char *node, uint16_t vhca);

/* The same two nodes, in either direction. */
bool dmesh_is_same_node_pair(const struct dmesh_gen_node_pool *a,
                             const struct dmesh_gen_node_pool *b);

#endif
