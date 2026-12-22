#ifndef DMESH_PEER_IDENTITY_H
#define DMESH_PEER_IDENTITY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include "peer_config.h"
#include "local_registration_protocol.h"

/* Who a Pod is: the identity records of the control plane, the text they are
 * made of, and the check of a sealed registration. */

#define DMESH_WORKLOAD_MAX 384u

/* The verified origin of a flow, handed to the Rust proxy. Never filled from
 * what the Host sends with the flow. */
struct peer_flow_origin {
    uint64_t session_id, session_epoch, generation;
    uint32_t channel_slot;
    char pod_uid[DMESH_POD_UID_MAX];
    char namespace_name[DMESH_K8S_NAMESPACE_MAX];
    char service_account[DMESH_K8S_NAME_MAX];
    char service_name[DMESH_SVC_NAME_MAX];
};
_Static_assert(sizeof(struct peer_flow_origin) == 480, "peer origin Rust/C ABI");

/* One registration of a Pod, distinct from every earlier one of the same Pod.
 * Taken from the verified registration, never from application input. */
struct dmesh_peer_registration {
    uint8_t daemon[DMESH_DAEMON_INCARNATION_SIZE];
    uint32_t slot;
    uint64_t generation;
    uint8_t nonce[DMESH_REG_NONCE_SIZE];
};

struct dmesh_peer_pair {
    char local_uid[DMESH_POD_UID_MAX];
    char remote_uid[DMESH_POD_UID_MAX];
    struct dmesh_peer_registration local;
    struct dmesh_peer_registration remote;
    /* Certified by the control/crypto owner after the lane activation barrier.
     * Zero on an outbound request, immutable after channel authentication. */
    uint8_t association[16];
    uint64_t lane_id, lane_generation;
};

/* What a verified registration says about its Pod. */
struct dmesh_identity_claims {
    char workload[DMESH_WORKLOAD_MAX]; /* dmesh_format_workload */
    char pod_uid[DMESH_POD_UID_MAX];
    char namespace_name[DMESH_K8S_NAMESPACE_MAX];
    char service_account[DMESH_K8S_NAME_MAX];
    char service_name[DMESH_SVC_NAME_MAX];
    char pod_ip[DMESH_POD_IP_MAX];
    uint8_t daemon_incarnation[DMESH_DAEMON_INCARNATION_SIZE];
    uint32_t channel_slot;
    uint64_t channel_generation;
};

static inline bool dmesh_is_zero(const void *bytes, size_t length)
{
    const uint8_t *byte = bytes;
    uint8_t combined = 0;
    for (size_t i = 0; i < length; i++)
        combined |= byte[i];
    return combined == 0;
}

static inline int dmesh_peer_registration_valid(const struct dmesh_peer_registration *r)
{
    return r->generation && !dmesh_is_zero(r->daemon, sizeof(r->daemon)) &&
           !dmesh_is_zero(r->nonce, sizeof(r->nonce));
}

static inline int dmesh_peer_registration_equal(const struct dmesh_peer_registration *a,
                                                const struct dmesh_peer_registration *b)
{
    /* Field by field: the structure has padding. */
    return a->slot == b->slot && a->generation == b->generation &&
           !memcmp(a->daemon, b->daemon, sizeof(a->daemon)) &&
           !memcmp(a->nonce, b->nonce, sizeof(a->nonce));
}

/* ---- Text: one accepted spelling per value -------------------------------- */

#define DMESH_DNS_LABEL_MAX     63u
#define DMESH_DNS_SUBDOMAIN_MAX 253u

bool dmesh_is_dns_subdomain(const char *text, size_t length, size_t max_length);
bool dmesh_is_dns_label(const char *text, size_t length);
bool dmesh_is_pod_uid(const char *text, size_t length);
/* Dotted decimal without leading zeros. `address` is in host byte order. */
bool dmesh_parse_ipv4(const char *text, size_t length, uint32_t *address);

/* The workload name Linkerd policy uses: {"ns":"<namespace>","pod":"<pod>"}. */
void dmesh_format_workload(char out[DMESH_WORKLOAD_MAX],
                           const char namespace_name[DMESH_K8S_NAMESPACE_MAX],
                           const char pod_name[DMESH_K8S_NAME_MAX]);

/* ---- Sealed registration -------------------------------------------------- */

/* Checks that the assertion is sealed under `control_session` and was made for
 * this cluster, node, Comch connection (`nonce`) and time, then fills `claims`.
 * Returns 0, or -1 when anything does not hold. */
int dmesh_registration_open(const struct dmesh_registration_assertion_msg *assertion,
                            const uint8_t control_session[DMESH_CONTROL_SESSION_SIZE],
                            const char *cluster, const char *node,
                            const uint8_t nonce[DMESH_REG_NONCE_SIZE], uint64_t now_sec,
                            struct dmesh_identity_claims *claims);

#endif
