#ifndef DMESH_LOCAL_REGISTRATION_PROTOCOL_H
#define DMESH_LOCAL_REGISTRATION_PROTOCOL_H

#include <stddef.h>
#include <stdint.h>
#include "peer_config.h"

/* The records a DPU exchanges with its paired host's node daemon (dpumeshd) and
 * DRA driver. They are separate from the Host DMA descriptors and the Comch
 * session messages. Integers are little-endian byte arrays and text is
 * zero-padded. */

#define DMESH_LOCAL_VERSION        6u
#define DMESH_MSG_REG_ASSERTION    16u
#define DMESH_IDENTITY_VERSION     1u
#define DMESH_IDENTITY_TYPE        1u
#define DMESH_POD_IP_MAX           16u
#define DMESH_CLUSTER_ID_MAX       64u
#define DMESH_CONTAINER_ID_MAX     65u
#define DMESH_CONTROL_SESSION_SIZE 16u /* id of one paired-host control connection */
#define DMESH_REG_MAC_SIZE         32u /* HMAC-SHA256 */

static inline uint64_t dmesh_wire_get_le(const uint8_t *field, size_t size)
{
    uint64_t value = 0;
    for (size_t i = 0; i < size; i++)
        value |= (uint64_t)field[i] << (8 * i);
    return value;
}

static inline void dmesh_wire_put_le(uint8_t *field, size_t size, uint64_t value)
{
    for (size_t i = 0; i < size; i++)
        field[i] = (uint8_t)(value >> (8 * i));
}

/* ---- Control connection: paired host <-> DPU, over mutual TLS ----------- */

/* Liveness, registration teardown and host functions. Identities do not travel
 * here: they arrive on Comch as assertions sealed under this connection's
 * session id, or from the signed topology for a dedicated host function.
 *
 * The DPU opens with an OK response that carries the session id. Each request
 * then gets one response; a repeated request gets the same response again.
 * Operation 2 is reserved. */
#define DMESH_LOCAL_MAGIC "DMESHLC2"

enum dmesh_local_operation {
    /* connection_id is zero. */
    DMESH_LOCAL_PING = 1,
    /* connection_id is the nonce of the registration's Comch connection. Both
     * answer PENDING until nothing of the registration remains. */
    DMESH_LOCAL_UNREGISTER = 3,
    DMESH_LOCAL_STATUS = 4,
    /* connection_id is the function's vhca id in [0..1], the Pod UID's 16 bytes
     * in [2..17], then zeros. RELEASE ends the Pod's use of the function and
     * answers OK once no session of it remains; READY answers OK once a session
     * on the function registers as that Pod. Both answer PENDING until then. */
    DMESH_LOCAL_FUNCTION_RELEASE = 5,
    DMESH_LOCAL_FUNCTION_READY = 6,
};

enum dmesh_local_status {
    DMESH_LOCAL_OK = 0,
    DMESH_LOCAL_INVALID = 1,
    DMESH_LOCAL_STALE = 2,
    DMESH_LOCAL_PENDING = 3,
};

struct dmesh_local_request {
    uint8_t operation;
    uint8_t reserved[7]; /* zero */
    uint8_t sequence[8]; /* from 1, increasing */
    uint8_t session[DMESH_CONTROL_SESSION_SIZE];
    uint8_t connection_id[DMESH_REG_NONCE_SIZE];
};
_Static_assert(sizeof(struct dmesh_local_request) == 64, "local request ABI");

struct dmesh_local_response {
    uint8_t magic[8];
    uint8_t session[DMESH_CONTROL_SESSION_SIZE];
    uint8_t sequence[8];
    uint8_t status[4];
};
_Static_assert(sizeof(struct dmesh_local_response) == 36, "local response ABI");

/* ---- Registration: Host process -> DPU, on its Comch connection ---------- */

/* The DPU challenges every Comch connection with a fresh nonce. dpumeshd names
 * the Pod behind the connection from kernel and Kubernetes evidence and seals
 * that identity; the Pod's process only carries the sealed record. */
struct dmesh_workload_identity {
    uint8_t type;     /* = DMESH_IDENTITY_TYPE */
    uint8_t version;  /* = DMESH_IDENTITY_VERSION */
    uint8_t flags;    /* zero */
    uint8_t reserved; /* zero */
    uint8_t issued_at_le[8];
    uint8_t expires_at_le[8];

    uint8_t nonce[DMESH_REG_NONCE_SIZE]; /* the connection's challenge */
    uint8_t channel_slot_le[4];
    uint8_t channel_generation_le[8];
    uint8_t daemon_incarnation[DMESH_DAEMON_INCARNATION_SIZE];

    char cluster_id[DMESH_CLUSTER_ID_MAX];
    char node_name[DMESH_K8S_NAME_MAX];
    char pod_uid[DMESH_POD_UID_MAX];
    char namespace_name[DMESH_K8S_NAMESPACE_MAX]; /* also qualifies service_name */
    char pod_name[DMESH_K8S_NAME_MAX];
    char service_account[DMESH_K8S_NAME_MAX];
    char container_name[DMESH_K8S_NAME_MAX];
    char container_id[DMESH_CONTAINER_ID_MAX];
    char service_name[DMESH_SVC_NAME_MAX]; /* empty: the Pod serves no Service */
    char pod_ip[DMESH_POD_IP_MAX];         /* dotted IPv4 */
};
_Static_assert(sizeof(struct dmesh_workload_identity) == 1433, "workload identity ABI");

/* `mac` is HMAC-SHA256 over every byte before it. Its key is HMAC-SHA256 of
 * DMESH_REG_KEY_LABEL under the control connection's session id, so a seal
 * verifies only while that connection is the authenticated one, and only on the
 * Comch connection whose nonce it names. */
#define DMESH_REG_KEY_LABEL "dpumesh-registration"

struct dmesh_registration_assertion_msg {
    uint8_t type;        /* = DMESH_MSG_REG_ASSERTION */
    uint8_t version;     /* = DMESH_LOCAL_VERSION */
    uint8_t reserved[2]; /* zero */
    struct dmesh_workload_identity identity;
    uint8_t mac[DMESH_REG_MAC_SIZE];
};
_Static_assert(sizeof(struct dmesh_registration_assertion_msg) == 1469,
               "registration assertion ABI");

#endif
