#ifndef DMESH_PEER_CONTROL_PROTOCOL_H
#define DMESH_PEER_CONTROL_PROTOCOL_H

#include <stddef.h>
#include <stdint.h>
#include "peer_config.h"
#include "peer_identity.h"
#include "peer_write_protocol.h"

/* DPU-to-DPU control-message formats, codecs and structural validation.
 * Binding/lane encoders also provide canonical key-derivation and grant inputs.
 * Session progress belongs to peer_control_session; association lifecycle and
 * key derivation belong to peer_association. */

/* Version 3 requires dmesh4/1 and bilateral connection retirement. Reject legacy
 * control peers before creating/activating a QP; never sniff DATA formats. */
/* Version 4 adds authenticated worker-load snapshots. Both control peers must
 * be upgraded; reject an older peer at HELLO, before admitting data lanes. */
/* Version 5 adds association-scoped lane quarantine. Both ends must isolate
 * the same failed H2 lane without revoking the other lanes' association. */
#define PEER_SEC_VERSION 5u
#define PEER_SEC_HEADER_LEN 64u
#define PEER_SEC_BODY_MAX 32768u /* 32 complete native QP exports */
#define PEER_SEC_FRAME_MAX (PEER_SEC_HEADER_LEN + PEER_SEC_BODY_MAX)
#define PEER_SEC_NAME_MAX 254u
#define PEER_SEC_UID_MAX 128u
#define PEER_SEC_CLUSTER_MAX 128u
#define PEER_SEC_AES128_GCM 1u
#define PEER_SEC_LANES_MAX 16u
#define PEER_SEC_SERVICE_MAX (DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX)

enum peer_sec_type {
    PEER_SEC_HELLO = 1,
    PEER_SEC_PROPOSE,
    PEER_SEC_ACCEPT,
    PEER_SEC_LANE_PREPARE,
    PEER_SEC_LANE_PARAMS,
    PEER_SEC_RX_READY,
    PEER_SEC_TX_READY,
    PEER_SEC_LANE_READY,
    PEER_SEC_ACTIVATE,
    PEER_SEC_ACTIVE_ACK,
    PEER_SEC_REKEY,
    PEER_SEC_QUIESCE,
    PEER_SEC_DRAINED,
    PEER_SEC_COMMIT,
    PEER_SEC_RETIRE,
    PEER_SEC_REVOKE,
    PEER_SEC_ERROR,
    PEER_SEC_PING,
    PEER_SEC_PONG,
    PEER_SEC_NODE_PARAMS,
    PEER_SEC_WORKER_LOAD,
    PEER_SEC_NODE_LANE_FAILED
};

#define PEER_NATIVE_SETUP_MAX 768u

/* Opaque SDK connection export, confined to authenticated daemon control.
 * No application/Pod pointers or capabilities may select this metadata. */
struct peer_native_setup {
    uint16_t bytes;
    uint8_t data[PEER_NATIVE_SETUP_MAX];
};

/* In-memory representations; fields are serialized explicitly. */
struct peer_sec_header {
    uint16_t type;
    uint32_t body_len;
    uint8_t session[16];
    uint64_t operation;
    uint8_t association[16];
    uint64_t epoch;
};

struct peer_sec_hello {
    char cluster[PEER_SEC_CLUSTER_MAX];
    char node[PEER_SEC_NAME_MAX];
    uint8_t public_key[32];
    uint8_t boot[16];
    uint8_t nonce[16];
    uint16_t workers;
    uint16_t node_h2_version; /* zero: pair mode; PEER_NODE_H2_VERSION: node-H2 endpoint headers */
};

struct peer_sec_endpoint {
    char node[PEER_SEC_NAME_MAX];
    uint8_t public_key[32];
    uint8_t boot[16];
    char pod[PEER_SEC_UID_MAX];
    uint8_t daemon[16];
    uint32_t channel_slot;
    uint64_t channel_generation;
    uint8_t registration_nonce[DMESH_REG_NONCE_SIZE];
};

struct peer_sec_binding {
    char cluster[PEER_SEC_CLUSTER_MAX];
    struct peer_sec_endpoint endpoint[2]; /* canonical node order */
    uint8_t session[16];
    uint8_t association[16];
    uint64_t epoch;
    uint32_t spi[2]; /* direction 0->1, then 1->0; reserved by receivers */
    uint16_t node_h2_version, workers, request_source;
    uint64_t pool_revision;
};

/* The low bit names the primary source in canonical node order. Values 2/3
 * additionally bind the opposite role of the second bank into the exporter. */
#define PEER_NODE_BIDIRECTIONAL 2u

struct peer_sec_lane {
    uint64_t id;
    uint64_t generation;
    uint16_t worker[2];
    uint32_t qpn[2];
    uint32_t psn[2];
    uint8_t gid[2][16];
    uint16_t mtu;                       /* bytes: 256/512/1024/2048/4096 */
    struct peer_native_setup native[2]; /* control-only, not the HW key context */
};

#define PEER_SEC_LANE_LEN 66u

/* Pod-pair negotiation bodies. PROPOSE is the proposer's view before any QP
 * exists. ACCEPT answers with the acceptor's verified registration, its receive
 * SPI and its half of every lane; LANE_PARAMS returns the proposer's halves.
 * REKEY carries the initiator's new receive SPI, COMMIT both. No body carries
 * key material. Lane ids are strictly ascending within one association. */
struct peer_sec_lane_map {
    uint64_t id, generation;
    uint16_t worker[2];
};

struct peer_sec_propose {
    char cluster[PEER_SEC_CLUSTER_MAX];
    char source_pod[DMESH_POD_UID_MAX], target_pod[DMESH_POD_UID_MAX];
    struct dmesh_peer_registration source;
    uint8_t association[16];
    uint32_t rx_spi, incarnation;
    char service[PEER_SEC_SERVICE_MAX];
    uint16_t port, mtu, lane_count;
    struct peer_sec_lane_map lane[PEER_SEC_LANES_MAX];
};

struct peer_sec_half_lane {
    uint64_t id, generation;
    uint32_t qpn, psn;
    uint8_t gid[16];
    struct peer_native_setup native;
};

struct peer_sec_lane_params {
    uint8_t association[16];
    uint32_t rx_spi;                             /* ACCEPT only */
    struct dmesh_peer_registration registration; /* ACCEPT only */
    uint16_t mtu, lane_count;
    struct peer_sec_half_lane lane[PEER_ASSOC_LANES_MAX];
};

enum peer_sec_error {
    PEER_SEC_ERR_REFUSED = 1,
    PEER_SEC_ERR_BUSY,
    PEER_SEC_ERR_CONFLICT,
    PEER_SEC_ERR_MALFORMED,
    PEER_SEC_ERR_REVOKED,
    PEER_SEC_ERR_MISMATCH
};

int peer_sec_propose_encode(const struct peer_sec_propose *, void *, size_t, size_t *);
int peer_sec_propose_decode(const void *, size_t, struct peer_sec_propose *);
/* accept selects the ACCEPT layout (registration + rx_spi present). */
int peer_sec_lane_params_encode(
    const struct peer_sec_lane_params *, int accept, void *, size_t, size_t *);
int peer_sec_lane_params_decode(const void *, size_t, int accept, struct peer_sec_lane_params *);
#define PEER_SEC_REKEY_LEN 10u
int peer_sec_rekey_encode(const uint32_t spi[2], uint8_t out[PEER_SEC_REKEY_LEN]);
int peer_sec_rekey_decode(const void *, size_t, uint32_t spi[2]);
#define PEER_SEC_ERROR_LEN 4u
int peer_sec_error_encode(uint16_t code, uint8_t out[PEER_SEC_ERROR_LEN]);
int peer_sec_error_decode(const void *, size_t, uint16_t *code);

int peer_sec_nonzero(const void *bytes, size_t len);
int peer_sec_header_encode(const struct peer_sec_header *, uint8_t out[64]);
/* 0 = valid header, 1 = need 64 bytes, -1 = malformed. Checks lengths before
 * a caller allocates or reads a body. Trailing bytes belong to the body. */
int peer_sec_header_decode(const void *, size_t, struct peer_sec_header *);
/* Shared HELLO field validation; independent of control-session state. */
int peer_sec_hello_valid(const struct peer_sec_hello *);
int peer_sec_hello_encode(const struct peer_sec_hello *, void *, size_t, size_t *);
int peer_sec_hello_decode(const void *, size_t, struct peer_sec_hello *);
int peer_sec_binding_valid(const struct peer_sec_binding *);
int peer_sec_binding_encode(const struct peer_sec_binding *, void *, size_t, size_t *);
int peer_sec_lane_encode(const struct peer_sec_lane *, uint8_t out[PEER_SEC_LANE_LEN]);

#endif
