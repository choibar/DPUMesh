#ifndef DMESH_PEER_CONTROL_PROTOCOL_H
#define DMESH_PEER_CONTROL_PROTOCOL_H

#include <stddef.h>
#include <stdint.h>
#include "peer_config.h"
#include "peer_identity.h"
#include "peer_write_protocol.h"

/* DPU-to-DPU control messages: their formats, codecs and structural checks.
 * The binding and lane encodings are also the canonical inputs of key
 * derivation and of the lane grant. Session progress is in
 * peer_control_session; association life cycle and key derivation are in
 * peer_association.
 *
 * The version covers these formats and what the ends rely on each other to do:
 * the dmesh4/1 connection frames with their two-sided retirement, the worker
 * load snapshots, and isolating a failed node-H2 lane without revoking its
 * association. A peer of another version is refused at HELLO, before any QP
 * exists. */
#define PEER_SEC_VERSION     5u
#define PEER_SEC_HEADER_LEN  64u
#define PEER_SEC_BODY_MAX    32768u /* 32 complete native QP exports */
#define PEER_SEC_FRAME_MAX   (PEER_SEC_HEADER_LEN + PEER_SEC_BODY_MAX)
#define PEER_SEC_NAME_MAX    254u
#define PEER_SEC_UID_MAX     128u
#define PEER_SEC_CLUSTER_MAX 128u
#define PEER_SEC_AES128_GCM  1u
#define PEER_SEC_LANES_MAX   16u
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
    uint16_t node_h2_version; /* zero: pair mode; else PEER_NODE_H2_VERSION */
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

/* Encoders return 0 and set *length, or -1 when the value is invalid or does
 * not fit. Decoders return 0 only for a complete, valid message of this version
 * without trailing bytes, and -1 otherwise; the output is then zero. */

int peer_sec_header_encode(const struct peer_sec_header *, uint8_t out[PEER_SEC_HEADER_LEN]);
/* 1 when fewer than PEER_SEC_HEADER_LEN bytes are there. The lengths in a valid
 * header are within bounds; bytes after it belong to the body. */
int peer_sec_header_decode(const void *bytes, size_t length, struct peer_sec_header *);

int peer_sec_hello_valid(const struct peer_sec_hello *);
int peer_sec_hello_encode(const struct peer_sec_hello *, void *out, size_t size,
                          size_t *length);
int peer_sec_hello_decode(const void *bytes, size_t length, struct peer_sec_hello *);

int peer_sec_binding_valid(const struct peer_sec_binding *);
int peer_sec_binding_encode(const struct peer_sec_binding *, void *out, size_t size,
                            size_t *length);

#define PEER_SEC_LANE_LEN 66u
int peer_sec_lane_encode(const struct peer_sec_lane *, uint8_t out[PEER_SEC_LANE_LEN]);

int peer_sec_propose_encode(const struct peer_sec_propose *, void *out, size_t size,
                            size_t *length);
int peer_sec_propose_decode(const void *bytes, size_t length, struct peer_sec_propose *);

/* `accept` selects the ACCEPT layout: rx_spi and registration are present. */
int peer_sec_lane_params_encode(const struct peer_sec_lane_params *, int accept, void *out,
                                size_t size, size_t *length);
int peer_sec_lane_params_decode(const void *bytes, size_t length, int accept,
                                struct peer_sec_lane_params *);

#define PEER_SEC_REKEY_LEN 10u
int peer_sec_rekey_encode(const uint32_t spi[2], uint8_t out[PEER_SEC_REKEY_LEN]);
int peer_sec_rekey_decode(const void *bytes, size_t length, uint32_t spi[2]);

#define PEER_SEC_ERROR_LEN 4u
int peer_sec_error_encode(uint16_t code, uint8_t out[PEER_SEC_ERROR_LEN]);
int peer_sec_error_decode(const void *bytes, size_t length, uint16_t *code);

#endif
