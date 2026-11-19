#ifndef DMESH_PEER_NODE_CARRIER_H
#define DMESH_PEER_NODE_CARRIER_H

#include "peer_pair_transport.h"

/* Native worker-confined raw byte carrier, with no Pod-pair framing or arena
 * headroom. Node control must authenticate the peer and install both IPsec
 * directions before driver.activate(..., hardware_ready=1). Bootstrap rejects
 * pair-mode and incompatible node-H2 peers. This constructor does not grant
 * application authority or publish node/H2 readiness by itself.
 *
 * The existing physical-QP driver contract is reused; prepare_pair is NULL.
 * Failed close retains its handle and every NIC/reader reference. */
struct peer_dpa_runtime;
int peer_node_write_imm_dpa_driver_new(struct ibv_context *, uint8_t port,
    uint32_t gid, uint16_t mtu, uint32_t capacity,
    const struct peer_dpa_runtime *, struct peer_pair_driver *, char *, size_t);

/* Zero-copy DATA from an owner-local registered arena. data may equal region;
 * tx_header is unused. Returns 1 posted, 0 backpressure, -1 failed. The carrier
 * holds the payload until NIC completion or a successful QP destruction fence. */
int peer_node_write_imm_send_payload(void *, const struct peer_carrier_payload *);

#endif
