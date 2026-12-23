#ifndef DMESH_SESSION_PROTOCOL_H
#define DMESH_SESSION_PROTOCOL_H

/*
 * The control messages of a session, over its Comch connection. A message is a
 * 24-byte little-endian header and up to 2048 bytes of payload. None of them is
 * on the data path: descriptors, data and wake-ups go through the memory of
 * shared_memory.h.
 */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "shared_memory.h"

#define DMESH_SESSION_MAGIC              UINT32_C(0x444d5348)
#define DMESH_SESSION_VERSION            10u
#define DMESH_SESSION_HEADER_SIZE        24u
#define DMESH_SESSION_MAX_PAYLOAD        2048u
#define DMESH_SESSION_MAX_FRAME          (DMESH_SESSION_HEADER_SIZE + DMESH_SESSION_MAX_PAYLOAD)
#define DMESH_SESSION_MAX_WORKERS        128u
#define DMESH_SESSION_NONCE_SIZE         32u
#define DMESH_SESSION_REG_ASSERTION_SIZE 1469u /* struct dmesh_registration_assertion_msg */
#define DMESH_SESSION_EXPORT_MAX         512u  /* one region's PCI export descriptor */

/* H = host, D = DPU. The numbers are the wire's; 5, 14, 15 and 21 are retired. */
enum dmesh_session_message_type {
    /* Session set-up: H HELLO, D HELLO_ACK, H TAILS. When the DPU requires
     * registration, D REG_CHALLENGE (a nonce) and H REG_ASSERTION (the Pod's
     * identity, sealed for that nonce) come before HELLO_ACK. */
    DMESH_SESSION_HELLO = 1,
    DMESH_SESSION_HELLO_ACK = 2,
    DMESH_SESSION_REG_CHALLENGE = 24,
    DMESH_SESSION_REG_ASSERTION = 25,
    DMESH_SESSION_TAILS = 23, /* the session page's export descriptor */
    /* H: keeps an idle session honest. A Comch client gets no event when its
     * server's process exits; only a failing send tells. */
    DMESH_SESSION_PING = 16,

    /* A flow: H OPEN (struct dmesh_open_message), D READY or ERROR, H CLOSE,
     * D CLOSED once no DMA of the flow is left. SHUTDOWN ends the host's
     * sending half: its u64 counts the descriptors posted on the flow's ring,
     * and the proxy reads end of stream after all of them. */
    DMESH_SESSION_OPEN = 3,
    DMESH_SESSION_READY = 4,
    DMESH_SESSION_CLOSE = 6,
    DMESH_SESSION_CLOSED = 7,
    DMESH_SESSION_ERROR = 8,
    DMESH_SESSION_SHUTDOWN = 22,

    /* A server: H LISTEN (u32 ip, u32 port), D LISTEN_ACK. When a worker needs
     * a connection to it, D BACKEND_REQUEST (u32 worker), and H answers with
     * BACKEND_OPEN (u32 worker, u32 token, then as OPEN) or BACKEND_REJECT (u32
     * worker). The request's token travels as the generation. */
    DMESH_SESSION_LISTEN = 9,
    DMESH_SESSION_LISTEN_ACK = 10,
    DMESH_SESSION_BACKEND_REQUEST = 11,
    DMESH_SESSION_BACKEND_OPEN = 12,
    DMESH_SESSION_BACKEND_REJECT = 13,

    /* Moving a client flow to another worker: D PREPARE on the flow asks for a
     * second connection to its destination, H SPARE_READY on that connection
     * says it can take over. */
    DMESH_SESSION_PREPARE = 17,
    DMESH_SESSION_SPARE_READY = 18,

    /* Spreading a destination over workers: D SCALE (u32 count, u32 token) on
     * a client flow asks each client of its destination to keep count
     * connections, H SCALE_ACK (u32 token, u32 clients that took it). */
    DMESH_SESSION_SCALE = 19,
    DMESH_SESSION_SCALE_ACK = 20,
};

struct dmesh_session_header {
    uint32_t magic;
    uint16_t version;
    uint16_t type;
    uint32_t payload_len;
    uint32_t flow_id;
    uint32_t generation; /* tells a flow id's successive flows apart */
    int32_t status;      /* 0 or a positive errno */
};

/* Which side of the proxy a flow is on. CLIENT: the proxy serves it, as it
 * would an intercepted outbound connection. BACKEND: the proxy connects through
 * it to the service the host process provides. */
#define DMESH_FLOW_BACKEND 1u
#define DMESH_FLOW_CLIENT  2u

/* What a TCP connection's headers and the original destination would tell the
 * proxy. Addresses in network byte order, ports in host byte order. */
struct dmesh_flow_identity {
    uint32_t src_ip;
    uint32_t dst_ip; /* BACKEND: the service this host provides */
    uint16_t src_port;
    uint16_t dst_port;
    uint32_t mode; /* DMESH_FLOW_CLIENT or DMESH_FLOW_BACKEND */
    char src_workload[64];
};

/* OPEN's payload: the flow and its three memory regions. Each region is a host
 * address range inside memory exported by the descriptor of the same name. */
#define DMESH_OPEN_MESSAGE_TYPE 1u
struct dmesh_open_message {
    uint32_t type; /* DMESH_OPEN_MESSAGE_TYPE */
    struct dmesh_flow_identity flow;
    uint64_t ring_address; /* struct dmesh_forward_ring */
    uint64_t ring_bytes;
    uint64_t ring_export_bytes;
    uint64_t send_address; /* the session's send memory */
    uint64_t window_address;
    uint64_t send_bytes;
    uint64_t window_bytes;
    uint64_t send_export_bytes;
    uint64_t window_export_bytes;
    uint8_t ring_export[DMESH_SESSION_EXPORT_MAX];
    uint8_t send_export[DMESH_SESSION_EXPORT_MAX];
    uint8_t window_export[DMESH_SESSION_EXPORT_MAX];
};
_Static_assert(sizeof(struct dmesh_open_message) == 1696 &&
                   sizeof(struct dmesh_open_message) + 8 <= DMESH_SESSION_MAX_PAYLOAD,
               "OPEN and BACKEND_OPEN payloads");

static inline uint32_t dmesh_session_get_u32(const uint8_t *bytes)
{
    return (uint32_t)bytes[0] | (uint32_t)bytes[1] << 8 | (uint32_t)bytes[2] << 16 |
           (uint32_t)bytes[3] << 24;
}

static inline void dmesh_session_put_u32(uint8_t *bytes, uint32_t value)
{
    for (int i = 0; i < 4; ++i)
        bytes[i] = (uint8_t)(value >> (8 * i));
}

static inline uint64_t dmesh_session_get_u64(const uint8_t *bytes)
{
    return (uint64_t)dmesh_session_get_u32(bytes) | (uint64_t)dmesh_session_get_u32(bytes + 4)
                                                        << 32;
}

static inline void dmesh_session_put_u64(uint8_t *bytes, uint64_t value)
{
    dmesh_session_put_u32(bytes, (uint32_t)value);
    dmesh_session_put_u32(bytes + 4, (uint32_t)(value >> 32));
}

/* Whether the header's fields fit its message type. */
static inline bool dmesh_session_header_valid(const struct dmesh_session_header *header)
{
    const uint32_t length = header->payload_len;
    const bool ok = header->status == 0;
    const bool on_session = header->flow_id == 0 && header->generation == 0;
    const bool on_listener = header->flow_id == 0 && header->generation != 0;
    const bool on_flow =
        header->flow_id != 0 && header->flow_id <= DMESH_MAX_FLOWS && header->generation != 0;

    if (header->magic != DMESH_SESSION_MAGIC || header->version != DMESH_SESSION_VERSION ||
        length > DMESH_SESSION_MAX_PAYLOAD || header->status < 0)
        return false;
    switch (header->type) {
    case DMESH_SESSION_HELLO:
    case DMESH_SESSION_PING:
        return on_session && length == 0 && ok;
    case DMESH_SESSION_HELLO_ACK:
        return on_session && length == 0;
    case DMESH_SESSION_REG_CHALLENGE:
        return on_session && length == DMESH_SESSION_NONCE_SIZE && ok;
    case DMESH_SESSION_REG_ASSERTION:
        return on_session && length == DMESH_SESSION_REG_ASSERTION_SIZE && ok;
    case DMESH_SESSION_TAILS:
        return on_session && length != 0 && length <= DMESH_SESSION_EXPORT_MAX && ok;
    case DMESH_SESSION_LISTEN:
        return on_listener && header->generation == 1 && length == 8 && ok;
    case DMESH_SESSION_LISTEN_ACK:
        return on_listener && header->generation == 1 && length == 0;
    case DMESH_SESSION_BACKEND_REQUEST:
        return on_listener && length == 4 && ok;
    case DMESH_SESSION_BACKEND_REJECT:
        return on_listener && length == 4 && !ok;
    case DMESH_SESSION_OPEN:
    case DMESH_SESSION_BACKEND_OPEN:
        return on_flow && length != 0 && ok;
    case DMESH_SESSION_READY:
    case DMESH_SESSION_CLOSE:
    case DMESH_SESSION_PREPARE:
    case DMESH_SESSION_SPARE_READY:
        return on_flow && length == 0 && ok;
    case DMESH_SESSION_SHUTDOWN:
    case DMESH_SESSION_SCALE:
    case DMESH_SESSION_SCALE_ACK:
        return on_flow && length == 8 && ok;
    case DMESH_SESSION_CLOSED:
        return on_flow && length == 0;
    case DMESH_SESSION_ERROR:
        return on_flow && length == 0 && !ok;
    default:
        return false;
    }
}

/* Checks and decodes a received frame. The payload stays in the frame, which
 * need not be aligned: copy it before reading it as a structure. Returns 0, or
 * -1 for a frame no peer of this version sends. */
static inline int dmesh_session_decode(const void *data, size_t len,
                                       struct dmesh_session_header *header,
                                       const uint8_t **payload)
{
    const uint8_t *frame = (const uint8_t *)data;
    struct dmesh_session_header decoded;

    if (!frame || !header || !payload || len < DMESH_SESSION_HEADER_SIZE)
        return -1;
    decoded.magic = dmesh_session_get_u32(frame);
    decoded.version = (uint16_t)dmesh_session_get_u32(frame + 4);
    decoded.type = (uint16_t)(dmesh_session_get_u32(frame + 4) >> 16);
    decoded.payload_len = dmesh_session_get_u32(frame + 8);
    decoded.flow_id = dmesh_session_get_u32(frame + 12);
    decoded.generation = dmesh_session_get_u32(frame + 16);
    decoded.status = (int32_t)dmesh_session_get_u32(frame + 20);
    if (!dmesh_session_header_valid(&decoded) ||
        len != DMESH_SESSION_HEADER_SIZE + decoded.payload_len)
        return -1;
    *header = decoded;
    *payload = frame + DMESH_SESSION_HEADER_SIZE;
    return 0;
}

/* Writes a frame; returns its length, or 0 when it is not a valid message or
 * does not fit. */
static inline size_t dmesh_session_encode(void *output, size_t capacity, uint16_t type,
                                          uint32_t flow_id, uint32_t generation, int32_t status,
                                          const void *payload, size_t payload_len)
{
    uint8_t *frame = (uint8_t *)output;

    if (!frame || payload_len > DMESH_SESSION_MAX_PAYLOAD || (payload_len != 0 && !payload) ||
        capacity < DMESH_SESSION_HEADER_SIZE + payload_len)
        return 0;
    struct dmesh_session_header header = {DMESH_SESSION_MAGIC,
                                          DMESH_SESSION_VERSION,
                                          type,
                                          (uint32_t)payload_len,
                                          flow_id,
                                          generation,
                                          status};
    if (!dmesh_session_header_valid(&header))
        return 0;
    dmesh_session_put_u32(frame, header.magic);
    dmesh_session_put_u32(frame + 4, (uint32_t)header.version | (uint32_t)header.type << 16);
    dmesh_session_put_u32(frame + 8, header.payload_len);
    dmesh_session_put_u32(frame + 12, header.flow_id);
    dmesh_session_put_u32(frame + 16, header.generation);
    dmesh_session_put_u32(frame + 20, (uint32_t)header.status);
    if (payload_len != 0)
        memcpy(frame + DMESH_SESSION_HEADER_SIZE, payload, payload_len);
    return DMESH_SESSION_HEADER_SIZE + payload_len;
}

#endif
