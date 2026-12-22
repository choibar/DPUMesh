#include "peer_control_protocol.h"

#include <string.h>

#define HEADER_MAGIC     "DMSC"
#define NODE_H2_MARK     "NH2\0"
#define NODE_H2_BINDING  "node-h2-uid/1"
#define NATIVE_MARK      "DMN1"
#define MARK_LEN         4u
#define WORKERS_MAX      16u
#define RDMA_24_BIT_MAX  0xffffffu /* QPN and PSN */
#define SPI_RESERVED_MAX 255u      /* RFC 4303 */

/* ---- Fields: big-endian numbers, 16-bit length before text --------------- */

/* A read or write position. Once a field does not fit, every later one fails
 * too, so callers check is_bad once at the end. */
struct cursor {
    uint8_t *next;
    size_t left;
    bool is_bad;
};

static uint8_t *advance(struct cursor *cursor, size_t length)
{
    if (cursor->is_bad || length > cursor->left) {
        cursor->is_bad = true;
        return NULL;
    }
    uint8_t *field = cursor->next;
    cursor->next += length;
    cursor->left -= length;
    return field;
}

static void put_bytes(struct cursor *cursor, const void *bytes, size_t length)
{
    uint8_t *field = advance(cursor, length);
    if (field)
        memcpy(field, bytes, length);
}

static void get_bytes(struct cursor *cursor, void *bytes, size_t length)
{
    const uint8_t *field = advance(cursor, length);
    if (field)
        memcpy(bytes, field, length);
}

static void put_number(struct cursor *cursor, uint64_t value, unsigned width)
{
    uint8_t *field = advance(cursor, width);
    for (unsigned i = 0; field && i < width; i++)
        field[i] = (uint8_t)(value >> (8 * (width - 1 - i)));
}

static uint64_t get_number(struct cursor *cursor, unsigned width)
{
    const uint8_t *field = advance(cursor, width);
    uint64_t value = 0;
    for (unsigned i = 0; field && i < width; i++)
        value = value << 8 | field[i];
    return value;
}

/* Length of terminated printable text without spaces; 0 when it is not that. */
static size_t text_length(const char *text, size_t size)
{
    size_t length = 0;
    while (length < size && text[length]) {
        if (text[length] < 0x21 || text[length] > 0x7e)
            return 0;
        length++;
    }
    return length < size ? length : 0;
}

#define IS_TEXT(field) (text_length((field), sizeof(field)) != 0)
#define IS_ZERO(field) dmesh_is_zero((field), sizeof(field))

static void put_text(struct cursor *cursor, const char *text, size_t size)
{
    size_t length = text_length(text, size);
    put_number(cursor, length, 2);
    put_bytes(cursor, text, length);
}

static void get_text(struct cursor *cursor, char *text, size_t size)
{
    size_t length = get_number(cursor, 2);
    if (length >= size) {
        cursor->is_bad = true;
        return;
    }
    get_bytes(cursor, text, length);
    text[length] = '\0';
    if (!length || text_length(text, size) != length)
        cursor->is_bad = true;
}

#define PUT_BYTES(cursor, field) put_bytes((cursor), (field), sizeof(field))
#define GET_BYTES(cursor, field) get_bytes((cursor), (field), sizeof(field))
#define PUT_TEXT(cursor, field)  put_text((cursor), (field), sizeof(field))
#define GET_TEXT(cursor, field)  get_text((cursor), (field), sizeof(field))

static bool get_mark(struct cursor *cursor, const char mark[MARK_LEN])
{
    const uint8_t *field = advance(cursor, MARK_LEN);
    return field && !memcmp(field, mark, MARK_LEN);
}

static struct cursor read_from(const void *bytes, size_t length)
{
    return (struct cursor){(uint8_t *)bytes, length, false};
}

static bool is_at_end(const struct cursor *cursor)
{
    return !cursor->is_bad && cursor->left == 0;
}

static int finish_encoding(const struct cursor *cursor, size_t size, size_t *length)
{
    if (cursor->is_bad)
        return -1;
    *length = size - cursor->left;
    return 0;
}

static void put_registration(struct cursor *cursor,
                             const struct dmesh_peer_registration *registration)
{
    PUT_BYTES(cursor, registration->daemon);
    put_number(cursor, registration->slot, 4);
    put_number(cursor, registration->generation, 8);
    PUT_BYTES(cursor, registration->nonce);
}

static void get_registration(struct cursor *cursor,
                             struct dmesh_peer_registration *registration)
{
    GET_BYTES(cursor, registration->daemon);
    registration->slot = (uint32_t)get_number(cursor, 4);
    registration->generation = get_number(cursor, 8);
    GET_BYTES(cursor, registration->nonce);
}

static bool is_mtu_valid(unsigned mtu)
{
    return mtu == 256 || mtu == 512 || mtu == 1024 || mtu == 2048 || mtu == 4096;
}

static bool is_spi_valid(uint32_t spi)
{
    return spi > SPI_RESERVED_MAX;
}

/* ---- Header -------------------------------------------------------------- */

static bool is_header_valid(const struct peer_sec_header *header)
{
    if (header->type < PEER_SEC_HELLO || header->type > PEER_SEC_NODE_LANE_FAILED ||
        header->body_len > PEER_SEC_BODY_MAX || !header->operation)
        return false;

    bool has_session = !IS_ZERO(header->session);
    bool has_association = !IS_ZERO(header->association);
    if (header->type == PEER_SEC_HELLO)
        return !has_session && !has_association && !header->epoch;
    if (header->type == PEER_SEC_PING || header->type == PEER_SEC_PONG)
        return has_session && !has_association && !header->epoch && header->body_len == 16;
    return has_session && has_association && header->epoch;
}

int peer_sec_header_encode(const struct peer_sec_header *header,
                           uint8_t out[PEER_SEC_HEADER_LEN])
{
    if (!is_header_valid(header))
        return -1;

    struct cursor cursor = {out, PEER_SEC_HEADER_LEN, false};
    put_bytes(&cursor, HEADER_MAGIC, MARK_LEN);
    put_number(&cursor, PEER_SEC_VERSION, 2);
    put_number(&cursor, header->type, 2);
    put_number(&cursor, 0, 4); /* flags */
    put_number(&cursor, header->body_len, 4);
    PUT_BYTES(&cursor, header->session);
    put_number(&cursor, header->operation, 8);
    PUT_BYTES(&cursor, header->association);
    put_number(&cursor, header->epoch, 8);
    return is_at_end(&cursor) ? 0 : -1;
}

int peer_sec_header_decode(const void *bytes, size_t length, struct peer_sec_header *out)
{
    memset(out, 0, sizeof(*out));
    if (length < PEER_SEC_HEADER_LEN)
        return 1;

    struct cursor cursor = read_from(bytes, PEER_SEC_HEADER_LEN);
    bool has_magic = get_mark(&cursor, HEADER_MAGIC);
    uint64_t version = get_number(&cursor, 2);
    out->type = (uint16_t)get_number(&cursor, 2);
    uint64_t flags = get_number(&cursor, 4);
    out->body_len = (uint32_t)get_number(&cursor, 4);
    GET_BYTES(&cursor, out->session);
    out->operation = get_number(&cursor, 8);
    GET_BYTES(&cursor, out->association);
    out->epoch = get_number(&cursor, 8);

    if (!has_magic || version != PEER_SEC_VERSION || flags || !is_header_valid(out)) {
        memset(out, 0, sizeof(*out));
        return -1;
    }
    return 0;
}

/* ---- HELLO ---------------------------------------------------------------- */

int peer_sec_hello_valid(const struct peer_sec_hello *hello)
{
    return IS_TEXT(hello->cluster) && IS_TEXT(hello->node) && hello->workers &&
           hello->workers <= WORKERS_MAX && !IS_ZERO(hello->public_key) &&
           !IS_ZERO(hello->boot) && !IS_ZERO(hello->nonce) &&
           (!hello->node_h2_version || hello->node_h2_version == PEER_NODE_H2_VERSION);
}

int peer_sec_hello_encode(const struct peer_sec_hello *hello, void *out, size_t size,
                          size_t *length)
{
    if (!peer_sec_hello_valid(hello))
        return -1;

    struct cursor cursor = {out, size, false};
    PUT_TEXT(&cursor, hello->cluster);
    PUT_TEXT(&cursor, hello->node);
    PUT_BYTES(&cursor, hello->public_key);
    PUT_BYTES(&cursor, hello->boot);
    PUT_BYTES(&cursor, hello->nonce);
    put_number(&cursor, hello->workers, 2);
    put_number(&cursor, PEER_SEC_AES128_GCM, 2);
    if (hello->node_h2_version) {
        put_bytes(&cursor, NODE_H2_MARK, MARK_LEN);
        put_number(&cursor, hello->node_h2_version, 2);
    }
    return finish_encoding(&cursor, size, length);
}

int peer_sec_hello_decode(const void *bytes, size_t length, struct peer_sec_hello *out)
{
    struct cursor cursor = read_from(bytes, length);
    memset(out, 0, sizeof(*out));
    GET_TEXT(&cursor, out->cluster);
    GET_TEXT(&cursor, out->node);
    GET_BYTES(&cursor, out->public_key);
    GET_BYTES(&cursor, out->boot);
    GET_BYTES(&cursor, out->nonce);
    out->workers = (uint16_t)get_number(&cursor, 2);
    uint64_t suite = get_number(&cursor, 2);
    if (cursor.left) {
        bool has_mark = get_mark(&cursor, NODE_H2_MARK);
        out->node_h2_version = (uint16_t)get_number(&cursor, 2);
        if (!has_mark || !out->node_h2_version)
            cursor.is_bad = true;
    }

    if (!is_at_end(&cursor) || suite != PEER_SEC_AES128_GCM || !peer_sec_hello_valid(out)) {
        memset(out, 0, sizeof(*out));
        return -1;
    }
    return 0;
}

/* ---- Association binding --------------------------------------------------- */

static bool has_pod(const struct peer_sec_endpoint *endpoint)
{
    return IS_TEXT(endpoint->pod) && !IS_ZERO(endpoint->daemon) &&
           endpoint->channel_generation && !IS_ZERO(endpoint->registration_nonce);
}

static bool has_no_pod(const struct peer_sec_endpoint *endpoint)
{
    return IS_ZERO(endpoint->pod) && IS_ZERO(endpoint->daemon) && !endpoint->channel_slot &&
           !endpoint->channel_generation && IS_ZERO(endpoint->registration_nonce);
}

/* A binding names two Pods, or with node_h2_version two nodes and their pool. */
int peer_sec_binding_valid(const struct peer_sec_binding *binding)
{
    const struct peer_sec_endpoint *endpoint = binding->endpoint;
    bool is_node_pool = binding->node_h2_version != 0;
    if (!IS_TEXT(binding->cluster) || IS_ZERO(binding->session) ||
        IS_ZERO(binding->association) || !binding->epoch || !is_spi_valid(binding->spi[0]) ||
        !is_spi_valid(binding->spi[1]))
        return 0;
    for (unsigned i = 0; i < 2; i++)
        if (!IS_TEXT(endpoint[i].node) || IS_ZERO(endpoint[i].public_key) ||
            IS_ZERO(endpoint[i].boot) ||
            !(is_node_pool ? has_no_pod(&endpoint[i]) : has_pod(&endpoint[i])))
            return 0;
    if (strcmp(endpoint[0].node, endpoint[1].node) >= 0)
        return 0;

    if (is_node_pool)
        return binding->node_h2_version == PEER_NODE_H2_VERSION && binding->workers &&
               binding->workers <= WORKERS_MAX &&
               binding->request_source <= (PEER_NODE_BIDIRECTIONAL | 1u) &&
               binding->pool_revision;
    return !binding->workers && !binding->pool_revision && !binding->request_source &&
           strcmp(endpoint[0].pod, endpoint[1].pod);
}

int peer_sec_binding_encode(const struct peer_sec_binding *binding, void *out, size_t size,
                            size_t *length)
{
    if (!peer_sec_binding_valid(binding))
        return -1;

    struct cursor cursor = {out, size, false};
    bool is_node_pool = binding->node_h2_version != 0;
    put_number(&cursor, is_node_pool ? 3 : 2, 2); /* binding format */
    put_number(&cursor, PEER_SEC_AES128_GCM, 2);
    PUT_TEXT(&cursor, binding->cluster);
    if (is_node_pool) {
        put_bytes(&cursor, NODE_H2_BINDING, strlen(NODE_H2_BINDING));
        put_number(&cursor, binding->pool_revision, 8);
        put_number(&cursor, binding->workers, 2);
        put_number(&cursor, binding->request_source, 2);
    }
    for (unsigned i = 0; i < 2; i++) {
        const struct peer_sec_endpoint *endpoint = &binding->endpoint[i];
        PUT_TEXT(&cursor, endpoint->node);
        PUT_BYTES(&cursor, endpoint->public_key);
        PUT_BYTES(&cursor, endpoint->boot);
        if (is_node_pool)
            continue;
        PUT_TEXT(&cursor, endpoint->pod);
        PUT_BYTES(&cursor, endpoint->daemon);
        put_number(&cursor, endpoint->channel_slot, 4);
        put_number(&cursor, endpoint->channel_generation, 8);
        PUT_BYTES(&cursor, endpoint->registration_nonce);
    }
    PUT_BYTES(&cursor, binding->session);
    PUT_BYTES(&cursor, binding->association);
    put_number(&cursor, binding->epoch, 8);
    put_number(&cursor, binding->spi[0], 4);
    put_number(&cursor, binding->spi[1], 4);
    return finish_encoding(&cursor, size, length);
}

/* ---- Lanes ---------------------------------------------------------------- */

static bool is_qp_end_valid(uint32_t qpn, uint32_t psn, const uint8_t gid[16])
{
    return qpn && qpn <= RDMA_24_BIT_MAX && psn <= RDMA_24_BIT_MAX && !dmesh_is_zero(gid, 16);
}

int peer_sec_lane_encode(const struct peer_sec_lane *lane, uint8_t out[PEER_SEC_LANE_LEN])
{
    if (!lane->id || !lane->generation || !is_mtu_valid(lane->mtu))
        return -1;

    struct cursor cursor = {out, PEER_SEC_LANE_LEN, false};
    put_number(&cursor, lane->id, 8);
    put_number(&cursor, lane->generation, 8);
    for (unsigned i = 0; i < 2; i++) {
        if (lane->worker[i] >= WORKERS_MAX ||
            !is_qp_end_valid(lane->qpn[i], lane->psn[i], lane->gid[i]))
            return -1;
        put_number(&cursor, lane->worker[i], 2);
        put_number(&cursor, lane->qpn[i], 3);
        put_number(&cursor, lane->psn[i], 3);
        PUT_BYTES(&cursor, lane->gid[i]);
    }
    put_number(&cursor, lane->mtu, 2);
    return is_at_end(&cursor) ? 0 : -1;
}

/* Lane ids ascend strictly from above zero. */
static bool is_next_lane(uint64_t previous_id, uint64_t id, uint64_t generation)
{
    return id > previous_id && generation;
}

/* ---- PROPOSE --------------------------------------------------------------- */

/* Every lane has its own worker on both ends. */
static bool are_lane_maps_valid(const struct peer_sec_lane_map *lanes, unsigned count)
{
    for (unsigned i = 0; i < count; i++) {
        if (!is_next_lane(i ? lanes[i - 1].id : 0, lanes[i].id, lanes[i].generation) ||
            lanes[i].worker[0] >= WORKERS_MAX || lanes[i].worker[1] >= WORKERS_MAX)
            return false;
        for (unsigned j = 0; j < i; j++)
            if (lanes[i].worker[0] == lanes[j].worker[0] ||
                lanes[i].worker[1] == lanes[j].worker[1])
                return false;
    }
    return true;
}

static bool is_propose_valid(const struct peer_sec_propose *propose)
{
    return IS_TEXT(propose->cluster) && IS_TEXT(propose->source_pod) &&
           IS_TEXT(propose->target_pod) && strcmp(propose->source_pod, propose->target_pod) &&
           dmesh_peer_registration_valid(&propose->source) && !IS_ZERO(propose->association) &&
           is_spi_valid(propose->rx_spi) && propose->incarnation && IS_TEXT(propose->service) &&
           propose->port && is_mtu_valid(propose->mtu) && propose->lane_count &&
           propose->lane_count <= PEER_SEC_LANES_MAX &&
           are_lane_maps_valid(propose->lane, propose->lane_count);
}

int peer_sec_propose_encode(const struct peer_sec_propose *propose, void *out, size_t size,
                            size_t *length)
{
    if (!is_propose_valid(propose))
        return -1;

    struct cursor cursor = {out, size, false};
    put_number(&cursor, PEER_SEC_VERSION, 2);
    PUT_TEXT(&cursor, propose->cluster);
    PUT_TEXT(&cursor, propose->source_pod);
    PUT_TEXT(&cursor, propose->target_pod);
    put_registration(&cursor, &propose->source);
    PUT_BYTES(&cursor, propose->association);
    put_number(&cursor, propose->rx_spi, 4);
    put_number(&cursor, propose->incarnation, 4);
    PUT_TEXT(&cursor, propose->service);
    put_number(&cursor, propose->port, 2);
    put_number(&cursor, propose->mtu, 2);
    put_number(&cursor, propose->lane_count, 2);
    for (unsigned i = 0; i < propose->lane_count; i++) {
        put_number(&cursor, propose->lane[i].id, 8);
        put_number(&cursor, propose->lane[i].generation, 8);
        put_number(&cursor, propose->lane[i].worker[0], 2);
        put_number(&cursor, propose->lane[i].worker[1], 2);
    }
    return finish_encoding(&cursor, size, length);
}

int peer_sec_propose_decode(const void *bytes, size_t length, struct peer_sec_propose *out)
{
    struct cursor cursor = read_from(bytes, length);
    memset(out, 0, sizeof(*out));
    uint64_t version = get_number(&cursor, 2);
    GET_TEXT(&cursor, out->cluster);
    GET_TEXT(&cursor, out->source_pod);
    GET_TEXT(&cursor, out->target_pod);
    get_registration(&cursor, &out->source);
    GET_BYTES(&cursor, out->association);
    out->rx_spi = (uint32_t)get_number(&cursor, 4);
    out->incarnation = (uint32_t)get_number(&cursor, 4);
    GET_TEXT(&cursor, out->service);
    out->port = (uint16_t)get_number(&cursor, 2);
    out->mtu = (uint16_t)get_number(&cursor, 2);
    out->lane_count = (uint16_t)get_number(&cursor, 2);
    for (unsigned i = 0; i < out->lane_count && i < PEER_SEC_LANES_MAX; i++) {
        out->lane[i].id = get_number(&cursor, 8);
        out->lane[i].generation = get_number(&cursor, 8);
        out->lane[i].worker[0] = (uint16_t)get_number(&cursor, 2);
        out->lane[i].worker[1] = (uint16_t)get_number(&cursor, 2);
    }

    if (!is_at_end(&cursor) || version != PEER_SEC_VERSION || !is_propose_valid(out)) {
        memset(out, 0, sizeof(*out));
        return -1;
    }
    return 0;
}

/* ---- ACCEPT and LANE_PARAMS ------------------------------------------------- */

static bool are_lane_params_valid(const struct peer_sec_lane_params *params, bool accept)
{
    if (IS_ZERO(params->association) || !is_mtu_valid(params->mtu) || !params->lane_count ||
        params->lane_count > PEER_ASSOC_LANES_MAX)
        return false;
    if (accept) {
        if (!is_spi_valid(params->rx_spi) ||
            !dmesh_peer_registration_valid(&params->registration))
            return false;
    } else if (params->rx_spi ||
               !dmesh_is_zero(&params->registration, sizeof(params->registration))) {
        return false;
    }

    for (unsigned i = 0; i < params->lane_count; i++) {
        const struct peer_sec_half_lane *lane = &params->lane[i];
        if (!is_next_lane(i ? params->lane[i - 1].id : 0, lane->id, lane->generation) ||
            !is_qp_end_valid(lane->qpn, lane->psn, lane->gid) ||
            lane->native.bytes > PEER_NATIVE_SETUP_MAX)
            return false;
    }
    return true;
}

static bool has_native_setup(const struct peer_sec_lane_params *params)
{
    for (unsigned i = 0; i < params->lane_count; i++)
        if (params->lane[i].native.bytes)
            return true;
    return false;
}

int peer_sec_lane_params_encode(const struct peer_sec_lane_params *params, int accept,
                                void *out, size_t size, size_t *length)
{
    if (!are_lane_params_valid(params, accept))
        return -1;

    struct cursor cursor = {out, size, false};
    put_number(&cursor, PEER_SEC_VERSION, 2);
    put_number(&cursor, accept ? 1 : 0, 2);
    PUT_BYTES(&cursor, params->association);
    if (accept) {
        put_number(&cursor, params->rx_spi, 4);
        put_registration(&cursor, &params->registration);
    }
    put_number(&cursor, params->mtu, 2);
    put_number(&cursor, params->lane_count, 2);
    for (unsigned i = 0; i < params->lane_count; i++) {
        const struct peer_sec_half_lane *lane = &params->lane[i];
        put_number(&cursor, lane->id, 8);
        put_number(&cursor, lane->generation, 8);
        put_number(&cursor, lane->qpn, 3);
        put_number(&cursor, lane->psn, 3);
        PUT_BYTES(&cursor, lane->gid);
    }

    /* Present only when a lane has a native export. */
    if (has_native_setup(params)) {
        put_bytes(&cursor, NATIVE_MARK, MARK_LEN);
        for (unsigned i = 0; i < params->lane_count; i++) {
            put_number(&cursor, params->lane[i].native.bytes, 2);
            put_bytes(&cursor, params->lane[i].native.data, params->lane[i].native.bytes);
        }
    }
    return finish_encoding(&cursor, size, length);
}

static bool get_native_setups(struct cursor *cursor, struct peer_sec_lane_params *params)
{
    if (!get_mark(cursor, NATIVE_MARK))
        return false;
    for (unsigned i = 0; i < params->lane_count; i++) {
        struct peer_native_setup *native = &params->lane[i].native;
        native->bytes = (uint16_t)get_number(cursor, 2);
        if (native->bytes > PEER_NATIVE_SETUP_MAX)
            return false;
        get_bytes(cursor, native->data, native->bytes);
    }
    return has_native_setup(params); /* else it must be absent: one encoding */
}

static bool decode_lane_params(struct cursor *cursor, bool accept,
                               struct peer_sec_lane_params *out)
{
    uint64_t version = get_number(cursor, 2), layout = get_number(cursor, 2);
    GET_BYTES(cursor, out->association);
    if (accept) {
        out->rx_spi = (uint32_t)get_number(cursor, 4);
        get_registration(cursor, &out->registration);
    }
    out->mtu = (uint16_t)get_number(cursor, 2);
    out->lane_count = (uint16_t)get_number(cursor, 2);
    if (out->lane_count > PEER_ASSOC_LANES_MAX)
        return false;
    for (unsigned i = 0; i < out->lane_count; i++) {
        struct peer_sec_half_lane *lane = &out->lane[i];
        lane->id = get_number(cursor, 8);
        lane->generation = get_number(cursor, 8);
        lane->qpn = (uint32_t)get_number(cursor, 3);
        lane->psn = (uint32_t)get_number(cursor, 3);
        GET_BYTES(cursor, lane->gid);
    }
    if (cursor->left && !get_native_setups(cursor, out))
        return false;
    return is_at_end(cursor) && version == PEER_SEC_VERSION && layout == (accept ? 1 : 0) &&
           are_lane_params_valid(out, accept);
}

int peer_sec_lane_params_decode(const void *bytes, size_t length, int accept,
                                struct peer_sec_lane_params *out)
{
    struct cursor cursor = read_from(bytes, length);
    memset(out, 0, sizeof(*out));
    if (!decode_lane_params(&cursor, accept, out)) {
        memset(out, 0, sizeof(*out));
        return -1;
    }
    return 0;
}

/* ---- REKEY, COMMIT and ERROR ------------------------------------------------- */

/* At least one direction gets a new SPI; zero leaves the other as it is. */
static bool are_rekey_spis_valid(const uint32_t spi[2])
{
    return (spi[0] || spi[1]) && (!spi[0] || is_spi_valid(spi[0])) &&
           (!spi[1] || is_spi_valid(spi[1]));
}

int peer_sec_rekey_encode(const uint32_t spi[2], uint8_t out[PEER_SEC_REKEY_LEN])
{
    if (!are_rekey_spis_valid(spi))
        return -1;

    struct cursor cursor = {out, PEER_SEC_REKEY_LEN, false};
    put_number(&cursor, PEER_SEC_VERSION, 2);
    put_number(&cursor, spi[0], 4);
    put_number(&cursor, spi[1], 4);
    return is_at_end(&cursor) ? 0 : -1;
}

int peer_sec_rekey_decode(const void *bytes, size_t length, uint32_t spi[2])
{
    struct cursor cursor = read_from(bytes, length);
    uint64_t version = get_number(&cursor, 2);
    spi[0] = (uint32_t)get_number(&cursor, 4);
    spi[1] = (uint32_t)get_number(&cursor, 4);
    if (!is_at_end(&cursor) || version != PEER_SEC_VERSION || !are_rekey_spis_valid(spi)) {
        spi[0] = spi[1] = 0;
        return -1;
    }
    return 0;
}

int peer_sec_error_encode(uint16_t code, uint8_t out[PEER_SEC_ERROR_LEN])
{
    if (code < PEER_SEC_ERR_REFUSED || code > PEER_SEC_ERR_MISMATCH)
        return -1;

    struct cursor cursor = {out, PEER_SEC_ERROR_LEN, false};
    put_number(&cursor, PEER_SEC_VERSION, 2);
    put_number(&cursor, code, 2);
    return is_at_end(&cursor) ? 0 : -1;
}

int peer_sec_error_decode(const void *bytes, size_t length, uint16_t *code)
{
    struct cursor cursor = read_from(bytes, length);
    uint64_t version = get_number(&cursor, 2);
    *code = (uint16_t)get_number(&cursor, 2);
    if (!is_at_end(&cursor) || version != PEER_SEC_VERSION || *code < PEER_SEC_ERR_REFUSED ||
        *code > PEER_SEC_ERR_MISMATCH) {
        *code = 0;
        return -1;
    }
    return 0;
}
