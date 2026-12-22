#include "peer_topology.h"
#include "peer_identity.h"

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include <openssl/crypto.h>
#include <openssl/evp.h>

#define ED25519_KEY_BYTES       32u
#define ED25519_SIGNATURE_BYTES 64u
#define KEY_ID_MAX              32u /* with its terminator */
#define NODE_POOL_WORKERS_MAX   16u

/* A slice of the document; not NUL-terminated. */
struct span {
    const char *text;
    size_t length;
};

const char *dmesh_topology_result_name(enum dmesh_topology_result result)
{
    switch (result) {
    case DMESH_TOPOLOGY_ADOPTED:
        return "adopted";
    case DMESH_TOPOLOGY_SAME_VERSION:
        return "unchanged";
    case DMESH_TOPOLOGY_UNREADABLE:
        return "unreadable";
    case DMESH_TOPOLOGY_MALFORMED:
        return "malformed";
    case DMESH_TOPOLOGY_ROLLBACK:
        return "rollback";
    case DMESH_TOPOLOGY_OVERFLOW:
        return "overflow";
    case DMESH_TOPOLOGY_UNSIGNED:
        return "unsigned";
    case DMESH_TOPOLOGY_BAD_KEY_ID:
        return "bad-key-id";
    case DMESH_TOPOLOGY_BAD_SIG:
        return "bad-sig";
    }
    return "unknown";
}

/* ---- Signature ----------------------------------------------------------- */

static int hex_digit(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

static bool parse_hex(const char *text, size_t length, uint8_t *out, size_t out_size)
{
    if (length != 2 * out_size)
        return false;
    for (size_t i = 0; i < out_size; i++) {
        int high = hex_digit(text[2 * i]), low = hex_digit(text[2 * i + 1]);
        if (high < 0 || low < 0)
            return false;
        out[i] = (uint8_t)(high << 4 | low);
    }
    return true;
}

/* The key file holds 32 raw bytes, or 64 hexadecimal digits and an optional
 * newline. It must belong to this process's user with mode 0600 or 0400. */
static bool load_public_key(const char *path, uint8_t key[ED25519_KEY_BYTES])
{
    int fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return false;

    struct stat status;
    char content[2 * ED25519_KEY_BYTES + 2]; /* a longer file fills it */
    ssize_t length = -1;
    if (fstat(fd, &status) == 0 && S_ISREG(status.st_mode) && status.st_uid == geteuid() &&
        ((status.st_mode & 07777) == 0600 || (status.st_mode & 07777) == 0400))
        length = read(fd, content, sizeof(content));
    close(fd);

    if (length == ED25519_KEY_BYTES) {
        memcpy(key, content, ED25519_KEY_BYTES);
    } else {
        if (length == 2 * ED25519_KEY_BYTES + 1 && content[length - 1] == '\n')
            length--;
        if (length < 0 || !parse_hex(content, (size_t)length, key, ED25519_KEY_BYTES))
            return false;
    }
    return !dmesh_is_zero(key, ED25519_KEY_BYTES);
}

/* The id names a file, so it holds no separator and does not start with a dot. */
static bool copy_key_id(struct span id, char out[KEY_ID_MAX])
{
    if (id.length == 0 || id.length >= KEY_ID_MAX || id.text[0] == '.')
        return false;
    for (size_t i = 0; i < id.length; i++) {
        char c = id.text[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '-' || c == '_' || c == '.'))
            return false;
    }
    memcpy(out, id.text, id.length);
    out[id.length] = '\0';
    return true;
}

static bool is_signed_by(const uint8_t public_key[ED25519_KEY_BYTES],
                         const uint8_t signature[ED25519_SIGNATURE_BYTES], const char *message,
                         size_t length)
{
    EVP_PKEY *key =
        EVP_PKEY_new_raw_public_key(EVP_PKEY_ED25519, NULL, public_key, ED25519_KEY_BYTES);
    EVP_MD_CTX *context = EVP_MD_CTX_new();
    bool is_valid = key && context &&
                    EVP_DigestVerifyInit(context, NULL, NULL, NULL, key) == 1 &&
                    EVP_DigestVerify(context, signature, ED25519_SIGNATURE_BYTES,
                                     (const unsigned char *)message, length) == 1;
    EVP_MD_CTX_free(context);
    EVP_PKEY_free(key);
    return is_valid;
}

enum dmesh_topology_result dmesh_topology_verify(const char *document, size_t length,
                                                 const char *key_dir, size_t *signed_length)
{
    static const char PREFIX[] = "signature=";
    size_t end = length && document[length - 1] == '\n' ? length - 1 : length;
    size_t line = end;
    while (line && document[line - 1] != '\n')
        line--;
    if (line == 0 || end - line < strlen(PREFIX) ||
        memcmp(document + line, PREFIX, strlen(PREFIX)))
        return DMESH_TOPOLOGY_UNSIGNED;

    struct span key_id = {document + line + strlen(PREFIX), 0};
    const char *comma = memchr(key_id.text, ',', (size_t)(document + end - key_id.text));
    if (!comma)
        return DMESH_TOPOLOGY_UNSIGNED;
    key_id.length = (size_t)(comma - key_id.text);

    char key_name[KEY_ID_MAX];
    if (!copy_key_id(key_id, key_name))
        return DMESH_TOPOLOGY_BAD_KEY_ID;

    uint8_t signature[ED25519_SIGNATURE_BYTES];
    const char *hex = comma + 1;
    if (!parse_hex(hex, (size_t)(document + end - hex), signature, sizeof(signature)))
        return DMESH_TOPOLOGY_UNSIGNED;

    char path[4096];
    uint8_t public_key[ED25519_KEY_BYTES];
    int written = snprintf(path, sizeof(path), "%s/%s.key", key_dir, key_name);
    if (written < 0 || (size_t)written >= sizeof(path) || !load_public_key(path, public_key))
        return DMESH_TOPOLOGY_BAD_KEY_ID;
    if (!is_signed_by(public_key, signature, document, line))
        return DMESH_TOPOLOGY_BAD_SIG;

    *signed_length = line;
    return DMESH_TOPOLOGY_ADOPTED;
}

/* ---- Lookup -------------------------------------------------------------- */

static int compare_pods(const void *a, const void *b)
{
    return strcmp(((const struct dmesh_gen_pod *)a)->uid,
                  ((const struct dmesh_gen_pod *)b)->uid);
}

static int compare_uid_to_pod(const void *uid, const void *pod)
{
    return strcmp(uid, ((const struct dmesh_gen_pod *)pod)->uid);
}

static int compare_services(const void *a, const void *b)
{
    return strcmp(((const struct dmesh_gen_service *)a)->key,
                  ((const struct dmesh_gen_service *)b)->key);
}

static int compare_key_to_service(const void *key, const void *service)
{
    return strcmp(key, ((const struct dmesh_gen_service *)service)->key);
}

static int compare_functions(const void *a, const void *b)
{
    const struct dmesh_gen_function *x = a, *y = b;
    int order = strcmp(x->node_name, y->node_name);
    return order ? order : (int)x->vhca - (int)y->vhca;
}

static int compare_endpoints(const void *a, const void *b)
{
    const struct dmesh_gen_endpoint *x = a, *y = b;
    if (x->service != y->service)
        return x->service < y->service ? -1 : 1;
    return x->pod < y->pod ? -1 : x->pod > y->pod;
}

const struct dmesh_gen_pod *dmesh_topology_pod(const struct dmesh_topology_tables *tables,
                                               const char *uid)
{
    if (tables->pod_count == 0)
        return NULL;
    return bsearch(uid, tables->pods, tables->pod_count, sizeof(*tables->pods),
                   compare_uid_to_pod);
}

const struct dmesh_gen_service *dmesh_topology_service(
    const struct dmesh_topology_tables *tables, const char *key)
{
    if (tables->service_count == 0)
        return NULL;
    return bsearch(key, tables->services, tables->service_count, sizeof(*tables->services),
                   compare_key_to_service);
}

const struct dmesh_gen_function *dmesh_topology_function(
    const struct dmesh_topology_tables *tables, const char *node, uint16_t vhca)
{
    if (tables->function_count == 0)
        return NULL;
    struct dmesh_gen_function wanted = {.vhca = vhca};
    snprintf(wanted.node_name, sizeof(wanted.node_name), "%s", node);
    return bsearch(&wanted, tables->functions, tables->function_count,
                   sizeof(*tables->functions), compare_functions);
}

/* ---- Fields: each take_* checks one field and copies its value ------------- */

#define FIELDS_MAX 8

/* Splits a record at its commas. Returns the field count, or -1 above the
 * maximum. */
static int split_fields(struct span record, struct span fields[FIELDS_MAX])
{
    int count = 0;
    size_t start = 0;
    for (size_t i = 0; i <= record.length; i++) {
        if (i < record.length && record.text[i] != ',')
            continue;
        if (count == FIELDS_MAX)
            return -1;
        fields[count++] = (struct span){record.text + start, i - start};
        start = i + 1;
    }
    return count;
}

static bool copy_text(struct span field, char *out, size_t out_size)
{
    if (field.length >= out_size)
        return false;
    memcpy(out, field.text, field.length);
    out[field.length] = '\0';
    return true;
}

static bool take_subdomain(struct span field, char out[DMESH_K8S_NAME_MAX])
{
    return dmesh_is_dns_subdomain(field.text, field.length, DMESH_DNS_SUBDOMAIN_MAX) &&
           copy_text(field, out, DMESH_K8S_NAME_MAX);
}

static bool take_label(struct span field, char *out, size_t out_size)
{
    return dmesh_is_dns_label(field.text, field.length) && copy_text(field, out, out_size);
}

static bool take_pod_uid(struct span field, char out[DMESH_POD_UID_MAX])
{
    return dmesh_is_pod_uid(field.text, field.length) &&
           copy_text(field, out, DMESH_POD_UID_MAX);
}

/* "namespace/name", both DNS labels. */
static bool take_service_key(struct span field,
                             char out[DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX])
{
    const char *slash = memchr(field.text, '/', field.length);
    if (!slash)
        return false;
    size_t namespace_length = (size_t)(slash - field.text);
    return dmesh_is_dns_label(field.text, namespace_length) &&
           dmesh_is_dns_label(slash + 1, field.length - namespace_length - 1) &&
           copy_text(field, out, DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX);
}

/* Decimal without leading zeros, at most `max` (which is at least 9). */
static bool take_number(struct span field, uint64_t max, uint64_t *out)
{
    if (field.length == 0 || (field.length > 1 && field.text[0] == '0'))
        return false;

    uint64_t value = 0;
    for (size_t i = 0; i < field.length; i++) {
        if (field.text[i] < '0' || field.text[i] > '9')
            return false;
        unsigned digit = (unsigned)(field.text[i] - '0');
        if (value > (max - digit) / 10)
            return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

/* "ipv4:port", port not zero. */
static bool take_address(struct span field, uint32_t *ip, uint16_t *port)
{
    const char *colon = memchr(field.text, ':', field.length);
    if (!colon)
        return false;

    size_t ip_length = (size_t)(colon - field.text);
    uint64_t number;
    if (!dmesh_parse_ipv4(field.text, ip_length, ip) ||
        !take_number((struct span){colon + 1, field.length - ip_length - 1}, UINT16_MAX,
                     &number) ||
        number == 0)
        return false;
    *port = (uint16_t)number;
    return true;
}

/* Lowercase only: one spelling per key. */
static bool take_public_key(struct span field, uint8_t out[ED25519_KEY_BYTES])
{
    for (size_t i = 0; i < field.length; i++)
        if (field.text[i] >= 'A' && field.text[i] <= 'F')
            return false;
    return parse_hex(field.text, field.length, out, ED25519_KEY_BYTES);
}

/* ---- Records --------------------------------------------------------------- */

/* node=<name>,<rdma ip>:<port>,<dpu public key> */
static bool parse_node(struct span record, struct dmesh_gen_node *node)
{
    struct span field[FIELDS_MAX];
    return split_fields(record, field) == 3 && take_subdomain(field[0], node->name) &&
           take_address(field[1], &node->rdma_ip, &node->rdma_port) &&
           take_public_key(field[2], node->dpu_static_public_key);
}

/* node_pool=<source node>,<destination node>,<workers>,<revision>[,bidirectional] */
static bool parse_node_pool(struct span record, struct dmesh_gen_node_pool *pool)
{
    static const char BIDIRECTIONAL[] = "bidirectional";
    struct span field[FIELDS_MAX];
    int count = split_fields(record, field);
    pool->bidirectional = count == 5;
    if (count != 4 && (count != 5 || field[4].length != strlen(BIDIRECTIONAL) ||
                       memcmp(field[4].text, BIDIRECTIONAL, strlen(BIDIRECTIONAL))))
        return false;

    uint64_t workers;
    if (!take_subdomain(field[0], pool->source) ||
        !take_subdomain(field[1], pool->destination) ||
        !strcmp(pool->source, pool->destination) ||
        !take_number(field[2], NODE_POOL_WORKERS_MAX, &workers) || workers == 0 ||
        !take_number(field[3], UINT64_MAX, &pool->revision) || pool->revision == 0)
        return false;
    pool->workers = (uint16_t)workers;
    return true;
}

/* pod=<uid>,<node>,<namespace>,<service account>,<ip>[,<pod name>] */
static bool parse_pod(struct span record, struct dmesh_gen_pod *pod)
{
    struct span field[FIELDS_MAX];
    int count = split_fields(record, field);
    return (count == 5 || count == 6) && take_pod_uid(field[0], pod->uid) &&
           take_subdomain(field[1], pod->node_name) &&
           take_label(field[2], pod->namespace_name, sizeof(pod->namespace_name)) &&
           take_subdomain(field[3], pod->service_account) &&
           dmesh_parse_ipv4(field[4].text, field[4].length, &pod->ip) &&
           (count == 5 || take_subdomain(field[5], pod->name));
}

/* service=<namespace>/<name>,<cluster ip>:<port>[,<uid>] */
static bool parse_service(struct span record, struct dmesh_gen_service *service)
{
    struct span field[FIELDS_MAX];
    int count = split_fields(record, field);
    return (count == 2 || count == 3) && take_service_key(field[0], service->key) &&
           take_address(field[1], &service->cluster_ip, &service->port) &&
           (count == 2 || take_pod_uid(field[2], service->uid));
}

/* function=<node>,<vhca>,<pod uid>,<pod name>,<service name>|- */
static bool parse_function(struct span record, struct dmesh_gen_function *function)
{
    struct span field[FIELDS_MAX];
    uint64_t vhca;
    if (split_fields(record, field) != 5 || !take_subdomain(field[0], function->node_name) ||
        !take_number(field[1], UINT16_MAX, &vhca) ||
        !take_pod_uid(field[2], function->pod_uid) ||
        !take_subdomain(field[3], function->pod_name))
        return false;
    function->vhca = (uint16_t)vhca;

    bool has_service = field[4].length != 1 || field[4].text[0] != '-';
    return !has_service ||
           take_label(field[4], function->service_name, sizeof(function->service_name));
}

/* endpoint=<namespace>/<name>,<pod uid>: a Service and a Pod of this document. */
static bool parse_endpoint(struct span record, const struct dmesh_topology_tables *tables,
                           struct dmesh_gen_endpoint *endpoint)
{
    struct span field[FIELDS_MAX];
    char service_key[DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX], pod_uid[DMESH_POD_UID_MAX];
    if (split_fields(record, field) != 2 || !take_service_key(field[0], service_key) ||
        !take_pod_uid(field[1], pod_uid))
        return false;

    const struct dmesh_gen_service *service = dmesh_topology_service(tables, service_key);
    const struct dmesh_gen_pod *pod = dmesh_topology_pod(tables, pod_uid);
    if (!service || !pod)
        return false;
    endpoint->service = (uint32_t)(service - tables->services);
    endpoint->pod = (uint32_t)(pod - tables->pods);
    return true;
}

/* protected=<namespace>/<name>: a Service of this document. */
static bool parse_protected(struct span record, const struct dmesh_topology_tables *tables)
{
    char service_key[DMESH_K8S_NAMESPACE_MAX + DMESH_SVC_NAME_MAX];
    return take_service_key(record, service_key) && dmesh_topology_service(tables, service_key);
}

/* ---- Document ------------------------------------------------------------- */

enum record_kind {
    RECORD_NODE,
    RECORD_NODE_POOL,
    RECORD_POD,
    RECORD_SERVICE,
    RECORD_FUNCTION,
    RECORD_ENDPOINT,
    RECORD_PROTECTED,
    RECORD_KINDS,
};

static const struct {
    const char *prefix;
    size_t max_count;
} RECORDS[RECORD_KINDS] = {
    [RECORD_NODE] = {"node=", DMESH_GEN_NODE_MAX},
    [RECORD_NODE_POOL] = {"node_pool=", DMESH_GEN_NODE_MAX *(DMESH_GEN_NODE_MAX - 1u) / 2u},
    [RECORD_POD] = {"pod=", DMESH_GEN_POD_MAX},
    [RECORD_SERVICE] = {"service=", DMESH_GEN_SERVICE_MAX},
    [RECORD_FUNCTION] = {"function=", DMESH_GEN_FUNCTION_MAX},
    [RECORD_ENDPOINT] = {"endpoint=", DMESH_GEN_ENDPOINT_MAX},
    [RECORD_PROTECTED] = {"protected=", SIZE_MAX},
};

/* Takes the next newline-terminated line off `rest`. False when none is left. */
static bool next_line(struct span *rest, struct span *line)
{
    const char *end = rest->length ? memchr(rest->text, '\n', rest->length) : NULL;
    if (!end)
        return false;
    *line = (struct span){rest->text, (size_t)(end - rest->text)};
    rest->text = end + 1;
    rest->length -= line->length + 1;
    return true;
}

/* Strips a prefix that something follows. */
static bool strip_prefix(struct span *line, const char *prefix)
{
    size_t length = strlen(prefix);
    if (line->length <= length || memcmp(line->text, prefix, length))
        return false;
    line->text += length;
    line->length -= length;
    return true;
}

static enum record_kind next_record(struct span *rest, struct span *record)
{
    if (!next_line(rest, record))
        return RECORD_KINDS;
    for (int kind = 0; kind < RECORD_KINDS; kind++)
        if (strip_prefix(record, RECORDS[kind].prefix))
            return kind;
    return RECORD_KINDS;
}

/* The document opens with comment lines and `version=`; records follow. */
static bool parse_version(struct span *rest, uint64_t *version)
{
    struct span line;
    do {
        if (!next_line(rest, &line))
            return false;
    } while (line.length && line.text[0] == '#');
    return strip_prefix(&line, "version=") && take_number(line, UINT64_MAX, version) &&
           *version != 0;
}

static bool allocate_tables(struct dmesh_topology_tables *tables,
                            const size_t count[RECORD_KINDS])
{
#define ALLOCATE(table, kind)                                                                  \
    (count[kind] == 0 || ((table) = calloc(count[kind], sizeof(*(table)))) != NULL)
    return ALLOCATE(tables->nodes, RECORD_NODE) &&
           ALLOCATE(tables->node_pools, RECORD_NODE_POOL) &&
           ALLOCATE(tables->pods, RECORD_POD) && ALLOCATE(tables->services, RECORD_SERVICE) &&
           ALLOCATE(tables->functions, RECORD_FUNCTION) &&
           ALLOCATE(tables->endpoints, RECORD_ENDPOINT);
#undef ALLOCATE
}

void dmesh_topology_tables_free(struct dmesh_topology_tables *tables)
{
    if (!tables)
        return;
    free(tables->nodes);
    free(tables->services);
    free(tables->pods);
    free(tables->endpoints);
    free(tables->node_pools);
    free(tables->functions);
    free(tables);
}

/* Sorts a table for lookup. False when two records have the same key. */
static bool sort_unique(void *table, size_t count, size_t record_size,
                        int (*compare)(const void *, const void *))
{
    if (count < 2)
        return true;
    qsort(table, count, record_size, compare);
    const char *records = table;
    for (size_t i = 1; i < count; i++)
        if (compare(records + (i - 1) * record_size, records + i * record_size) == 0)
            return false;
    return true;
}

bool dmesh_is_same_node_pair(const struct dmesh_gen_node_pool *a,
                             const struct dmesh_gen_node_pool *b)
{
    return (!strcmp(a->source, b->source) && !strcmp(a->destination, b->destination)) ||
           (!strcmp(a->source, b->destination) && !strcmp(a->destination, b->source));
}

/* Both nodes of a contract are in the document, and no pair has two. */
static bool are_node_pools_valid(const struct dmesh_topology_tables *tables)
{
    for (size_t p = 0; p < tables->node_pool_count; p++) {
        const struct dmesh_gen_node_pool *pool = &tables->node_pools[p];
        bool has_source = false, has_destination = false;
        for (size_t n = 0; n < tables->node_count; n++) {
            has_source |= !strcmp(pool->source, tables->nodes[n].name);
            has_destination |= !strcmp(pool->destination, tables->nodes[n].name);
        }
        if (!has_source || !has_destination)
            return false;

        for (size_t q = 0; q < p; q++)
            if (dmesh_is_same_node_pair(pool, &tables->node_pools[q]))
                return false;
    }
    return true;
}

/* Records every other one may refer to. */
static bool parse_base_records(struct span records, struct dmesh_topology_tables *tables)
{
    while (records.length) {
        struct span record;
        bool is_valid = true;
        switch (next_record(&records, &record)) {
        case RECORD_NODE:
            is_valid = parse_node(record, &tables->nodes[tables->node_count++]);
            break;
        case RECORD_NODE_POOL:
            is_valid = parse_node_pool(record, &tables->node_pools[tables->node_pool_count++]);
            break;
        case RECORD_POD:
            is_valid = parse_pod(record, &tables->pods[tables->pod_count++]);
            break;
        case RECORD_SERVICE:
            is_valid = parse_service(record, &tables->services[tables->service_count++]);
            break;
        case RECORD_FUNCTION:
            is_valid = parse_function(record, &tables->functions[tables->function_count++]);
            break;
        default:
            break;
        }
        if (!is_valid)
            return false;
    }
    return sort_unique(tables->pods, tables->pod_count, sizeof(*tables->pods), compare_pods) &&
           sort_unique(tables->services, tables->service_count, sizeof(*tables->services),
                       compare_services) &&
           sort_unique(tables->functions, tables->function_count, sizeof(*tables->functions),
                       compare_functions) &&
           are_node_pools_valid(tables);
}

/* Records that name a Service or a Pod of the tables. */
static bool parse_references(struct span records, struct dmesh_topology_tables *tables)
{
    while (records.length) {
        struct span record;
        bool is_valid = true;
        enum record_kind kind = next_record(&records, &record);
        if (kind == RECORD_ENDPOINT)
            is_valid =
                parse_endpoint(record, tables, &tables->endpoints[tables->endpoint_count++]);
        else if (kind == RECORD_PROTECTED)
            is_valid = parse_protected(record, tables);
        if (!is_valid)
            return false;
    }
    return true;
}

static void group_endpoints(struct dmesh_topology_tables *tables)
{
    if (tables->endpoint_count > 1)
        qsort(tables->endpoints, tables->endpoint_count, sizeof(*tables->endpoints),
              compare_endpoints);

    size_t next = 0;
    for (size_t s = 0; s < tables->service_count; s++) {
        struct dmesh_gen_service *service = &tables->services[s];
        service->endpoint_first = (uint32_t)next;
        while (next < tables->endpoint_count && tables->endpoints[next].service == s)
            next++;
        service->endpoint_count = (uint32_t)next - service->endpoint_first;
    }
}

enum dmesh_topology_result dmesh_topology_parse(const char *document, size_t length,
                                                struct dmesh_topology_tables **out)
{
    struct span records = {document, length};
    uint64_t version;
    if (!parse_version(&records, &version))
        return DMESH_TOPOLOGY_MALFORMED;

    /* Count first: a document over a bound is refused before any allocation. */
    size_t count[RECORD_KINDS] = {0};
    for (struct span rest = records, record; rest.length;) {
        enum record_kind kind = next_record(&rest, &record);
        if (kind == RECORD_KINDS)
            return DMESH_TOPOLOGY_MALFORMED;
        count[kind]++;
    }
    for (int kind = 0; kind < RECORD_KINDS; kind++)
        if (count[kind] > RECORDS[kind].max_count)
            return DMESH_TOPOLOGY_OVERFLOW;

    struct dmesh_topology_tables *tables = calloc(1, sizeof(*tables));
    enum dmesh_topology_result result = DMESH_TOPOLOGY_ADOPTED;
    if (!tables || !allocate_tables(tables, count))
        result = DMESH_TOPOLOGY_UNREADABLE;
    else if (!parse_base_records(records, tables) || !parse_references(records, tables))
        result = DMESH_TOPOLOGY_MALFORMED;
    if (result != DMESH_TOPOLOGY_ADOPTED) {
        dmesh_topology_tables_free(tables);
        return result;
    }

    tables->version = version;
    group_endpoints(tables);
    *out = tables;
    return DMESH_TOPOLOGY_ADOPTED;
}
