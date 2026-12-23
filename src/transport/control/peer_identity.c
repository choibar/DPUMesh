#include "peer_identity.h"

#include <arpa/inet.h>
#include <stdio.h>

#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#define CONTAINER_ID_LENGTH 64u

/* ---- Text --------------------------------------------------------------- */

static bool is_hex(const char *text, size_t length)
{
    for (size_t i = 0; i < length; i++)
        if (!((text[i] >= '0' && text[i] <= '9') || (text[i] >= 'a' && text[i] <= 'f')))
            return false;
    return true;
}

bool dmesh_is_dns_subdomain(const char *text, size_t length, size_t max_length)
{
    if (length > max_length)
        return false;

    bool at_label_start = true;
    for (size_t i = 0; i < length; i++) {
        char c = text[i];
        if (c == '.') {
            if (at_label_start)
                return false;
            at_label_start = true;
            continue;
        }
        if (c == '-') {
            bool at_label_end = i + 1 == length || text[i + 1] == '.';
            if (at_label_start || at_label_end)
                return false;
        } else if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'))) {
            return false;
        }
        at_label_start = false;
    }
    return !at_label_start;
}

bool dmesh_is_dns_label(const char *text, size_t length)
{
    return dmesh_is_dns_subdomain(text, length, DMESH_DNS_LABEL_MAX) &&
           memchr(text, '.', length) == NULL;
}

/* RFC 4122 text form in lowercase: 8-4-4-4-12 digits. */
bool dmesh_is_pod_uid(const char *text, size_t length)
{
    return length == 36 && is_hex(text, 8) && text[8] == '-' && is_hex(text + 9, 4) &&
           text[13] == '-' && is_hex(text + 14, 4) && text[18] == '-' && is_hex(text + 19, 4) &&
           text[23] == '-' && is_hex(text + 24, 12);
}

bool dmesh_parse_ipv4(const char *text, size_t length, uint32_t *address)
{
    char terminated[INET_ADDRSTRLEN];
    struct in_addr parsed;
    if (length >= sizeof(terminated) || memchr(text, '\0', length) != NULL)
        return false;

    memcpy(terminated, text, length);
    terminated[length] = '\0';
    if (inet_pton(AF_INET, terminated, &parsed) != 1)
        return false;

    *address = ntohl(parsed.s_addr);
    return true;
}

void dmesh_format_workload(char out[DMESH_WORKLOAD_MAX],
                           const char namespace_name[DMESH_K8S_NAMESPACE_MAX],
                           const char pod_name[DMESH_K8S_NAME_MAX])
{
    _Static_assert(sizeof("{\"ns\":\"\",\"pod\":\"\"}") + DMESH_K8S_NAMESPACE_MAX +
                           DMESH_K8S_NAME_MAX <=
                       DMESH_WORKLOAD_MAX,
                   "a workload name is never truncated");
    snprintf(out, DMESH_WORKLOAD_MAX, "{\"ns\":\"%s\",\"pod\":\"%s\"}", namespace_name,
             pod_name);
}

/* ---- Sealed registration ------------------------------------------------ */

static bool is_seal_valid(const struct dmesh_registration_assertion_msg *assertion,
                          const uint8_t control_session[DMESH_CONTROL_SESSION_SIZE])
{
    uint8_t key[DMESH_REG_MAC_SIZE], expected[DMESH_REG_MAC_SIZE];
    unsigned int key_length = 0, mac_length = 0;
    bool is_valid = HMAC(EVP_sha256(), control_session, DMESH_CONTROL_SESSION_SIZE,
                         (const unsigned char *)DMESH_REG_KEY_LABEL,
                         sizeof(DMESH_REG_KEY_LABEL) - 1, key, &key_length) != NULL &&
                    key_length == sizeof(key) &&
                    HMAC(EVP_sha256(), key, sizeof(key), (const unsigned char *)assertion,
                         offsetof(struct dmesh_registration_assertion_msg, mac), expected,
                         &mac_length) != NULL &&
                    mac_length == sizeof(expected) &&
                    CRYPTO_memcmp(expected, assertion->mac, sizeof(expected)) == 0;
    OPENSSL_cleanse(key, sizeof(key));
    OPENSSL_cleanse(expected, sizeof(expected));
    return is_valid;
}

/* Length of the text in a zero-padded field. 0 when the field is empty, has no
 * terminator or holds anything after it; no name below may be empty. */
static size_t field_length(const char *field, size_t size)
{
    size_t length = strnlen(field, size);
    return length < size && dmesh_is_zero(field + length, size - length) ? length : 0;
}

#define FIELD(field) (field), field_length((field), sizeof(field))

static bool is_well_formed(const struct dmesh_workload_identity *identity)
{
    uint32_t address;
    return identity->type == DMESH_IDENTITY_TYPE &&
           identity->version == DMESH_IDENTITY_VERSION && identity->flags == 0 &&
           identity->reserved == 0 &&
           !dmesh_is_zero(identity->nonce, sizeof(identity->nonce)) &&
           !dmesh_is_zero(identity->daemon_incarnation, sizeof(identity->daemon_incarnation)) &&
           !dmesh_is_zero(identity->channel_generation_le,
                          sizeof(identity->channel_generation_le)) &&
           dmesh_is_dns_subdomain(FIELD(identity->cluster_id), DMESH_DNS_LABEL_MAX) &&
           dmesh_is_dns_subdomain(FIELD(identity->node_name), DMESH_DNS_SUBDOMAIN_MAX) &&
           dmesh_is_pod_uid(FIELD(identity->pod_uid)) &&
           dmesh_is_dns_subdomain(FIELD(identity->namespace_name), DMESH_DNS_LABEL_MAX) &&
           dmesh_is_dns_subdomain(FIELD(identity->pod_name), DMESH_DNS_SUBDOMAIN_MAX) &&
           dmesh_is_dns_subdomain(FIELD(identity->service_account), DMESH_DNS_SUBDOMAIN_MAX) &&
           dmesh_is_dns_subdomain(FIELD(identity->container_name), DMESH_DNS_SUBDOMAIN_MAX) &&
           field_length(identity->container_id, sizeof(identity->container_id)) ==
               CONTAINER_ID_LENGTH &&
           is_hex(identity->container_id, CONTAINER_ID_LENGTH) &&
           (dmesh_is_zero(identity->service_name, sizeof(identity->service_name)) ||
            dmesh_is_dns_subdomain(FIELD(identity->service_name), DMESH_DNS_LABEL_MAX)) &&
           dmesh_parse_ipv4(FIELD(identity->pod_ip), &address);
}

static bool is_current(const struct dmesh_workload_identity *identity, uint64_t now_sec)
{
    uint64_t issued = dmesh_wire_get_le(identity->issued_at_le, sizeof(identity->issued_at_le));
    uint64_t expires =
        dmesh_wire_get_le(identity->expires_at_le, sizeof(identity->expires_at_le));
    return issued <= expires && expires - issued <= DMESH_ASSERT_MAX_LIFETIME_SEC &&
           issued <= now_sec + DMESH_ASSERT_CLOCK_SKEW_SEC && expires > now_sec;
}

int dmesh_registration_open(const struct dmesh_registration_assertion_msg *assertion,
                            const uint8_t control_session[DMESH_CONTROL_SESSION_SIZE],
                            const char *cluster, const char *node,
                            const uint8_t nonce[DMESH_REG_NONCE_SIZE], uint64_t now_sec,
                            struct dmesh_identity_claims *claims)
{
    const struct dmesh_workload_identity *identity = &assertion->identity;
    if (assertion->type != DMESH_MSG_REG_ASSERTION ||
        assertion->version != DMESH_LOCAL_VERSION ||
        !dmesh_is_zero(assertion->reserved, sizeof(assertion->reserved)) ||
        !is_seal_valid(assertion, control_session) || !is_well_formed(identity) ||
        strcmp(identity->cluster_id, cluster) || strcmp(identity->node_name, node) ||
        !is_current(identity, now_sec) ||
        memcmp(identity->nonce, nonce, sizeof(identity->nonce)))
        return -1;

    dmesh_format_workload(claims->workload, identity->namespace_name, identity->pod_name);
    memcpy(claims->pod_uid, identity->pod_uid, sizeof(claims->pod_uid));
    memcpy(claims->namespace_name, identity->namespace_name, sizeof(claims->namespace_name));
    memcpy(claims->service_account, identity->service_account, sizeof(claims->service_account));
    memcpy(claims->service_name, identity->service_name, sizeof(claims->service_name));
    memcpy(claims->pod_ip, identity->pod_ip, sizeof(claims->pod_ip));
    memcpy(claims->daemon_incarnation, identity->daemon_incarnation,
           sizeof(claims->daemon_incarnation));
    claims->channel_slot = (uint32_t)dmesh_wire_get_le(identity->channel_slot_le,
                                                       sizeof(identity->channel_slot_le));
    claims->channel_generation = dmesh_wire_get_le(identity->channel_generation_le,
                                                   sizeof(identity->channel_generation_le));
    return 0;
}
