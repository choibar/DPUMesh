#include "peer_authority.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define REGISTRATIONS_MAX 8192u

struct peer_authority_view {
    _Atomic unsigned references;
    struct dmesh_topology_tables *tables;
    uint8_t digest[SHA256_DIGEST_LENGTH]; /* of the signed prefix */
};

/* The last Pod that released one dedicated function, kept until the topology
 * binds the function to another Pod. */
struct function_release {
    bool is_used;
    uint16_t vhca;
    char pod_uid[DMESH_POD_UID_MAX];
};

struct peer_authority {
    pthread_mutex_t lock;
    char cluster[DMESH_CLUSTER_ID_MAX], node[DMESH_K8S_NAME_MAX];
    struct peer_authority_view *current;
    _Atomic uint64_t generation;

    /* A slot is either empty or holds a session, Pod and nonce no other slot
     * has. active[i] is 1 exactly while registrations[i] is active; it lies
     * apart because workers read it without the lock. */
    struct peer_local_registration *registrations;
    _Atomic unsigned *active;
    unsigned capacity;

    struct function_release *releases; /* DMESH_FUNCTION_RELEASE_MAX, one per function */
    /* A function registration's incarnation: this DPU issues it, not a host
     * daemon, and never reuses a generation. */
    uint8_t function_daemon[DMESH_DAEMON_INCARNATION_SIZE];
    uint64_t function_generation;
};

/* ---- Life cycle ---------------------------------------------------------- */

static void destroy(struct peer_authority *authority)
{
    pthread_mutex_destroy(&authority->lock);
    free(authority->registrations);
    free(authority->active);
    free(authority->releases);
    free(authority);
}

int peer_authority_new(const char *cluster, const char *node, unsigned capacity,
                       struct peer_authority **out)
{
    if (!*cluster || strlen(cluster) >= DMESH_CLUSTER_ID_MAX || !*node ||
        strlen(node) >= DMESH_K8S_NAME_MAX || !capacity || capacity > REGISTRATIONS_MAX)
        return EINVAL;

    struct peer_authority *authority = calloc(1, sizeof(*authority));
    if (!authority)
        return ENOMEM;
    int error = pthread_mutex_init(&authority->lock, NULL);
    if (error) {
        free(authority);
        return error;
    }

    authority->registrations = calloc(capacity, sizeof(*authority->registrations));
    authority->active = calloc(capacity, sizeof(*authority->active));
    authority->releases = calloc(DMESH_FUNCTION_RELEASE_MAX, sizeof(*authority->releases));
    if (!authority->registrations || !authority->active || !authority->releases ||
        RAND_bytes(authority->function_daemon, sizeof(authority->function_daemon)) != 1) {
        destroy(authority);
        return ENOMEM;
    }

    strcpy(authority->cluster, cluster);
    strcpy(authority->node, node);
    authority->capacity = capacity;
    *out = authority;
    return 0;
}

int peer_authority_free(struct peer_authority *authority)
{
    bool is_busy = false;
    pthread_mutex_lock(&authority->lock);
    for (unsigned i = 0; i < authority->capacity; i++)
        is_busy |= authority->registrations[i].state != PEER_REGISTRATION_EMPTY;
    pthread_mutex_unlock(&authority->lock);
    if (is_busy)
        return EBUSY;

    peer_authority_release(authority->current);
    destroy(authority);
    return 0;
}

/* ---- Views --------------------------------------------------------------- */

struct peer_authority_view *peer_authority_acquire(struct peer_authority *authority)
{
    pthread_mutex_lock(&authority->lock);
    struct peer_authority_view *view = authority->current;
    if (view)
        atomic_fetch_add_explicit(&view->references, 1, memory_order_relaxed);
    pthread_mutex_unlock(&authority->lock);
    return view;
}

void peer_authority_release(struct peer_authority_view *view)
{
    if (view && atomic_fetch_sub_explicit(&view->references, 1, memory_order_acq_rel) == 1) {
        dmesh_topology_tables_free(view->tables);
        free(view);
    }
}

uint64_t peer_authority_generation(struct peer_authority *authority)
{
    return atomic_load_explicit(&authority->generation, memory_order_acquire);
}

const struct dmesh_topology_tables *peer_authority_tables(
    const struct peer_authority_view *view)
{
    return view ? view->tables : NULL;
}

const struct dmesh_gen_pod *peer_authority_pod(const struct peer_authority_view *view,
                                               const char *uid)
{
    return view ? dmesh_topology_pod(view->tables, uid) : NULL;
}

int peer_authority_pod_in_service(const struct peer_authority_view *view, const char *uid,
                                  const char *service_key)
{
    const struct dmesh_gen_service *service =
        view ? dmesh_topology_service(view->tables, service_key) : NULL;
    if (!service)
        return 0;

    const struct dmesh_gen_endpoint *endpoints =
        &view->tables->endpoints[service->endpoint_first];
    for (uint32_t i = 0; i < service->endpoint_count; i++)
        if (!strcmp(view->tables->pods[endpoints[i].pod].uid, uid))
            return 1;
    return 0;
}

int peer_authority_node(const struct peer_authority_view *view, const char *name,
                        const uint8_t **key, uint32_t *ip_be, uint16_t *port)
{
    for (size_t i = 0; view && i < view->tables->node_count; i++) {
        const struct dmesh_gen_node *node = &view->tables->nodes[i];
        if (strcmp(node->name, name))
            continue;
        if (dmesh_is_zero(node->dpu_static_public_key, sizeof(node->dpu_static_public_key)))
            return 0;
        *key = node->dpu_static_public_key;
        *ip_be = htonl(node->rdma_ip);
        *port = node->rdma_port;
        return 1;
    }
    return 0;
}

int peer_authority_node_by_key(const struct peer_authority_view *view, const uint8_t key[32],
                               char name[DMESH_K8S_NAME_MAX])
{
    if (!view || dmesh_is_zero(key, 32))
        return 0;

    const struct dmesh_gen_node *found = NULL;
    for (size_t i = 0; i < view->tables->node_count; i++) {
        const struct dmesh_gen_node *node = &view->tables->nodes[i];
        if (memcmp(node->dpu_static_public_key, key, 32))
            continue;
        if (found)
            return 0;
        found = node;
    }
    if (!found)
        return 0;

    memcpy(name, found->name, DMESH_K8S_NAME_MAX);
    return 1;
}

/* ---- Registration table: the caller holds the lock -------------------------- */

static struct peer_local_registration *find_session(const struct peer_authority *authority,
                                                    uint64_t session_id, uint64_t session_epoch)
{
    for (unsigned i = 0; i < authority->capacity; i++) {
        struct peer_local_registration *registration = &authority->registrations[i];
        if (registration->state != PEER_REGISTRATION_EMPTY &&
            registration->session_id == session_id &&
            registration->session_epoch == session_epoch)
            return registration;
    }
    return NULL;
}

static struct peer_local_registration *find_nonce(const struct peer_authority *authority,
                                                  const uint8_t nonce[DMESH_REG_NONCE_SIZE])
{
    for (unsigned i = 0; i < authority->capacity; i++) {
        struct peer_local_registration *registration = &authority->registrations[i];
        if (registration->state != PEER_REGISTRATION_EMPTY &&
            !memcmp(registration->peer.nonce, nonce, DMESH_REG_NONCE_SIZE))
            return registration;
    }
    return NULL;
}

/* The registration that keeps `candidate` out: its own session's, or one that
 * holds the same Pod, channel or nonce. */
static struct peer_local_registration *find_conflict(
    const struct peer_authority *authority, const struct peer_local_registration *candidate)
{
    for (unsigned i = 0; i < authority->capacity; i++) {
        struct peer_local_registration *held = &authority->registrations[i];
        if (held->state == PEER_REGISTRATION_EMPTY)
            continue;
        bool is_same_session = held->session_id == candidate->session_id &&
                               held->session_epoch == candidate->session_epoch;
        bool is_same_pod = !strcmp(held->identity.pod_uid, candidate->identity.pod_uid);
        bool is_same_channel =
            held->peer.slot == candidate->peer.slot &&
            !memcmp(held->peer.daemon, candidate->peer.daemon, sizeof(held->peer.daemon));
        bool is_same_nonce =
            !memcmp(held->peer.nonce, candidate->peer.nonce, sizeof(held->peer.nonce));
        if (is_same_session || is_same_pod || is_same_channel || is_same_nonce)
            return held;
    }
    return NULL;
}

static int admit(struct peer_authority *authority,
                 const struct peer_local_registration *candidate)
{
    for (unsigned i = 0; i < authority->capacity; i++) {
        if (authority->registrations[i].state != PEER_REGISTRATION_EMPTY)
            continue;
        authority->registrations[i] = *candidate;
        authority->registrations[i].state = PEER_REGISTRATION_ACTIVE;
        atomic_store_explicit(&authority->active[i], 1, memory_order_release);
        return 0;
    }
    return ENOSPC;
}

static void retire(struct peer_authority *authority,
                   struct peer_local_registration *registration)
{
    if (registration->state != PEER_REGISTRATION_ACTIVE)
        return;
    registration->state = PEER_REGISTRATION_RETIRING;
    atomic_store_explicit(&authority->active[registration - authority->registrations], 0,
                          memory_order_release);
}

static const struct dmesh_gen_function *function_binding(const struct peer_authority *authority,
                                                         uint16_t vhca)
{
    const struct peer_authority_view *view = authority->current;
    return view ? dmesh_topology_function(view->tables, authority->node, vhca) : NULL;
}

static bool is_on_function(const struct peer_local_registration *registration, uint16_t vhca)
{
    return registration->state != PEER_REGISTRATION_EMPTY && registration->dedicated_function &&
           registration->function_vhca == vhca;
}

static struct function_release *find_release(const struct peer_authority *authority,
                                             uint16_t vhca)
{
    for (unsigned i = 0; i < DMESH_FUNCTION_RELEASE_MAX; i++)
        if (authority->releases[i].is_used && authority->releases[i].vhca == vhca)
            return &authority->releases[i];
    return NULL;
}

static bool has_released(const struct peer_authority *authority, uint16_t vhca,
                         const char *pod_uid)
{
    const struct function_release *release = find_release(authority, vhca);
    return release && !strcmp(release->pod_uid, pod_uid);
}

/* Whether the current generation supports this identity. Readiness removes a
 * Service endpoint but not the Pod, so Service membership is no part of it: it
 * is checked when a pair opens. */
static bool is_authorized(const struct peer_authority *authority,
                          const struct peer_local_registration *registration)
{
    const struct dmesh_identity_claims *identity = &registration->identity;
    const struct dmesh_gen_pod *pod = peer_authority_pod(authority->current, identity->pod_uid);
    if (!pod || strcmp(pod->node_name, authority->node) ||
        strcmp(pod->namespace_name, identity->namespace_name) ||
        strcmp(pod->service_account, identity->service_account) ||
        pod->ip != registration->pod_ip)
        return false;

    /* A function moved to another Pod, or no longer allocated, ends the identity
     * of every session that arrived on it. */
    if (registration->dedicated_function) {
        const struct dmesh_gen_function *function =
            function_binding(authority, registration->function_vhca);
        if (!function || strcmp(function->pod_uid, identity->pod_uid))
            return false;
    }

    if (pod->name[0]) {
        char workload[DMESH_WORKLOAD_MAX];
        dmesh_format_workload(workload, pod->namespace_name, pod->name);
        if (strcmp(workload, identity->workload))
            return false;
    }
    return true;
}

/* ---- Adoption ------------------------------------------------------------ */

/* Whether `next` may follow `held`: a newer version, and no node pool contract
 * that went back. A pool keeps its revision only while its direction and worker
 * placement stay the same. */
static enum dmesh_topology_result check_successor(const struct peer_authority_view *held,
                                                  const struct peer_authority_view *next)
{
    if (next->tables->version < held->tables->version)
        return DMESH_TOPOLOGY_ROLLBACK;
    if (next->tables->version == held->tables->version)
        return memcmp(next->digest, held->digest, sizeof(held->digest))
                   ? DMESH_TOPOLOGY_MALFORMED
                   : DMESH_TOPOLOGY_SAME_VERSION;

    for (size_t i = 0; i < held->tables->node_pool_count; i++) {
        const struct dmesh_gen_node_pool *before = &held->tables->node_pools[i];
        for (size_t j = 0; j < next->tables->node_pool_count; j++) {
            const struct dmesh_gen_node_pool *after = &next->tables->node_pools[j];
            if (!dmesh_is_same_node_pair(before, after))
                continue;
            bool is_changed = strcmp(before->source, after->source) ||
                              before->workers != after->workers ||
                              before->bidirectional != after->bidirectional;
            if (after->revision < before->revision ||
                (is_changed && after->revision == before->revision))
                return DMESH_TOPOLOGY_ROLLBACK;
        }
    }
    return DMESH_TOPOLOGY_ADOPTED;
}

/* A release record has done its work once the function is bound to another Pod:
 * the released Pod can no longer be named through it. */
static void forget_rebound_releases(struct peer_authority *authority)
{
    for (unsigned i = 0; i < DMESH_FUNCTION_RELEASE_MAX; i++) {
        struct function_release *release = &authority->releases[i];
        const struct dmesh_gen_function *function =
            release->is_used ? function_binding(authority, release->vhca) : NULL;
        if (function && strcmp(function->pod_uid, release->pod_uid))
            release->is_used = false;
    }
}

enum dmesh_topology_result peer_authority_adopt(struct peer_authority *authority,
                                                const char *document, size_t length,
                                                const char *key_dir)
{
    size_t signed_length;
    enum dmesh_topology_result result =
        dmesh_topology_verify(document, length, key_dir, &signed_length);
    if (result != DMESH_TOPOLOGY_ADOPTED)
        return result;

    struct peer_authority_view *next = calloc(1, sizeof(*next));
    if (!next)
        return DMESH_TOPOLOGY_UNREADABLE;
    atomic_init(&next->references, 1);
    result = dmesh_topology_parse(document, signed_length, &next->tables);
    if (result != DMESH_TOPOLOGY_ADOPTED) {
        free(next);
        return result;
    }
    SHA256((const unsigned char *)document, signed_length, next->digest);

    pthread_mutex_lock(&authority->lock);
    struct peer_authority_view *held = authority->current;
    if (held)
        result = check_successor(held, next);
    if (result == DMESH_TOPOLOGY_ADOPTED) {
        authority->current = next;
        for (unsigned i = 0; i < authority->capacity; i++)
            if (authority->registrations[i].state == PEER_REGISTRATION_ACTIVE &&
                !is_authorized(authority, &authority->registrations[i]))
                retire(authority, &authority->registrations[i]);
        forget_rebound_releases(authority);
        atomic_store_explicit(&authority->generation, next->tables->version,
                              memory_order_release);
    }
    pthread_mutex_unlock(&authority->lock);

    peer_authority_release(result == DMESH_TOPOLOGY_ADOPTED ? held : next);
    return result;
}

/* ---- Registration -------------------------------------------------------- */

static int register_sealed(struct peer_authority *authority,
                           const struct peer_local_registration *candidate)
{
    /* The seal already holds. A newer generation may still be in flight after
     * kubelet reports the container as running. */
    if (!peer_authority_pod(authority->current, candidate->identity.pod_uid))
        return EAGAIN;
    if (!is_authorized(authority, candidate))
        return EACCES;

    const struct peer_local_registration *held = find_conflict(authority, candidate);
    if (!held)
        return admit(authority, candidate);
    if (held->session_id != candidate->session_id ||
        held->session_epoch != candidate->session_epoch)
        return EBUSY;
    bool is_replay = held->state == PEER_REGISTRATION_ACTIVE &&
                     dmesh_peer_registration_equal(&held->peer, &candidate->peer) &&
                     !memcmp(&held->identity, &candidate->identity, sizeof(held->identity));
    return is_replay ? 0 : ESTALE;
}

int peer_authority_register(struct peer_authority *authority, uint64_t session_id,
                            uint64_t session_epoch,
                            const uint8_t control_session[DMESH_CONTROL_SESSION_SIZE],
                            const uint8_t nonce[DMESH_REG_NONCE_SIZE], uint64_t now_sec,
                            const struct dmesh_registration_assertion_msg *assertion)
{
    if (!session_id || !session_epoch || dmesh_is_zero(nonce, DMESH_REG_NONCE_SIZE) ||
        dmesh_is_zero(control_session, DMESH_CONTROL_SESSION_SIZE))
        return EINVAL;

    struct peer_local_registration candidate = {.session_id = session_id,
                                                .session_epoch = session_epoch};
    struct dmesh_identity_claims *identity = &candidate.identity;
    if (dmesh_registration_open(assertion, control_session, authority->cluster, authority->node,
                                nonce, now_sec, identity) ||
        !dmesh_parse_ipv4(identity->pod_ip, strlen(identity->pod_ip), &candidate.pod_ip))
        return EACCES;
    memcpy(candidate.peer.daemon, identity->daemon_incarnation, sizeof(candidate.peer.daemon));
    memcpy(candidate.peer.nonce, nonce, sizeof(candidate.peer.nonce));
    candidate.peer.slot = identity->channel_slot;
    candidate.peer.generation = identity->channel_generation;

    pthread_mutex_lock(&authority->lock);
    int error = register_sealed(authority, &candidate);
    pthread_mutex_unlock(&authority->lock);
    return error;
}

/* Fills the identity the topology gives a function's Pod. */
static void name_function_pod(struct peer_local_registration *candidate,
                              const struct dmesh_gen_function *function,
                              const struct dmesh_gen_pod *pod)
{
    struct dmesh_identity_claims *identity = &candidate->identity;
    dmesh_format_workload(identity->workload, pod->namespace_name, function->pod_name);
    strcpy(identity->pod_uid, function->pod_uid);
    strcpy(identity->namespace_name, pod->namespace_name);
    strcpy(identity->service_account, pod->service_account);
    strcpy(identity->service_name, function->service_name);
    struct in_addr address = {.s_addr = htonl(pod->ip)};
    inet_ntop(AF_INET, &address, identity->pod_ip, sizeof(identity->pod_ip));
    memcpy(identity->daemon_incarnation, candidate->peer.daemon,
           sizeof(identity->daemon_incarnation));
    identity->channel_slot = candidate->peer.slot;
    identity->channel_generation = candidate->peer.generation;
    candidate->pod_ip = pod->ip;
}

static int register_function(struct peer_authority *authority,
                             struct peer_local_registration *candidate)
{
    uint16_t vhca = candidate->function_vhca;
    /* No binding yet, or still the Pod that released the function: the
     * function's next Pod waits for the topology that binds it. */
    const struct dmesh_gen_function *function = function_binding(authority, vhca);
    if (!function || has_released(authority, vhca, function->pod_uid))
        return EAGAIN;
    /* The Pod's placement (namespace, account, address) arrives once the Pod has
     * an address, shortly after its function is bound. */
    const struct dmesh_gen_pod *pod = peer_authority_pod(authority->current, function->pod_uid);
    if (!pod)
        return EAGAIN;

    memcpy(candidate->peer.daemon, authority->function_daemon, sizeof(candidate->peer.daemon));
    candidate->peer.slot = vhca;
    candidate->peer.generation = authority->function_generation + 1;
    name_function_pod(candidate, function, pod);
    if (!is_authorized(authority, candidate))
        return EACCES;

    const struct peer_local_registration *held = find_conflict(authority, candidate);
    if (!held) {
        int error = admit(authority, candidate);
        if (!error)
            authority->function_generation++;
        return error;
    }
    if (held->session_id == candidate->session_id &&
        held->session_epoch == candidate->session_epoch) {
        bool is_replay = held->state == PEER_REGISTRATION_ACTIVE &&
                         is_on_function(held, vhca) &&
                         !strcmp(held->identity.pod_uid, candidate->identity.pod_uid);
        return is_replay ? 0 : ESTALE;
    }
    /* A restarted container reconnects while its earlier session still retires:
     * it waits for that, and a second live one is refused. */
    return held->state == PEER_REGISTRATION_RETIRING ? EAGAIN : EBUSY;
}

int peer_authority_register_function(struct peer_authority *authority, uint64_t session_id,
                                     uint64_t session_epoch, uint16_t vhca,
                                     const uint8_t nonce[DMESH_REG_NONCE_SIZE])
{
    if (!session_id || !session_epoch || dmesh_is_zero(nonce, DMESH_REG_NONCE_SIZE))
        return EINVAL;

    struct peer_local_registration candidate = {.session_id = session_id,
                                                .session_epoch = session_epoch,
                                                .dedicated_function = true,
                                                .function_vhca = vhca};
    memcpy(candidate.peer.nonce, nonce, sizeof(candidate.peer.nonce));

    pthread_mutex_lock(&authority->lock);
    int error = register_function(authority, &candidate);
    pthread_mutex_unlock(&authority->lock);
    return error;
}

/* False when the table is full; the function is then never reported released. */
static bool record_release(struct peer_authority *authority, uint16_t vhca, const char *pod_uid)
{
    struct function_release *release = find_release(authority, vhca);
    for (unsigned i = 0; !release && i < DMESH_FUNCTION_RELEASE_MAX; i++)
        if (!authority->releases[i].is_used)
            release = &authority->releases[i];
    if (!release)
        return false;

    release->is_used = true;
    release->vhca = vhca;
    snprintf(release->pod_uid, sizeof(release->pod_uid), "%s", pod_uid);
    return true;
}

int peer_authority_release_function(struct peer_authority *authority, uint16_t vhca,
                                    const char *pod_uid)
{
    pthread_mutex_lock(&authority->lock);
    bool is_released = record_release(authority, vhca, pod_uid);
    for (unsigned i = 0; i < authority->capacity; i++) {
        if (!is_on_function(&authority->registrations[i], vhca))
            continue;
        retire(authority, &authority->registrations[i]);
        is_released = false;
    }
    pthread_mutex_unlock(&authority->lock);
    return is_released;
}

int peer_authority_function_ready(struct peer_authority *authority, uint16_t vhca,
                                  const char *pod_uid)
{
    pthread_mutex_lock(&authority->lock);
    const struct dmesh_gen_function *function = function_binding(authority, vhca);
    bool is_ready = function && !strcmp(function->pod_uid, pod_uid) &&
                    !has_released(authority, vhca, pod_uid);
    for (unsigned i = 0; is_ready && i < authority->capacity; i++) {
        const struct peer_local_registration *registration = &authority->registrations[i];
        is_ready = !is_on_function(registration, vhca) ||
                   !strcmp(registration->identity.pod_uid, pod_uid);
    }
    pthread_mutex_unlock(&authority->lock);
    return is_ready;
}

int peer_authority_session(struct peer_authority *authority, uint64_t session_id,
                           uint64_t session_epoch, struct peer_local_registration *out)
{
    pthread_mutex_lock(&authority->lock);
    const struct peer_local_registration *registration =
        find_session(authority, session_id, session_epoch);
    bool is_live = registration && registration->state == PEER_REGISTRATION_ACTIVE;
    if (is_live)
        *out = *registration;
    pthread_mutex_unlock(&authority->lock);
    return is_live;
}

int peer_authority_local(struct peer_authority *authority, const char *pod_uid,
                         struct peer_local_registration *out)
{
    bool is_found = false;
    pthread_mutex_lock(&authority->lock);
    for (unsigned i = 0; !is_found && i < authority->capacity; i++) {
        const struct peer_local_registration *registration = &authority->registrations[i];
        is_found = registration->state == PEER_REGISTRATION_ACTIVE &&
                   !strcmp(registration->identity.pod_uid, pod_uid);
        if (is_found)
            *out = *registration;
    }
    pthread_mutex_unlock(&authority->lock);
    return is_found;
}

int peer_authority_watch(struct peer_authority *authority, uint64_t session_id,
                         uint64_t session_epoch, const _Atomic unsigned **active)
{
    int error = 0;
    pthread_mutex_lock(&authority->lock);
    struct peer_local_registration *registration =
        find_session(authority, session_id, session_epoch);
    if (!registration || registration->state != PEER_REGISTRATION_ACTIVE) {
        error = ESTALE;
    } else if (registration->peer_references == UINT_MAX) {
        error = EOVERFLOW;
    } else {
        registration->peer_references++;
        *active = &authority->active[registration - authority->registrations];
    }
    pthread_mutex_unlock(&authority->lock);
    return error;
}

int peer_authority_unhold(struct peer_authority *authority, uint64_t session_id,
                          uint64_t session_epoch)
{
    int error = 0;
    pthread_mutex_lock(&authority->lock);
    struct peer_local_registration *registration =
        find_session(authority, session_id, session_epoch);
    if (!registration)
        error = ENOENT;
    else if (!registration->peer_references)
        error = EINVAL;
    else
        registration->peer_references--;
    pthread_mutex_unlock(&authority->lock);
    return error;
}

/* ---- Retirement ---------------------------------------------------------- */

void peer_authority_retire_all(struct peer_authority *authority)
{
    if (!authority)
        return;
    pthread_mutex_lock(&authority->lock);
    for (unsigned i = 0; i < authority->capacity; i++)
        retire(authority, &authority->registrations[i]);
    pthread_mutex_unlock(&authority->lock);
}

void peer_authority_retire_session(struct peer_authority *authority, uint64_t session_id,
                                   uint64_t session_epoch)
{
    if (!authority)
        return;
    pthread_mutex_lock(&authority->lock);
    struct peer_local_registration *registration =
        find_session(authority, session_id, session_epoch);
    if (registration)
        retire(authority, registration);
    pthread_mutex_unlock(&authority->lock);
}

void peer_authority_retire_nonce(struct peer_authority *authority,
                                 const uint8_t nonce[DMESH_REG_NONCE_SIZE])
{
    pthread_mutex_lock(&authority->lock);
    struct peer_local_registration *registration = find_nonce(authority, nonce);
    if (registration)
        retire(authority, registration);
    pthread_mutex_unlock(&authority->lock);
}

void peer_authority_retire_sealed(struct peer_authority *authority)
{
    pthread_mutex_lock(&authority->lock);
    for (unsigned i = 0; i < authority->capacity; i++)
        if (!authority->registrations[i].dedicated_function)
            retire(authority, &authority->registrations[i]);
    pthread_mutex_unlock(&authority->lock);
}

int peer_authority_nonce_present(struct peer_authority *authority,
                                 const uint8_t nonce[DMESH_REG_NONCE_SIZE])
{
    pthread_mutex_lock(&authority->lock);
    bool is_present = find_nonce(authority, nonce) != NULL;
    pthread_mutex_unlock(&authority->lock);
    return is_present;
}

int peer_authority_sealed_retiring(struct peer_authority *authority)
{
    bool is_retiring = false;
    pthread_mutex_lock(&authority->lock);
    for (unsigned i = 0; !is_retiring && i < authority->capacity; i++)
        is_retiring = authority->registrations[i].state == PEER_REGISTRATION_RETIRING &&
                      !authority->registrations[i].dedicated_function;
    pthread_mutex_unlock(&authority->lock);
    return is_retiring;
}

int peer_authority_retiring(struct peer_authority *authority, unsigned *cursor,
                            struct peer_local_registration *out)
{
    bool is_found = false;
    pthread_mutex_lock(&authority->lock);
    while (!is_found && *cursor < authority->capacity) {
        const struct peer_local_registration *registration =
            &authority->registrations[(*cursor)++];
        is_found = registration->state == PEER_REGISTRATION_RETIRING;
        if (is_found)
            *out = *registration;
    }
    pthread_mutex_unlock(&authority->lock);
    return is_found;
}

int peer_authority_retired_done(struct peer_authority *authority, uint64_t session_id,
                                uint64_t session_epoch)
{
    int error = 0;
    pthread_mutex_lock(&authority->lock);
    struct peer_local_registration *registration =
        find_session(authority, session_id, session_epoch);
    if (!registration)
        error = ENOENT;
    else if (registration->state != PEER_REGISTRATION_RETIRING || registration->peer_references)
        error = EBUSY;
    else
        memset(registration, 0, sizeof(*registration));
    pthread_mutex_unlock(&authority->lock);
    return error;
}
