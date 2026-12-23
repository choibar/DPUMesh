#ifndef DMESH_PEER_AUTHORITY_H
#define DMESH_PEER_AUTHORITY_H

#include "peer_identity.h"
#include "peer_topology.h"
#include <stdatomic.h>
#include <stdbool.h>

/* What this DPU may believe: the topology generation it holds, and the Host
 * sessions registered as Pods of that generation.
 *
 * The dispatcher adopts generations. Worker and manager readers hold a view for
 * one progress turn, including any pointers a lookup returned; a displaced view
 * lives until its last reader releases it. */
struct peer_authority;
struct peer_authority_view;

enum peer_registration_state {
    PEER_REGISTRATION_EMPTY,
    PEER_REGISTRATION_ACTIVE,
    PEER_REGISTRATION_RETIRING,
};

struct peer_local_registration {
    uint64_t session_id, session_epoch;
    /* The session arrived on a dedicated host function's representor: its
     * identity is that function's function= binding and holds no seal, so losing
     * the paired host does not revoke it. */
    bool dedicated_function;
    uint16_t function_vhca;
    struct dmesh_identity_claims identity;
    struct dmesh_peer_registration peer;
    uint32_t pod_ip; /* host byte order */
    unsigned peer_references;
    enum peer_registration_state state;
};

/* Functions that can fail return 0 or an errno unless they say otherwise. */
int peer_authority_new(const char *cluster, const char *node, unsigned capacity,
                       struct peer_authority **out);
/* EBUSY while a registration still owns a session, flow or QP. */
int peer_authority_free(struct peer_authority *);

/* ---- Topology ------------------------------------------------------------ */

/* Verifies, parses and takes over a signed document. Registrations the new
 * generation no longer supports start to retire. */
enum dmesh_topology_result peer_authority_adopt(struct peer_authority *, const char *document,
                                                size_t length, const char *key_dir);
/* Version of the generation held, readable without a view. 0 before the first. */
uint64_t peer_authority_generation(struct peer_authority *);
/* NULL before the first generation; the lookups below accept that and find
 * nothing. */
struct peer_authority_view *peer_authority_acquire(struct peer_authority *);
void peer_authority_release(struct peer_authority_view *);

const struct dmesh_topology_tables *peer_authority_tables(const struct peer_authority_view *);
const struct dmesh_gen_pod *peer_authority_pod(const struct peer_authority_view *,
                                               const char *uid);
int peer_authority_pod_in_service(const struct peer_authority_view *, const char *uid,
                                  const char *service_key);
/* 1 when the node is known with a key. `ip_be` is in network byte order. */
int peer_authority_node(const struct peer_authority_view *, const char *node,
                        const uint8_t **key, uint32_t *ip_be, uint16_t *port);
/* 1 when exactly one node has this key. */
int peer_authority_node_by_key(const struct peer_authority_view *, const uint8_t key[32],
                               char node[DMESH_K8S_NAME_MAX]);

/* ---- Registration -------------------------------------------------------- */

/* Registers a session by its sealed assertion. The authenticated paired-host
 * connection supplies control_session and the Comch session its nonce; neither
 * comes from the assertion. A replay is accepted only for that exact live
 * session. EAGAIN: the Pod is not in the topology yet. */
int peer_authority_register(struct peer_authority *, uint64_t session_id,
                            uint64_t session_epoch,
                            const uint8_t control_session[DMESH_CONTROL_SESSION_SIZE],
                            const uint8_t nonce[DMESH_REG_NONCE_SIZE], uint64_t now_sec,
                            const struct dmesh_registration_assertion_msg *);

/* Registers a session that arrived on a dedicated host function (an SF given to
 * one Pod by DRA). The Pod is the topology's function= binding of (this node,
 * vhca); nothing the session sends names it. EAGAIN: the binding or the Pod's
 * placement has not arrived, or the bound Pod is one that released this
 * function. */
int peer_authority_register_function(struct peer_authority *, uint64_t session_id,
                                     uint64_t session_epoch, uint16_t vhca,
                                     const uint8_t nonce[DMESH_REG_NONCE_SIZE]);
/* The node's DRA driver ends a Pod's use of a function before the function can
 * be allocated again: the function's sessions are retired, and a binding of it
 * to that Pod is refused from now on. A session of the function's next Pod thus
 * never takes the released Pod's identity, however late the topology that
 * rebinds it arrives. Returns 1 once no registration on the function remains. */
int peer_authority_release_function(struct peer_authority *, uint16_t vhca,
                                    const char *pod_uid);
/* 1 when a session on vhca would now register as pod_uid: the topology binds it
 * there, the Pod did not release it, and no other Pod's registration on it
 * remains. The DRA driver waits for this before starting the Pod's containers. */
int peer_authority_function_ready(struct peer_authority *, uint16_t vhca, const char *pod_uid);

/* 1 and a copy of the live registration of a session, or of a Pod. */
int peer_authority_session(struct peer_authority *, uint64_t session_id, uint64_t session_epoch,
                           struct peer_local_registration *out);
int peer_authority_local(struct peer_authority *, const char *pod_uid,
                         struct peer_local_registration *out);

/* A peer connection or QP holds the registration until its DMA fence; the
 * dispatcher cannot recycle an otherwise closed Host session while it is held.
 * `active` reads 0 from the moment the registration is revoked, and is valid
 * until unhold. */
int peer_authority_watch(struct peer_authority *, uint64_t session_id, uint64_t session_epoch,
                         const _Atomic unsigned **active);
int peer_authority_unhold(struct peer_authority *, uint64_t session_id, uint64_t session_epoch);

/* ---- Retirement ---------------------------------------------------------- */

/* Revocation is final: a later generation does not undo it. The slot is reused
 * only after its owner reports the session's teardown with retired_done. With
 * no authority (registration is off) there is nothing to retire. */
void peer_authority_retire_all(struct peer_authority *);
void peer_authority_retire_session(struct peer_authority *, uint64_t session_id,
                                   uint64_t session_epoch);
void peer_authority_retire_nonce(struct peer_authority *,
                                 const uint8_t nonce[DMESH_REG_NONCE_SIZE]);
/* Retires what rests on the paired host's seal; function registrations stay. */
void peer_authority_retire_sealed(struct peer_authority *);

int peer_authority_nonce_present(struct peer_authority *,
                                 const uint8_t nonce[DMESH_REG_NONCE_SIZE]);
int peer_authority_sealed_retiring(struct peer_authority *);
/* Copies the next retiring registration at or after *cursor; 0 when none is left. */
int peer_authority_retiring(struct peer_authority *, unsigned *cursor,
                            struct peer_local_registration *out);
int peer_authority_retired_done(struct peer_authority *, uint64_t session_id,
                                uint64_t session_epoch);

#endif
