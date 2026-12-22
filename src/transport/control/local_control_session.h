#ifndef DMESH_LOCAL_CONTROL_SESSION_H
#define DMESH_LOCAL_CONTROL_SESSION_H

#include "peer_authority.h"

/* The control connection from the paired host, the topology file, and the
 * registrations that rest on them. The host side is its trusted daemon
 * (dpumeshd or the DRA driver) over mutual TLS; Pod assertions arrive on Comch
 * and are checked against this connection. The dispatcher owns the object and
 * calls it from one thread. DPU-to-DPU control is in peer_control_session.h. */
struct local_control_session;

/* Leaves *out NULL unless DMESH_PEER_REGISTRATION=1. Every other setting is then
 * mandatory: a partial configuration is an error, never an unauthenticated
 * mode. Returns 0 or an errno, as do register and free. */
int local_control_session_new(unsigned capacity, struct local_control_session **out);
/* EBUSY while a registration is still in use. */
int local_control_session_free(struct local_control_session *);

/* One step of the connection, and a look at the topology file once a second. */
void local_control_session_progress(struct local_control_session *);
/* The host is connected and the topology was verified within three seconds. */
int local_control_session_healthy(struct local_control_session *);
/* NULL when there is no session. */
struct peer_authority *local_control_session_authority(struct local_control_session *);
int local_control_session_register(struct local_control_session *, uint64_t session_id,
                                   uint64_t session_epoch,
                                   const uint8_t nonce[DMESH_REG_NONCE_SIZE],
                                   const struct dmesh_registration_assertion_msg *);

#endif
