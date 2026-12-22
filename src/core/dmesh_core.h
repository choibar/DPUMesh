#ifndef DMESH_CORE_H
#define DMESH_CORE_H

/* What the socket façade uses of the core beyond <dpumesh/dmesh.h>. */
#include <dpumesh/dmesh.h>

/* The exit status of a process that lost its transport session (EX_TEMPFAIL). */
#define DMESH_EXIT_LOST 75

/* dmesh_create_qp for a service id (service_resolve.h). */
dmesh_qp_t *dmesh_qp_open(dmesh_channel_t *channel, int service_id);
/* Ends the sending half: the peer reads end of stream after everything posted,
 * and the QP receives on until the peer ends too. Waits, for a bounded time,
 * until the DPU copied what was posted. EBADMSG when it did not; the call can be
 * repeated. */
int dmesh_send_fin(dmesh_qp_t *qp);
/* Makes the QP's fd readable if its poller stopped before the QP was empty. */
void dmesh_qp_wake_if_pending(dmesh_qp_t *qp);

#endif
