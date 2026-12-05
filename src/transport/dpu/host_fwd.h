#ifndef DMESH_HOST_FWD_H
#define DMESH_HOST_FWD_H

#include <stddef.h>
#include <stdint.h>
#include <doca_error.h>

/*
 * Host -> DPU by the host CPU (DMESH_HOST_FWD=1, measurement of DPUMesh
 * without the DPA; DPU -> host then goes by the Arm core, DMESH_ARM_DMA=rev).
 *
 * The host does the DPA thread's forward steps itself: it copies each post
 * with a DMA of its own into the flow's staging on the DPU, then tells the
 * worker. The worker keeps, per connection slot, a DOCA Sync Event whose
 * value word is in DPU memory and a wait task on it on the worker's data PE;
 * the host sets the event (its exported handle) after its copy completed, to
 * a value that carries the slot's tag, the posts and the bytes of the flow so
 * far. The worker delivers the new bytes of the staging and waits again. The
 * staging is one byte ring: a post that crosses its end is two copies. The
 * worker publishes how far the reader released the staging in a word the
 * host reads with a DMA when its copy would not fit.
 *
 * READY carries what the host needs (struct dmesh_host_fwd_ready).
 */

#include "host_fwd_proto.h"

int dmesh_host_fwd_on(void);

#ifdef DOCA_ARCH_DPU
struct objects;
struct dmesh_conn;

doca_error_t dmesh_host_fwd_init(struct objects *objs);
doca_error_t dmesh_host_fwd_add(struct dmesh_conn *conn);
/* READY's payload for a flow the host copies to; returns its length. */
size_t dmesh_host_fwd_ready(struct dmesh_conn *conn, uint8_t *out, size_t cap);
doca_error_t dmesh_host_fwd_del_step(struct dmesh_conn *conn);
void dmesh_host_fwd_release(struct dmesh_conn *conn);
doca_error_t dmesh_host_fwd_rx_consumed(struct dmesh_conn *conn, uint32_t pos);
#endif

#endif
