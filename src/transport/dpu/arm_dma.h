#ifndef DMESH_ARM_DMA_H
#define DMESH_ARM_DMA_H

#include <stdint.h>
#include <doca_error.h>

/*
 * Host <-> DPU transfers driven by the worker's Arm core instead of DPA
 * threads (measurement of DPUMesh without the DPA). DMESH_ARM_DMA, read once:
 *   fwd   host -> DPU by the Arm core, DPU -> host by the reverse DPA thread
 *   rev   DPU -> host by the Arm core, host -> DPU by the pod mux DPA thread
 *   both  every transfer by the Arm core; no DPA thread runs
 * Unset: the DPA paths (dpa_mux.h, ec_rev.h). The host library and every
 * layout it shares with the DPU stay as they are.
 *
 * The Arm core runs the DPA threads' steps unchanged, and only the steps: no
 * batching or coalescing the DPA paths do not do. What a DPA thread does with
 * a load or a store of host memory is a DMA task here, of the flow's own
 * doca_dma context on the worker's data PE, so all of it runs on the worker's
 * thread.
 *
 * Forward (run_dma_mux): per session and worker one read of the tail table
 * line(s) holding open rings, issued again as soon as the last one completed
 * (the DPA thread polls them the same way). A ring whose tail moved gets a
 * read of each new descriptor and one copy per descriptor into the staging;
 * after each completion its progress (consumer_head, completed_bytes) is
 * written back to the host ring's ctrl. Staging and the reader's release
 * follow the DPA's rules.
 *
 * Reverse (run_ec_rev): per batch, once the host has room, one copy into the
 * host's data ring; once it and every batch before it landed, its 16 B
 * descriptor; once that landed, a new value of the flow slot's wake word. The
 * host's cursor is read when the last value read leaves too little room.
 *
 * Two DMA writes of one host word could land in either order, so the ring's
 * ctrl has one write in flight and the latest values follow it.
 *
 * The entry points mirror dpa_mux.h and ec_rev.h, which call them when the
 * mode covers their direction.
 */

struct objects;
struct dmesh_conn;

#define DMESH_ARM_FWD 1
#define DMESH_ARM_REV 2

/* DMESH_ARM_DMA, read once: DMESH_ARM_FWD | DMESH_ARM_REV bits, 0 = off. */
int dmesh_arm_dma_mode(void);

#ifdef DOCA_ARCH_DPU

/* Forward (dpa_mux.h) */
doca_error_t dmesh_arm_fwd_init(struct objects *objs);
doca_error_t dmesh_arm_fwd_add(struct dmesh_conn *conn);
doca_error_t dmesh_arm_fwd_del_step(struct dmesh_conn *conn);
void dmesh_arm_fwd_release(struct dmesh_conn *conn);
doca_error_t dmesh_arm_fwd_rx_consumed(struct dmesh_conn *conn, uint32_t pos);
uint32_t dmesh_arm_fwd_error(struct dmesh_conn *conn);

/* Reverse (ec_rev.h) */
doca_error_t dmesh_arm_rev_init(struct objects *objs);
doca_error_t dmesh_arm_rev_conn_setup(struct dmesh_conn *conn);
doca_error_t dmesh_arm_rev_conn_handles(struct dmesh_conn *conn, uint32_t ring);
doca_error_t dmesh_arm_rev_post(struct dmesh_conn *conn, uint64_t seq, uint32_t pos, uint32_t len,
                                uint64_t src_addr, uint64_t cum_bytes);
int dmesh_arm_rev_reap(struct dmesh_conn *conn);
doca_error_t dmesh_arm_rev_quiesce_step(struct dmesh_conn *conn);
void dmesh_arm_rev_conn_reset(struct dmesh_conn *conn);

#endif

#endif
