/* rprobe DPA kernel. Two DPU-owned reverse paths:
 *  FWD  (path B): fused dma_copy on a MsgQ producer; the copy lands in the host
 *       window and its immediate goes to the DPU ARM, which relays it to the
 *       host consumer with its own Comch producer.
 *  DESC (path E): plain DMA (async ops) into the host window; on its completion
 *       the DPA stores the descriptor into the host's ring itself, and only when
 *       the host is armed asks the ARM (MsgQ imm-only) to wake it. */
#include "doca_dpa_dev.h"
#include "doca_dpa_dev_comch_msgq.h"
#include "doca_dpa_dev_buf.h"
#include "doca_dpa_dev_sync_event.h"
#include "dpaintrin.h"
#include "rp.h"

#ifdef RP_TRACE
#define RP_MARK(c, n) do { (c)->where = (n); __dpa_thread_window_writeback(); } while (0)
#else
#define RP_MARK(c, n) do { (void)(c); } while (0)
#endif

__dpa_rpc__ uint64_t rp_init_rpc(doca_dpa_dev_comch_consumer_t consumer, uint32_t n)
{
	doca_dpa_dev_comch_consumer_ack(consumer, n);
	return 0;
}

static inline volatile struct rp_ctl *ctl_of(struct rp_tls *t)
{
	return (volatile struct rp_ctl *)doca_dpa_dev_mmap_get_external_ptr(t->ctl_mmap, t->ctl_addr);
}
static inline volatile uint64_t *host_word(struct rp_tls *t, uint64_t off)
{
	return (volatile uint64_t *)doca_dpa_dev_mmap_get_external_ptr((doca_dpa_dev_mmap_t)t->dst_mmap,
								      t->dst_addr + off);
}

/* Host memory read: through the buf array (like the forward ring) or the mmap pointer. */
static inline uint64_t host_read(struct rp_tls *t, uint64_t off)
{
	volatile uint64_t *p;
	if (t->read_via_arr)
		p = (volatile uint64_t *)(doca_dpa_dev_buf_get_external_ptr(
			doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)t->win_arr, t->idx)) + off);
	else
		p = host_word(t, off);
	__dpa_thread_window_read_inv();
	return *p;
}

static inline uint64_t stride_of(uint32_t size)
{
	uint64_t s = ((uint64_t)size + RP_SLOT_ALIGN - 1) & ~(uint64_t)(RP_SLOT_ALIGN - 1);
	return s ? s : RP_SLOT_ALIGN;
}

static void place(struct rp_tls *t, uint64_t i, uint32_t size, uint64_t *slot, uint64_t *pos)
{
	uint64_t stride = stride_of(size);
	*slot = i % (t->src_len / stride);
	*pos = RP_DATA_OFF + (i % ((t->dst_len - RP_DATA_OFF) / stride)) * stride;
}

/* Path B: one fused copy whose immediate goes to the ARM (size 0: imm only). */
static int issue_fwd(struct rp_tls *t, uint64_t seq, uint64_t i, uint32_t size, uint16_t kind)
{
	uint64_t slot = 0, pos = 0;
	struct rp_imm m;
	volatile struct rp_ctl *c = ctl_of(t);
	RP_MARK(ctl_of(t), 4);
	if (doca_dpa_dev_comch_producer_is_consumer_empty(t->fp, (uint32_t)t->arm_cons))
		return 0;
	if (size)
		place(t, i, size, &slot, &pos);
	m.seq = seq;
	m.pos = (uint32_t)pos;
	m.len = size;
	m.src = (uint32_t)slot;
	m.kind = kind;
	m.thread = (uint16_t)t->idx;
	m.t = __dpa_thread_time();
	if (size == 0)
		doca_dpa_dev_comch_producer_post_send_imm_only(t->fp, (uint32_t)t->arm_cons, (const uint8_t *)&m,
							       sizeof(m), DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
	else
		doca_dpa_dev_comch_producer_dma_copy(t->fp, (uint32_t)t->arm_cons, (doca_dpa_dev_mmap_t)t->dst_mmap,
						     t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
						     t->src_addr + slot * stride_of(size), size, (const uint8_t *)&m,
						     sizeof(m), DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
	t->f_issued++;
	RP_MARK(ctl_of(t), 5);
	return 1;
}

/* Path E: plain DMA; the descriptor is published on its completion. */
static int issue_desc(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t seq, uint64_t i, uint32_t size,
		      int stream)
{
	uint64_t slot, pos;
	if (t->fifo_tail - t->fifo_head >= RP_FIFO)
		return 0;
	/* ring credit: never more than RP_DESC_N - 2 unconsumed descriptors */
	if (seq - t->host_consumed > RP_DESC_N - 2) {
		t->host_consumed = host_read(t, RP_CURSOR_OFF);
		ctl_of(t)->cursor_reads++;
		if (seq - t->host_consumed > RP_DESC_N - 2) {
			ctl_of(t)->credit_full++;
			return 0;
		}
	}
	place(t, i, size, &slot, &pos);
	RP_MARK(ctl_of(t), 2);
	doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos,
				 (doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr + slot * stride_of(size), size,
				 DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
	uint64_t f = t->fifo_tail % RP_FIFO;
	t->fifo_seq[f] = seq;
	t->fifo_meta[f] = pos << 32 | size;
	t->fifo_src[f] = slot << 2 | (uint64_t)(stream != 0);
	t->fifo_tail++;
	t->a_issued++;
	RP_MARK(ctl_of(t), 3);
	return 1;
}

/* Path E2: data DMA, then the descriptor DMA'd from DPA heap on the same
 * queue, without waiting in between; the queue's order is the publication. */
static int issue_desc2(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t seq, uint64_t i, uint32_t size,
		       int stream)
{
	uint64_t slot, pos;
	if (t->fifo_tail - t->fifo_head + 2 > RP_FIFO)
		return 0;
	if (seq - t->host_consumed > RP_DESC_N - 2) {
		t->host_consumed = host_read(t, RP_CURSOR_OFF);
		ctl_of(t)->cursor_reads++;
		if (seq - t->host_consumed > RP_DESC_N - 2) {
			ctl_of(t)->credit_full++;
			return 0;
		}
	}
	place(t, i, size, &slot, &pos);
	doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos,
				 (doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr + slot * stride_of(size), size,
				 DOCA_DPA_DEV_SUBMIT_FLAG_NONE);
	uint64_t ds = (seq % RP_DESC_N) * RP_DESC_SZ;
	struct rp_imm *d = (struct rp_imm *)(t->dstage + ds);
	d->seq = seq;
	d->pos = (uint32_t)pos;
	d->len = size;
	d->src = (uint32_t)slot;
	d->kind = RP_K_DESC;
	d->thread = (uint16_t)t->idx;
	d->t = __dpa_thread_time();
	__dpa_thread_memory_writeback();
	doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + ds,
				 (doca_dpa_dev_mmap_t)t->dstage_mmap, t->dstage + ds, sizeof(struct rp_imm),
				 DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
	uint64_t f = t->fifo_tail % RP_FIFO;
	t->fifo_seq[f] = seq;
	t->fifo_meta[f] = pos << 32 | size;
	t->fifo_src[f] = slot << 2 | (uint64_t)(stream != 0) | 4ull << 60; /* data op */
	t->fifo_tail++;
	f = t->fifo_tail % RP_FIFO;
	t->fifo_seq[f] = seq;
	t->fifo_meta[f] = pos << 32 | size;
	t->fifo_src[f] = slot << 2 | 2 | (uint64_t)(stream != 0); /* descriptor op */
	t->fifo_tail++;
	t->a_issued += 2;
	return 1;
}

/* Store a descriptor into the host ring: fields first, the sequence last. */
static void publish(struct rp_tls *t, uint64_t seq, uint64_t meta, uint64_t src)
{
	volatile uint64_t *d = host_word(t, (seq % RP_DESC_N) * RP_DESC_SZ);
	struct rp_imm m;
	m.seq = seq;
	m.pos = (uint32_t)(meta >> 32);
	m.len = (uint32_t)meta;
	m.src = (uint32_t)(src >> 2);
	m.kind = RP_K_DESC;
	m.thread = (uint16_t)t->idx;
	m.t = __dpa_thread_time();
	const uint64_t *w = (const uint64_t *)&m;
	d[1] = w[1];
	d[2] = w[2];
	d[3] = w[3];
	__dpa_thread_window_writeback();
	d[0] = seq;
	__dpa_thread_window_writeback();
	t->pub_seq = seq;
	RP_MARK(ctl_of(t), 7);
}

static void drain(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t now, uint64_t mode)
{
	doca_dpa_dev_completion_element_t e;
	int n = 0;

	RP_MARK(ctl_of(t), 6);
	/* async ops: in submission order */
	while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->acomp, &e)) {
		uint32_t type = doca_dpa_dev_get_completion_type(e);
		doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->acomp, 1);
		n++;
		t->a_done++;
		ctl_of(t)->last_type = type;
		if (t->fifo_head == t->fifo_tail) {
			ctl_of(t)->bad++;
			continue;
		}
		uint64_t f = t->fifo_head % RP_FIFO, seq = t->fifo_seq[f], meta = t->fifo_meta[f], src = t->fifo_src[f];
		t->fifo_head++;
		if (src >> 60) { /* E2 data op: its descriptor follows on the queue */
			if (type != DOCA_DPA_DEV_COMP_SEND)
				ctl_of(t)->r3++;
			continue;
		}
		if (type == DOCA_DPA_DEV_COMP_SEND && !(src & 2))
			publish(t, seq, meta, src);
		if ((src & 1) && t->op_active) {
			t->s_done++;
			t->s_progress = now;
			if (type == DOCA_DPA_DEV_COMP_SEND)
				t->s_ok++;
			else
				t->s_err++;
		} else if (type == DOCA_DPA_DEV_COMP_SEND) {
			ctl_of(t)->r2++;
		} else {
			ctl_of(t)->r3++;
		}
		/* path E wake: the host sleeps for this sequence */
		if ((mode / 10 == RP_PATH_DESC_WAKE || mode / 10 == RP_PATH_DESC2_WAKE) && type == DOCA_DPA_DEV_COMP_SEND) {
			uint64_t armed = host_read(t, RP_ARMED_OFF);
			ctl_of(t)->armed_reads++;
			if (armed != 0 && armed <= seq) {
				if (issue_fwd(t, seq, 0, 0, RP_K_WAKE))
					ctl_of(t)->wakes++;
			}
		}
	}
	if (n)
		doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->acomp);

	n = 0;
	while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->fcomp, &e)) {
		uint32_t type = doca_dpa_dev_get_completion_type(e);
		doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->fcomp, 1);
		t->f_done++;
		n++;
		if (t->op_active && t->s_kind == RP_S_FWD && t->s_done < t->s_sub) {
			t->s_done++;
			t->s_progress = now;
			if (type == DOCA_DPA_DEV_COMP_SEND)
				t->s_ok++;
			else
				t->s_err++;
		} else if (type != DOCA_DPA_DEV_COMP_SEND) {
			ctl_of(t)->r3++;
		}
	}
	if (n)
		doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->fcomp);
}

static void finish_op(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t now, uint64_t tmo)
{
	ctl_of(t)->ok = t->s_ok;
	ctl_of(t)->err = t->s_err;
	ctl_of(t)->tmo = tmo;
	ctl_of(t)->sub = t->s_sub;
	ctl_of(t)->done = t->s_done;
	ctl_of(t)->cw = t->s_cw;
	ctl_of(t)->t0 = t->s_t0;
	ctl_of(t)->t1 = now;
	ctl_of(t)->inflight = (t->a_issued - t->a_done) + (t->f_issued - t->f_done);
	__dpa_thread_window_writeback();
	ctl_of(t)->done_seq = t->seen_cmd;
	__dpa_thread_window_writeback();
	t->op_active = 0;
}

static void start_cmd(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t now)
{
	uint64_t op = ctl_of(t)->op;

	t->seen_cmd = ctl_of(t)->cmd_seq;
	if (op == OP_CAL) {
		ctl_of(t)->r0 = __dpa_thread_time();
		__dpa_thread_window_writeback();
		ctl_of(t)->done_seq = t->seen_cmd;
		__dpa_thread_window_writeback();
	} else if (op == OP_STREAM) {
		t->s_size = ctl_of(t)->a[0];
		t->s_count = ctl_of(t)->a[1];
		t->s_depth = ctl_of(t)->a[2] ? ctl_of(t)->a[2] : 1;
		t->s_kind = ctl_of(t)->a[5];
		t->s_tmo = ctl_of(t)->a7 * (ctl_of(t)->ticks_per_us ? ctl_of(t)->ticks_per_us : 1);
		t->s_sub = t->s_done = t->s_ok = t->s_err = t->s_cw = 0;
		t->s_t0 = now;
		t->s_progress = now;
		t->op_active = 1;
		/* a new stream restarts the descriptor sequence; the host reset its ring */
		t->host_consumed = 0;
		t->pub_seq = 0;
	} else if (op == OP_ABENCH) {
		/* tight loop inside one activation: no ARM-memory reads per op */
		uint32_t size = (uint32_t)ctl_of(t)->a[0];
		uint64_t depth = ctl_of(t)->a[1], mode = ctl_of(t)->a[2], win_us = ctl_of(t)->a[3];
		uint64_t tpu = ctl_of(t)->ticks_per_us ? ctl_of(t)->ticks_per_us : 1;
		uint64_t sub = 0, done = 0, errs = 0, t0 = __dpa_thread_time(), now = t0, credit = 0;
		doca_dpa_dev_completion_element_t e;
		doca_dpa_dev_completion_t comp = (doca_dpa_dev_completion_t)(mode == 2 ? t->fcomp : t->acomp);
		if (mode == 5 || mode == 6) {
			/* cycles in one post: 5 = fused msgq copy, 6 = post_buf_memcpy on buf array elements */
			uint64_t c_post = 0, x, c_start = __dpa_thread_cycles();
			doca_dpa_dev_completion_t cp = (doca_dpa_dev_completion_t)(mode == 5 ? t->fcomp : t->acomp);
			doca_dpa_dev_buf_t sb = 0, db = 0;
			if (mode == 6) {
				sb = doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)t->src_arr, 0);
				db = doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)t->win_arr, t->idx);
			}
			while (now - t0 < win_us * tpu) {
				while (sub - done < depth) {
					uint64_t slot, pos;
					place(t, sub, size, &slot, &pos);
					if (mode == 5) {
						if (doca_dpa_dev_comch_producer_is_consumer_empty(t->fp, (uint32_t)t->arm_cons)) {
							credit++;
							break;
						}
						struct rp_imm m = {.seq = 0, .pos = (uint32_t)pos, .len = size, .kind = 99};
						x = __dpa_thread_cycles();
						doca_dpa_dev_comch_producer_dma_copy(t->fp, (uint32_t)t->arm_cons,
							(doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
							t->src_addr + slot * stride_of(size), size, (const uint8_t *)&m, sizeof(m),
							DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
						c_post += __dpa_thread_cycles() - x;
					} else {
						x = __dpa_thread_cycles();
						doca_dpa_dev_buf_set_addr(sb, t->src_addr + (slot % 16) * stride_of(size));
						doca_dpa_dev_buf_set_len(sb, size);
						doca_dpa_dev_buf_set_addr(db, t->dst_addr + pos);
						doca_dpa_dev_buf_set_len(db, size);
						doca_dpa_dev_post_buf_memcpy((doca_dpa_dev_async_ops_t)t->ops, db, sb,
									     DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
						c_post += __dpa_thread_cycles() - x;
					}
					sub++;
				}
				while (doca_dpa_dev_get_completion(cp, &e)) {
					if (doca_dpa_dev_get_completion_type(e) != DOCA_DPA_DEV_COMP_SEND)
						errs++;
					doca_dpa_dev_completion_ack(cp, 1);
					done++;
				}
				now = __dpa_thread_time();
			}
			uint64_t t1c = now, cyc = __dpa_thread_cycles() - c_start;
			while (done < sub && __dpa_thread_time() - t1c < 100000 * tpu)
				while (doca_dpa_dev_get_completion(cp, &e)) {
					doca_dpa_dev_completion_ack(cp, 1);
					done++;
				}
			doca_dpa_dev_completion_request_notification(cp);
			if (mode == 5)
				t->f_issued += sub, t->f_done += done;
			else
				t->a_issued += sub, t->a_done += done;
			ctl_of(t)->r0 = t1c - t0;
			ctl_of(t)->r1 = sub;
			ctl_of(t)->r2 = c_post;
			ctl_of(t)->r3 = errs;
			ctl_of(t)->t0 = cyc;
			ctl_of(t)->t1 = done;
			__dpa_thread_window_writeback();
			ctl_of(t)->done_seq = t->seen_cmd;
			__dpa_thread_window_writeback();
			return;
		}
		if (mode == 7) {
			/* flags: a4 = flush every k posts (others NONE), a5 = 1 adds OPTIMIZE_REPORTS */
			uint64_t k_fl = ctl_of(t)->a[4], opt = ctl_of(t)->a[5], c_post = 0, x, c_start = __dpa_thread_cycles();
			while (now - t0 < win_us * tpu) {
				while (sub - done < depth) {
					uint64_t slot, pos;
					uint32_t fl = (k_fl <= 1 || sub % k_fl == k_fl - 1) ? DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH
										  : DOCA_DPA_DEV_SUBMIT_FLAG_NONE;
					if (opt)
						fl |= DOCA_DPA_DEV_SUBMIT_FLAG_OPTIMIZE_REPORTS;
					place(t, sub, size, &slot, &pos);
					x = __dpa_thread_cycles();
					doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap,
						t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
						t->src_addr + slot * stride_of(size), size, fl);
					c_post += __dpa_thread_cycles() - x;
					sub++;
				}
				while (doca_dpa_dev_get_completion(comp, &e)) {
					if (doca_dpa_dev_get_completion_type(e) != DOCA_DPA_DEV_COMP_SEND)
						errs++;
					doca_dpa_dev_completion_ack(comp, 1);
					done++;
				}
				now = __dpa_thread_time();
			}
			uint64_t t1c = now, cyc = __dpa_thread_cycles() - c_start;
			/* a final flush so nothing stays queued */
			if (k_fl > 1 && sub % k_fl) {
				uint64_t slot, pos;
				place(t, sub, size, &slot, &pos);
				doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap,
					t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr + slot * stride_of(size),
					size, DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
				sub++;
			}
			while (done < sub && __dpa_thread_time() - t1c < 200000 * tpu)
				while (doca_dpa_dev_get_completion(comp, &e)) {
					doca_dpa_dev_completion_ack(comp, 1);
					done++;
				}
			doca_dpa_dev_completion_request_notification(comp);
			t->a_issued += sub;
			t->a_done += done;
			ctl_of(t)->r0 = t1c - t0;
			ctl_of(t)->r1 = sub;
			ctl_of(t)->r2 = c_post;
			ctl_of(t)->r3 = errs;
			ctl_of(t)->t0 = cyc;
			ctl_of(t)->t1 = done;
			__dpa_thread_window_writeback();
			ctl_of(t)->done_seq = t->seen_cmd;
			__dpa_thread_window_writeback();
			return;
		}
		if (mode == 4) {
			/* cycles inside the calls: post, get_completion (hit and miss) */
			uint64_t c_post = 0, c_comp = 0, n_comp_calls = 0, c_start = __dpa_thread_cycles(), x;
			while (now - t0 < win_us * tpu) {
				while (sub - done < depth) {
					uint64_t slot, pos;
					place(t, sub, size, &slot, &pos);
					x = __dpa_thread_cycles();
					doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap,
						t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
						t->src_addr + slot * stride_of(size), size, DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
					c_post += __dpa_thread_cycles() - x;
					sub++;
				}
				for (;;) {
					x = __dpa_thread_cycles();
					int got = doca_dpa_dev_get_completion(comp, &e);
					c_comp += __dpa_thread_cycles() - x;
					n_comp_calls++;
					if (!got)
						break;
					doca_dpa_dev_completion_ack(comp, 1);
					done++;
				}
				now = __dpa_thread_time();
			}
			uint64_t t1c = now, cyc = __dpa_thread_cycles() - c_start;
			while (done < sub && __dpa_thread_time() - t1c < 100000 * tpu)
				while (doca_dpa_dev_get_completion(comp, &e)) {
					doca_dpa_dev_completion_ack(comp, 1);
					done++;
				}
			doca_dpa_dev_completion_request_notification(comp);
			t->a_issued += sub;
			t->a_done += done;
			ctl_of(t)->r0 = t1c - t0;
			ctl_of(t)->r1 = sub;
			ctl_of(t)->r2 = c_post;
			ctl_of(t)->r3 = c_comp;
			ctl_of(t)->t0 = cyc;
			ctl_of(t)->t1 = n_comp_calls;
			__dpa_thread_window_writeback();
			ctl_of(t)->done_seq = t->seen_cmd;
			__dpa_thread_window_writeback();
			return;
		}
		if (mode == 3) {
			/* nq async ops queues round-robin, depth per queue */
			uint64_t nq = ctl_of(t)->a[4] ? ctl_of(t)->a[4] : 1, qs[4] = {0}, qd[4] = {0};
			while (now - t0 < win_us * tpu) {
				for (uint64_t q = 0; q < nq; q++) {
					while (qs[q] - qd[q] < depth) {
						uint64_t slot, pos;
						place(t, sub, size, &slot, &pos);
						doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->mq_ops[q],
							(doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos,
							(doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr + slot * stride_of(size), size,
							DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
						qs[q]++;
						sub++;
					}
					while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->mq_comp[q], &e)) {
						if (doca_dpa_dev_get_completion_type(e) != DOCA_DPA_DEV_COMP_SEND)
							errs++;
						doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->mq_comp[q], 1);
						qd[q]++;
						done++;
					}
				}
				now = __dpa_thread_time();
			}
			uint64_t t1q = now;
			for (uint64_t q = 0; q < nq; q++) {
				while (qd[q] < qs[q] && __dpa_thread_time() - t1q < 100000 * tpu)
					while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->mq_comp[q], &e)) {
						doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->mq_comp[q], 1);
						qd[q]++;
					}
				doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->mq_comp[q]);
			}
			ctl_of(t)->r0 = t1q - t0;
			ctl_of(t)->r1 = done;
			ctl_of(t)->r2 = errs;
			ctl_of(t)->r3 = nq;
			__dpa_thread_window_writeback();
			ctl_of(t)->done_seq = t->seen_cmd;
			__dpa_thread_window_writeback();
			return;
		}
		while (now - t0 < win_us * tpu) {
			while (sub - done < depth) {
				uint64_t slot, pos;
				place(t, sub, size, &slot, &pos);
				if (mode == 2) {
					if (doca_dpa_dev_comch_producer_is_consumer_empty(t->fp, (uint32_t)t->arm_cons)) {
						credit++;
						break;
					}
					struct rp_imm m = {.seq = 0, .pos = (uint32_t)pos, .len = size, .kind = 99};
					doca_dpa_dev_comch_producer_dma_copy(t->fp, (uint32_t)t->arm_cons,
						(doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
						t->src_addr + slot * stride_of(size), size, (const uint8_t *)&m, sizeof(m),
						DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
				} else {
					doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap,
						t->dst_addr + pos, (doca_dpa_dev_mmap_t)t->src_mmap,
						t->src_addr + slot * stride_of(size), size, DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
				}
				sub++;
			}
			while (doca_dpa_dev_get_completion(comp, &e)) {
				if (doca_dpa_dev_get_completion_type(e) != DOCA_DPA_DEV_COMP_SEND)
					errs++;
				doca_dpa_dev_completion_ack(comp, 1);
				if (mode == 1) {
					volatile uint64_t *d = host_word(t, (done % RP_DESC_N) * RP_DESC_SZ);
					d[1] = done;
					d[2] = size;
					__dpa_thread_window_writeback();
					d[0] = 0; /* never matches a ring seq the host waits for */
					__dpa_thread_window_writeback();
				}
				done++;
			}
			now = __dpa_thread_time();
		}
		/* drain what is left */
		uint64_t t1 = now;
		while (done < sub && __dpa_thread_time() - t1 < 100000 * tpu)
			while (doca_dpa_dev_get_completion(comp, &e)) {
				doca_dpa_dev_completion_ack(comp, 1);
				done++;
			}
		doca_dpa_dev_completion_request_notification(comp);
		if (mode == 2)
			t->f_issued += sub, t->f_done += done;
		else
			t->a_issued += sub, t->a_done += done;
		ctl_of(t)->r0 = t1 - t0;
		ctl_of(t)->r1 = done;
		ctl_of(t)->r2 = errs;
		ctl_of(t)->r3 = credit;
		__dpa_thread_window_writeback();
		ctl_of(t)->done_seq = t->seen_cmd;
		__dpa_thread_window_writeback();
	} else if (op == OP_READCOST) {
		/* a0: count, a1: which access; one access kind per command */
		uint64_t n = ctl_of(t)->a[0], which = ctl_of(t)->a[1], t0, t1, sum = 0;
		ctl_of(t)->where = 100 + which;
		__dpa_thread_window_writeback();
		t0 = __dpa_thread_time();
		if (which == 1) {        /* ARM memory read (ctl block) */
			for (uint64_t i = 0; i < n; i++) {
				__dpa_thread_window_read_inv();
				sum += ctl_of(t)->tail;
			}
		} else if (which == 2) { /* host memory read, mmap external pointer */
			volatile uint64_t *w = host_word(t, RP_CURSOR_OFF);
			for (uint64_t i = 0; i < n; i++) {
				__dpa_thread_window_read_inv();
				sum += *w;
			}
		} else if (which == 3) { /* DPU memory read (source buffer) */
			volatile uint64_t *s = (volatile uint64_t *)doca_dpa_dev_mmap_get_external_ptr(
				(doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr);
			for (uint64_t i = 0; i < n; i++) {
				__dpa_thread_window_read_inv();
				sum += s[i & 7];
			}
		} else if (which == 4) { /* host memory store + writeback */
			volatile uint64_t *d = host_word(t, RP_CURSOR_OFF + 8);
			for (uint64_t i = 0; i < n; i++) {
				*d = i;
				__dpa_thread_window_writeback();
			}
		} else if (which == 5) { /* host memory read, buf array pointer */
			volatile uint64_t *w = (volatile uint64_t *)(doca_dpa_dev_buf_get_external_ptr(
				doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)t->win_arr, t->idx)) + RP_CURSOR_OFF);
			for (uint64_t i = 0; i < n; i++) {
				__dpa_thread_window_read_inv();
				sum += *w;
			}
		} else if (which == 7) { /* re-resolve the ARM-memory pointer, then read */
			for (uint64_t i = 0; i < n; i++) {
				__dpa_thread_window_read_inv();
				sum += ctl_of(t)->tail;
			}
		} else if (which == 8) { /* external pointer resolve only, cycles */
			uint64_t x = __dpa_thread_cycles();
			for (uint64_t i = 0; i < n; i++)
				sum += (uint64_t)(uintptr_t)ctl_of(t);
			ctl_of(t)->late = __dpa_thread_cycles() - x;
		} else if (which == 6) { /* ARM memory store + writeback */
			for (uint64_t i = 0; i < n; i++) {
				ctl_of(t)->late = i;
				__dpa_thread_window_writeback();
			}
		}
		t1 = __dpa_thread_time();
		ctl_of(t)->r0 = t1 - t0;
		ctl_of(t)->t1 = sum;
		ctl_of(t)->where = 200 + which;
		__dpa_thread_window_writeback();
		ctl_of(t)->done_seq = t->seen_cmd;
		__dpa_thread_window_writeback();
	} else {
		ctl_of(t)->done_seq = t->seen_cmd;
		__dpa_thread_window_writeback();
	}
}

static void stream_step(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t now)
{
	RP_MARK(ctl_of(t), 1);
	while (t->s_sub < t->s_count && t->s_sub - t->s_done < t->s_depth) {
		int ok = t->s_kind == RP_S_FWD    ? issue_fwd(t, t->s_sub + 1, t->s_sub, (uint32_t)t->s_size, RP_K_FWD)
			 : t->s_kind == RP_S_DESC2 ? issue_desc2(t, c, t->s_sub + 1, t->s_sub, (uint32_t)t->s_size, 1)
						   : issue_desc(t, c, t->s_sub + 1, t->s_sub, (uint32_t)t->s_size, 1);
		if (!ok) {
			t->s_cw++;
			break;
		}
		t->s_sub++;
		t->s_progress = now;
	}
	if (t->s_done == t->s_count)
		finish_op(t, c, now, 0);
	else if (t->s_tmo && now - t->s_progress > t->s_tmo)
		finish_op(t, c, now, t->s_sub - t->s_done ? t->s_sub - t->s_done : 1);
}

/* A trigger: one copy along the mode's path. */
static void trig(struct rp_tls *t, volatile struct rp_ctl *c, uint64_t seq, uint32_t size, uint64_t mode)
{
	int ok;
	if (mode / 10 == 6)
		ok = issue_fwd(t, seq, 0, 0, 7);
	else if (mode / 10 == RP_PATH_FWD)
		ok = issue_fwd(t, seq, seq, size, RP_K_FWD);
	else if (mode / 10 == RP_PATH_DESC2 || mode / 10 == RP_PATH_DESC2_WAKE)
		ok = issue_desc2(t, c, seq, seq, size, 0);
	else
		ok = issue_desc(t, c, seq, seq, size, 0);
	if (!ok) {
		t->pend_seq = seq;
		t->pend_size = size;
		t->pend_path = mode;
	} else {
		t->pend_seq = 0;
	}
}

/* ---------- lean mode ---------- */
static void lean_trig(struct rp_tls *t, uint64_t seq, uint32_t size)
{
	uint64_t slot, pos, path = (t->lmode - 100) / 10;
	doca_dpa_dev_completion_element_t e;
	place(t, seq, size, &slot, &pos);
	doca_dpa_dev_post_memcpy((doca_dpa_dev_async_ops_t)t->ops, (doca_dpa_dev_mmap_t)t->dst_mmap, t->dst_addr + pos,
				 (doca_dpa_dev_mmap_t)t->src_mmap, t->src_addr + slot * stride_of(size), size,
				 DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
	while (!doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->acomp, &e))
		;
	doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->acomp, 1);
	publish(t, seq, pos << 32 | size, slot << 2);
	if (path == 2) {
		for (int i = 0; i < 1000000 && !issue_fwd(t, seq, 0, 0, RP_K_WAKE); i++)
			;
	} else if (path == 3) {
		volatile uint64_t *w = host_word(t, RP_HSE_OFF);
		*w = seq;
		__dpa_thread_window_writeback();
	}
	t->lean_trigs++;
}

static void rp_lean(struct rp_tls *t)
{
	uint64_t via = (t->lmode - 100) % 10, start = __dpa_thread_time(), budget = 2000;
	doca_dpa_dev_comch_consumer_completion_element_t ke;
	doca_dpa_dev_completion_element_t e;
	int leave = 0;

	for (;;) {
		uint32_t nk = 0;
		while (doca_dpa_dev_comch_consumer_get_completion((doca_dpa_dev_comch_consumer_completion_t)t->kcc, &ke)) {
			uint32_t len = 0;
			const struct rp_kick *k =
				(const struct rp_kick *)doca_dpa_dev_comch_consumer_get_completion_imm(ke, &len);
			struct rp_kick kv = *k;
			doca_dpa_dev_comch_consumer_completion_ack((doca_dpa_dev_comch_consumer_completion_t)t->kcc, 1);
			nk++;
			if (kv.kind == RP_KICK_LEAN) {
				if (kv.seq == 0)
					leave = 1;
				else {
					t->lmode = kv.seq;
					via = (t->lmode - 100) % 10;
				}
			} else if (kv.kind == RP_KICK_TRIG && via == 0) {
				lean_trig(t, kv.seq, kv.size);
			}
		}
		if (nk)
			doca_dpa_dev_comch_consumer_ack((doca_dpa_dev_comch_consumer_t)t->kc, nk);
		if (leave) {
			t->lean = 0;
			doca_dpa_dev_comch_consumer_completion_request_notification(
				(doca_dpa_dev_comch_consumer_completion_t)t->kcc);
			doca_dpa_dev_thread_retrigger();
			return;
		}
		if (via == 1) {
			__dpa_thread_window_read_inv();
			volatile struct rp_ctl *c = ctl_of(t);
			uint64_t tail = c->tail;
			if (tail != t->poll_seen) {
				uint64_t s = c->trig_seq;
				uint32_t sz = (uint32_t)c->trig_size;
				t->poll_seen = tail;
				lean_trig(t, s, sz);
			}
		} else if (via == 2) {
			while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->mq_comp[0], &e)) {
				doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->mq_comp[0], 1);
				t->se_posted = 0;
				__dpa_thread_window_read_inv();
				volatile struct rp_ctl *c = ctl_of(t);
				uint64_t s = c->trig_seq;
				uint32_t sz = (uint32_t)c->trig_size;
				doca_dpa_dev_sync_event_update_set((doca_dpa_dev_sync_event_t)t->se_dpu, 0);
				lean_trig(t, s, sz);
			}
			if (!t->se_posted) {
				doca_dpa_dev_sync_event_post_wait_gt((doca_dpa_dev_async_ops_t)t->mq_ops[0],
								     (doca_dpa_dev_sync_event_t)t->se_dpu, 0);
				t->se_posted = 1;
			}
		}
		while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)t->fcomp, &e)) {
			doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)t->fcomp, 1);
			t->f_done++;
		}
		if (via != 1 || __dpa_thread_time() - start > budget)
			break;
	}
	doca_dpa_dev_comch_consumer_completion_request_notification((doca_dpa_dev_comch_consumer_completion_t)t->kcc);
	doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->fcomp);
	doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->mq_comp[0]);
	if (via == 1)
		doca_dpa_dev_thread_retrigger();
	else
		doca_dpa_dev_thread_reschedule();
}

/* ---------- fleet: many sleeping threads, each answers a kick with a pong ---------- */
__dpa_global__ void rp_fleet(void)
{
	struct rp_ftls *f = (struct rp_ftls *)doca_dpa_dev_thread_get_local_storage();
	doca_dpa_dev_comch_consumer_completion_element_t ke;
	doca_dpa_dev_completion_element_t e;
	uint32_t nk = 0;
	int stop = 0;
	while (doca_dpa_dev_comch_consumer_get_completion((doca_dpa_dev_comch_consumer_completion_t)f->kcc, &ke)) {
		uint32_t len = 0;
		const struct rp_kick *k = (const struct rp_kick *)doca_dpa_dev_comch_consumer_get_completion_imm(ke, &len);
		struct rp_kick kv = *k;
		doca_dpa_dev_comch_consumer_completion_ack((doca_dpa_dev_comch_consumer_completion_t)f->kcc, 1);
		nk++;
		if (kv.kind == RP_KICK_STOP) {
			stop = 1;
			continue;
		}
		struct rp_imm m = {.seq = kv.seq, .kind = 7, .thread = (uint16_t)f->idx, .t = __dpa_thread_time()};
		for (int i = 0; i < 1000000 && doca_dpa_dev_comch_producer_is_consumer_empty(f->fp, (uint32_t)f->arm_cons); i++)
			;
		doca_dpa_dev_comch_producer_post_send_imm_only(f->fp, (uint32_t)f->arm_cons, (const uint8_t *)&m, sizeof(m),
							       DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
		f->pongs++;
	}
	if (nk)
		doca_dpa_dev_comch_consumer_ack((doca_dpa_dev_comch_consumer_t)f->kc, nk);
	while (doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)f->fcomp, &e))
		doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)f->fcomp, 1);
	if (stop) {
		doca_dpa_dev_thread_finish();
		return;
	}
	doca_dpa_dev_comch_consumer_completion_request_notification((doca_dpa_dev_comch_consumer_completion_t)f->kcc);
	doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)f->fcomp);
	doca_dpa_dev_thread_reschedule();
}

__dpa_global__ void rp_main(void)
{
	struct rp_tls *t = (struct rp_tls *)doca_dpa_dev_thread_get_local_storage();
	volatile struct rp_ctl *c = ctl_of(t);
	uint64_t start = __dpa_thread_time(), now = start, tpu, budget, mode = 0, via = 0;
	uint32_t iters = 0;

	if (t->lean) {
		rp_lean(t);
		return;
	}
	__dpa_thread_window_read_inv();
	ctl_of(t)->activations++;
	ctl_of(t)->asleep = 0;
	__dpa_thread_window_writeback();
	tpu = ctl_of(t)->ticks_per_us;
	budget = tpu ? 2000 * tpu : 0;

	for (;;) {
		doca_dpa_dev_comch_consumer_completion_element_t ke;
		uint32_t nk = 0;

		now = __dpa_thread_time();
		__dpa_thread_window_read_inv();
		mode = ctl_of(t)->mode;
		via = mode >= 10 ? mode % 10 : RP_VIA_KICK;

		while (doca_dpa_dev_comch_consumer_get_completion((doca_dpa_dev_comch_consumer_completion_t)t->kcc,
								  &ke)) {
			uint32_t len = 0;
			const struct rp_kick *k =
				(const struct rp_kick *)doca_dpa_dev_comch_consumer_get_completion_imm(ke, &len);
			struct rp_kick kv = *k;
			doca_dpa_dev_comch_consumer_completion_ack((doca_dpa_dev_comch_consumer_completion_t)t->kcc, 1);
			nk++;
			ctl_of(t)->kicks++;
			if (kv.kind == RP_KICK_LEAN && kv.seq) {
				t->lean = 1;
				t->lmode = kv.seq;
				t->se_posted = 0;
				t->poll_seen = ctl_of(t)->tail;
			}
			if (len >= sizeof(kv) && kv.kind == RP_KICK_TRIG && mode >= 10 && via == RP_VIA_KICK) {
				ctl_of(t)->trigs++;
				trig(t, c, kv.seq, kv.size, mode);
			}
		}
		if (nk) {
			doca_dpa_dev_comch_consumer_ack((doca_dpa_dev_comch_consumer_t)t->kc, nk);
			doca_dpa_dev_comch_consumer_completion_request_notification(
				(doca_dpa_dev_comch_consumer_completion_t)t->kcc);
		}
		if (t->lean) {
			doca_dpa_dev_thread_retrigger();
			return;
		}
		if (t->pend_seq)
			trig(t, c, t->pend_seq, (uint32_t)t->pend_size, t->pend_path);

		drain(t, c, now, mode);

		if (ctl_of(t)->stop) {
			if (t->stop_t == 0)
				t->stop_t = now;
			if ((t->a_issued == t->a_done && t->f_issued == t->f_done) ||
			    (tpu && now - t->stop_t > 500000 * tpu) || (!tpu && iters > 1000000)) {
				ctl_of(t)->inflight = t->a_issued - t->a_done;
				ctl_of(t)->r1 = t->f_issued - t->f_done;
				ctl_of(t)->stopped = 1;
				__dpa_thread_window_writeback();
				doca_dpa_dev_thread_finish();
				return;
			}
		} else {
			if (ctl_of(t)->cmd_seq != t->seen_cmd && !t->op_active)
				start_cmd(t, c, now);
			if (t->op_active)
				stream_step(t, c, now);
			if (mode >= 10 && (via == RP_VIA_POLL || via == RP_VIA_TAILK) && ctl_of(t)->tail != t->poll_seen) {
				uint64_t tail = ctl_of(t)->tail;
				ctl_of(t)->polls++;
				trig(t, c, ctl_of(t)->trig_seq, (uint32_t)ctl_of(t)->trig_size, mode);
				t->poll_seen = tail;
			}
		}

		iters++;
		if (budget ? now - start > budget : iters > 50000)
			break;
		int idle = !t->op_active && !ctl_of(t)->stop && t->pend_seq == 0 && ctl_of(t)->cmd_seq == t->seen_cmd &&
			   t->a_issued == t->a_done && t->f_issued == t->f_done;
		if (idle && !(mode >= 10 && via == RP_VIA_POLL)) {
			if (mode >= 10 && via == RP_VIA_TAILK) {
				ctl_of(t)->asleep = 1;
				__dpa_thread_window_writeback();
				__dpa_thread_window_read_inv();
				if (ctl_of(t)->tail != t->poll_seen) {
					ctl_of(t)->asleep = 0;
					__dpa_thread_window_writeback();
					continue;
				}
			}
			break;
		}
	}

	ctl_of(t)->heartbeat++;
	if (t->op_active)
		ctl_of(t)->sub = t->s_sub;
	__dpa_thread_window_writeback();
	doca_dpa_dev_comch_consumer_completion_request_notification((doca_dpa_dev_comch_consumer_completion_t)t->kcc);
	doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->acomp);
	doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)t->fcomp);
	int busy = t->op_active || ctl_of(t)->stop || t->pend_seq || ctl_of(t)->cmd_seq != t->seen_cmd ||
		   (mode >= 10 && via == RP_VIA_POLL);
	if (busy) {
		doca_dpa_dev_thread_retrigger();
		return;
	}
	if (!(mode >= 10 && via == RP_VIA_TAILK)) {
		ctl_of(t)->asleep = 1;
		__dpa_thread_window_writeback();
	}
	doca_dpa_dev_thread_reschedule();
}
