/* rprobe DPU side: Comch server, DPA process (DPU-owned), per-session DPA
 * threads with async ops (plain DMA into the host window) and MsgQs to/from
 * the ARM; the ARM relays DPA immediates to the host with its own Comch
 * producer, and runs today's push (doca_dma + producer) for comparison. */
#define _GNU_SOURCE
#include <errno.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <doca_buf.h>
#include <doca_buf_array.h>
#include <doca_buf_inventory.h>
#include <doca_comch.h>
#include <doca_comch_consumer.h>
#include <doca_comch_msgq.h>
#include <doca_comch_producer.h>
#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_dma.h>
#include <doca_dpa.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>
#include <doca_sync_event.h>

#include "rp.h"

DOCA_LOG_REGISTER(RPROBE_DPU);

extern doca_dpa_func_t rp_main;
extern doca_dpa_func_t rp_fleet;
extern doca_dpa_func_t rp_init_rpc;
extern struct doca_dpa_app *rp_app;

#define MAX_SESS 4
#define SRC_LEN (64ull << 20)
#define KICK_RECV 64
#define FWD_RECV 512
#define APROD_TASKS 1024
#define DMA_TASKS 256
#define ARM_CHAINS_MAX 64
#define BACKLOG 8192

static const char *E(doca_error_t r) { return doca_error_get_name(r); }
static uint64_t now_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

struct thr {
	struct doca_dpa_thread *th;
	uint64_t tls;
	struct doca_dpa_completion *acomp, *fcomp;
	struct doca_dpa_async_ops *ops, *mq_ops[4];
	struct doca_dpa_completion *mq_comp[4];
	uint64_t dstage;
	struct doca_mmap *dstage_mmap;
	uint32_t dstage_h;
	struct doca_comch_consumer_completion *kcc;
	struct doca_comch_consumer *kc;
	uint32_t kc_id;
	struct doca_comch_producer *fprod; /* DPA datapath, msgq to the ARM */
	struct rp_ctl *ctl;
	struct doca_mmap *ctl_mmap;
	uint32_t ctl_h;
	bool running;
};

struct arm_chain { uint64_t sent; };
struct relay { struct rp_imm m; uint32_t cons; };

struct sess {
	bool used, hello_pending, dead, torn;
	uint64_t dead_ns;
	struct doca_comch_connection *conn;
	uint8_t hello[4096];
	uint32_t hello_len;
	uint32_t ncons, cons[RP_MAX_CONS], nthreads;
	struct doca_mmap *win;
	uint32_t win_h;
	struct doca_buf_arr *win_arr, *src_arr;
	uint64_t win_arr_h, src_arr_h;
	uint64_t win_addr, win_len, part;
	struct thr t[RP_MAX_THREADS];
	struct doca_comch_msgq *kmq, *fmq;
	struct doca_comch_producer *kprod; /* ARM -> DPA kicks */
	struct doca_comch_consumer *fcons[RP_MAX_THREADS]; /* DPA thread k -> ARM, one consumer per producer */
	uint32_t fcons_id[RP_MAX_THREADS];
	struct doca_comch_producer *aprod; /* ARM datapath, on the Comch connection */
	struct doca_dma *dma;
	struct rp_imm aimm[APROD_TASKS];
	uint16_t afree[APROD_TASKS];
	uint32_t nafree;
	struct rp_kick kimm[256];
	uint32_t kimm_i;
	struct relay bl[BACKLOG];
	uint64_t bl_head, bl_tail;
	uint64_t cmd_seq;
	/* command in progress */
	bool cmd_pending, busy;
	struct rp_cmd cmd;
	uint64_t cmd_t0;
	/* ARM stream */
	struct arm_chain ch[ARM_CHAINS_MAX];
	uint64_t as_left_issue, as_done, as_count, as_size, as_err, as_chains, as_t0, as_busy_ns;
	bool as_active;
	/* counters */
	volatile uint64_t pong_seq;
	struct doca_sync_event *se_dpu;  /* ARM -> DPA trigger (lean via 2) */
	uint64_t se_ns, se_n;            /* ARM time in update_set */
	uint64_t trigs, kicks_sent, aprod_err, dma_err, relayed, relay_ns, kick_err, tailk_kicks, task_again, bl_max;
};

static struct doca_dev *dev;
static struct doca_dev_rep *rep;
static struct doca_pe *pe;
static struct doca_comch_server *server;
static struct doca_dpa *dpa;
static uint8_t *src;
static struct doca_mmap *src_mmap;
static uint32_t src_h;
static struct doca_buf_inventory *inv;
static struct sess sess[MAX_SESS];
static volatile int g_stop;
static uint64_t ticks_per_ms;

static void on_sig(int s) { (void)s; g_stop = 1; }

/* ---------- devices ---------- */
static doca_error_t open_dev(const char *pci)
{
	struct doca_devinfo **list;
	uint32_t n;
	doca_error_t r = doca_devinfo_create_list(&list, &n);
	if (r != DOCA_SUCCESS)
		return r;
	r = DOCA_ERROR_NOT_FOUND;
	for (uint32_t i = 0; i < n; i++) {
		uint8_t eq = 0;
		if (doca_devinfo_is_equal_pci_addr(list[i], pci, &eq) == DOCA_SUCCESS && eq) {
			r = doca_dev_open(list[i], &dev);
			break;
		}
	}
	doca_devinfo_destroy_list(list);
	return r;
}

static doca_error_t open_rep(const char *pci)
{
	struct doca_devinfo_rep **list;
	uint32_t n;
	doca_error_t r = doca_devinfo_rep_create_list(dev, DOCA_DEVINFO_REP_FILTER_NET, &list, &n);
	if (r != DOCA_SUCCESS)
		return r;
	r = DOCA_ERROR_NOT_FOUND;
	for (uint32_t i = 0; i < n; i++) {
		uint8_t eq = 0;
		if (doca_devinfo_rep_is_equal_pci_addr(list[i], pci, &eq) == DOCA_SUCCESS && eq) {
			r = doca_dev_rep_open(list[i], &rep);
			break;
		}
	}
	doca_devinfo_rep_destroy_list(list);
	return r;
}

static doca_error_t local_mmap(void *addr, size_t len, struct doca_mmap **m, uint32_t *h)
{
	doca_error_t r;
	if ((r = doca_mmap_create(m)) != DOCA_SUCCESS || (r = doca_mmap_add_dev(*m, dev)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_memrange(*m, addr, len)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_permissions(*m, DOCA_ACCESS_FLAG_LOCAL_READ_WRITE | DOCA_ACCESS_FLAG_PCI_READ_WRITE)) !=
		    DOCA_SUCCESS ||
	    (r = doca_mmap_start(*m)) != DOCA_SUCCESS)
		return r;
	return h ? doca_mmap_dev_get_dpa_handle(*m, dev, h) : DOCA_SUCCESS;
}

static struct sess *sess_of(struct doca_comch_connection *c)
{
	for (int i = 0; i < MAX_SESS; i++)
		if (sess[i].used && sess[i].conn == c)
			return &sess[i];
	return NULL;
}

/* ---------- control path ---------- */
static void send_ctrl(struct sess *s, const void *msg, uint32_t len)
{
	struct doca_comch_task_send *task;
	doca_error_t r = doca_comch_server_task_send_alloc_init(server, s->conn, msg, len, &task);
	if (r == DOCA_SUCCESS)
		r = doca_task_submit(doca_comch_task_send_as_task(task));
	if (r != DOCA_SUCCESS)
		fprintf(stderr, "ctrl send failed: %s\n", E(r));
}
static void ctrl_sent(struct doca_comch_task_send *task, union doca_data a, union doca_data b)
{
	(void)a; (void)b;
	doca_task_free(doca_comch_task_send_as_task(task));
}

/* ---------- ARM producer: relay + comparison paths ---------- */
static void arm_stream_next(struct sess *s, uint32_t chain);
static void aslot_free(struct sess *s, uint64_t td)
{
	uint32_t slot = (uint32_t)((td >> 16) & 0xffff);
	if (slot)
		s->afree[s->nafree++] = (uint16_t)(slot - 1);
}
static void aprod_sent(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	struct sess *s = cd.ptr;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
	aslot_free(s, td.u64);
	if (td.u64 >> 63) {
		uint64_t t0 = now_ns();
		s->as_done++;
		arm_stream_next(s, (uint32_t)(td.u64 & 0xffff));
		s->as_busy_ns += now_ns() - t0;
	}
}
static void aprod_fail(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	struct sess *s = cd.ptr;
	s->aprod_err++;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
	aslot_free(s, td.u64);
	if (td.u64 >> 63) {
		s->as_done++;
		s->as_err++;
		arm_stream_next(s, (uint32_t)(td.u64 & 0xffff));
	}
}

static doca_error_t aprod_send(struct sess *s, const struct rp_imm *m, uint32_t cons, uint64_t td)
{
	struct doca_comch_producer_task_send *task;
	if (s->nafree == 0)
		return DOCA_ERROR_AGAIN;
	uint16_t idx = s->afree[--s->nafree];
	struct rp_imm *slot = &s->aimm[idx];
	*slot = *m;
	doca_error_t r = doca_comch_producer_task_send_alloc_init(s->aprod, NULL, (uint8_t *)slot, sizeof(*slot),
								  cons, &task);
	if (r != DOCA_SUCCESS) {
		s->afree[s->nafree++] = idx;
		return r;
	}
	td = (td & ~(0xffffull << 16)) | ((uint64_t)(idx + 1) << 16);
	doca_task_set_user_data(doca_comch_producer_task_send_as_task(task), (union doca_data){.u64 = td});
	r = doca_task_submit(doca_comch_producer_task_send_as_task(task));
	if (r != DOCA_SUCCESS) {
		doca_task_free(doca_comch_producer_task_send_as_task(task));
		s->afree[s->nafree++] = idx;
	}
	return r;
}

/* Relay one DPA immediate to the host; queue it when the producer is busy. */
static void relay(struct sess *s, const struct rp_imm *m)
{
	uint32_t cons = s->cons[m->thread % (s->ncons ? s->ncons : 1)];
	if (s->bl_head == s->bl_tail && aprod_send(s, m, cons, 0) == DOCA_SUCCESS) {
		s->relayed++;
		return;
	}
	if (s->bl_tail - s->bl_head < BACKLOG) {
		s->bl[s->bl_tail % BACKLOG] = (struct relay){.m = *m, .cons = cons};
		s->bl_tail++;
		if (s->bl_tail - s->bl_head > s->bl_max)
			s->bl_max = s->bl_tail - s->bl_head;
	} else {
		s->aprod_err++;
	}
}
static void relay_backlog(struct sess *s)
{
	while (s->bl_head != s->bl_tail) {
		struct relay *b = &s->bl[s->bl_head % BACKLOG];
		if (aprod_send(s, &b->m, b->cons, 0) != DOCA_SUCCESS)
			return;
		s->bl_head++;
		s->relayed++;
	}
}

/* ---------- ARM doca_dma (today's push) ---------- */
static void dma_done(struct doca_dma_task_memcpy *task, union doca_data td, union doca_data cd)
{
	struct sess *s = cd.ptr;
	uint64_t t0 = now_ns();
	const struct doca_buf *sb = doca_dma_task_memcpy_get_src(task);
	struct doca_buf *db = doca_dma_task_memcpy_get_dst(task);
	bool ok = doca_task_get_status(doca_dma_task_memcpy_as_task(task)) == DOCA_SUCCESS;
	doca_buf_dec_refcount((struct doca_buf *)sb, NULL);
	doca_buf_dec_refcount(db, NULL);
	doca_task_free(doca_dma_task_memcpy_as_task(task));
	if (!ok)
		s->dma_err++;
	struct rp_imm m = {0};
	uint64_t v = td.u64;
	if (v >> 63) {
		uint32_t chain = (uint32_t)(v & 0xffff);
		m.seq = ++s->ch[chain].sent;
		m.len = (uint32_t)s->as_size;
		m.kind = RP_K_ARM;
		m.thread = (uint16_t)chain;
		if (aprod_send(s, &m, s->cons[chain % s->ncons], v) != DOCA_SUCCESS) {
			s->as_err++;
			s->as_done++;
			arm_stream_next(s, chain);
		}
		s->as_busy_ns += now_ns() - t0;
	} else {
		m.seq = v;
		m.kind = RP_K_ARM;
		(void)aprod_send(s, &m, s->cons[0], 0);
	}
}

static doca_error_t dma_copy(struct sess *s, uint64_t src_off, uint64_t dst_off, uint32_t len, uint64_t td)
{
	struct doca_buf *sb, *db;
	struct doca_dma_task_memcpy *task;
	doca_error_t r = doca_buf_inventory_buf_get_by_data(inv, src_mmap, src + src_off, len, &sb);
	if (r != DOCA_SUCCESS)
		return r;
	r = doca_buf_inventory_buf_get_by_addr(inv, s->win, (void *)(uintptr_t)(s->win_addr + dst_off), len, &db);
	if (r != DOCA_SUCCESS) {
		doca_buf_dec_refcount(sb, NULL);
		return r;
	}
	r = doca_dma_task_memcpy_alloc_init(s->dma, sb, db, (union doca_data){.u64 = td}, &task);
	if (r == DOCA_SUCCESS) {
		r = doca_task_submit(doca_dma_task_memcpy_as_task(task));
		if (r != DOCA_SUCCESS)
			doca_task_free(doca_dma_task_memcpy_as_task(task));
	}
	if (r != DOCA_SUCCESS) {
		doca_buf_dec_refcount(sb, NULL);
		doca_buf_dec_refcount(db, NULL);
	}
	return r;
}

/* Today's push, per chain: data DMA, then producer imm, then the next batch. */
static void arm_stream_next(struct sess *s, uint32_t chain)
{
	if (!s->as_active)
		return;
	if (s->as_done >= s->as_count) {
		s->as_active = false;
		struct rp_done d = {.type = RPM_DONE, .op = OP_ARM_STREAM, .status = 0};
		d.r[0] = s->as_done;
		d.r[1] = now_ns() - s->as_t0;
		d.r[2] = s->dma_err;
		d.r[3] = s->as_err;
		d.r[4] = s->as_busy_ns;
		d.r[5] = s->as_chains;
		s->busy = false;
		send_ctrl(s, &d, sizeof(d));
		return;
	}
	if (s->as_left_issue == 0)
		return;
	s->as_left_issue--;
	uint64_t stride = (s->as_size + 63) & ~63ull;
	uint64_t i = s->ch[chain].sent;
	uint64_t nd = (s->win_len - RP_DATA_OFF) / stride / s->as_chains;
	uint64_t dst = RP_DATA_OFF + ((chain * nd) + (i % nd)) * stride;
	uint64_t srcoff = (i % (SRC_LEN / stride)) * stride;
	if (dma_copy(s, srcoff, dst, (uint32_t)s->as_size, (1ull << 63) | chain) != DOCA_SUCCESS) {
		s->as_err++;
		s->as_done++;
		s->task_again++;
	}
}

/* ---------- DPA -> ARM consumer: relay to the host ---------- */
static void fwd_recv(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	struct sess *s = cd.ptr;
	uint64_t t0 = now_ns();
	(void)td;
	const uint8_t *imm = doca_comch_consumer_task_post_recv_get_imm_data(task);
	uint32_t len = doca_comch_consumer_task_post_recv_get_imm_data_len(task);
	if (imm && len >= sizeof(struct rp_imm)) {
		struct rp_imm m;
		memcpy(&m, imm, sizeof(m));
		if (m.kind == 7)
			s->pong_seq = m.seq; /* ARM <-> DPA ping, not relayed */
		else
			relay(s, &m);
	}
	if (doca_task_submit(doca_comch_consumer_task_post_recv_as_task(task)) != DOCA_SUCCESS)
		doca_task_free(doca_comch_consumer_task_post_recv_as_task(task));
	s->relay_ns += now_ns() - t0;
}
static uint64_t fwd_err_n;
static void fwd_recv_err(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	if (fwd_err_n++ < 5)
		printf("relay consumer receive error: %s\n",
		       E(doca_task_get_status(doca_comch_consumer_task_post_recv_as_task(task))));
	doca_task_free(doca_comch_consumer_task_post_recv_as_task(task));
}

/* ---------- kicks ---------- */
static void kick_sent(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
}
static void kick_err(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	struct sess *s = cd.ptr;
	(void)td;
	s->kick_err++;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
}
static doca_error_t kick(struct sess *s, int k, uint32_t kind, uint64_t seq, uint32_t size, uint32_t cons)
{
	struct doca_comch_producer_task_send *task;
	struct rp_kick *slot = &s->kimm[s->kimm_i++ % 256];
	*slot = (struct rp_kick){.kind = kind, .size = size, .seq = seq, .cons = cons, .t = now_ns()};
	doca_error_t r = doca_comch_producer_task_send_alloc_init(s->kprod, NULL, (uint8_t *)slot, sizeof(*slot),
								  s->t[k].kc_id, &task);
	if (r != DOCA_SUCCESS)
		return r;
	r = doca_task_submit(doca_comch_producer_task_send_as_task(task));
	if (r != DOCA_SUCCESS)
		doca_task_free(doca_comch_producer_task_send_as_task(task));
	else
		s->kicks_sent++;
	return r;
}

/* ---------- triggers (RTT) ---------- */
static void on_trig(struct sess *s, const struct rp_trig *tg)
{
	struct rp_imm m = {.seq = tg->seq, .kind = RP_K_ARM};
	struct rp_ctl *c = s->t[0].ctl;
	s->trigs++;
	if (tg->mode == RTT_ARM_IMM) {
		(void)aprod_send(s, &m, s->cons[tg->cons], 0);
		return;
	}
	if (tg->mode == RTT_ARM_DMA) {
		(void)dma_copy(s, 0, RP_DATA_OFF, tg->size ? tg->size : 64, tg->seq);
		return;
	}
	if (tg->mode >= 100) {
		uint32_t lv = (tg->mode - 100) % 10;
		if (lv == 0) {
			(void)kick(s, 0, RP_KICK_TRIG, tg->seq, tg->size, tg->cons);
		} else {
			c->trig_size = tg->size;
			c->trig_seq = tg->seq;
			if (lv == 1) {
				__atomic_store_n(&c->tail, c->tail + 1, __ATOMIC_RELEASE);
			} else {
				__atomic_thread_fence(__ATOMIC_SEQ_CST);
				uint64_t t0 = now_ns();
				(void)doca_sync_event_update_set(s->se_dpu, 1);
				s->se_ns += now_ns() - t0;
				s->se_n++;
			}
		}
		return;
	}
	uint32_t via = tg->mode % 10;
	if (via == RP_VIA_KICK) {
		(void)kick(s, 0, RP_KICK_TRIG, tg->seq, tg->size, tg->cons);
		return;
	}
	c->trig_size = tg->size;
	c->trig_seq = tg->seq;
	c->trig_cons = tg->cons;
	__atomic_store_n(&c->tail, c->tail + 1, __ATOMIC_RELEASE);
	if (via == RP_VIA_TAILK) {
		__atomic_thread_fence(__ATOMIC_SEQ_CST);
		if (__atomic_load_n(&c->asleep, __ATOMIC_ACQUIRE)) {
			s->tailk_kicks++;
			(void)kick(s, 0, RP_KICK_CMD, 0, 0, 0);
		}
	}
}

static void ctrl_recv(struct doca_comch_event_msg_recv *ev, uint8_t *buf, uint32_t len,
		      struct doca_comch_connection *conn)
{
	(void)ev;
	struct sess *s = sess_of(conn);
	if (s == NULL || len < 4)
		return;
	uint32_t type;
	memcpy(&type, buf, 4);
	if (type == RPM_HELLO && len <= sizeof(s->hello)) {
		memcpy(s->hello, buf, len);
		s->hello_len = len;
		s->hello_pending = true;
	} else if (type == RPM_CMD && len >= sizeof(struct rp_cmd)) {
		memcpy(&s->cmd, buf, sizeof(s->cmd));
		s->cmd_pending = true;
	} else if (type == RPM_TRIG && len >= sizeof(struct rp_trig)) {
		struct rp_trig tg;
		memcpy(&tg, buf, sizeof(tg));
		on_trig(s, &tg);
	}
}

static void conn_up(struct doca_comch_event_connection_status_changed *ev, struct doca_comch_connection *conn,
		    uint8_t ok)
{
	(void)ev;
	if (!ok)
		return;
	for (int i = 0; i < MAX_SESS; i++)
		if (!sess[i].used) {
			memset(&sess[i], 0, sizeof(sess[i]));
			sess[i].used = true;
			sess[i].conn = conn;
			printf("[%d] connected\n", i);
			return;
		}
	printf("no session slot\n");
}
static void conn_down(struct doca_comch_event_connection_status_changed *ev, struct doca_comch_connection *conn,
		      uint8_t ok)
{
	(void)ev; (void)ok;
	struct sess *s = sess_of(conn);
	if (s && !s->dead) {
		s->dead = true;
		s->dead_ns = now_ns();
		printf("[%ld] disconnected\n", (long)(s - sess));
	}
}
static void cons_new(struct doca_comch_event_consumer *ev, struct doca_comch_connection *conn, uint32_t id)
{
	(void)ev; (void)conn; (void)id;
}
static void cons_gone(struct doca_comch_event_consumer *ev, struct doca_comch_connection *conn, uint32_t id)
{
	(void)ev; (void)conn;
	printf("remote consumer %u expired\n", id);
}

static doca_error_t wait_running(struct doca_ctx *ctx, uint64_t ms)
{
	uint64_t t0 = now_ns();
	enum doca_ctx_states st = DOCA_CTX_STATE_IDLE;
	doca_error_t r;
	for (;;) {
		r = doca_ctx_get_state(ctx, &st);
		if (r != DOCA_SUCCESS)
			return r;
		if (st == DOCA_CTX_STATE_RUNNING)
			return DOCA_SUCCESS;
		if (now_ns() - t0 > ms * 1000000ull)
			return DOCA_ERROR_TIME_OUT;
		(void)doca_pe_progress(pe);
	}
}

/* ---------- session setup ---------- */
static void setup_session(struct sess *s)
{
	struct rp_hello *h = (struct rp_hello *)s->hello;
	struct rp_done ack = {.type = RPM_HELLO_ACK};
	const char *step = "";
	doca_error_t r = DOCA_SUCCESS;
	uint64_t t_all = now_ns(), t_thr = 0;
	int idx = (int)(s - sess);

	s->hello_pending = false;
	for (uint32_t i = 0; i < APROD_TASKS; i++)
		s->afree[i] = (uint16_t)(APROD_TASKS - 1 - i);
	s->nafree = APROD_TASKS;
	s->ncons = h->ncons > RP_MAX_CONS ? RP_MAX_CONS : h->ncons;
	memcpy(s->cons, h->cons, sizeof(s->cons));
	s->nthreads = h->nthreads ? (h->nthreads > RP_MAX_THREADS ? RP_MAX_THREADS : h->nthreads) : 1;
	s->win_addr = h->win_addr;
	s->win_len = h->win_len;
	s->part = h->win_len / RP_MAX_THREADS;

#define TRY(x, name) do { step = name; if ((r = (x)) != DOCA_SUCCESS) goto out; } while (0)
	TRY(doca_mmap_create_from_export(NULL, h->desc, h->desc_len, dev, &s->win), "mmap_create_from_export(host window)");
	TRY(doca_mmap_dev_get_dpa_handle(s->win, dev, &s->win_h), "mmap_dev_get_dpa_handle(host window)");
	TRY(doca_buf_arr_create(RP_MAX_THREADS, &s->win_arr), "window buf_arr create");
	TRY(doca_buf_arr_set_target_dpa(s->win_arr, dpa), "window buf_arr target");
	TRY(doca_buf_arr_set_params(s->win_arr, s->win, s->part, 0), "window buf_arr params");
	TRY(doca_buf_arr_start(s->win_arr), "window buf_arr start");
	TRY(doca_buf_arr_get_dpa_handle(s->win_arr, (doca_dpa_dev_buf_arr_t *)&s->win_arr_h), "window buf_arr handle");
	TRY(doca_buf_arr_create(64, &s->src_arr), "src buf_arr create");
	TRY(doca_buf_arr_set_target_dpa(s->src_arr, dpa), "src buf_arr target");
	TRY(doca_buf_arr_set_params(s->src_arr, src_mmap, SRC_LEN / 64, 0), "src buf_arr params");
	TRY(doca_buf_arr_start(s->src_arr), "src buf_arr start");
	TRY(doca_buf_arr_get_dpa_handle(s->src_arr, (doca_dpa_dev_buf_arr_t *)&s->src_arr_h), "src buf_arr handle");

	uint64_t t1 = now_ns();
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		t->ctl = aligned_alloc(4096, 4096);
		memset(t->ctl, 0, 4096);
		TRY(local_mmap(t->ctl, 4096, &t->ctl_mmap, &t->ctl_h), "ctl mmap");
		TRY(doca_dpa_mem_alloc(dpa, sizeof(struct rp_tls), &t->tls), "dpa_mem_alloc");
		TRY(doca_dpa_thread_create(dpa, &t->th), "dpa_thread_create");
		TRY(doca_dpa_thread_set_func_arg(t->th, rp_main, 0), "thread_set_func_arg");
		TRY(doca_dpa_thread_set_local_storage(t->th, t->tls), "thread_set_local_storage");
		TRY(doca_dpa_thread_start(t->th), "dpa_thread_start");
		TRY(doca_dpa_completion_create(dpa, 1024, &t->acomp), "acomp create");
		TRY(doca_dpa_completion_set_thread(t->acomp, t->th), "acomp set thread");
		TRY(doca_dpa_completion_start(t->acomp), "acomp start");
		TRY(doca_dpa_async_ops_create(dpa, RP_FIFO, k, &t->ops), "async_ops_create");
		TRY(doca_dpa_async_ops_attach(t->ops, t->acomp), "async_ops_attach");
		TRY(doca_dpa_async_ops_start(t->ops), "async_ops_start");
		if (k == 0)
			for (int q = 0; q < 4; q++) {
				TRY(doca_dpa_completion_create(dpa, 1024, &t->mq_comp[q]), "mq comp create");
				TRY(doca_dpa_completion_set_thread(t->mq_comp[q], t->th), "mq comp thread");
				TRY(doca_dpa_completion_start(t->mq_comp[q]), "mq comp start");
				TRY(doca_dpa_async_ops_create(dpa, RP_FIFO, 100 + q, &t->mq_ops[q]), "mq ops create");
				TRY(doca_dpa_async_ops_attach(t->mq_ops[q], t->mq_comp[q]), "mq ops attach");
				TRY(doca_dpa_async_ops_start(t->mq_ops[q]), "mq ops start");
			}
		TRY(doca_dpa_mem_alloc(dpa, RP_DESC_N * RP_DESC_SZ, &t->dstage), "dstage alloc");
		TRY(doca_mmap_create(&t->dstage_mmap), "dstage mmap create");
		TRY(doca_mmap_set_dpa_memrange(t->dstage_mmap, dpa, t->dstage, RP_DESC_N * RP_DESC_SZ), "dstage memrange");
		TRY(doca_mmap_start(t->dstage_mmap), "dstage mmap start");
		TRY(doca_mmap_dev_get_dpa_handle(t->dstage_mmap, dev, &t->dstage_h), "dstage dpa handle");
		TRY(doca_dpa_completion_create(dpa, 1024, &t->fcomp), "fcomp create");
		TRY(doca_dpa_completion_set_thread(t->fcomp, t->th), "fcomp set thread");
		TRY(doca_dpa_completion_start(t->fcomp), "fcomp start");
		TRY(doca_comch_consumer_completion_create(&t->kcc), "kcc create");
		TRY(doca_comch_consumer_completion_set_max_num_recv(t->kcc, KICK_RECV), "kcc max recv");
		TRY(doca_comch_consumer_completion_set_imm_data_len(t->kcc, sizeof(struct rp_kick)), "kcc imm len");
		TRY(doca_comch_consumer_completion_set_dpa_thread(t->kcc, t->th), "kcc set thread");
		TRY(doca_comch_consumer_completion_start(t->kcc), "kcc start");
	}

	/* kicks: ARM producer -> one DPA consumer per thread */
	TRY(doca_comch_msgq_create(dev, &s->kmq), "kick msgq_create");
	TRY(doca_comch_msgq_set_max_num_consumers(s->kmq, s->nthreads), "kick max consumers");
	TRY(doca_comch_msgq_set_max_num_producers(s->kmq, 1), "kick max producers");
	TRY(doca_comch_msgq_set_dpa_consumer(s->kmq, dpa), "kick set dpa consumer");
	TRY(doca_comch_msgq_start(s->kmq), "kick msgq start");
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		TRY(doca_comch_msgq_consumer_create(s->kmq, &t->kc), "kick consumer create");
		TRY(doca_comch_consumer_set_imm_data_len(t->kc, sizeof(struct rp_kick)), "kick consumer imm len");
		TRY(doca_ctx_set_datapath_on_dpa(doca_comch_consumer_as_ctx(t->kc), dpa), "kick consumer on dpa");
		TRY(doca_comch_consumer_set_completion(t->kc, t->kcc, k), "kick consumer set completion");
		TRY(doca_comch_consumer_set_dev_max_num_recv(t->kc, KICK_RECV), "kick consumer max recv");
		TRY(doca_ctx_start(doca_comch_consumer_as_ctx(t->kc)), "kick consumer start");
		TRY(doca_comch_consumer_get_id(t->kc, &t->kc_id), "kick consumer id");
	}
	TRY(doca_comch_msgq_producer_create(s->kmq, &s->kprod), "kick producer create");
	TRY(doca_pe_connect_ctx(pe, doca_comch_producer_as_ctx(s->kprod)), "kick producer pe");
	TRY(doca_comch_producer_task_send_set_conf(s->kprod, kick_sent, kick_err, 256), "kick producer conf");
	TRY(doca_ctx_set_user_data(doca_comch_producer_as_ctx(s->kprod), (union doca_data){.ptr = s}), "kick ud");
	r = doca_ctx_start(doca_comch_producer_as_ctx(s->kprod));
	if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) { step = "kick producer start"; goto out; }
	TRY(wait_running(doca_comch_producer_as_ctx(s->kprod), 2000), "kick producer running");

	/* DPA producers -> one ARM consumer */
	TRY(doca_comch_msgq_create(dev, &s->fmq), "fwd msgq_create");
	TRY(doca_comch_msgq_set_max_num_consumers(s->fmq, s->nthreads), "fwd max consumers");
	TRY(doca_comch_msgq_set_max_num_producers(s->fmq, s->nthreads), "fwd max producers");
	TRY(doca_comch_msgq_set_dpa_producer(s->fmq, dpa), "fwd set dpa producer");
	TRY(doca_comch_msgq_start(s->fmq), "fwd msgq start");
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct doca_comch_consumer *fc;
		TRY(doca_comch_msgq_consumer_create(s->fmq, &s->fcons[k]), "fwd consumer create");
		fc = s->fcons[k];
		TRY(doca_comch_consumer_set_imm_data_len(fc, sizeof(struct rp_imm)), "fwd consumer imm");
		TRY(doca_ctx_set_user_data(doca_comch_consumer_as_ctx(fc), (union doca_data){.ptr = s}), "fwd ud");
		TRY(doca_pe_connect_ctx(pe, doca_comch_consumer_as_ctx(fc)), "fwd consumer pe");
		TRY(doca_comch_consumer_task_post_recv_set_conf(fc, fwd_recv, fwd_recv_err, FWD_RECV), "fwd conf");
		r = doca_ctx_start(doca_comch_consumer_as_ctx(fc));
		if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) { step = "fwd consumer start"; goto out; }
		TRY(wait_running(doca_comch_consumer_as_ctx(fc), 2000), "fwd consumer running");
		for (int i = 0; i < FWD_RECV; i++) {
			struct doca_comch_consumer_task_post_recv *task;
			TRY(doca_comch_consumer_task_post_recv_alloc_init(fc, NULL, &task), "fwd recv alloc");
			TRY(doca_task_submit(doca_comch_consumer_task_post_recv_as_task(task)), "fwd recv submit");
		}
		TRY(doca_comch_consumer_get_id(fc, &s->fcons_id[k]), "fwd consumer id");
	}
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		TRY(doca_comch_msgq_producer_create(s->fmq, &t->fprod), "fwd producer create");
		TRY(doca_ctx_set_datapath_on_dpa(doca_comch_producer_as_ctx(t->fprod), dpa), "fwd producer on dpa");
		TRY(doca_comch_producer_set_dev_max_num_send(t->fprod, 512), "fwd producer max send");
		TRY(doca_comch_producer_dpa_completion_attach(t->fprod, t->fcomp), "fwd producer attach");
		TRY(doca_ctx_start(doca_comch_producer_as_ctx(t->fprod)), "fwd producer start");
	}
	t_thr = now_ns() - t1;

	/* ARM producer on the connection + doca_dma */
	TRY(doca_comch_producer_create(s->conn, &s->aprod), "arm producer create");
	TRY(doca_pe_connect_ctx(pe, doca_comch_producer_as_ctx(s->aprod)), "arm producer pe");
	TRY(doca_comch_producer_task_send_set_conf(s->aprod, aprod_sent, aprod_fail, APROD_TASKS), "arm prod conf");
	TRY(doca_ctx_set_user_data(doca_comch_producer_as_ctx(s->aprod), (union doca_data){.ptr = s}), "arm prod ud");
	r = doca_ctx_start(doca_comch_producer_as_ctx(s->aprod));
	if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) { step = "arm producer start"; goto out; }
	TRY(wait_running(doca_comch_producer_as_ctx(s->aprod), 3000), "arm producer running");
	TRY(doca_dma_create(dev, &s->dma), "dma create");
	TRY(doca_pe_connect_ctx(pe, doca_dma_as_ctx(s->dma)), "dma pe");
	TRY(doca_dma_task_memcpy_set_conf(s->dma, dma_done, dma_done, DMA_TASKS), "dma conf");
	TRY(doca_ctx_set_user_data(doca_dma_as_ctx(s->dma), (union doca_data){.ptr = s}), "dma ud");
	TRY(doca_ctx_start(doca_dma_as_ctx(s->dma)), "dma start");

	/* TLS, receive credits, run */
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		struct rp_tls tl = {0};
		uint64_t ret = 0;
		doca_dpa_dev_comch_consumer_t kch;
		doca_dpa_dev_comch_consumer_completion_t kcch;
		doca_dpa_dev_async_ops_t opsh;
		TRY(doca_dpa_async_ops_get_dpa_handle(t->ops, &opsh), "async ops handle");
		TRY(doca_dpa_completion_get_dpa_handle(t->acomp, &tl.acomp), "acomp handle");
		TRY(doca_comch_consumer_get_dpa_handle(t->kc, &kch), "kick consumer handle");
		TRY(doca_comch_consumer_completion_get_dpa_handle(t->kcc, &kcch), "kcc handle");
		TRY(doca_comch_producer_get_dpa_handle(t->fprod, &tl.fp), "fwd producer handle");
		TRY(doca_dpa_completion_get_dpa_handle(t->fcomp, &tl.fcomp), "fcomp handle");
		tl.ops = opsh;
		tl.kc = kch;
		tl.kcc = kcch;
		tl.arm_cons = s->fcons_id[k];
		tl.src_mmap = src_h;
		tl.src_addr = (uint64_t)(uintptr_t)src;
		tl.src_len = SRC_LEN;
		tl.dst_mmap = s->win_h;
		tl.dst_addr = s->win_addr + k * s->part;
		tl.dst_len = s->part;
		tl.ctl_mmap = t->ctl_h;
		tl.ctl_addr = (uint64_t)(uintptr_t)t->ctl;
		tl.idx = k;
		if (k == 0)
			for (int q = 0; q < 4; q++) {
				doca_dpa_dev_async_ops_t oh;
				TRY(doca_dpa_async_ops_get_dpa_handle(t->mq_ops[q], &oh), "mq ops handle");
				tl.mq_ops[q] = oh;
				TRY(doca_dpa_completion_get_dpa_handle(t->mq_comp[q], &tl.mq_comp[q]), "mq comp handle");
			}
		tl.win_arr = s->win_arr_h;
		tl.src_arr = s->src_arr_h;
		tl.read_via_arr = getenv("RP_READ_MMAP") ? 0 : 1;
		tl.dstage = t->dstage;
		tl.dstage_mmap = t->dstage_h;
		printf("[%d] thread %u handles: ops 0x%lx acomp 0x%lx kc 0x%lx kcc 0x%lx fp 0x%lx fcomp 0x%lx win 0x%x\n",
		       idx, k, tl.ops, tl.acomp, tl.kc, tl.kcc, tl.fp, tl.fcomp, s->win_h);
		if (!tl.ops || !tl.acomp || !tl.kc || !tl.kcc || !tl.fp || !tl.fcomp) {
			r = DOCA_ERROR_NOT_SUPPORTED;
			step = "a DPA handle is 0";
			goto out;
		}
		TRY(doca_dpa_h2d_memcpy(dpa, t->tls, &tl, sizeof(tl)), "tls h2d");
		TRY(doca_dpa_rpc(dpa, rp_init_rpc, &ret, kch, (uint32_t)KICK_RECV), "init rpc");
		TRY(doca_dpa_thread_run(t->th), "thread_run");
		t->running = true;
		TRY(kick(s, (int)k, RP_KICK_CMD, 0, 0, 0), "first kick");
	}
#undef TRY
out:
	ack.status = (int32_t)r;
	ack.r[0] = t_thr;
	ack.r[2] = now_ns() - t_all;
	ack.r[3] = s->fcons_id[0];
	ack.nthreads = (int32_t)s->nthreads;
	snprintf((char *)&ack.r[8], 128, "%s", step);
	printf("[%d] setup %s: %s (%lu us total, DPA objects %lu us, %u threads, %u host consumers)\n", idx, step,
	       E(r), ack.r[2] / 1000, t_thr / 1000, s->nthreads, s->ncons);
	send_ctrl(s, &ack, sizeof(ack));
}

/* ---------- commands ---------- */
static void prefill(uint64_t size, uint64_t count, uint64_t salt)
{
	uint64_t stride = (size + 63) & ~63ull;
	uint64_t n = SRC_LEN / stride;
	if (count < n)
		n = count;
	for (uint64_t i = 0; i < n; i++) {
		uint64_t st = rp_stamp(salt, i);
		uint8_t *p = src + i * stride;
		if (size >= 8)
			memcpy(p, &st, 8);
		else
			memcpy(p, &st, size);
		if (size >= 16) {
			uint64_t hi = ~st;
			memcpy(p + size - 8, &hi, 8);
		}
	}
	__atomic_thread_fence(__ATOMIC_SEQ_CST);
}

static void dpa_cmd(struct sess *s, uint32_t nthreads, uint64_t op, const uint64_t *a)
{
	s->cmd_seq++;
	for (uint32_t k = 0; k < nthreads; k++) {
		struct rp_ctl *c = s->t[k].ctl;
		c->op = op;
		for (int i = 0; i < 6; i++)
			c->a[i] = a[i];
		c->a6 = a[6];
		c->a7 = a[7];
		__atomic_store_n(&c->cmd_seq, s->cmd_seq, __ATOMIC_RELEASE);
		(void)kick(s, (int)k, RP_KICK_CMD, 0, 0, 0);
	}
}

static bool dpa_cmd_done(struct sess *s, uint32_t nthreads)
{
	for (uint32_t k = 0; k < nthreads; k++)
		if (__atomic_load_n(&s->t[k].ctl->done_seq, __ATOMIC_ACQUIRE) != s->cmd_seq)
			return false;
	return true;
}

static void calibrate(struct sess *s)
{
	uint64_t a[8] = {0};
	dpa_cmd(s, 1, OP_CAL, a);
	uint64_t t0 = now_ns();
	while (!dpa_cmd_done(s, 1) && now_ns() - t0 < 2000000000ull)
		(void)doca_pe_progress(pe);
	uint64_t d0 = s->t[0].ctl->r0, a0 = now_ns();
	while (now_ns() - a0 < 200000000ull)
		(void)doca_pe_progress(pe);
	dpa_cmd(s, 1, OP_CAL, a);
	t0 = now_ns();
	while (!dpa_cmd_done(s, 1) && now_ns() - t0 < 2000000000ull)
		(void)doca_pe_progress(pe);
	uint64_t d1 = s->t[0].ctl->r0, a1 = now_ns();
	ticks_per_ms = (d1 - d0) * 1000000ull / (a1 - a0);
	uint64_t tpu = (ticks_per_ms + 500) / 1000;
	if (tpu == 0)
		tpu = 1;
	for (uint32_t k = 0; k < s->nthreads; k++)
		s->t[k].ctl->ticks_per_us = tpu;
	printf("calibration: %lu DPA ticks/ms (ticks_per_us %lu)\n", ticks_per_ms, tpu);
}

static doca_error_t stop_ctx(struct doca_ctx *ctx, uint64_t ms, uint64_t *ns);

/* ---------- fleet: many sleeping DPA threads ---------- */
#define FLEET_MAX 192
struct fleet {
	int n;
	struct doca_dpa_thread *th[FLEET_MAX];
	uint64_t tls[FLEET_MAX];
	struct doca_comch_consumer_completion *kcc[FLEET_MAX];
	struct doca_comch_consumer *kc[FLEET_MAX];
	uint32_t kc_id[FLEET_MAX];
	struct doca_dpa_completion *fcomp[FLEET_MAX];
	struct doca_comch_producer *fp[FLEET_MAX];
	struct doca_comch_consumer *ac[FLEET_MAX];
	uint32_t ac_id[FLEET_MAX];
	struct doca_comch_msgq *kmq, *fmq;
	struct doca_comch_producer *kprod;
	volatile uint64_t pong[FLEET_MAX];
	uint64_t pong_t[FLEET_MAX], arr_ns[FLEET_MAX];
	struct rp_kick kimm[FLEET_MAX * 2];
	uint32_t kimm_i;
	uint64_t kick_err;
};
static struct fleet *fl;

static void fleet_recv(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	(void)td;
	uint64_t i = cd.u64;
	const uint8_t *imm = doca_comch_consumer_task_post_recv_get_imm_data(task);
	if (imm) {
		struct rp_imm m;
		memcpy(&m, imm, sizeof(m));
		fl->pong_t[i] = m.t;
		fl->arr_ns[i] = now_ns();
		fl->pong[i] = m.seq;
	}
	if (doca_task_submit(doca_comch_consumer_task_post_recv_as_task(task)) != DOCA_SUCCESS)
		doca_task_free(doca_comch_consumer_task_post_recv_as_task(task));
}
static void fleet_recv_err(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	doca_task_free(doca_comch_consumer_task_post_recv_as_task(task));
}
static void fleet_kick_done(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
}
static void fleet_kick_err(struct doca_comch_producer_task_send *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	fl->kick_err++;
	doca_task_free(doca_comch_producer_task_send_as_task(task));
}
static doca_error_t fleet_kick(int i, uint32_t kind, uint64_t seq)
{
	struct doca_comch_producer_task_send *task;
	struct rp_kick *slot = &fl->kimm[fl->kimm_i++ % (FLEET_MAX * 2)];
	*slot = (struct rp_kick){.kind = kind, .seq = seq};
	doca_error_t r;
	for (int tries = 0; tries < 100000; tries++) {
		r = doca_comch_producer_task_send_alloc_init(fl->kprod, NULL, (uint8_t *)slot, sizeof(*slot), fl->kc_id[i], &task);
		if (r != DOCA_ERROR_NO_MEMORY && r != DOCA_ERROR_AGAIN)
			break;
		(void)doca_pe_progress(pe);
	}
	if (r != DOCA_SUCCESS)
		return r;
	r = doca_task_submit(doca_comch_producer_task_send_as_task(task));
	if (r != DOCA_SUCCESS)
		doca_task_free(doca_comch_producer_task_send_as_task(task));
	return r;
}

static void fleet_run(struct sess *s, int n, int pings)
{
	struct rp_done dd = {.type = RPM_DONE, .op = OP_FLEET};
	doca_error_t r = DOCA_SUCCESS;
	const char *step = "";
	uint64_t t_setup = now_ns();
	if (n > FLEET_MAX)
		n = FLEET_MAX;
	fl = calloc(1, sizeof(*fl));
	fl->n = n;
#define FT(x, name) do { step = name; if ((r = (x)) != DOCA_SUCCESS) goto out; } while (0)
	for (int i = 0; i < n; i++) {
		FT(doca_dpa_mem_alloc(dpa, sizeof(struct rp_ftls), &fl->tls[i]), "fleet tls");
		FT(doca_dpa_thread_create(dpa, &fl->th[i]), "fleet thread create");
		FT(doca_dpa_thread_set_func_arg(fl->th[i], rp_fleet, 0), "fleet func");
		FT(doca_dpa_thread_set_local_storage(fl->th[i], fl->tls[i]), "fleet ls");
		FT(doca_dpa_thread_start(fl->th[i]), "fleet thread start");
		FT(doca_dpa_completion_create(dpa, 128, &fl->fcomp[i]), "fleet comp");
		FT(doca_dpa_completion_set_thread(fl->fcomp[i], fl->th[i]), "fleet comp thread");
		FT(doca_dpa_completion_start(fl->fcomp[i]), "fleet comp start");
		FT(doca_comch_consumer_completion_create(&fl->kcc[i]), "fleet kcc");
		FT(doca_comch_consumer_completion_set_max_num_recv(fl->kcc[i], 16), "fleet kcc recv");
		FT(doca_comch_consumer_completion_set_imm_data_len(fl->kcc[i], sizeof(struct rp_kick)), "fleet kcc imm");
		FT(doca_comch_consumer_completion_set_dpa_thread(fl->kcc[i], fl->th[i]), "fleet kcc thread");
		FT(doca_comch_consumer_completion_start(fl->kcc[i]), "fleet kcc start");
	}
	FT(doca_comch_msgq_create(dev, &fl->kmq), "fleet kmq");
	FT(doca_comch_msgq_set_max_num_consumers(fl->kmq, n), "fleet kmq cons");
	FT(doca_comch_msgq_set_max_num_producers(fl->kmq, 1), "fleet kmq prod");
	FT(doca_comch_msgq_set_dpa_consumer(fl->kmq, dpa), "fleet kmq dpa");
	FT(doca_comch_msgq_start(fl->kmq), "fleet kmq start");
	for (int i = 0; i < n; i++) {
		FT(doca_comch_msgq_consumer_create(fl->kmq, &fl->kc[i]), "fleet kc create");
		FT(doca_comch_consumer_set_imm_data_len(fl->kc[i], sizeof(struct rp_kick)), "fleet kc imm");
		FT(doca_ctx_set_datapath_on_dpa(doca_comch_consumer_as_ctx(fl->kc[i]), dpa), "fleet kc dpa");
		FT(doca_comch_consumer_set_completion(fl->kc[i], fl->kcc[i], (uint32_t)i), "fleet kc comp");
		FT(doca_comch_consumer_set_dev_max_num_recv(fl->kc[i], 16), "fleet kc recv");
		FT(doca_ctx_start(doca_comch_consumer_as_ctx(fl->kc[i])), "fleet kc start");
		FT(doca_comch_consumer_get_id(fl->kc[i], &fl->kc_id[i]), "fleet kc id");
	}
	FT(doca_comch_msgq_producer_create(fl->kmq, &fl->kprod), "fleet kprod");
	FT(doca_pe_connect_ctx(pe, doca_comch_producer_as_ctx(fl->kprod)), "fleet kprod pe");
	FT(doca_comch_producer_task_send_set_conf(fl->kprod, fleet_kick_done, fleet_kick_err, 512), "fleet kprod conf");
	r = doca_ctx_start(doca_comch_producer_as_ctx(fl->kprod));
	if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) { step = "fleet kprod start"; goto out; }
	FT(wait_running(doca_comch_producer_as_ctx(fl->kprod), 2000), "fleet kprod running");
	FT(doca_comch_msgq_create(dev, &fl->fmq), "fleet fmq");
	FT(doca_comch_msgq_set_max_num_consumers(fl->fmq, n), "fleet fmq cons");
	FT(doca_comch_msgq_set_max_num_producers(fl->fmq, n), "fleet fmq prod");
	FT(doca_comch_msgq_set_dpa_producer(fl->fmq, dpa), "fleet fmq dpa");
	FT(doca_comch_msgq_start(fl->fmq), "fleet fmq start");
	for (int i = 0; i < n; i++) {
		FT(doca_comch_msgq_consumer_create(fl->fmq, &fl->ac[i]), "fleet ac create");
		FT(doca_comch_consumer_set_imm_data_len(fl->ac[i], sizeof(struct rp_imm)), "fleet ac imm");
		FT(doca_ctx_set_user_data(doca_comch_consumer_as_ctx(fl->ac[i]), (union doca_data){.u64 = (uint64_t)i}), "fleet ac ud");
		FT(doca_pe_connect_ctx(pe, doca_comch_consumer_as_ctx(fl->ac[i])), "fleet ac pe");
		FT(doca_comch_consumer_task_post_recv_set_conf(fl->ac[i], fleet_recv, fleet_recv_err, 16), "fleet ac conf");
		r = doca_ctx_start(doca_comch_consumer_as_ctx(fl->ac[i]));
		if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) { step = "fleet ac start"; goto out; }
		FT(wait_running(doca_comch_consumer_as_ctx(fl->ac[i]), 2000), "fleet ac running");
		for (int q = 0; q < 16; q++) {
			struct doca_comch_consumer_task_post_recv *task;
			FT(doca_comch_consumer_task_post_recv_alloc_init(fl->ac[i], NULL, &task), "fleet ac recv");
			FT(doca_task_submit(doca_comch_consumer_task_post_recv_as_task(task)), "fleet ac submit");
		}
		FT(doca_comch_consumer_get_id(fl->ac[i], &fl->ac_id[i]), "fleet ac id");
		FT(doca_comch_msgq_producer_create(fl->fmq, &fl->fp[i]), "fleet fp create");
		FT(doca_ctx_set_datapath_on_dpa(doca_comch_producer_as_ctx(fl->fp[i]), dpa), "fleet fp dpa");
		FT(doca_comch_producer_set_dev_max_num_send(fl->fp[i], 64), "fleet fp send");
		FT(doca_comch_producer_dpa_completion_attach(fl->fp[i], fl->fcomp[i]), "fleet fp attach");
		FT(doca_ctx_start(doca_comch_producer_as_ctx(fl->fp[i])), "fleet fp start");
	}
	for (int i = 0; i < n; i++) {
		struct rp_ftls ft = {0};
		doca_dpa_dev_comch_consumer_t kch;
		doca_dpa_dev_comch_consumer_completion_t kcch;
		uint64_t ret;
		FT(doca_comch_consumer_get_dpa_handle(fl->kc[i], &kch), "fleet kc handle");
		FT(doca_comch_consumer_completion_get_dpa_handle(fl->kcc[i], &kcch), "fleet kcc handle");
		FT(doca_comch_producer_get_dpa_handle(fl->fp[i], &ft.fp), "fleet fp handle");
		FT(doca_dpa_completion_get_dpa_handle(fl->fcomp[i], &ft.fcomp), "fleet fcomp handle");
		ft.kc = kch;
		ft.kcc = kcch;
		ft.arm_cons = fl->ac_id[i];
		ft.idx = (uint64_t)i;
		FT(doca_dpa_h2d_memcpy(dpa, fl->tls[i], &ft, sizeof(ft)), "fleet tls h2d");
		FT(doca_dpa_rpc(dpa, rp_init_rpc, &ret, kch, (uint32_t)16), "fleet init rpc");
		FT(doca_dpa_thread_run(fl->th[i]), "fleet run");
	}
	t_setup = now_ns() - t_setup;
	printf("[fleet] %d threads ready in %lu ms (%.1f ms each)\n", n, t_setup / 1000000, t_setup / 1e6 / n);
	{
		/* sequential pings, every thread asleep before its kick */
		uint64_t total = (uint64_t)n * (uint64_t)pings, got = 0, tmo = 0, seq = 1;
		uint64_t *lat = calloc(total, 8);
		for (int p = 0; p < pings; p++)
			for (int i = 0; i < n; i++) {
				uint64_t w = now_ns();
				while (now_ns() - w < 200000ull) /* 200 us: the thread rescheduled */
					(void)doca_pe_progress(pe);
				uint64_t sq = seq++, t0 = now_ns();
				if (fleet_kick(i, RP_KICK_TRIG, sq) != DOCA_SUCCESS) {
					tmo++;
					continue;
				}
				while (fl->pong[i] != sq && now_ns() - t0 < 100000000ull)
					(void)doca_pe_progress(pe);
				if (fl->pong[i] != sq)
					tmo++;
				else
					lat[got++] = now_ns() - t0;
			}
		for (uint64_t a = 1; a < got; a++) {
			uint64_t v = lat[a], b = a;
			while (b > 0 && lat[b - 1] > v) { lat[b] = lat[b - 1]; b--; }
			lat[b] = v;
		}
		dd.r[0] = got;
		dd.r[1] = tmo;
		dd.r[2] = got ? lat[got / 2] : 0;
		dd.r[3] = got ? lat[got * 9 / 10] : 0;
		dd.r[4] = got ? lat[got * 99 / 100] : 0;
		dd.r[5] = got ? lat[got - 1] : 0;
		free(lat);
		/* idle PE progress cost with n pong consumers connected (nothing arriving) */
		{
			uint64_t w = now_ns();
			while (now_ns() - w < 1000000ull)
				(void)doca_pe_progress(pe);
			uint64_t c0 = now_ns();
			for (int k = 0; k < 20000; k++)
				(void)doca_pe_progress(pe);
			dd.r[15] = (now_ns() - c0) / 20;
		}
		/* burst: every thread kicked at once */
		uint64_t worst = 0, best = ~0ull, sum = 0, issue = 0;
		for (int b = 0; b < 5; b++) {
			uint64_t w = now_ns();
			while (now_ns() - w < 1000000ull)
				(void)doca_pe_progress(pe);
			uint64_t base = seq;
			seq += (uint64_t)n;
			uint64_t t0 = now_ns();
			for (int i = 0; i < n; i++)
				(void)fleet_kick(i, RP_KICK_TRIG, base + (uint64_t)i);
			issue += now_ns() - t0;
			for (;;) {
				int all = 1;
				for (int i = 0; i < n; i++)
					if (fl->pong[i] != base + (uint64_t)i) { all = 0; break; }
				if (all || now_ns() - t0 > 1000000000ull)
					break;
				(void)doca_pe_progress(pe);
			}
			uint64_t el = now_ns() - t0;
			{
				/* DPA wake time (us ticks, from the pong) and ARM arrival spread for this burst */
				uint64_t dmin = ~0ull, dmax = 0, amin = ~0ull, amax = 0;
				for (int i = 0; i < n; i++) {
					if (fl->pong_t[i] < dmin) dmin = fl->pong_t[i];
					if (fl->pong_t[i] > dmax) dmax = fl->pong_t[i];
					if (fl->arr_ns[i] < amin) amin = fl->arr_ns[i];
					if (fl->arr_ns[i] > amax) amax = fl->arr_ns[i];
				}
				printf("[fleet %d burst %d] all pongs in %.1f us | DPA wake times spread %lu us (pong stamp) | ARM saw first pong at +%.1f us, last at +%.1f us\n",
				       n, b, el / 1e3, dmax - dmin, (amin - t0) / 1e3, (amax - t0) / 1e3);
			}
			sum += el;
			if (el > worst) worst = el;
			if (el < best) best = el;
		}
		dd.r[6] = best;
		dd.r[7] = worst;
		dd.r[8] = sum / 5;
		dd.r[14] = issue / 5;
	}
	{
		/* teardown */
		uint64_t t0 = now_ns(), errs = 0;
		for (int i = 0; i < n; i++)
			(void)fleet_kick(i, RP_KICK_STOP, 0);
		uint64_t w = now_ns();
		while (now_ns() - w < 50000000ull)
			(void)doca_pe_progress(pe);
		for (int i = 0; i < n; i++) {
			uint64_t ns;
			if (stop_ctx(doca_comch_producer_as_ctx(fl->fp[i]), 1000, &ns) != DOCA_SUCCESS || doca_comch_producer_destroy(fl->fp[i]) != DOCA_SUCCESS) errs++;
			if (stop_ctx(doca_comch_consumer_as_ctx(fl->kc[i]), 1000, &ns) != DOCA_SUCCESS || doca_comch_consumer_destroy(fl->kc[i]) != DOCA_SUCCESS) errs++;
			if (stop_ctx(doca_comch_consumer_as_ctx(fl->ac[i]), 1000, &ns) != DOCA_SUCCESS || doca_comch_consumer_destroy(fl->ac[i]) != DOCA_SUCCESS) errs++;
		}
		uint64_t ns;
		if (stop_ctx(doca_comch_producer_as_ctx(fl->kprod), 1000, &ns) != DOCA_SUCCESS || doca_comch_producer_destroy(fl->kprod) != DOCA_SUCCESS) errs++;
		for (int i = 0; i < n; i++) {
			if (doca_comch_consumer_completion_stop(fl->kcc[i]) != DOCA_SUCCESS || doca_comch_consumer_completion_destroy(fl->kcc[i]) != DOCA_SUCCESS) errs++;
			if (doca_dpa_completion_stop(fl->fcomp[i]) != DOCA_SUCCESS || doca_dpa_completion_destroy(fl->fcomp[i]) != DOCA_SUCCESS) errs++;
			if (doca_dpa_thread_destroy(fl->th[i]) != DOCA_SUCCESS) errs++;
			(void)doca_dpa_mem_free(dpa, fl->tls[i]);
		}
		if (doca_comch_msgq_stop(fl->kmq) != DOCA_SUCCESS || doca_comch_msgq_destroy(fl->kmq) != DOCA_SUCCESS) errs++;
		if (doca_comch_msgq_stop(fl->fmq) != DOCA_SUCCESS || doca_comch_msgq_destroy(fl->fmq) != DOCA_SUCCESS) errs++;
		dd.r[9] = now_ns() - t0;
		dd.r[10] = errs;
	}
#undef FT
out:
	dd.status = (int32_t)r;
	dd.r[11] = t_setup;
	dd.r[12] = (uint64_t)n;
	dd.r[13] = fl ? fl->kick_err : 0;
	snprintf((char *)&dd.r[16], 60, "%s", step);
	printf("[fleet] n %d: %s at %s\n", n, E(r), step);
	send_ctrl(s, &dd, sizeof(dd));
}

static void start_cmd(struct sess *s)
{
	struct rp_cmd *c = &s->cmd;
	s->cmd_pending = false;
	s->cmd_t0 = now_ns();
	switch (c->op) {
	case OP_CAL: {
		calibrate(s);
		struct rp_done d = {.type = RPM_DONE, .op = OP_CAL};
		d.r[0] = ticks_per_ms;
		send_ctrl(s, &d, sizeof(d));
		return;
	}
	case OP_STREAM: {
		uint32_t nt = c->a[4] ? (uint32_t)c->a[4] : 1;
		if (nt > s->nthreads)
			nt = s->nthreads;
		prefill(c->a[0], c->a[1], c->a[6]);
		s->relayed = s->relay_ns = 0;
		s->bl_max = 0;
		dpa_cmd(s, nt, OP_STREAM, c->a);
		s->busy = true;
		s->cmd.a[4] = nt;
		return;
	}
	case 10: { /* ARM <-> DPA ping: a0 via (0 kick, 1 poll, 2 tail+kick-if-asleep), a1 count */
		uint64_t via = c->a[0], n = c->a[1] ? c->a[1] : 2000, *lat = calloc(n, 8), got = 0, tmo = 0;
		struct rp_ctl *x = s->t[0].ctl;
		x->mode = 60 + via;
		(void)kick(s, 0, RP_KICK_CMD, 0, 0, 0);
		uint64_t w0 = now_ns();
		while (now_ns() - w0 < 20000000ull)
			(void)doca_pe_progress(pe);
		for (uint64_t i = 0; i < n; i++) {
			uint64_t seq = 5000000 + i + via * 100000, t0 = now_ns();
			if (via == 0) {
				(void)kick(s, 0, RP_KICK_TRIG, seq, 0, 0);
			} else {
				x->trig_size = 0;
				x->trig_seq = seq;
				__atomic_store_n(&x->tail, x->tail + 1, __ATOMIC_RELEASE);
				if (via == 2) {
					__atomic_thread_fence(__ATOMIC_SEQ_CST);
					if (__atomic_load_n(&x->asleep, __ATOMIC_ACQUIRE))
						(void)kick(s, 0, RP_KICK_CMD, 0, 0, 0);
				}
			}
			while (s->pong_seq != seq && now_ns() - t0 < 100000000ull)
				(void)doca_pe_progress(pe);
			if (s->pong_seq != seq)
				tmo++;
			else
				lat[got++] = now_ns() - t0;
			/* let a sleeping thread fall asleep again */
			uint64_t w1 = now_ns();
			while (now_ns() - w1 < 20000ull)
				(void)doca_pe_progress(pe);
		}
		x->mode = 0;
		for (uint64_t i = 1; i < got; i++) { /* insertion sort is fine for 2000 */
			uint64_t v = lat[i], j = i;
			while (j > 0 && lat[j - 1] > v) { lat[j] = lat[j - 1]; j--; }
			lat[j] = v;
		}
		struct rp_done dd = {.type = RPM_DONE, .op = 10};
		dd.r[0] = got;
		dd.r[1] = tmo;
		dd.r[2] = got ? lat[got / 2] : 0;
		dd.r[3] = got ? lat[got * 9 / 10] : 0;
		dd.r[4] = got ? lat[got * 99 / 100] : 0;
		dd.r[5] = got ? lat[0] : 0;
		free(lat);
		send_ctrl(s, &dd, sizeof(dd));
		return;
	}
	case OP_LEAN: {
		struct rp_done dd = {.type = RPM_DONE, .op = OP_LEAN};
		uint64_t m = c->a[0];
		doca_error_t r = DOCA_SUCCESS;
		const char *step = "";
		if (m && (m - 100) % 10 == 2 && s->se_dpu == NULL) {
			doca_dpa_dev_sync_event_t h = 0;
			step = "sync_event_create";
			r = doca_sync_event_create(&s->se_dpu);
			if (r == DOCA_SUCCESS) { step = "add_publisher_location_cpu"; r = doca_sync_event_add_publisher_location_cpu(s->se_dpu, dev); }
			if (r == DOCA_SUCCESS) { step = "add_subscriber_location_dpa"; r = doca_sync_event_add_subscriber_location_dpa(s->se_dpu, dpa); }
			if (r == DOCA_SUCCESS) { step = "sync_event_start"; r = doca_sync_event_start(s->se_dpu); }
			if (r == DOCA_SUCCESS) { step = "get_dpa_handle"; r = doca_sync_event_get_dpa_handle(s->se_dpu, dpa, &h); }
			if (r == DOCA_SUCCESS) { step = "update_set 0"; r = doca_sync_event_update_set(s->se_dpu, 0); }
			if (r == DOCA_SUCCESS) {
				step = "tls se_dpu";
				uint64_t hv = h;
				r = doca_dpa_h2d_memcpy(dpa, s->t[0].tls + offsetof(struct rp_tls, se_dpu), &hv, sizeof(hv));
			}
			printf("[%ld] DPU sync event for ARM->DPA: %s at %s (handle 0x%lx)\n", (long)(s - sess), E(r), step, (unsigned long)h);
			if (r != DOCA_SUCCESS)
				s->se_dpu = NULL;
		}
		if (r == DOCA_SUCCESS)
			(void)kick(s, 0, RP_KICK_LEAN, m, 0, 0);
		uint64_t w0 = now_ns();
		while (now_ns() - w0 < 30000000ull)
			(void)doca_pe_progress(pe);
		dd.status = (int32_t)r;
		dd.r[0] = s->se_n ? s->se_ns / s->se_n : 0;
		s->se_ns = s->se_n = 0;
		snprintf((char *)&dd.r[8], 120, "%s", step);
		send_ctrl(s, &dd, sizeof(dd));
		return;
	}
	case OP_FLEET:
		fleet_run(s, (int)c->a[0], (int)c->a[1]);
		return;
	case OP_ABENCH:
	case OP_READCOST:
		dpa_cmd(s, 1, (uint64_t)c->op, c->a);
		s->busy = true;
		return;
	case OP_MODE: {
		for (uint32_t k = 0; k < s->nthreads; k++) {
			s->t[k].ctl->mode = c->a[0];
			(void)kick(s, (int)k, RP_KICK_CMD, 0, 0, 0);
		}
		prefill(8192, 1, 42);
		struct rp_done d = {.type = RPM_DONE, .op = OP_MODE};
		send_ctrl(s, &d, sizeof(d));
		return;
	}
	case OP_ARM_STREAM: {
		s->as_size = c->a[0];
		s->as_count = c->a[1];
		s->as_chains = c->a[3] ? c->a[3] : 1;
		if (s->as_chains > ARM_CHAINS_MAX)
			s->as_chains = ARM_CHAINS_MAX;
		prefill(c->a[0], c->a[1], c->a[2]);
		s->as_left_issue = s->as_count;
		s->as_done = s->as_err = s->as_busy_ns = 0;
		s->dma_err = 0;
		memset(s->ch, 0, sizeof(s->ch));
		s->as_t0 = now_ns();
		s->as_active = true;
		s->busy = true;
		for (uint32_t k = 0; k < s->as_chains; k++)
			arm_stream_next(s, k);
		return;
	}
	default: {
		struct rp_done d = {.type = RPM_DONE, .op = c->op};
		send_ctrl(s, &d, sizeof(d));
		return;
	}
	}
}

static void check_busy(struct sess *s)
{
	struct rp_cmd *c = &s->cmd;
	if (c->op == OP_ARM_STREAM) {
		if (s->as_active && now_ns() - s->cmd_t0 > 60000000000ull) {
			printf("ARM stream timed out: done %lu of %lu\n", s->as_done, s->as_count);
			s->as_done = s->as_count;
			arm_stream_next(s, 0);
		}
		return;
	}
	uint32_t nt = c->op == OP_STREAM ? (uint32_t)c->a[4] : 1;
	if (!dpa_cmd_done(s, nt)) {
		if (now_ns() - s->cmd_t0 > 120000000000ull) {
			printf("command %u timed out\n", c->op);
			s->busy = false;
		}
		return;
	}
	/* a relayed stream is over once the ARM has passed every immediate on */
	if (c->op == OP_STREAM && c->a[5] == RP_S_FWD && s->bl_head != s->bl_tail)
		return;
	struct rp_done d = {.type = RPM_DONE, .op = c->op, .nthreads = (int32_t)nt};
	d.r[7] = now_ns() - s->cmd_t0;
	if (c->op == OP_STREAM) {
		uint64_t maxt = 0;
		for (uint32_t k = 0; k < nt; k++) {
			struct rp_ctl *x = s->t[k].ctl;
			d.r[0] += x->ok;
			d.r[1] += x->err;
			d.r[2] += x->tmo;
			d.r[3] += x->sub;
			d.r[4] += x->done;
			d.r[5] += x->cw;
			uint64_t el = x->t1 - x->t0;
			if (el > maxt)
				maxt = el;
			d.r[10 + k] = el;
			d.r[8] = x->last_type;
			d.r[9] += x->inflight;
			d.r[15] += x->cursor_reads;
			d.r[16] += x->credit_full;
		}
		d.r[6] = maxt;
		d.r[17] = s->relayed;
		d.r[18] = s->relay_ns;
		d.r[19] = s->bl_max;
		d.r[20] = s->aprod_err;
	} else if (c->op == OP_ABENCH) {
		struct rp_ctl *x = s->t[0].ctl;
		d.r[0] = x->r0;
		d.r[1] = x->r1;
		d.r[2] = x->r2;
		d.r[3] = x->r3;
		d.r[4] = x->t0;
		d.r[5] = x->t1;
	} else if (c->op == OP_READCOST) {
		struct rp_ctl *x = s->t[0].ctl;
		d.r[0] = x->r0;
		d.r[1] = c->a[1];
		d.r[2] = x->where;
		d.r[3] = x->late;
	}
	d.r[14] = ticks_per_ms;
	s->busy = false;
	send_ctrl(s, &d, sizeof(d));
}

/* ---------- teardown (normal or after the host died) ---------- */
static doca_error_t stop_ctx(struct doca_ctx *ctx, uint64_t ms, uint64_t *ns)
{
	uint64_t t0 = now_ns();
	enum doca_ctx_states st;
	doca_error_t r = doca_ctx_get_state(ctx, &st);
	if (r == DOCA_SUCCESS && st != DOCA_CTX_STATE_IDLE) {
		r = doca_ctx_stop(ctx);
		if (r == DOCA_ERROR_IN_PROGRESS)
			r = DOCA_SUCCESS;
		while (r == DOCA_SUCCESS && doca_ctx_get_state(ctx, &st) == DOCA_SUCCESS && st != DOCA_CTX_STATE_IDLE) {
			if (now_ns() - t0 > ms * 1000000ull) {
				r = DOCA_ERROR_TIME_OUT;
				break;
			}
			(void)doca_pe_progress(pe);
		}
	}
	if (ns)
		*ns = now_ns() - t0;
	return r;
}

static void teardown(struct sess *s)
{
	int idx = (int)(s - sess);
	uint64_t t0 = now_ns(), ns;
	doca_error_t r;
	s->torn = true;
	printf("[%d] teardown: stopping %u DPA threads\n", idx, s->nthreads);
	for (uint32_t k = 0; k < s->nthreads; k++)
		if (s->t[k].ctl) {
			__atomic_store_n(&s->t[k].ctl->stop, 1, __ATOMIC_RELEASE);
			if (s->kprod)
				(void)kick(s, (int)k, RP_KICK_CMD, 0, 0, 0);
		}
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		if (!t->running)
			continue;
		uint64_t w0 = now_ns();
		while (!__atomic_load_n(&t->ctl->stopped, __ATOMIC_ACQUIRE) && now_ns() - w0 < 2000000000ull)
			(void)doca_pe_progress(pe);
		printf("[%d]  thread %u: stopped=%lu after %lu us, DMA in flight %lu, msgq copies in flight %lu, act %lu hb %lu\n",
		       idx, k, t->ctl->stopped, (now_ns() - w0) / 1000, t->ctl->inflight, t->ctl->r1, t->ctl->activations,
		       t->ctl->heartbeat);
	}
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		if (t->fprod) {
			r = stop_ctx(doca_comch_producer_as_ctx(t->fprod), 1000, &ns);
			if (r == DOCA_SUCCESS && (r = doca_comch_producer_destroy(t->fprod)) == DOCA_SUCCESS)
				t->fprod = NULL;
			printf("[%d]  thread %u: DPA msgq producer stop/destroy %s (%lu us)\n", idx, k, E(r), ns / 1000);
		}
		if (t->kc) {
			r = stop_ctx(doca_comch_consumer_as_ctx(t->kc), 1000, &ns);
			if (r == DOCA_SUCCESS && (r = doca_comch_consumer_destroy(t->kc)) == DOCA_SUCCESS)
				t->kc = NULL;
			printf("[%d]  thread %u: DPA kick consumer stop/destroy %s\n", idx, k, E(r));
		}
		if (t->ops) {
			r = doca_dpa_async_ops_stop(t->ops);
			if (r == DOCA_SUCCESS)
				r = doca_dpa_async_ops_destroy(t->ops);
			printf("[%d]  thread %u: async ops stop/destroy %s\n", idx, k, E(r));
		}
		for (int q = 0; q < 4; q++) {
			if (t->mq_ops[q]) {
				r = doca_dpa_async_ops_stop(t->mq_ops[q]);
				if (r == DOCA_SUCCESS)
					r = doca_dpa_async_ops_destroy(t->mq_ops[q]);
				if (r != DOCA_SUCCESS)
					printf("[%d]  thread %u: extra async ops %d: %s\n", idx, k, q, E(r));
			}
			if (t->mq_comp[q]) {
				r = doca_dpa_completion_stop(t->mq_comp[q]);
				if (r == DOCA_SUCCESS)
					r = doca_dpa_completion_destroy(t->mq_comp[q]);
				if (r != DOCA_SUCCESS)
					printf("[%d]  thread %u: extra completion %d: %s\n", idx, k, q, E(r));
			}
		}
		if (t->dstage_mmap) {
			(void)doca_mmap_stop(t->dstage_mmap);
			(void)doca_mmap_destroy(t->dstage_mmap);
		}
	}
	if (s->kprod) {
		r = stop_ctx(doca_comch_producer_as_ctx(s->kprod), 1000, &ns);
		if (r == DOCA_SUCCESS && (r = doca_comch_producer_destroy(s->kprod)) == DOCA_SUCCESS)
			s->kprod = NULL;
		printf("[%d]  kick producer stop/destroy %s\n", idx, E(r));
	}
	for (uint32_t k = 0; k < s->nthreads; k++)
		if (s->fcons[k]) {
			r = stop_ctx(doca_comch_consumer_as_ctx(s->fcons[k]), 1000, &ns);
			if (r == DOCA_SUCCESS && (r = doca_comch_consumer_destroy(s->fcons[k])) == DOCA_SUCCESS)
				s->fcons[k] = NULL;
			printf("[%d]  ARM relay consumer %u stop/destroy %s\n", idx, k, E(r));
		}
	if (s->aprod) {
		r = stop_ctx(doca_comch_producer_as_ctx(s->aprod), 1000, &ns);
		if (r == DOCA_SUCCESS && (r = doca_comch_producer_destroy(s->aprod)) == DOCA_SUCCESS)
			s->aprod = NULL;
		printf("[%d]  ARM producer stop/destroy %s (%lu us)\n", idx, E(r), ns / 1000);
	}
	if (s->dma) {
		r = stop_ctx(doca_dma_as_ctx(s->dma), 1000, &ns);
		if (r == DOCA_SUCCESS && (r = doca_dma_destroy(s->dma)) == DOCA_SUCCESS)
			s->dma = NULL;
		printf("[%d]  dma stop/destroy %s\n", idx, E(r));
	}
	for (uint32_t k = 0; k < s->nthreads; k++) {
		struct thr *t = &s->t[k];
		if (t->kcc) {
			r = doca_comch_consumer_completion_stop(t->kcc);
			if (r == DOCA_SUCCESS)
				r = doca_comch_consumer_completion_destroy(t->kcc);
			printf("[%d]  thread %u: kick completion stop/destroy %s\n", idx, k, E(r));
		}
		struct doca_dpa_completion *cs[2] = {t->acomp, t->fcomp};
		for (int i = 0; i < 2; i++)
			if (cs[i]) {
				r = doca_dpa_completion_stop(cs[i]);
				if (r == DOCA_SUCCESS)
					r = doca_dpa_completion_destroy(cs[i]);
				printf("[%d]  thread %u: completion %d stop/destroy %s\n", idx, k, i, E(r));
			}
		if (t->th) {
			r = doca_dpa_thread_destroy(t->th);
			printf("[%d]  thread %u: dpa thread destroy %s\n", idx, k, E(r));
		}
	}
	if (s->kmq) {
		r = doca_comch_msgq_stop(s->kmq);
		if (r == DOCA_SUCCESS)
			r = doca_comch_msgq_destroy(s->kmq);
		printf("[%d]  kick msgq stop/destroy %s\n", idx, E(r));
	}
	if (s->fmq) {
		r = doca_comch_msgq_stop(s->fmq);
		if (r == DOCA_SUCCESS)
			r = doca_comch_msgq_destroy(s->fmq);
		printf("[%d]  relay msgq stop/destroy %s\n", idx, E(r));
	}
	if (s->win_arr) {
		(void)doca_buf_arr_stop(s->win_arr);
		(void)doca_buf_arr_destroy(s->win_arr);
	}
	if (s->src_arr) {
		(void)doca_buf_arr_stop(s->src_arr);
		(void)doca_buf_arr_destroy(s->src_arr);
	}
	if (s->win) {
		r = doca_mmap_destroy(s->win);
		printf("[%d]  host window mmap destroy %s\n", idx, E(r));
	}
	printf("[%d] teardown done in %lu us; DPA context: %s\n", idx, (now_ns() - t0) / 1000,
	       E(doca_dpa_peek_at_last_error(dpa)));
}

static void status_line(void)
{
	for (int i = 0; i < MAX_SESS; i++) {
		struct sess *s = &sess[i];
		if (!s->used || s->t[0].ctl == NULL || s->torn)
			continue;
		printf("[%d]%s", i, s->dead ? " DEAD" : "");
		for (uint32_t k = 0; k < s->nthreads; k++) {
			struct rp_ctl *c = s->t[k].ctl;
			printf(" t%u{where %lu act %lu hb %lu kicks %lu trig %lu polls %lu sub %lu r2 %lu r3 %lu asleep %lu wakes %lu armed_rd %lu cur_rd %lu full %lu bad %lu}",
			       k, c->where, c->activations, c->heartbeat, c->kicks, c->trigs, c->polls, c->sub, c->r2, c->r3, c->asleep,
			       c->wakes, c->armed_reads, c->cursor_reads, c->credit_full, c->bad);
		}
		printf(" fwd_err %lu nafree %u trigs %lu kicks %lu tailk %lu relayed %lu backlog %lu aprod_err %lu kick_err %lu dpa %s\n",
		       fwd_err_n, s->nafree, s->trigs, s->kicks_sent, s->tailk_kicks, s->relayed, s->bl_tail - s->bl_head, s->aprod_err,
		       s->kick_err, E(doca_dpa_peek_at_last_error(dpa)));
	}
}

int main(int argc, char **argv)
{
	const char *pci = argc > 1 ? argv[1] : "03:00.1", *rpci = argc > 2 ? argv[2] : "0b:00.1";
	struct doca_log_backend *lb;
	doca_error_t r;
	uint32_t max_msg = 0;

	setvbuf(stdout, NULL, _IOLBF, 0);
	signal(SIGINT, on_sig);
	signal(SIGTERM, on_sig);
	doca_log_backend_create_standard();
	doca_log_backend_create_with_file_sdk(stderr, &lb);
	doca_log_backend_set_sdk_level(lb, DOCA_LOG_LEVEL_WARNING);

	if ((r = open_dev(pci)) != DOCA_SUCCESS || (r = open_rep(rpci)) != DOCA_SUCCESS) {
		fprintf(stderr, "device: %s\n", E(r));
		return 1;
	}
	if ((r = doca_pe_create(&pe)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_create(dev, rep, RP_SERVER_NAME, &server)) != DOCA_SUCCESS) {
		fprintf(stderr, "server: %s\n", E(r));
		return 1;
	}
	struct doca_ctx *sctx = doca_comch_server_as_ctx(server);
	doca_comch_cap_get_max_msg_size(doca_dev_as_devinfo(dev), &max_msg);
	if ((r = doca_pe_connect_ctx(pe, sctx)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_task_send_set_conf(server, ctrl_sent, ctrl_sent, 1024)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_event_msg_recv_register(server, ctrl_recv)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_event_connection_status_changed_register(server, conn_up, conn_down)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_event_consumer_register(server, cons_new, cons_gone)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_set_max_msg_size(server, max_msg)) != DOCA_SUCCESS ||
	    (r = doca_comch_server_set_recv_queue_size(server, 1024)) != DOCA_SUCCESS ||
	    (r = doca_ctx_start(sctx)) != DOCA_SUCCESS) {
		fprintf(stderr, "server setup: %s\n", E(r));
		return 1;
	}
	uint64_t t0 = now_ns();
	if ((r = doca_dpa_create(dev, &dpa)) != DOCA_SUCCESS || (r = doca_dpa_set_app(dpa, rp_app)) != DOCA_SUCCESS ||
	    (doca_dpa_log_file_set_path(dpa, "dpa_fatal"), 0) ||
	    (r = doca_dpa_start(dpa)) != DOCA_SUCCESS) {
		fprintf(stderr, "dpa: %s\n", E(r));
		return 1;
	}
	printf("DPA process on %s started in %lu us\n", pci, (now_ns() - t0) / 1000);
	src = aligned_alloc(4096, SRC_LEN);
	for (uint64_t i = 0; i < SRC_LEN; i++)
		src[i] = (uint8_t)(i * 13 + 5);
	if ((r = local_mmap(src, SRC_LEN, &src_mmap, &src_h)) != DOCA_SUCCESS ||
	    (r = doca_buf_inventory_create(4 * DMA_TASKS * MAX_SESS, &inv)) != DOCA_SUCCESS ||
	    (r = doca_buf_inventory_start(inv)) != DOCA_SUCCESS) {
		fprintf(stderr, "memory: %s\n", E(r));
		return 1;
	}
	printf("server %s on %s / rep %s ready (max msg %u)\n", RP_SERVER_NAME, pci, rpci, max_msg);

	uint64_t last = now_ns();
	while (!g_stop) {
		(void)doca_pe_progress(pe);
		for (int i = 0; i < MAX_SESS; i++) {
			struct sess *s = &sess[i];
			if (!s->used)
				continue;
			if (s->dead) {
				if (!s->torn && now_ns() - s->dead_ns > 3000000000ull) {
					teardown(s);
					s->used = false;
				}
				continue;
			}
			if (s->bl_head != s->bl_tail)
				relay_backlog(s);
			if (s->hello_pending)
				setup_session(s);
			if (s->busy)
				check_busy(s);
			else if (s->cmd_pending)
				start_cmd(s);
		}
		if (now_ns() - last > 1000000000ull) {
			last = now_ns();
			status_line();
		}
	}
	for (int i = 0; i < MAX_SESS; i++)
		if (sess[i].used && !sess[i].torn)
			teardown(&sess[i]);
	(void)doca_ctx_stop(sctx);
	printf("bye\n");
	return 0;
}
