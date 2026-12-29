/* rprobe host side: Comch client, consumers (one per would-be flow), an
 * exported window (one partition per DPA thread), and the test script.
 * Verifies every copy's stamps when its descriptor or immediate arrives. */
#define _GNU_SOURCE
#include <errno.h>
#include <getopt.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_comch.h>
#include <doca_comch_consumer.h>
#include <doca_ctx.h>
#include <doca_dev.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>
#include <doca_sync_event.h>
#include <sys/epoll.h>

#include "rp.h"

DOCA_LOG_REGISTER(RPROBE_HOST);

static const char *E(doca_error_t r) { return doca_error_get_name(r); }
static uint64_t now_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

struct cons {
	struct doca_comch_consumer *c;
	struct doca_mmap *mmap;
	struct doca_buf_inventory *inv;
	uint8_t *mem;
	uint32_t id, idx;
	bool running;
	uint64_t got;
	struct doca_comch_consumer_task_post_recv **held;
	uint32_t nheld;
};

static struct doca_dev *dev;
static struct doca_pe *pe;
static struct doca_comch_client *client;
static struct doca_comch_connection *conn;
static struct cons cs[RP_MAX_CONS];
static uint32_t ncons = 4, nrecv = 256, nthreads = 1;
static uint8_t *win;
static uint64_t win_len = 16ull << 20, part;
static struct doca_mmap *win_mmap;

/* verification */
static uint64_t v_salt, v_size, v_nslots;
static uint64_t v_got, v_bad, v_badlen, v_badsrc, v_imm, v_arm, v_t0, v_t1, v_ooo;
static uint64_t v_last_seq[RP_MAX_THREADS];
static int v_print;
static volatile uint64_t rtt_seen, wake_seen;
static int hold_cons = -1;
/* path E rings */
static bool ring_on;
static uint64_t ring_next[RP_MAX_THREADS];
static uint32_t ring_threads;
static bool ring_hold; /* backpressure test: stop consuming */

static struct rp_done last_done, hello_ack;
/* host sync event on a window word (lean path 3) and epoll sets */
static struct doca_pe *sepe;
static struct doca_sync_event *hse;
static volatile uint64_t se_seen;
static int ep_main = -1, ep_se = -1;
static doca_notification_handle_t h_main, h_se;
static volatile bool got_done, got_ack;

static inline uint8_t *part_base(uint32_t k) { return win + (uint64_t)k * part; }
static inline volatile uint64_t *cursor_of(uint32_t k) { return (volatile uint64_t *)(part_base(k) + RP_CURSOR_OFF); }
static inline volatile uint64_t *armed_of(uint32_t k) { return (volatile uint64_t *)(part_base(k) + RP_ARMED_OFF); }

static void verify(const struct rp_imm *m)
{
	uint64_t now = now_ns();
	if (v_got == 0)
		v_t0 = now;
	v_t1 = now;
	v_got++;
	if (m->thread >= RP_MAX_THREADS || m->len != v_size || (uint64_t)m->pos + m->len > part) {
		v_badlen++;
		return;
	}
	const uint8_t *p = part_base(m->thread) + m->pos;
	uint64_t lo = rp_stamp(v_salt, m->src), got = 0, want = lo;
	bool bad;
	if (m->len >= 8) {
		memcpy(&got, p, 8);
		bad = got != lo;
	} else {
		bad = memcmp(p, &lo, m->len) != 0;
	}
	if (!bad && m->len >= 16) {
		memcpy(&got, p + m->len - 8, 8);
		want = ~lo;
		bad = got != want;
	}
	if (bad) {
		v_bad++;
		if (v_print++ < 5)
			printf("  BAD seq %lu thread %u pos %u len %u src %u: got %016lx want %016lx\n", m->seq, m->thread,
			       m->pos, m->len, m->src, got, want);
	}
	if (v_nslots && m->src != (m->seq - 1) % v_nslots)
		v_badsrc++;
	if (m->seq != v_last_seq[m->thread] + 1)
		v_ooo++;
	v_last_seq[m->thread] = m->seq;
}

/* Path E: consume descriptors the DPA stored into our rings. */
static void poll_rings(void)
{
	for (uint32_t k = 0; k < ring_threads; k++) {
		uint32_t n = 0;
		for (;;) {
			if (ring_hold)
				break;
			volatile struct rp_imm *d =
				(volatile struct rp_imm *)(part_base(k) + (ring_next[k] % RP_DESC_N) * RP_DESC_SZ);
			if (__atomic_load_n(&d->seq, __ATOMIC_ACQUIRE) != ring_next[k])
				break;
			struct rp_imm m = *(struct rp_imm *)d;
			verify(&m);
			ring_next[k]++;
			if (++n % 16 == 0)
				__atomic_store_n(cursor_of(k), ring_next[k] - 1, __ATOMIC_RELEASE);
		}
		if (n)
			__atomic_store_n(cursor_of(k), ring_next[k] - 1, __ATOMIC_RELEASE);
	}
}

static void pump(void)
{
	(void)doca_pe_progress(pe);
	if (ring_on)
		poll_rings();
}

static void sent_cb(struct doca_comch_task_send *task, union doca_data a, union doca_data b)
{
	(void)a; (void)b;
	doca_task_free(doca_comch_task_send_as_task(task));
}
static void send_err_cb(struct doca_comch_task_send *task, union doca_data a, union doca_data b)
{
	(void)a; (void)b;
	fprintf(stderr, "ctrl send failed: %s\n", E(doca_task_get_status(doca_comch_task_send_as_task(task))));
	doca_task_free(doca_comch_task_send_as_task(task));
}
static void ctrl_recv(struct doca_comch_event_msg_recv *ev, uint8_t *buf, uint32_t len, struct doca_comch_connection *c)
{
	(void)ev; (void)c;
	uint32_t type;
	if (len < 4)
		return;
	memcpy(&type, buf, 4);
	if (type == RPM_HELLO_ACK) {
		memcpy(&hello_ack, buf, len < sizeof(hello_ack) ? len : sizeof(hello_ack));
		got_ack = true;
	} else if (type == RPM_DONE) {
		memcpy(&last_done, buf, len < sizeof(last_done) ? len : sizeof(last_done));
		got_done = true;
	}
}

static void send_ctrl(const void *msg, uint32_t len)
{
	struct doca_comch_task_send *task;
	doca_error_t r;
	for (int tries = 0; tries < 100000; tries++) {
		r = doca_comch_client_task_send_alloc_init(client, conn, msg, len, &task);
		if (r == DOCA_ERROR_NO_MEMORY || r == DOCA_ERROR_AGAIN) {
			pump();
			continue;
		}
		break;
	}
	if (r == DOCA_SUCCESS)
		r = doca_task_submit(doca_comch_task_send_as_task(task));
	if (r != DOCA_SUCCESS)
		fprintf(stderr, "send_ctrl: %s\n", E(r));
}

static void recv_cb(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	struct cons *c = cd.ptr;
	(void)td;
	const uint8_t *imm = doca_comch_consumer_task_post_recv_get_imm_data(task);
	uint32_t len = doca_comch_consumer_task_post_recv_get_imm_data_len(task);
	c->got++;
	if (imm && len >= sizeof(struct rp_imm)) {
		struct rp_imm m;
		memcpy(&m, imm, sizeof(m));
		if (m.kind == RP_K_FWD) {
			if (m.len)
				verify(&m);
			rtt_seen = m.seq;
		} else if (m.kind == RP_K_WAKE) {
			wake_seen = m.seq;
		} else if (m.kind == RP_K_ARM) {
			if (v_arm == 0)
				v_t0 = now_ns();
			v_arm++;
			v_t1 = now_ns();
			rtt_seen = m.seq;
		} else {
			v_imm++;
			rtt_seen = m.seq;
		}
	}
	if ((int)c->idx == hold_cons) {
		c->held[c->nheld++] = task;
		return;
	}
	doca_buf_reset_data_len(doca_comch_consumer_task_post_recv_get_buf(task));
	if (doca_task_submit(doca_comch_consumer_task_post_recv_as_task(task)) != DOCA_SUCCESS)
		fprintf(stderr, "repost failed\n");
}
static void recv_err_cb(struct doca_comch_consumer_task_post_recv *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	doca_task_free(doca_comch_consumer_task_post_recv_as_task(task));
}
static void cons_state(const union doca_data ud, struct doca_ctx *ctx, enum doca_ctx_states p, enum doca_ctx_states n)
{
	(void)ctx; (void)p;
	struct cons *c = ud.ptr;
	c->running = n == DOCA_CTX_STATE_RUNNING;
}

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

static bool wait_for(volatile bool *flag, uint64_t ms)
{
	uint64_t t0 = now_ns();
	while (!*flag) {
		pump();
		if (now_ns() - t0 > ms * 1000000ull)
			return false;
	}
	return true;
}

static doca_error_t consumer_create(struct cons *c, uint32_t idx)
{
	doca_error_t r;
	c->idx = idx;
	c->mem = aligned_alloc(64, nrecv * 64);
	c->held = calloc(nrecv, sizeof(*c->held));
	memset(c->mem, 0, nrecv * 64);
	if ((r = doca_mmap_create(&c->mmap)) != DOCA_SUCCESS || (r = doca_mmap_add_dev(c->mmap, dev)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_permissions(c->mmap, DOCA_ACCESS_FLAG_PCI_READ_WRITE)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_memrange(c->mmap, c->mem, nrecv * 64)) != DOCA_SUCCESS ||
	    (r = doca_mmap_start(c->mmap)) != DOCA_SUCCESS ||
	    (r = doca_buf_inventory_create(nrecv, &c->inv)) != DOCA_SUCCESS ||
	    (r = doca_buf_inventory_start(c->inv)) != DOCA_SUCCESS ||
	    (r = doca_comch_consumer_create(conn, c->mmap, &c->c)) != DOCA_SUCCESS)
		return r;
	struct doca_ctx *ctx = doca_comch_consumer_as_ctx(c->c);
	if ((r = doca_pe_connect_ctx(pe, ctx)) != DOCA_SUCCESS ||
	    (r = doca_comch_consumer_set_imm_data_len(c->c, sizeof(struct rp_imm))) != DOCA_SUCCESS ||
	    (r = doca_comch_consumer_task_post_recv_set_conf(c->c, recv_cb, recv_err_cb, nrecv)) != DOCA_SUCCESS ||
	    (r = doca_ctx_set_user_data(ctx, (union doca_data){.ptr = c})) != DOCA_SUCCESS ||
	    (r = doca_ctx_set_state_changed_cb(ctx, cons_state)) != DOCA_SUCCESS)
		return r;
	r = doca_ctx_start(ctx);
	if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS)
		return r;
	if (!wait_for((volatile bool *)&c->running, 3000))
		return DOCA_ERROR_TIME_OUT;
	for (uint32_t i = 0; i < nrecv; i++) {
		struct doca_buf *b;
		struct doca_comch_consumer_task_post_recv *t;
		if ((r = doca_buf_inventory_buf_get_by_addr(c->inv, c->mmap, c->mem + i * 64, 64, &b)) != DOCA_SUCCESS ||
		    (r = doca_comch_consumer_task_post_recv_alloc_init(c->c, b, &t)) != DOCA_SUCCESS ||
		    (r = doca_task_submit(doca_comch_consumer_task_post_recv_as_task(t))) != DOCA_SUCCESS)
			return r;
	}
	return doca_comch_consumer_get_id(c->c, &c->id);
}

/* ---------- commands ---------- */
static bool cmd(uint32_t op, uint64_t a0, uint64_t a1, uint64_t a2, uint64_t a3, uint64_t a4, uint64_t a5,
		uint64_t a6, uint64_t a7, uint64_t ms)
{
	struct rp_cmd c = {.type = RPM_CMD, .op = op, .a = {a0, a1, a2, a3, a4, a5, a6, a7}};
	got_done = false;
	send_ctrl(&c, sizeof(c));
	if (!wait_for(&got_done, ms)) {
		printf("  op %u: no DONE within %lu ms\n", op, ms);
		return false;
	}
	return true;
}

static void reset_verify(uint64_t size, uint64_t salt)
{
	v_salt = salt;
	v_size = size;
	uint64_t stride = (size + 63) & ~63ull;
	v_nslots = (64ull << 20) / (stride ? stride : 64);
	v_got = v_bad = v_badlen = v_badsrc = v_imm = v_arm = v_ooo = 0;
	v_t0 = v_t1 = 0;
	v_print = 0;
	memset(v_last_seq, 0, sizeof(v_last_seq));
}

static void rings_reset(uint32_t nt)
{
	for (uint32_t k = 0; k < RP_MAX_THREADS; k++) {
		memset(part_base(k), 0, RP_DATA_OFF);
		ring_next[k] = 1;
	}
	ring_threads = nt;
	__atomic_thread_fence(__ATOMIC_SEQ_CST);
}

static double dpa_us(uint64_t ticks)
{
	uint64_t tpm = last_done.r[14];
	return tpm ? (double)ticks * 1000.0 / (double)tpm : 0;
}

static const char *kind_name(uint64_t k) { return k == RP_S_FWD ? "B relay" : k == RP_S_DESC2 ? "E2 dma" : "E desc"; }

/* One DPA stream; prints DPA- and host-side numbers. */
static void stream(const char *tag, uint64_t kind, uint64_t size, uint64_t count, uint64_t depth, uint64_t nt)
{
	static uint64_t salt = 1000;
	salt += 7919;
	if (nt > nthreads)
		nt = nthreads;
	reset_verify(size, salt);
	rings_reset((uint32_t)nt);
	ring_on = kind == RP_S_DESC || kind == RP_S_DESC2;
	bool ok = cmd(OP_STREAM, size, count, depth, 0, nt, kind, salt, 3000000, 120000);
	uint64_t want = count * nt, w0 = now_ns();
	while (v_got < want && now_ns() - w0 < 3000000000ull)
		pump();
	ring_on = false;
	double host_s = (v_t1 - v_t0) / 1e9, el_us = dpa_us(last_done.r[6]);
	double rate = el_us > 0 ? (double)last_done.r[0] / el_us : 0;
	printf("%-20s %-7s size %5lu cnt %7lu depth %3lu thr %lu | DPA ok %lu err %lu tmo %lu cw %lu inflight %lu"
	       " | %.3f Mop/s %.2f Gbit/s | host got %lu bad %lu badlen %lu badsrc %lu ooo %lu %.3f Mop/s",
	       tag, kind_name(kind), size, count, depth, nt, last_done.r[0], last_done.r[1], last_done.r[2], last_done.r[5],
	       last_done.r[9], rate, rate * size * 8 / 1000.0, v_got, v_bad, v_badlen, v_badsrc, v_ooo,
	       host_s > 0 ? v_got / host_s / 1e6 : 0);
	if (kind == RP_S_FWD)
		printf(" | ARM relayed %lu, %.3f us/msg in relay cb, backlog max %lu, relay send errors %lu",
		       last_done.r[17], last_done.r[17] ? last_done.r[18] / 1e3 / last_done.r[17] : 0, last_done.r[19],
		       last_done.r[20]);
	else
		printf(" | cursor reads %lu credit-full %lu", last_done.r[15], last_done.r[16]);
	printf("%s\n", ok ? "" : " (NO DONE)");
}

static int cmp_u64(const void *a, const void *b)
{
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

static void print_rtt(const char *tag, uint32_t size, uint64_t *s, uint32_t got, uint32_t tmo)
{
	qsort(s, got, sizeof(*s), cmp_u64);
	double mean = 0;
	for (uint32_t i = 0; i < got; i++)
		mean += s[i];
	mean = got ? mean / got / 1000.0 : 0;
	printf("RTT %-34s size %5u n %u tmo %u | p50 %.2f p90 %.2f p99 %.2f mean %.2f min %.2f us\n", tag, size, got, tmo,
	       got ? s[got / 2] / 1000.0 : 0, got ? s[got * 9 / 10] / 1000.0 : 0, got ? s[got * 99 / 100] / 1000.0 : 0,
	       mean, got ? s[0] / 1000.0 : 0);
}

/* Host trigger -> DPU -> host. Path E: the host spins on its ring (or, with
 * wake, arms and waits for the relayed wake). */
static void rtt(const char *tag, int mode, uint32_t size, uint32_t n)
{
	uint64_t *s = calloc(n, sizeof(*s));
	uint32_t tmo = 0, got = 0;
	static uint64_t seq = 1;
	int path = mode / 10;
	cmd(OP_MODE, (uint64_t)mode, 0, 0, 0, 0, 0, 0, 0, 5000);
	rings_reset(1);
	uint64_t w0 = now_ns();
	while (now_ns() - w0 < 20000000ull)
		pump();
	for (uint32_t i = 0; i < n; i++) {
		struct rp_trig tg = {.type = RPM_TRIG, .mode = (uint32_t)mode, .seq = ++seq, .size = size, .cons = 0};
		volatile struct rp_imm *d = (volatile struct rp_imm *)(part_base(0) + (tg.seq % RP_DESC_N) * RP_DESC_SZ);
		bool desc = path != RP_PATH_FWD && path != 0;
		bool wake = path == RP_PATH_DESC_WAKE || path == RP_PATH_DESC2_WAKE;
		if (desc) {
			__atomic_store_n(cursor_of(0), tg.seq - 1, __ATOMIC_RELEASE);
			if (wake)
				__atomic_store_n(armed_of(0), tg.seq, __ATOMIC_RELEASE);
			__atomic_thread_fence(__ATOMIC_SEQ_CST);
		}
		uint64_t t0 = now_ns();
		send_ctrl(&tg, sizeof(tg));
		bool ok = false;
		while (now_ns() - t0 < 200000000ull) {
			(void)doca_pe_progress(pe);
			if (desc && !wake) {
				if (__atomic_load_n(&d->seq, __ATOMIC_ACQUIRE) == tg.seq) { ok = true; break; }
			} else if (wake) {
				if (wake_seen == tg.seq && __atomic_load_n(&d->seq, __ATOMIC_ACQUIRE) == tg.seq) { ok = true; break; }
			} else if (rtt_seen == tg.seq) {
				ok = true;
				break;
			}
		}
		if (wake)
			__atomic_store_n(armed_of(0), 0, __ATOMIC_RELEASE);
		if (!ok) {
			tmo++;
			continue;
		}
		s[got++] = now_ns() - t0;
	}
	print_rtt(tag, size, s, got, tmo);
	free(s);
	cmd(OP_MODE, RTT_ARM_IMM, 0, 0, 0, 0, 0, 0, 0, 5000);
}

static void arm_stream(const char *tag, uint64_t size, uint64_t count, uint64_t chains)
{
	static uint64_t salt = 77;
	salt += 104729;
	reset_verify(size, salt);
	bool ok = cmd(OP_ARM_STREAM, size, count, salt, chains, 0, 0, 0, 0, 120000);
	uint64_t w0 = now_ns();
	while (v_arm < count && now_ns() - w0 < 2000000000ull)
		pump();
	double el = last_done.r[1] / 1e3;
	printf("%-20s ARM     size %5lu cnt %7lu chains %2lu | done %lu dma_err %lu send_err %lu | %.3f Mop/s %.2f Gbit/s | ARM cb busy %.3f us/msg | host got %lu%s\n",
	       tag, size, count, chains, last_done.r[0], last_done.r[2], last_done.r[3], el > 0 ? last_done.r[0] / el : 0,
	       el > 0 ? last_done.r[0] / el * size * 8 / 1000 : 0, last_done.r[0] ? last_done.r[4] / 1e3 / last_done.r[0] : 0,
	       v_arm, ok ? "" : " (NO DONE)");
}

static void hse_done(struct doca_sync_event_task_wait_eq *task, union doca_data td, union doca_data cd)
{
	(void)cd;
	se_seen = td.u64;
	doca_task_free(doca_sync_event_task_wait_eq_as_doca_task(task));
}
static void hse_fail(struct doca_sync_event_task_wait_eq *task, union doca_data td, union doca_data cd)
{
	(void)td; (void)cd;
	printf("host sync event wait error %s\n", E(doca_task_get_status(doca_sync_event_task_wait_eq_as_doca_task(task))));
	doca_task_free(doca_sync_event_task_wait_eq_as_doca_task(task));
}
static doca_error_t hse_setup(void)
{
	doca_error_t r;
	if ((r = doca_pe_create(&sepe)) != DOCA_SUCCESS || (r = doca_sync_event_create(&hse)) != DOCA_SUCCESS ||
	    (r = doca_sync_event_add_publisher_location_remote_pci(hse)) != DOCA_SUCCESS ||
	    (r = doca_sync_event_add_subscriber_location_cpu(hse, dev)) != DOCA_SUCCESS ||
	    (r = doca_sync_event_set_addr(hse, (uint64_t *)(part_base(0) + RP_HSE_OFF))) != DOCA_SUCCESS ||
	    (r = doca_pe_connect_ctx(sepe, doca_sync_event_as_ctx(hse))) != DOCA_SUCCESS ||
	    (r = doca_sync_event_task_wait_eq_set_conf(hse, hse_done, hse_fail, 8)) != DOCA_SUCCESS ||
	    (r = doca_ctx_start(doca_sync_event_as_ctx(hse))) != DOCA_SUCCESS)
		return r;
	struct epoll_event ev = {.events = EPOLLIN};
	doca_pe_get_notification_handle(pe, &h_main);
	doca_pe_get_notification_handle(sepe, &h_se);
	ep_main = epoll_create1(0);
	ev.data.fd = (int)h_main;
	epoll_ctl(ep_main, EPOLL_CTL_ADD, (int)h_main, &ev);
	ep_se = epoll_create1(0);
	ev.data.fd = (int)h_se;
	epoll_ctl(ep_se, EPOLL_CTL_ADD, (int)h_se, &ev);
	return DOCA_SUCCESS;
}

/* Sleep on a PE until cond() holds: arm, drain, check, epoll. Returns false on timeout. */
static uint64_t sleep_wakeups;
static bool sleep_until(struct doca_pe *p, int ep, doca_notification_handle_t hh, bool (*cond)(void), uint64_t ms)
{
	uint64_t t0 = now_ns();
	for (;;) {
		(void)doca_pe_request_notification(p);
		while (doca_pe_progress(p))
			;
		if (p != pe)
			while (doca_pe_progress(pe))
				;
		if (cond())
			return true;
		struct epoll_event e;
		int k = epoll_wait(ep, &e, 1, 50);
		(void)doca_pe_clear_notification(p, hh);
		if (k > 0)
			sleep_wakeups++;
		if (now_ns() - t0 > ms * 1000000ull)
			return false;
	}
}
static uint64_t want_seq;
static volatile struct rp_imm *want_desc;
static bool c_rtt(void) { return rtt_seen == want_seq; }
static bool c_wake(void) { return wake_seen == want_seq && want_desc->seq == want_seq; }
static bool c_se(void) { return se_seen == want_seq && want_desc->seq == want_seq; }

/* Lean-mode RTT: host trigger -> ARM -> DPA (kick / poll / DPU sync event) -> data DMA + descriptor
 * -> optional wake (ARM relay or host sync event). sleep: the host waits in epoll. */
static uint64_t lseq = 9000000;
static void lean_rtt(const char *tag, int mode, uint32_t size, uint32_t n, int sleep)
{
	int path = (mode - 100) / 10;
	cmd(OP_LEAN, (uint64_t)mode, 0, 0, 0, 0, 0, 0, 0, 10000);
	if (last_done.status != 0) {
		printf("RTT %-40s mode %d: OP_LEAN failed %s at %s\n", tag, mode, E((doca_error_t)last_done.status),
		       (char *)&last_done.r[8]);
		return;
	}
	rings_reset(1);
	uint64_t w0 = now_ns();
	while (now_ns() - w0 < 20000000ull)
		pump();
	uint64_t *s = calloc(n, sizeof(*s));
	uint32_t got = 0, tmo = 0;
	sleep_wakeups = 0;
	for (uint32_t i = 0; i < n; i++) {
		uint64_t seq = ++lseq;
		struct rp_trig tg = {.type = RPM_TRIG, .mode = (uint32_t)mode, .seq = seq, .size = size, .cons = 0};
		want_seq = seq;
		want_desc = (volatile struct rp_imm *)(part_base(0) + (seq % RP_DESC_N) * RP_DESC_SZ);
		__atomic_store_n(cursor_of(0), seq - 1, __ATOMIC_RELEASE);
		if (path == 3) {
			struct doca_sync_event_task_wait_eq *task;
			if (doca_sync_event_task_wait_eq_alloc_init(hse, seq, ~0ull, (union doca_data){.u64 = seq}, &task) != DOCA_SUCCESS ||
			    doca_task_submit(doca_sync_event_task_wait_eq_as_doca_task(task)) != DOCA_SUCCESS) {
				tmo++;
				continue;
			}
			for (int k = 0; k < 20; k++)
				(void)doca_pe_progress(sepe);
		}
		/* let the DPA thread fall asleep between pings (kick / sync event modes) */
		uint64_t wq = now_ns();
		while (now_ns() - wq < 100000ull)
			(void)doca_pe_progress(pe);
		uint64_t t0 = now_ns();
		send_ctrl(&tg, sizeof(tg));
		bool ok = false;
		if (!sleep) {
			while (now_ns() - t0 < 200000000ull) {
				(void)doca_pe_progress(pe);
				if (path == 3)
					(void)doca_pe_progress(sepe);
				if ((path == 1 && want_desc->seq == seq) || (path == 2 && c_wake()) || (path == 3 && c_se())) {
					ok = true;
					break;
				}
			}
		} else if (path == 2) {
			ok = sleep_until(pe, ep_main, h_main, c_wake, 200);
		} else if (path == 3) {
			ok = sleep_until(sepe, ep_se, h_se, c_se, 200);
		}
		if (!ok) {
			tmo++;
			continue;
		}
		s[got++] = now_ns() - t0;
	}
	char t2[96];
	snprintf(t2, sizeof(t2), "%s%s", tag, sleep ? " [host sleeps]" : " [host spins]");
	print_rtt(t2, size, s, got, tmo);
	free(s);
	cmd(OP_LEAN, 0, 0, 0, 0, 0, 0, 0, 0, 10000);
	if (mode % 10 == 2 && last_done.r[0])
		printf("    ARM doca_sync_event_update_set: %.2f us per call\n", last_done.r[0] / 1e3);
}

/* Today's ARM paths with the host asleep in epoll. */
static void arm_rtt_sleep(const char *tag, int mode, uint32_t size, uint32_t n)
{
	static uint64_t seq = 7000000;
	cmd(OP_MODE, (uint64_t)mode, 0, 0, 0, 0, 0, 0, 0, 5000);
	uint64_t *s = calloc(n, sizeof(*s));
	uint32_t got = 0, tmo = 0;
	for (uint32_t i = 0; i < n; i++) {
		struct rp_trig tg = {.type = RPM_TRIG, .mode = (uint32_t)mode, .seq = ++seq, .size = size, .cons = 0};
		want_seq = tg.seq;
		uint64_t wq = now_ns();
		while (now_ns() - wq < 100000ull)
			(void)doca_pe_progress(pe);
		uint64_t t0 = now_ns();
		send_ctrl(&tg, sizeof(tg));
		if (!sleep_until(pe, ep_main, h_main, c_rtt, 200)) {
			tmo++;
			continue;
		}
		s[got++] = now_ns() - t0;
	}
	char t2[96];
	snprintf(t2, sizeof(t2), "%s [host sleeps]", tag);
	print_rtt(t2, size, s, got, tmo);
	free(s);
	cmd(OP_MODE, RTT_ARM_IMM, 0, 0, 0, 0, 0, 0, 0, 5000);
}

static volatile int g_stop;
static void on_sig(int s) { (void)s; g_stop = 1; }

int main(int argc, char **argv)
{
	const char *pci = "0b:00.1", *script = "basic";
	int opt, seconds = 10;
	doca_error_t r;
	struct doca_log_backend *lb;

	while ((opt = getopt(argc, argv, "p:c:r:t:s:w:S:")) != -1) {
		switch (opt) {
		case 'p': pci = optarg; break;
		case 'c': ncons = (uint32_t)atoi(optarg); break;
		case 'r': nrecv = (uint32_t)atoi(optarg); break;
		case 't': nthreads = (uint32_t)atoi(optarg); break;
		case 's': script = optarg; break;
		case 'w': win_len = (uint64_t)atoi(optarg) << 20; break;
		case 'S': seconds = atoi(optarg); break;
		}
	}
	if (ncons > RP_MAX_CONS)
		ncons = RP_MAX_CONS;
	if (nthreads > RP_MAX_THREADS)
		nthreads = RP_MAX_THREADS;
	part = win_len / RP_MAX_THREADS;
	setvbuf(stdout, NULL, _IOLBF, 0);
	signal(SIGINT, on_sig);
	doca_log_backend_create_standard();
	doca_log_backend_create_with_file_sdk(stderr, &lb);
	doca_log_backend_set_sdk_level(lb, DOCA_LOG_LEVEL_WARNING);

	if ((r = open_dev(pci)) != DOCA_SUCCESS || (r = doca_pe_create(&pe)) != DOCA_SUCCESS ||
	    (r = doca_comch_client_create(dev, RP_SERVER_NAME, &client)) != DOCA_SUCCESS) {
		fprintf(stderr, "client: %s\n", E(r));
		return 1;
	}
	uint32_t max_msg = 0;
	doca_comch_cap_get_max_msg_size(doca_dev_as_devinfo(dev), &max_msg);
	struct doca_ctx *cctx = doca_comch_client_as_ctx(client);
	if ((r = doca_pe_connect_ctx(pe, cctx)) != DOCA_SUCCESS ||
	    (r = doca_comch_client_task_send_set_conf(client, sent_cb, send_err_cb, 256)) != DOCA_SUCCESS ||
	    (r = doca_comch_client_event_msg_recv_register(client, ctrl_recv)) != DOCA_SUCCESS ||
	    (r = doca_comch_client_set_max_msg_size(client, max_msg)) != DOCA_SUCCESS ||
	    (r = doca_comch_client_set_recv_queue_size(client, 256)) != DOCA_SUCCESS) {
		fprintf(stderr, "client setup: %s\n", E(r));
		return 1;
	}
	r = doca_ctx_start(cctx);
	if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS) {
		fprintf(stderr, "client start: %s\n", E(r));
		return 1;
	}
	uint64_t t0 = now_ns();
	enum doca_ctx_states st = DOCA_CTX_STATE_STARTING;
	while (doca_ctx_get_state(cctx, &st) == DOCA_SUCCESS && st != DOCA_CTX_STATE_RUNNING) {
		(void)doca_pe_progress(pe);
		if (now_ns() - t0 > 10000000000ull) {
			fprintf(stderr, "client: no connection\n");
			return 1;
		}
	}
	doca_comch_client_get_connection(client, &conn);

	for (uint32_t i = 0; i < ncons; i++)
		if ((r = consumer_create(&cs[i], i)) != DOCA_SUCCESS) {
			fprintf(stderr, "consumer %u: %s\n", i, E(r));
			return 1;
		}
	win = aligned_alloc(4096, win_len);
	memset(win, 0, win_len);
	const void *desc;
	size_t dlen;
	if ((r = doca_mmap_create(&win_mmap)) != DOCA_SUCCESS || (r = doca_mmap_add_dev(win_mmap, dev)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_permissions(win_mmap, DOCA_ACCESS_FLAG_PCI_READ_WRITE)) != DOCA_SUCCESS ||
	    (r = doca_mmap_set_memrange(win_mmap, win, win_len)) != DOCA_SUCCESS ||
	    (r = doca_mmap_start(win_mmap)) != DOCA_SUCCESS ||
	    (r = doca_mmap_export_pci(win_mmap, dev, &desc, &dlen)) != DOCA_SUCCESS) {
		fprintf(stderr, "window: %s\n", E(r));
		return 1;
	}
	size_t hl = sizeof(struct rp_hello) + dlen;
	struct rp_hello *h = calloc(1, hl);
	h->type = RPM_HELLO;
	h->ncons = ncons;
	for (uint32_t i = 0; i < ncons; i++)
		h->cons[i] = cs[i].id;
	h->nthreads = nthreads;
	h->win_addr = (uint64_t)(uintptr_t)win;
	h->win_len = win_len;
	h->desc_len = (uint32_t)dlen;
	memcpy(h->desc, desc, dlen);
	send_ctrl(h, (uint32_t)hl);
	if (!wait_for(&got_ack, 20000)) {
		printf("no HELLO_ACK\n");
		return 1;
	}
	printf("HELLO_ACK: %s at '%s' | DPA objects for %d threads %.0f us | setup %.0f us | %u consumers x %u recv, window %lu MiB\n",
	       E((doca_error_t)hello_ack.status), (char *)&hello_ack.r[8], hello_ack.nthreads, hello_ack.r[0] / 1e3,
	       hello_ack.r[2] / 1e3, ncons, nrecv, win_len >> 20);
	if (hello_ack.status != DOCA_SUCCESS)
		return 2;
	cmd(OP_CAL, 0, 0, 0, 0, 0, 0, 0, 0, 10000);
	printf("DPA clock: %lu ticks/ms\n", last_done.r[0]);
	r = hse_setup();
	printf("host sync event on window word: %s\n", E(r));

	bool full = strcmp(script, "full") == 0;
	if (full || strcmp(script, "basic") == 0) {
		/* every size, one at a time. Path B's fused copy is known to hang on some
		 * sizes and a hung copy blocks its producer, so 128-multiples go first. */
		static const uint64_t es[] = {64, 1, 8, 15, 100, 128, 129, 200, 1000, 1024, 1500, 4000, 4096,
					      8064, 8192, 16384, 65536, 262144};
		for (unsigned i = 0; i < sizeof(es) / sizeof(es[0]); i++)
			stream("sizes depth1", RP_S_DESC, es[i], es[i] > 16384 ? 8 : 64, 1, 1);
		static const uint64_t bs[] = {64, 1, 100, 128, 256, 512, 1024, 2048, 4096, 8064, 8192, 16384, 65536, 129};
		for (unsigned i = 0; i < sizeof(bs) / sizeof(bs[0]); i++)
			stream("sizes depth1", RP_S_FWD, bs[i], bs[i] > 16384 ? 8 : 64, 1, 1);
	}
	if (full || strcmp(script, "perf") == 0) {
		static const uint64_t ps[] = {64, 1024, 8064};
		static const uint64_t ds[] = {1, 8, 32, 128};
		for (unsigned i = 0; i < 3; i++)
			for (unsigned j = 0; j < 4; j++) {
				uint64_t cnt = ps[i] >= 8064 ? 100000 : 300000;
				stream("stream 1 thread", RP_S_DESC, ps[i], cnt, ds[j], 1);
				stream("stream 1 thread", RP_S_FWD, ps[i], cnt, ds[j], 1);
			}
		for (uint64_t nt = 2; nt <= nthreads; nt *= 2) {
			stream("stream threads", RP_S_DESC, 64, 300000, 32, nt);
			stream("stream threads", RP_S_FWD, 64, 300000, 32, nt);
			stream("stream threads", RP_S_DESC, 8064, 100000, 32, nt);
			stream("stream threads", RP_S_FWD, 8064, 100000, 32, nt);
		}
		arm_stream("today's push", 64, 100000, 1);
		arm_stream("today's push", 1024, 100000, 1);
		arm_stream("today's push", 8064, 100000, 1);
		arm_stream("today's push", 64, 400000, 16);
		arm_stream("today's push", 8064, 200000, 16);
		cmd(OP_READCOST, 10000, 0, 0, 0, 0, 0, 0, 0, 10000);
		printf("DPA access cost (10000 each): read ARM memory %.3f us, read host memory %.3f us, read DPU memory %.3f us, store+writeback host memory %.3f us\n",
		       dpa_us(last_done.r[0]) / 10000, dpa_us(last_done.r[1]) / 10000, dpa_us(last_done.r[2]) / 10000,
		       dpa_us(last_done.r[3]) / 10000);
	}
	if (strncmp(script, "cost", 4) == 0) {
		static const char *names[] = {"", "read ARM memory", "read host memory (mmap ptr)", "read DPU memory",
					      "store+writeback host memory", "read host memory (buf_arr ptr)",
					      "store+writeback ARM memory", "resolve pointer + read ARM memory",
					      "resolve pointer only"};
		int which = atoi(script + 4);
		const char *colon = strchr(script, ':');
		uint64_t n = colon ? strtoull(colon + 1, NULL, 10) : 1000;
		bool ok = cmd(OP_READCOST, n, (uint64_t)which, 0, 0, 0, 0, 0, 0, 15000);
		printf("DPA access cost: %-32s %s %.3f us each (%lu)", names[which], ok ? "" : "(NO DONE: hung)",
		       ok ? dpa_us(last_done.r[0]) / (double)n : 0, n);
		if (which == 8)
			printf(", %.0f cycles each", (double)last_done.r[3] / n);
		printf("\n");
	}
	if (strcmp(script, "bthr") == 0) {
		stream("B check", RP_S_FWD, 64, 300000, 32, 1);
		stream("B check", RP_S_FWD, 64, 300000, 32, 2);
		stream("B check", RP_S_FWD, 8064, 100000, 32, 2);
		stream("B check", RP_S_FWD, 64, 300000, 32, 4);
		stream("B check", RP_S_FWD, 8064, 100000, 32, 4);
	}
	if (strcmp(script, "abench") == 0) {
		static const char *mn[] = {"async memcpy", "async memcpy + 2 host stores", "fused msgq copy"};
		static const uint64_t sz[] = {64, 1024, 8064, 65536};
		static const uint64_t dp[] = {1, 8, 32, 128};
		for (int mode = 0; mode < 3; mode++)
			for (unsigned i = 0; i < 4; i++)
				for (unsigned j = 0; j < 4; j++) {
					if (mode == 2 && sz[i] > 8192)
						continue;
					bool ok = cmd(OP_ABENCH, sz[i], dp[j], (uint64_t)mode, 1500, 0, 0, 0, 0, 10000);
					double us = dpa_us(last_done.r[0]);
					printf("abench %-30s size %5lu depth %3lu | %lu ops in %.0f us = %.3f Mop/s %.2f Gbit/s, errors %lu, credit waits %lu%s\n",
					       mn[mode], sz[i], dp[j], last_done.r[1], us, us > 0 ? last_done.r[1] / us : 0,
					       us > 0 ? last_done.r[1] / us * sz[i] * 8 / 1000 : 0, last_done.r[2], last_done.r[3],
					       ok ? "" : " (NO DONE)");
				}
	}
	if (strcmp(script, "mq") == 0) {
		static const uint64_t sz[] = {64, 8064};
		for (unsigned i = 0; i < 2; i++)
			for (uint64_t nq = 1; nq <= 4; nq *= 2)
				for (uint64_t dpth = 8; dpth <= 32; dpth *= 4) {
					bool ok = cmd(OP_ABENCH, sz[i], dpth, 3, 1500, nq, 0, 0, 0, 10000);
					double us = dpa_us(last_done.r[0]);
					printf("abench one thread, %lu async ops queues  size %5lu depth/queue %3lu | %lu ops in %.0f us = %.3f Mop/s %.2f Gbit/s, errors %lu%s\n",
					       nq, sz[i], dpth, last_done.r[1], us, us > 0 ? last_done.r[1] / us : 0,
					       us > 0 ? last_done.r[1] / us * sz[i] * 8 / 1000 : 0, last_done.r[2], ok ? "" : " (NO DONE)");
				}
	}
	if (strcmp(script, "cycles") == 0) {
		static const char *mn[] = {"fused msgq copy", "post_buf_memcpy"};
		for (int mode = 5; mode <= 6; mode++)
			for (uint64_t dpth = 1; dpth <= 32; dpth *= 32) {
				bool ok = cmd(OP_ABENCH, 64, dpth, (uint64_t)mode, 1500, 0, 0, 0, 0, 10000);
				double us = dpa_us(last_done.r[0]), cpu = us > 0 ? last_done.r[4] / us : 0;
				printf("cycles %-16s size 64 depth %2lu | %lu posts, %lu done in %.0f us = %.3f Mop/s | post %.0f cycles (%.2f us) each, errors %lu%s\n",
				       mn[mode - 5], dpth, last_done.r[1], last_done.r[5], us, us > 0 ? last_done.r[5] / us : 0,
				       last_done.r[1] ? (double)last_done.r[2] / last_done.r[1] : 0,
				       last_done.r[1] && cpu ? (double)last_done.r[2] / last_done.r[1] / cpu : 0, last_done.r[3],
				       ok ? "" : " (NO DONE)");
			}
		static const uint64_t sz[] = {64, 8064};
		for (unsigned i = 0; i < 2; i++)
			for (uint64_t dpth = 1; dpth <= 32; dpth *= 32) {
				cmd(OP_ABENCH, sz[i], dpth, 4, 1500, 0, 0, 0, 0, 10000);
				double us = dpa_us(last_done.r[0]), cpu = us > 0 ? last_done.r[4] / us : 0;
				printf("cycles size %5lu depth %2lu | %lu posts in %.0f us, DPA clock %.0f cycles/us | post %.0f cycles (%.2f us) each | get_completion %.0f cycles each over %lu calls, %.2f us per op\n",
				       sz[i], dpth, last_done.r[1], us, cpu, last_done.r[1] ? (double)last_done.r[2] / last_done.r[1] : 0,
				       last_done.r[1] && cpu ? (double)last_done.r[2] / last_done.r[1] / cpu : 0,
				       last_done.r[5] ? (double)last_done.r[3] / last_done.r[5] : 0, last_done.r[5],
				       last_done.r[1] && cpu ? (double)last_done.r[3] / last_done.r[1] / cpu : 0);
			}
	}
	if (strcmp(script, "armping") == 0) {
		static const char *vn[] = {"kick (DPA asleep)", "tail write (DPA polling)", "tail + kick-if-asleep"};
		for (int via = 0; via < 3; via++) {
			bool ok = cmd(10, (uint64_t)via, 2000, 0, 0, 0, 0, 0, 0, 60000);
			printf("ARM->DPA->ARM ping via %-26s n %lu tmo %lu | p50 %.2f p90 %.2f p99 %.2f min %.2f us%s\n", vn[via],
			       last_done.r[0], last_done.r[1], last_done.r[2] / 1e3, last_done.r[3] / 1e3, last_done.r[4] / 1e3,
			       last_done.r[5] / 1e3, ok ? "" : " (NO DONE)");
		}
	}
	if (strcmp(script, "lean") == 0) {
		uint32_t N = 2000;
		rtt("ARM imm-only (wake floor)", RTT_ARM_IMM, 0, N);
		arm_rtt_sleep("ARM imm-only (wake floor)", RTT_ARM_IMM, 0, N);
		rtt("today's push: ARM dma+imm", RTT_ARM_DMA, 64, N);
		arm_rtt_sleep("today's push: ARM dma+imm", RTT_ARM_DMA, 64, N);
		rtt("today's push: ARM dma+imm", RTT_ARM_DMA, 8064, N);
		arm_rtt_sleep("today's push: ARM dma+imm", RTT_ARM_DMA, 8064, N);
		static const char *vn[] = {"kick", "DPA polls tail", "DPU sync event"};
		static const char *pn[] = {"", "E lean, ring only", "E lean + ARM-relay wake", "E lean + host sync-event wake"};
		for (int path = 1; path <= 3; path++)
			for (int via = 0; via <= 2; via++) {
				char tag[96];
				snprintf(tag, sizeof(tag), "%s, %s", pn[path], vn[via]);
				lean_rtt(tag, RP_LEAN(path, via), 64, N, 0);
				if (path >= 2)
					lean_rtt(tag, RP_LEAN(path, via), 64, N, 1);
				if (via == 1)
					lean_rtt(tag, RP_LEAN(path, via), 8064, N, 0);
			}
		printf("sleep wakeups seen (last run): %lu\n", sleep_wakeups);
	}
	if (strcmp(script, "sleep") == 0) {
		uint32_t N = 2000;
		arm_rtt_sleep("ARM imm-only (wake floor)", RTT_ARM_IMM, 0, N);
		arm_rtt_sleep("today's push: ARM dma+imm", RTT_ARM_DMA, 64, N);
		arm_rtt_sleep("today's push: ARM dma+imm", RTT_ARM_DMA, 8064, N);
		lean_rtt("E lean + ARM-relay wake, kick", RP_LEAN(2, 0), 64, N, 1);
		lean_rtt("E lean + ARM-relay wake, DPA polls tail", RP_LEAN(2, 1), 64, N, 1);
		lean_rtt("E lean + ARM-relay wake, DPA polls tail", RP_LEAN(2, 1), 8064, N, 1);
		lean_rtt("E lean + host sync-event wake, kick", RP_LEAN(3, 0), 64, N, 1);
		lean_rtt("E lean + host sync-event wake, DPA polls tail", RP_LEAN(3, 1), 64, N, 1);
		rtt("ARM imm-only (wake floor)", RTT_ARM_IMM, 0, N);
		rtt("today's push: ARM dma+imm", RTT_ARM_DMA, 64, N);
		lean_rtt("E lean, ring only, DPA polls tail", RP_LEAN(1, 1), 64, N, 0);
		lean_rtt("E lean, ring only, kick", RP_LEAN(1, 0), 64, N, 0);
	}
	if (strcmp(script, "flags") == 0) {
		static const uint64_t ks[][2] = {{1, 0}, {1, 1}, {4, 0}, {16, 0}, {16, 1}, {64, 0}};
		static const uint64_t sz[] = {64, 8064};
		for (unsigned i = 0; i < 2; i++)
			for (unsigned j = 0; j < 6; j++) {
				bool ok = cmd(OP_ABENCH, sz[i], 32, 7, 1500, ks[j][0], ks[j][1], 0, 0, 20000);
				double us = dpa_us(last_done.r[0]), cpu = us > 0 ? last_done.r[4] / us : 0;
				printf("flags size %5lu: flush every %2lu, optimize_reports %lu | %lu posts, %lu done in %.0f us = %.3f Mop/s | post %.0f cycles (%.2f us) each, errors %lu%s\n",
				       sz[i], ks[j][0], ks[j][1], last_done.r[1], last_done.r[5], us, us > 0 ? last_done.r[5] / us : 0,
				       last_done.r[1] ? (double)last_done.r[2] / last_done.r[1] : 0,
				       last_done.r[1] && cpu ? (double)last_done.r[2] / last_done.r[1] / cpu : 0, last_done.r[3],
				       ok ? "" : " (NO DONE)");
			}
	}
	if (strncmp(script, "fleet", 5) == 0) {
		int nthr = atoi(script + 5);
		bool ok = cmd(OP_FLEET, (uint64_t)nthr, 5, 0, 0, 0, 0, 0, 0, 600000);
		printf("fleet %d sleeping DPA threads: %s at '%s' | setup %.0f ms (%.1f ms each) | ping (kick -> sleeping thread -> pong) n %lu tmo %lu p50 %.2f p90 %.2f p99 %.2f max %.2f us | all %d kicked at once: best %.1f worst %.1f mean %.1f us | teardown %.0f ms, errors %lu, kick errors %lu%s\n",
		       nthr, E((doca_error_t)last_done.status), (char *)&last_done.r[16], last_done.r[11] / 1e6,
		       last_done.r[12] ? last_done.r[11] / 1e6 / last_done.r[12] : 0, last_done.r[0], last_done.r[1],
		       last_done.r[2] / 1e3, last_done.r[3] / 1e3, last_done.r[4] / 1e3, last_done.r[5] / 1e3, nthr,
		       last_done.r[6] / 1e3, last_done.r[7] / 1e3, last_done.r[8] / 1e3, last_done.r[9] / 1e6, last_done.r[10],
		       last_done.r[13], ok ? "" : " (NO DONE)");
		printf("    ARM side: issuing the %d kicks took %.1f us (%.2f us per kick); one idle doca_pe_progress with %d pong consumers %.2f us\n",
		       nthr, last_done.r[14] / 1e3, nthr ? last_done.r[14] / 1e3 / nthr : 0, nthr, last_done.r[15] / 1e6);
	}
	if (full || strcmp(script, "perf2") == 0) {
		static const uint64_t ps[] = {64, 1024, 8064};
		static const uint64_t ds[] = {1, 8, 32, 128};
		for (unsigned i = 0; i < 3; i++)
			for (unsigned j = 0; j < 4; j++)
				stream("stream 1 thread", RP_S_DESC2, ps[i], ps[i] >= 8064 ? 100000 : 300000, ds[j], 1);
		for (uint64_t nt = 2; nt <= nthreads; nt *= 2) {
			stream("stream threads", RP_S_DESC2, 64, 300000, 32, nt);
			stream("stream threads", RP_S_DESC2, 8064, 100000, 32, nt);
			stream("stream threads", RP_S_FWD, 64, 300000, 32, nt);
			stream("stream threads", RP_S_FWD, 8064, 100000, 32, nt);
		}
		stream("E2 big copies", RP_S_DESC2, 65536, 20000, 32, 1);
		stream("E2 big copies", RP_S_DESC2, 65536, 20000, 32, nthreads);
	}
	if (full || strcmp(script, "rtt") == 0) {
		rtt("ARM imm-only (wake floor)", RTT_ARM_IMM, 0, 5000);
		rtt("today's push: ARM dma+imm", RTT_ARM_DMA, 64, 5000);
		rtt("today's push: ARM dma+imm", RTT_ARM_DMA, 8064, 5000);
		static const struct { int mode; const char *tag; } m[] = {
			{RP_MODE(RP_PATH_FWD, RP_VIA_KICK), "B relay, DPA asleep (kick)"},
			{RP_MODE(RP_PATH_FWD, RP_VIA_POLL), "B relay, DPA polling"},
			{RP_MODE(RP_PATH_FWD, RP_VIA_TAILK), "B relay, tail+kick-if-asleep"},
			{RP_MODE(RP_PATH_DESC, RP_VIA_KICK), "E desc, DPA asleep, host spin"},
			{RP_MODE(RP_PATH_DESC, RP_VIA_POLL), "E desc, DPA polling, host spin"},
			{RP_MODE(RP_PATH_DESC, RP_VIA_TAILK), "E desc, tail+kick, host spin"},
			{RP_MODE(RP_PATH_DESC_WAKE, RP_VIA_KICK), "E desc+wake, DPA asleep"},
			{RP_MODE(RP_PATH_DESC_WAKE, RP_VIA_TAILK), "E desc+wake, tail+kick"},
			{RP_MODE(RP_PATH_DESC2, RP_VIA_KICK), "E2 dma, DPA asleep, host spin"},
			{RP_MODE(RP_PATH_DESC2, RP_VIA_POLL), "E2 dma, DPA polling, host spin"},
			{RP_MODE(RP_PATH_DESC2, RP_VIA_TAILK), "E2 dma, tail+kick, host spin"},
			{RP_MODE(RP_PATH_DESC2_WAKE, RP_VIA_KICK), "E2 dma+wake, DPA asleep"},
			{RP_MODE(RP_PATH_DESC2_WAKE, RP_VIA_TAILK), "E2 dma+wake, tail+kick"},
		};
		for (unsigned i = 0; i < sizeof(m) / sizeof(m[0]); i++) {
			rtt(m[i].tag, m[i].mode, 64, 5000);
			rtt(m[i].tag, m[i].mode, 8064, 5000);
		}
	}
	if (full || strcmp(script, "bp") == 0) {
		/* path E: the host stops consuming; the DPA must stop at its ring credit */
		static uint64_t salt = 5;
		reset_verify(64, ++salt);
		rings_reset(1);
		ring_on = true;
		ring_hold = true;
		struct rp_cmd c = {.type = RPM_CMD, .op = OP_STREAM, .a = {64, 2000, 32, 0, 1, RP_S_DESC, salt, 0}};
		got_done = false;
		send_ctrl(&c, sizeof(c));
		uint64_t w0 = now_ns();
		while (now_ns() - w0 < 1000000000ull)
			pump();
		uint64_t highest = 0;
		for (uint32_t i = 0; i < RP_DESC_N; i++) {
			uint64_t q = ((volatile struct rp_imm *)(part_base(0) + i * RP_DESC_SZ))->seq;
			if (q > highest)
				highest = q;
		}
		printf("bp E: host held its ring 1 s: highest published seq %lu (credit %u), DONE=%d\n", highest,
		       RP_DESC_N - 2, (int)got_done);
		ring_hold = false;
		wait_for(&got_done, 20000);
		w0 = now_ns();
		while (v_got < 2000 && now_ns() - w0 < 2000000000ull)
			pump();
		ring_on = false;
		printf("bp E after release: DPA ok %lu err %lu cw %lu credit-full %lu | host got %lu bad %lu ooo %lu\n",
		       last_done.r[0], last_done.r[1], last_done.r[5], last_done.r[16], v_got, v_bad, v_ooo);
		/* path B: the host stops reposting receives; the ARM has to hold the relay */
		reset_verify(64, ++salt);
		hold_cons = 0;
		struct rp_cmd c2 = {.type = RPM_CMD, .op = OP_STREAM, .a = {64, 2000, 32, 0, 1, RP_S_FWD, salt, 0}};
		got_done = false;
		send_ctrl(&c2, sizeof(c2));
		w0 = now_ns();
		while (now_ns() - w0 < 1000000000ull)
			pump();
		printf("bp B: host held %u receives 1 s: got %lu, DONE=%d\n", cs[0].nheld, v_got, (int)got_done);
		hold_cons = -1;
		for (uint32_t i = 0; i < cs[0].nheld; i++) {
			doca_buf_reset_data_len(doca_comch_consumer_task_post_recv_get_buf(cs[0].held[i]));
			(void)doca_task_submit(doca_comch_consumer_task_post_recv_as_task(cs[0].held[i]));
		}
		cs[0].nheld = 0;
		wait_for(&got_done, 20000);
		w0 = now_ns();
		while (v_got < 2000 && now_ns() - w0 < 3000000000ull)
			pump();
		printf("bp B after release: DPA ok %lu | ARM relayed %lu backlog max %lu send errors %lu | host got %lu bad %lu\n",
		       last_done.r[0], last_done.r[17], last_done.r[19], last_done.r[20], v_got, v_bad);
	}
	if (strcmp(script, "kill") == 0) {
		/* victim: an endless path-E or path-B stream; killed from outside */
		uint64_t kind = seconds == 2 ? RP_S_FWD : seconds == 4 ? RP_S_DESC2 : RP_S_DESC;
		reset_verify(8064, 31337);
		rings_reset(1);
		ring_on = kind != RP_S_FWD;
		struct rp_cmd c = {.type = RPM_CMD, .op = OP_STREAM, .a = {8064, 1000000000ull, 64, 0, 1, kind, 31337, 0}};
		send_ctrl(&c, sizeof(c));
		uint64_t last = now_ns(), lastgot = 0;
		while (!g_stop) {
			pump();
			if (now_ns() - last > 1000000000ull) {
				printf("kill-victim (%s): %lu copies/s, bad %lu\n", kind_name(kind), v_got - lastgot, v_bad);
				lastgot = v_got;
				last = now_ns();
			}
		}
	}
	if (strcmp(script, "bystander") == 0) {
		/* another pod: wake pings on path E for `seconds`, then a stream */
		int mode = RP_MODE(RP_PATH_DESC_WAKE, RP_VIA_KICK);
		cmd(OP_MODE, (uint64_t)mode, 0, 0, 0, 0, 0, 0, 0, 5000);
		rings_reset(1);
		uint64_t end = now_ns() + (uint64_t)seconds * 1000000000ull, seq = 1000000;
		uint64_t last = now_ns(), n = 0, tmo = 0, sum = 0, mx = 0;
		while (now_ns() < end && !g_stop) {
			struct rp_trig tg = {.type = RPM_TRIG, .mode = (uint32_t)mode, .seq = ++seq, .size = 64, .cons = 0};
			volatile struct rp_imm *d = (volatile struct rp_imm *)(part_base(0) + (tg.seq % RP_DESC_N) * RP_DESC_SZ);
			__atomic_store_n(cursor_of(0), tg.seq - 1, __ATOMIC_RELEASE);
			__atomic_store_n(armed_of(0), tg.seq, __ATOMIC_RELEASE);
			uint64_t t1 = now_ns();
			send_ctrl(&tg, sizeof(tg));
			bool ok = false;
			while (now_ns() - t1 < 200000000ull) {
				(void)doca_pe_progress(pe);
				if (wake_seen == tg.seq && d->seq == tg.seq) { ok = true; break; }
			}
			__atomic_store_n(armed_of(0), 0, __ATOMIC_RELEASE);
			if (!ok)
				tmo++;
			else {
				uint64_t dd = now_ns() - t1;
				n++;
				sum += dd;
				if (dd > mx)
					mx = dd;
			}
			if (now_ns() - last > 1000000000ull) {
				printf("bystander: %lu pings/s mean %.1f us max %.1f us timeouts %lu\n", n, n ? sum / 1e3 / n : 0,
				       mx / 1e3, tmo);
				n = sum = mx = 0;
				last = now_ns();
			}
		}
		cmd(OP_MODE, RTT_ARM_IMM, 0, 0, 0, 0, 0, 0, 0, 5000);
		stream("bystander after", RP_S_DESC2, 8064, 20000, 32, 1);
		stream("bystander after", RP_S_DESC, 8064, 20000, 32, 1);
		stream("bystander after", RP_S_FWD, 8064, 20000, 32, 1);
	}
	printf("script %s done\n", script);
	(void)doca_ctx_stop(cctx);
	uint64_t w0 = now_ns();
	while (now_ns() - w0 < 300000000ull)
		(void)doca_pe_progress(pe);
	return 0;
}
