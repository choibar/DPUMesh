/* rprobe: DPU-owned DPA -> host reverse-path probe. Shared by the DPA kernel,
 * the DPU ARM server and the host client. Plain fixed-width fields only. */
#ifndef RP_H
#define RP_H
#include <stdint.h>

#define RP_SERVER_NAME "rprobe"
#define RP_MAX_CONS 8
#define RP_MAX_THREADS 4
#define RP_SLOT_ALIGN 64u

/* Host window, one partition per DPA thread (win_len / RP_MAX_THREADS):
 *   [0, 16 KiB)        descriptor ring, RP_DESC_N slots of 64 B (path E)
 *   [16384, +64)       armed word: host writes the seq it sleeps for (path E wake)
 *   [16448, +64)       host consumed cursor: last seq the host consumed (path E credit)
 *   [65536, part)      data */
#define RP_DESC_N 256u
#define RP_DESC_SZ 64u
#define RP_ARMED_OFF 16384u
#define RP_CURSOR_OFF 16448u
#define RP_DATA_OFF 65536u
#define RP_HSE_OFF 16512u   /* host sync-event word (path L3 wake) */

/* Immediate data (32 B), also the first 32 B of a path-E descriptor slot. */
struct rp_imm {
	uint64_t seq;   /* 1-based within a stream; the trigger seq for RTT */
	uint32_t pos;   /* offset in the thread's window partition */
	uint32_t len;
	uint32_t src;   /* source slot index (stamp key) */
	uint16_t kind;  /* RP_K_* */
	uint16_t thread;
	uint64_t t;
};
enum { RP_K_DESC = 1, RP_K_IMM = 2, RP_K_ARM = 3, RP_K_FWD = 4, RP_K_WAKE = 5 };

/* ARM -> DPA kick (msgq immediate, 32 B). */
struct rp_kick {
	uint32_t kind; /* RP_KICK_* */
	uint32_t size;
	uint64_t seq;
	uint32_t cons;
	uint32_t pad;
	uint64_t t;
};
enum { RP_KICK_CMD = 1, RP_KICK_TRIG = 2, RP_KICK_LEAN = 3, RP_KICK_STOP = 4 };

/* Host <-> DPU control messages (Comch control path). */
enum { RPM_HELLO = 1, RPM_HELLO_ACK = 2, RPM_CMD = 3, RPM_DONE = 4, RPM_TRIG = 5 };

struct rp_hello {
	uint32_t type, ncons;
	uint32_t cons[RP_MAX_CONS];
	uint32_t nthreads, flags;
	uint64_t win_addr, win_len;
	uint32_t desc_len, pad;
	uint8_t desc[];
};

enum {
	OP_CAL = 1,       /* DPA writes its clock into r0 */
	OP_STREAM = 2,    /* a: size, count, depth, -, nthreads, kind (RP_S_*), salt, tmo_us */
	OP_READCOST = 3,  /* a0: count */
	OP_MODE = 4,      /* a0: RTT mode */
	OP_ARM_STREAM = 5,/* a: size, count, salt, chains */
	OP_STATUS = 8,
	OP_LEAN = 11,     /* a0: lean mode (100 + path*10 + via), 0 = leave */
	OP_FLEET = 12,    /* a0: threads, a1: pings per thread */
	OP_ABENCH = 9,    /* a: size, depth, mode (0 dma, 1 dma+publish, 2 fused msgq copy), window_us */
};
enum { RP_S_FWD = 2, RP_S_DESC = 3, RP_S_DESC2 = 4 };

/* RTT modes. DPA modes are path * 10 + via. */
enum { RTT_ARM_IMM = 0, RTT_ARM_DMA = 1 };
enum { RP_PATH_FWD = 1, RP_PATH_DESC = 2, RP_PATH_DESC_WAKE = 3, RP_PATH_DESC2 = 4, RP_PATH_DESC2_WAKE = 5 };
enum { RP_VIA_KICK = 0, RP_VIA_POLL = 1, RP_VIA_TAILK = 2 };
#define RP_MODE(path, via) ((path) * 10 + (via))

struct rp_cmd {
	uint32_t type, op;
	uint64_t a[8];
};
struct rp_done {
	uint32_t type, op;
	int32_t status, nthreads;
	uint64_t r[24];
};
struct rp_trig {
	uint32_t type, mode;
	uint64_t seq;
	uint32_t size, cons;
};

/* ARM memory block per DPA thread; the DPA reaches it through the mmap's
 * external pointer. One writer per line. */
struct rp_ctl {
	/* line 0: ARM -> DPA command */
	volatile uint64_t cmd_seq, op, a[6];
	/* line 1: ARM -> DPA */
	volatile uint64_t a6, a7, tail, trig_size, trig_seq, mode, ticks_per_us, stop;
	/* line 2: ARM -> DPA */
	volatile uint64_t trig_cons, l2[7];
	/* line 3: DPA -> ARM results */
	volatile uint64_t done_seq, ok, err, tmo, sub, done, cw, late;
	/* line 4: DPA -> ARM */
	volatile uint64_t t0, t1, r0, r1, r2, r3, last_type, inflight;
	/* line 5: DPA -> ARM liveness */
	volatile uint64_t heartbeat, activations, kicks, asleep, stopped, trigs, polls, bad;
	/* line 6: DPA -> ARM trace */
	volatile uint64_t where, cursor_reads, armed_reads, wakes, credit_full, l6[3];
};

#define RP_FIFO 256u

/* DPA thread local storage, written by the ARM before thread_run. */
struct rp_tls {
	uint64_t ops, acomp;      /* async ops (plain DMA) + its completion */
	uint64_t kc, kcc;         /* kick: msgq consumer on the DPA + its completion */
	uint64_t fp, fcomp;       /* msgq producer DPA -> ARM + its completion */
	uint64_t arm_cons;        /* ARM consumer id on that msgq */
	uint64_t src_mmap, src_addr, src_len;
	uint64_t dst_mmap, dst_addr, dst_len; /* this thread's window partition */
	uint64_t ctl_mmap, ctl_addr;
	uint64_t idx;
	/* state kept across activations */
	uint64_t seen_cmd, op_active;
	uint64_t s_size, s_count, s_depth, s_kind, s_tmo;
	uint64_t s_sub, s_done, s_ok, s_err, s_cw, s_t0, s_progress;
	uint64_t f_issued, f_done, a_issued, a_done;
	uint64_t poll_seen, stop_t, pend_seq, pend_size, pend_path;
	uint64_t host_consumed, pub_seq;
	uint64_t fifo_head, fifo_tail;
	uint64_t fifo_seq[RP_FIFO];
	uint64_t fifo_meta[RP_FIFO]; /* pos << 32 | len */
	uint64_t fifo_src[RP_FIFO];  /* src slot << 2 | desc op << 1 | stream */
	uint64_t dstage, dstage_mmap; /* E2: descriptor staging in DPA heap, DMA source */
	uint64_t win_arr;             /* buf array over the window, one buf per partition (host reads) */
	uint64_t read_via_arr;        /* 1: host reads go through win_arr */
	uint64_t mq_ops[4], mq_comp[4]; /* extra async ops queues of this thread (abench mode 3) */
	uint64_t src_arr;               /* buf array over the source (abench mode 6) */
	/* lean mode: minimal control, state in TLS */
	uint64_t lean, lmode, se_dpu, se_posted, lean_trigs;
};

/* Lean modes: 100 + path * 10 + via.
 * path 1: data DMA + descriptor store, host spins on the ring
 * path 2: + wake through the ARM (DPA -> MsgQ imm -> ARM producer -> host consumer)
 * path 3: + wake through a host sync event: the DPA stores seq into the host word
 * via 0: ARM kick (MsgQ), 1: DPA polls a tail in ARM memory, 2: DPU sync event post_wait */
#define RP_LEAN(path, via) (100 + (path) * 10 + (via))

/* Fleet thread TLS (many sleeping DPA threads). */
struct rp_ftls {
	uint64_t kc, kcc, fp, fcomp, arm_cons, idx, pongs, stop;
};

/* Source slot stamps: first and last 8 bytes of every slot. */
static inline uint64_t rp_stamp(uint64_t salt, uint64_t slot)
{
	return (0xA5A5000000000000ull ^ (slot * 0x9E3779B97F4A7C15ull)) ^ salt;
}

#endif
