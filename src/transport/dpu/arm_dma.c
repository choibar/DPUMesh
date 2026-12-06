/* Host <-> DPU transfers on the worker's Arm core (arm_dma.h). */
#include "arm_dma.h"

#include <stdlib.h>
#include <string.h>

#include <doca_build_config.h>

int dmesh_arm_dma_mode(void)
{
    static int mode = -1;

    if (mode < 0) {
        const char *v = getenv("DMESH_ARM_DMA");

        mode = 0;
        if (v != NULL && strcmp(v, "fwd") == 0)
            mode = DMESH_ARM_FWD;
        else if (v != NULL && strcmp(v, "rev") == 0)
            mode = DMESH_ARM_REV;
        else if (v != NULL && (strcmp(v, "both") == 0 || strcmp(v, "1") == 0))
            mode = DMESH_ARM_FWD | DMESH_ARM_REV;
    }
    return mode;
}

int dmesh_arm_sleep_on(void)
{
    static int on = -1;

    if (on < 0) {
        const char *v = getenv("DMESH_ARM_SLEEP");

        on = v != NULL && strcmp(v, "1") == 0 && (dmesh_arm_dma_mode() & DMESH_ARM_FWD) != 0;
    }
    return on;
}

#ifdef DOCA_ARCH_DPU

#include <time.h>
#include <doca_buf.h>
#include <doca_buf_inventory.h>
#include <doca_ctx.h>
#include <doca_dma.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>
#include <doca_sync_event.h>

#include "arm_wake_proto.h"
#include "buffer.h"
#include "comch_common.h"
#include "dma.h"
#include "dpa.h"
#include "dpa_common.h"
#include "object.h"
#include "ring.h"

DOCA_LOG_REGISTER(ARM_DMA);

/* The DPA paths' limits, kept: copies a forward ring has in flight
 * (DMESH_DPA_MAX_INFLIGHT, the per-flow kernel's window), descriptors read
 * ahead (the mux thread's quantum, twice), reverse batches of a flow in flight
 * (DMESH_EC_FLOW_Q), and the descriptor size the host splits its posts at. */
#define ARM_FQ       DMESH_DPA_MAX_INFLIGHT
#define ARM_SH       (2u * DMESH_MUX_QUANTUM)
#define ARM_RQ       DMESH_EC_FLOW_Q
#define ARM_DESC_MAX 8064u
#define ARM_SESS     DMESH_MAX_SESSIONS
#define ARM_TASKS    (ARM_SH + ARM_FQ + 1u + 3u * ARM_RQ + 1u)
#define ARM_STOP_SPINS 100000u
#define ARM_QUIESCE_NS ((uint64_t)DMESH_DPA_QUIESCE_TIMEOUT_MS * 1000000ull)

/* A connection slot's scratch, in the worker's registered memory: what the
 * Arm core reads from or writes to the host goes through it. */
#define ARM_SLOT     8192u
#define SC_DESC      0u                          /* ARM_SH x 64 B: descriptors as read */
#define SC_CTRL      (ARM_SH * 64u)              /* the ring's ctrl, as written back */
#define SC_CUR       (SC_CTRL + 64u)             /* the host's cursor, as read */
#define SC_SE        (SC_CUR + 64u)              /* ARM_RQ x 8 B: wake word values */
#define SC_RDESC     (SC_SE + ARM_RQ * 8u)       /* ARM_RQ x 16 B: reverse descriptors */
#define SC_SESS      ((size_t)DMESH_MAX_CONNECTIONS * ARM_SLOT)  /* ARM_SESS x 128 B: tail lines */
#define SC_FLAG      (SC_SESS + (size_t)ARM_SESS * 128u)   /* ARM_SESS x 64 B: sleep word values */
#define SC_BYTES     (SC_FLAG + (size_t)ARM_SESS * 64u)
#define ARM_IDLE_US  50u                         /* DMESH_ARM_IDLE_US: still tails before a poller sleeps */
_Static_assert(SC_RDESC + ARM_RQ * 16u <= ARM_SLOT, "a slot's scratch");
_Static_assert(sizeof(struct dma_desc) == 64 && sizeof(struct dma_ring_ctrl) == 64, "host ring layout");
_Static_assert(offsetof(struct dma_ring_ctrl, consumer_head) == 8 && offsetof(struct dma_ring_ctrl, error) == 24,
               "the write-back covers consumer_head, completed_bytes and error");
_Static_assert(sizeof(struct dmesh_push_desc) == 16 && sizeof(struct dmesh_push_cursor) == 32, "push layout");
_Static_assert(DMESH_MUX_RINGS == 32 && DMESH_TAILS_BYTES == 128, "two tail lines of sixteen rings");
_Static_assert(DMESH_ARM_SLEEP_OFF(0) >= DMESH_TAILS_BYTES &&
               DMESH_ARM_SLEEP_OFF(DMESH_ARM_SLEEP_WORKERS - 1) + 8u <= DMESH_EC_SE_OFF(0),
               "sleep words between the tails and the slots' sync event words");

/* Operation counters of a worker, logged when a flow ends. */
enum {
    C_POLL,          /* tail table reads */
    C_POLL_HIT,      /* ... that found a moved tail */
    C_FDESC,         /* descriptor reads */
    C_FCOPY,         /* forward copies */
    C_FCTRL,         /* ring ctrl write-backs */
    C_FSTAGE_WAIT,   /* copies held back by the reader's staging */
    C_RCOPY,         /* reverse copies */
    C_RDESC,         /* reverse descriptor writes */
    C_RSE,           /* wake word writes */
    C_RCUR,          /* cursor reads */
    C_RROOM_WAIT,    /* batches held back by the host's room */
    C_SLEEP,         /* DMESH_ARM_SLEEP: a session's poller went to sleep */
    C_WAKE,          /* ... a host post woke the worker (slot event) */
    C_FLAG,          /* ... sleep word writes */
    C_N
};

enum arm_kind { K_FCOPY, K_FDESC, K_FCTRL, K_RDATA, K_RDESC, K_RSE, K_RCUR, K_POLL, K_FLAG };

/* DMESH_ARM_SLEEP: a session's poller. AWAKE reads the tails again as soon as
 * a read completed. Once they stayed still ARM_IDLE_US it writes the sleep
 * word (ARMING), reads the tails once more after the word landed (CHECK), and
 * sleeps if they still had not moved (ASLEEP). The host stores a tail, then
 * reads the word: of a post and that last read, one sees the other. A post
 * that saw the word sets its slot's event; the event, or a new ring, wakes
 * the poller, which clears the word and reads again. */
enum { SL_AWAKE, SL_ARMING, SL_CHECK, SL_ASLEEP };

struct arm_worker;

/* A DMA task of a pool made with the context. Each use takes its two
 * buffers from the context's inventory and returns them on completion, as
 * the DPU's earlier Arm push did (dma.c, submit_dma_task). */
struct arm_op {
    struct doca_dma_task_memcpy *task;
    struct doca_buf *src, *dst;
    void *owner;                     /* struct dmesh_arm_conn or struct arm_session */
    struct doca_buf_inventory *inv;
    uint16_t kind, idx;
    bool busy;
};

struct arm_session {
    bool used, retiring;
    uint64_t key, epoch;
    struct arm_worker *w;
    struct doca_mmap *tails;         /* the host's tail table page, imported */
    uint8_t *tails_host;
    volatile uint32_t *shadow;       /* the lines as read */
    struct arm_op poll;
    struct dmesh_conn *ring_conn[DMESH_MUX_RINGS];
    uint32_t open_mask;
    unsigned rings;
    /* DMESH_ARM_SLEEP */
    struct arm_op flag;              /* the worker's sleep word in the page; one write in flight */
    uint8_t sl;
    bool wake_req;                   /* woken while ARMING or CHECK */
    bool clear_req;                  /* woken while a write of the word was in flight */
    bool no_sleep;                   /* a write of the word failed: the poller stays awake */
    uint64_t last_hit_ns;
};

/* DMESH_ARM_SLEEP: a connection slot's event, which the host sets when its
 * post found the worker's poller asleep. */
struct aw_slot {
    struct arm_worker *w;
    unsigned idx;
    struct doca_sync_event *se;
    const uint8_t *desc;
    size_t desc_len;
    bool waiting;
    uint16_t tag;
};

struct arm_worker {
    struct objects *objs;
    struct doca_mmap *scratch_mmap;
    uint8_t *scratch;
    struct doca_dma *dma;            /* the sessions' tail reads */
    struct doca_buf_inventory *inv;
    struct arm_session s[ARM_SESS];
    uint64_t wid, publishes;
    uint64_t n[C_N];
    /* DMESH_ARM_SLEEP */
    uint64_t idle_ns;
    struct doca_mmap *aw_mmap;       /* the slots' event words */
    uint8_t *aw_words;
    struct aw_slot aw[DMESH_MAX_CONNECTIONS];
};

struct fwd_ent { uint32_t pos, len; bool done, ok; };
struct rev_b { uint64_t src, cum; uint32_t pos, len; uint8_t st; };
#define B_COPIED 1u
#define B_DESC   2u
#define B_WOKE   4u

struct dmesh_arm_conn {
    struct dmesh_conn *conn;
    struct arm_worker *w;
    struct doca_dma *dma;
    struct doca_buf_inventory *inv;
    uint8_t *sc;
    bool stopped;                    /* the context was stopped: nothing more is issued */
    bool fwd_open, rev_open;         /* the directions this flow still uses */
    unsigned fbusy, rbusy;           /* tasks in flight per direction */
    struct arm_op fdesc[ARM_SH], fcopy[ARM_FQ], fctrl;
    struct arm_op rdata[ARM_RQ], rdesc[ARM_RQ], rse[ARM_RQ], rcur;
    struct {
        bool closing, blocked, ctrl_busy, ctrl_dirty;
        uint32_t error;
        struct arm_session *s;
        uint32_t ring;               /* the flow's ring in its session: flow id - 1 */
        uint64_t host_base, host_len;/* the TX pool */
        uint8_t *ring_host;          /* the ring's ctrl, a host address */
        uint64_t tail, read_next, copy_next, complete, completed_bytes;
        uint32_t pos, released;
        bool read[ARM_SH];           /* a descriptor's read landed */
        uint64_t fifo_head, fifo_tail;
        struct fwd_ent fifo[ARM_FQ];
        uint64_t deadline;
    } f;
    struct {
        bool ready, failed, cur_busy;
        uint32_t ring;               /* data ring bytes */
        uint8_t *win;                /* the host's window (rcvbuf) */
        uint8_t *se_host;            /* the flow slot's sync event word */
        uint64_t tail, issued, copied, desc_sub, desc_done, woke, published, pub_bytes;
        uint64_t cseq, cbytes, gap_seq;
        uint32_t end, gap;
        struct rev_b b[ARM_RQ];
        uint64_t deadline;
    } r;
};

static uint64_t now_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static uint32_t slot_of(const struct dmesh_conn *conn)
{
    return (uint32_t)(conn - conn->objs->conns);
}

/*
 * Operations
 */

static void op_put(struct arm_op *op)
{
    if (op->task != NULL) {
        doca_dma_task_memcpy_set_src(op->task, NULL);
        doca_dma_task_memcpy_set_dst(op->task, NULL);
    }
    if (op->src != NULL)
        (void)doca_buf_dec_refcount(op->src, NULL);
    if (op->dst != NULL)
        (void)doca_buf_dec_refcount(op->dst, NULL);
    op->src = op->dst = NULL;
}

/* One copy of len bytes from src (in sm) to dst (in dm). */
static doca_error_t op_submit(struct arm_op *op, struct doca_mmap *sm, const void *src, struct doca_mmap *dm,
                              void *dst, size_t len)
{
    doca_error_t r = doca_buf_inventory_buf_get_by_data(op->inv, sm, (void *)src, len, &op->src);

    if (r == DOCA_SUCCESS)
        r = doca_buf_inventory_buf_get_by_addr(op->inv, dm, dst, len, &op->dst);
    if (r == DOCA_SUCCESS) {
        doca_dma_task_memcpy_set_src(op->task, op->src);
        doca_dma_task_memcpy_set_dst(op->task, op->dst);
        r = doca_task_submit(doca_dma_task_memcpy_as_task(op->task));
    }
    if (r != DOCA_SUCCESS) {
        op_put(op);
        return r;
    }
    op->busy = true;
    return DOCA_SUCCESS;
}

static void task_done(struct doca_dma_task_memcpy *task, union doca_data ud, bool ok);

static void done_cb(struct doca_dma_task_memcpy *task, union doca_data ud, union doca_data cd)
{
    (void)cd;
    task_done(task, ud, true);
}

static void err_cb(struct doca_dma_task_memcpy *task, union doca_data ud, union doca_data cd)
{
    (void)cd;
    task_done(task, ud, false);
}

/* A context on the worker's data PE: its completions run on the worker's thread. */
static doca_error_t dma_open(struct objects *objs, uint32_t tasks, struct doca_dma **dma,
                             struct doca_buf_inventory **inv)
{
    doca_error_t r = doca_buf_inventory_create(2 * (size_t)tasks + 8, inv);

    if (r == DOCA_SUCCESS)
        r = doca_buf_inventory_start(*inv);
    if (r == DOCA_SUCCESS)
        r = doca_dma_create(objs->dev, dma);
    if (r == DOCA_SUCCESS)
        r = doca_dma_task_memcpy_set_conf(*dma, done_cb, err_cb, tasks);
    if (r == DOCA_SUCCESS)
        r = doca_pe_connect_ctx(objs->consumer_pe, doca_dma_as_ctx(*dma));
    if (r == DOCA_SUCCESS)
        r = doca_ctx_start(doca_dma_as_ctx(*dma));
    return r;
}

static doca_error_t op_alloc(struct doca_dma *dma, struct doca_buf_inventory *inv, struct arm_op *op, void *owner,
                             uint16_t kind, uint16_t idx)
{
    op->owner = owner;
    op->inv = inv;
    op->kind = kind;
    op->idx = idx;
    return doca_dma_task_memcpy_alloc_init(dma, NULL, NULL, (union doca_data){.ptr = op}, &op->task);
}

/* Stops ctx: in-flight tasks are flushed through the error callback. Runs
 * from the worker's advance, never inside a PE callback. */
static doca_error_t dma_stop(struct objects *objs, struct doca_dma *dma)
{
    struct doca_ctx *ctx = doca_dma_as_ctx(dma);
    enum doca_ctx_states state = DOCA_CTX_STATE_IDLE;
    doca_error_t r;

    if (doca_ctx_get_state(ctx, &state) == DOCA_SUCCESS && state == DOCA_CTX_STATE_IDLE)
        return DOCA_SUCCESS;
    r = doca_ctx_stop(ctx);
    if (r != DOCA_SUCCESS && r != DOCA_ERROR_IN_PROGRESS)
        return r;
    for (unsigned i = 0; i < ARM_STOP_SPINS; i++) {
        if (doca_ctx_get_state(ctx, &state) != DOCA_SUCCESS)
            return DOCA_ERROR_BAD_STATE;
        if (state == DOCA_CTX_STATE_IDLE)
            return DOCA_SUCCESS;
        (void)doca_pe_progress(objs->consumer_pe);
    }
    return DOCA_ERROR_TIME_OUT;
}

static void ops_free(struct arm_op *ops, unsigned n)
{
    for (unsigned i = 0; i < n; i++) {
        op_put(&ops[i]);
        if (ops[i].task != NULL)
            doca_task_free(doca_dma_task_memcpy_as_task(ops[i].task));
        ops[i].task = NULL;
    }
}

/*
 * Worker
 */

static void log_counts(const struct arm_worker *w)
{
    const uint64_t *n = w->n;

    DOCA_LOG_INFO("Arm DMA worker %d: tail reads %lu (moved %lu), descriptor reads %lu, forward copies %lu, "
                  "ctrl writes %lu, staging waits %lu; reverse copies %lu, descriptor writes %lu, word writes %lu, "
                  "cursor reads %lu, room waits %lu; sleeps %lu, host wakes %lu, sleep word writes %lu",
                  w->objs->worker_idx, n[C_POLL], n[C_POLL_HIT], n[C_FDESC], n[C_FCOPY], n[C_FCTRL],
                  n[C_FSTAGE_WAIT], n[C_RCOPY], n[C_RDESC], n[C_RSE], n[C_RCUR], n[C_RROOM_WAIT],
                  n[C_SLEEP], n[C_WAKE], n[C_FLAG]);
}

static doca_error_t worker_get(struct objects *objs, bool polls, struct arm_worker **out)
{
    struct arm_worker *w = (struct arm_worker *)objs->arm;
    doca_error_t r = DOCA_SUCCESS;

    if (w == NULL) {
        w = calloc(1, sizeof(*w));
        if (w == NULL)
            return DOCA_ERROR_NO_MEMORY;
        w->objs = objs;
        w->wid = (uint64_t)objs->worker_idx + 1;
        r = alloc_buffer_and_set_mmap(&w->scratch_mmap, objs->dev, (void **)&w->scratch, SC_BYTES,
                                      DOCA_ACCESS_FLAG_LOCAL_READ_WRITE);
        if (r != DOCA_SUCCESS) {
            free(w);
            return r;
        }
        memset(w->scratch, 0, SC_BYTES);
        objs->arm = (struct dmesh_arm_worker *)w;
    }
    if (polls && w->dma == NULL) {
        r = dma_open(objs, (dmesh_arm_sleep_on() ? 2u : 1u) * ARM_SESS, &w->dma, &w->inv);
        for (unsigned i = 0; r == DOCA_SUCCESS && i < ARM_SESS; i++) {
            w->s[i].w = w;
            w->s[i].shadow = (volatile uint32_t *)(w->scratch + SC_SESS + (size_t)i * 128u);
            r = op_alloc(w->dma, w->inv, &w->s[i].poll, &w->s[i], K_POLL, (uint16_t)i);
            if (r == DOCA_SUCCESS && dmesh_arm_sleep_on())
                r = op_alloc(w->dma, w->inv, &w->s[i].flag, &w->s[i], K_FLAG, (uint16_t)i);
        }
        if (r != DOCA_SUCCESS)
            return r;               /* left allocated: the worker fails its start */
    }
    *out = w;
    return DOCA_SUCCESS;
}

/*
 * A flow's context: its own DMA engine (own queue), like the flow's engine
 * dma.c makes, so one flow's stalled copy holds back no other flow.
 */

static doca_error_t conn_get(struct dmesh_conn *conn, struct dmesh_arm_conn **out)
{
    struct dmesh_arm_conn *ac = conn->arm;
    struct arm_worker *w = (struct arm_worker *)conn->objs->arm;
    doca_error_t r;
    unsigned i;

    if (ac != NULL) {
        *out = ac;
        return DOCA_SUCCESS;
    }
    if (w == NULL)
        return DOCA_ERROR_BAD_STATE;
    ac = calloc(1, sizeof(*ac));
    if (ac == NULL)
        return DOCA_ERROR_NO_MEMORY;
    ac->conn = conn;
    ac->w = w;
    ac->sc = w->scratch + (size_t)slot_of(conn) * ARM_SLOT;
    memset(ac->sc, 0, ARM_SLOT);
    conn->arm = ac;                 /* from here the slot's teardown frees what was made */
    r = dma_open(conn->objs, ARM_TASKS, &ac->dma, &ac->inv);
    for (i = 0; r == DOCA_SUCCESS && i < ARM_SH; i++)
        r = op_alloc(ac->dma, ac->inv, &ac->fdesc[i], ac, K_FDESC, (uint16_t)i);
    for (i = 0; r == DOCA_SUCCESS && i < ARM_FQ; i++)
        r = op_alloc(ac->dma, ac->inv, &ac->fcopy[i], ac, K_FCOPY, (uint16_t)i);
    if (r == DOCA_SUCCESS)
        r = op_alloc(ac->dma, ac->inv, &ac->fctrl, ac, K_FCTRL, 0);
    for (i = 0; r == DOCA_SUCCESS && i < ARM_RQ; i++) {
        r = op_alloc(ac->dma, ac->inv, &ac->rdata[i], ac, K_RDATA, (uint16_t)i);
        if (r == DOCA_SUCCESS)
            r = op_alloc(ac->dma, ac->inv, &ac->rdesc[i], ac, K_RDESC, (uint16_t)i);
        if (r == DOCA_SUCCESS)
            r = op_alloc(ac->dma, ac->inv, &ac->rse[i], ac, K_RSE, (uint16_t)i);
    }
    if (r == DOCA_SUCCESS)
        r = op_alloc(ac->dma, ac->inv, &ac->rcur, ac, K_RCUR, 0);
    if (r != DOCA_SUCCESS) {
        DOCA_LOG_ERR("flow %u: Arm DMA context: %s", conn->flow_id, doca_error_get_name(r));
        return r;
    }
    *out = ac;
    return DOCA_SUCCESS;
}

/* Both directions left: the context goes. No task is in flight. */
static void conn_destroy(struct dmesh_arm_conn *ac)
{
    struct objects *objs = ac->conn->objs;
    doca_error_t r = DOCA_SUCCESS;

    ops_free(ac->fdesc, ARM_SH);
    ops_free(ac->fcopy, ARM_FQ);
    ops_free(&ac->fctrl, 1);
    ops_free(ac->rdata, ARM_RQ);
    ops_free(ac->rdesc, ARM_RQ);
    ops_free(ac->rse, ARM_RQ);
    ops_free(&ac->rcur, 1);
    if (ac->dma != NULL) {
        r = dma_stop(objs, ac->dma);
        /* An event an earlier completion queued refers to this context. */
        dmesh_pe_read_events(objs->consumer_pe);
        if (r == DOCA_SUCCESS)
            r = doca_dma_destroy(ac->dma);
    }
    if (r == DOCA_SUCCESS && ac->inv != NULL)
        r = doca_buf_inventory_destroy(ac->inv);
    if (r != DOCA_SUCCESS)
        DOCA_LOG_ERR("flow %u: Arm DMA context left allocated (%s)", ac->conn->flow_id, doca_error_get_name(r));
    ac->conn->arm = NULL;
    free(ac);
}

static void conn_maybe_destroy(struct dmesh_arm_conn *ac)
{
    if (!ac->fwd_open && !ac->rev_open)
        conn_destroy(ac);
}

/* Flushes everything in flight (a flow that did not quiesce in time). */
static void conn_stop(struct dmesh_arm_conn *ac)
{
    if (ac->stopped || ac->dma == NULL)
        return;
    ac->stopped = true;
    if (dma_stop(ac->conn->objs, ac->dma) != DOCA_SUCCESS)
        DOCA_LOG_ERR("flow %u: Arm DMA context did not stop", ac->conn->flow_id);
}

/*
 * Forward: the pod mux DPA thread's steps (device/dpa_kernel.c run_dma_mux),
 * each host access a DMA: read the session's tail line(s); for a ring whose
 * tail moved, read each new descriptor and copy it into the staging; after
 * each completion, write the ring's progress back.
 */

static void fwd_ctrl(struct dmesh_arm_conn *ac);
static void fwd_copy(struct dmesh_arm_conn *ac);
static void fwd_read(struct dmesh_arm_conn *ac);

static void fwd_fail(struct dmesh_arm_conn *ac, uint32_t error)
{
    if (ac->f.error != 0)
        return;
    ac->f.error = error;
    ac->conn->mux_error = error;
    DOCA_LOG_ERR("flow %u: Arm forward stopped (error %u)", ac->conn->flow_id, error);
    fwd_ctrl(ac);
}

static bool desc_ok(const struct dmesh_arm_conn *ac, uint64_t addr, uint64_t size)
{
    return size != 0 && size <= ARM_DESC_MAX && size <= BUFFER_SIZE && addr >= ac->f.host_base &&
           addr - ac->f.host_base <= ac->f.host_len && size <= ac->f.host_len - (addr - ac->f.host_base);
}

/* The ring's progress into its ctrl on the host. The DPA stores it after
 * every completion; two DMA writes of the word in flight could land in either
 * order, so one is in flight and the latest values follow it. */
static void fwd_ctrl(struct dmesh_arm_conn *ac)
{
    volatile struct dma_ring_ctrl *c = (volatile struct dma_ring_ctrl *)(ac->sc + SC_CTRL);

    if (ac->stopped)
        return;
    if (ac->f.ctrl_busy) {
        ac->f.ctrl_dirty = true;
        return;
    }
    c->consumer_head = ac->f.complete;
    c->completed_bytes = ac->f.completed_bytes;
    c->error = ac->f.error;
    if (op_submit(&ac->fctrl, ac->w->scratch_mmap, (const uint8_t *)c + 8, ac->conn->ring_mmap,
                  ac->f.ring_host + 8, 20) != DOCA_SUCCESS) {
        DOCA_LOG_ERR("flow %u: ring ctrl write not submitted", ac->conn->flow_id);
        return;
    }
    ac->f.ctrl_busy = true;
    ac->f.ctrl_dirty = false;
    ac->fbusy++;
    ac->w->n[C_FCTRL]++;
}

/* A read of each new descriptor, into its shadow slot. */
static void fwd_read(struct dmesh_arm_conn *ac)
{
    while (!ac->stopped && !ac->f.closing && ac->f.error == 0 && ac->f.read_next != ac->f.tail &&
           ac->f.read_next - ac->f.copy_next < ARM_SH) {
        uint64_t t = ac->f.read_next;
        uint32_t sidx = (uint32_t)(t % ARM_SH);

        ac->f.read[sidx] = false;
        if (op_submit(&ac->fdesc[sidx], ac->conn->ring_mmap, ac->f.ring_host + 64u * ((t % DMA_RING_SIZE) + 1),
                      ac->w->scratch_mmap, ac->sc + SC_DESC + 64u * sidx, 64u) != DOCA_SUCCESS) {
            fwd_fail(ac, DMESH_MUX_ERR_COPY);
            return;
        }
        ac->f.read_next++;
        ac->fbusy++;
        ac->w->n[C_FDESC]++;
    }
}

/* One copy per descriptor, in ring order. Staging stays owned until the
 * reader releases it; one byte stays free so equal positions mean empty. */
static void fwd_copy(struct dmesh_arm_conn *ac)
{
    uint8_t *staging = ac->conn->dma_buffer;

    while (!ac->stopped && !ac->f.closing && ac->f.error == 0 && ac->f.copy_next != ac->f.read_next &&
           ac->f.read[ac->f.copy_next % ARM_SH]) {
        const volatile struct dma_desc *d =
            (const volatile struct dma_desc *)(ac->sc + SC_DESC + 64u * (ac->f.copy_next % ARM_SH));
        uint64_t addr = d->addr, size = d->size;
        uint32_t len, remaining, wrap, unread, free_space, slot;

        if (ac->f.fifo_tail - ac->f.fifo_head >= ARM_FQ)
            return;
        if (!desc_ok(ac, addr, size)) {
            fwd_fail(ac, DMESH_MUX_ERR_DESC);
            return;
        }
        len = (uint32_t)size;
        remaining = BUFFER_SIZE - ac->f.pos;
        wrap = len > remaining ? remaining : 0;
        unread = (ac->f.pos + BUFFER_SIZE - ac->f.released) % BUFFER_SIZE;
        free_space = BUFFER_SIZE - unread;
        if (free_space <= wrap + len) {
            if (!ac->f.blocked)
                ac->w->n[C_FSTAGE_WAIT]++;
            ac->f.blocked = true;
            return;
        }
        if (wrap != 0)
            ac->f.pos = 0;
        slot = (uint32_t)(ac->f.fifo_tail % ARM_FQ);
        ac->f.fifo[slot] = (struct fwd_ent){.pos = ac->f.pos, .len = len};
        if (op_submit(&ac->fcopy[slot], ac->conn->sndbuf.mmap, (const void *)(uintptr_t)addr, ac->conn->local_mmap,
                      staging + ac->f.pos, len) != DOCA_SUCCESS) {
            fwd_fail(ac, DMESH_MUX_ERR_COPY);
            return;
        }
        ac->fbusy++;
        ac->f.fifo_tail++;
        ac->f.read[ac->f.copy_next % ARM_SH] = false;
        ac->f.copy_next++;
        ac->f.pos += len;
        if (ac->f.pos == BUFFER_SIZE)
            ac->f.pos = 0;
        ac->f.blocked = false;
        ac->w->n[C_FCOPY]++;
    }
}

/* The session's line said the ring's tail is t32 (its low 32 bits); true if
 * it moved. */
static bool fwd_tail(struct dmesh_arm_conn *ac, uint32_t t32)
{
    uint32_t ahead = t32 - (uint32_t)ac->f.tail;

    if (ac->stopped || ac->f.closing || ac->f.error != 0 || ahead == 0)
        return false;
    if (ahead > DMA_RING_SIZE || ac->f.tail + ahead - ac->f.complete > DMA_RING_SIZE) {
        fwd_fail(ac, DMESH_MUX_ERR_TAIL);
        return false;
    }
    ac->f.tail += ahead;
    ac->w->n[C_POLL_HIT]++;
    fwd_read(ac);
    return true;
}

static void fwd_desc_done(struct dmesh_arm_conn *ac, uint16_t sidx, bool ok)
{
    if (!ok) {
        fwd_fail(ac, DMESH_MUX_ERR_COPY);
        return;
    }
    ac->f.read[sidx] = true;
    fwd_copy(ac);
}

/* Copies are delivered in submission order, whatever order they complete in. */
static void fwd_copy_done(struct dmesh_arm_conn *ac, uint16_t slot, bool ok)
{
    bool moved = false;

    ac->f.fifo[slot].done = true;
    ac->f.fifo[slot].ok = ok;
    if (!ok)
        fwd_fail(ac, DMESH_MUX_ERR_COPY);
    while (ac->f.fifo_head != ac->f.fifo_tail) {
        struct fwd_ent *e = &ac->f.fifo[ac->f.fifo_head % ARM_FQ];

        if (!e->done)
            break;
        ac->f.fifo_head++;
        if (!e->ok)
            continue;
        if (ac->f.error == 0) {
            ac->f.complete++;
            ac->f.completed_bytes += e->len;
            moved = true;
        }
        ac->conn->mux_received++;
        dmesh_doca_conn_received(ac->conn, e->pos, e->len, 1);
    }
    if (moved)
        fwd_ctrl(ac);
    fwd_copy(ac);
    fwd_read(ac);
}

static void fwd_ctrl_done(struct dmesh_arm_conn *ac, bool ok)
{
    ac->f.ctrl_busy = false;
    if (!ok) {
        fwd_fail(ac, DMESH_MUX_ERR_COPY);
        return;
    }
    if (ac->f.ctrl_dirty)
        fwd_ctrl(ac);
}

/*
 * Tail table polls: like the mux thread, one read of the session's line(s)
 * holding open rings, again as soon as the last one completed.
 */

static void poll_kick(struct arm_session *s)
{
    uint32_t len;

    if (s->poll.busy || s->open_mask == 0)
        return;
    len = (s->open_mask >> DMESH_TAILS_PER_LINE) != 0 ? 128u : 64u;
    if (op_submit(&s->poll, s->tails, s->tails_host, s->w->scratch_mmap, (void *)s->shadow, len) != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Arm DMA worker %d: tail read not submitted", s->w->objs->worker_idx);
        return;
    }
    s->w->n[C_POLL]++;
}

static void session_retire(struct arm_session *s)
{
    op_put(&s->poll);
    op_put(&s->flag);
    if (s->tails != NULL)
        (void)doca_mmap_destroy(s->tails);
    s->tails = NULL;
    s->used = s->retiring = false;
    s->rings = 0;
    s->open_mask = 0;
    s->sl = SL_AWAKE;
    s->wake_req = s->clear_req = s->no_sleep = false;
}

/*
 * DMESH_ARM_SLEEP: the poller's sleep (enum SL_*).
 */

/* The worker's sleep word in the session's page: 1 asleep, 0 awake. */
static void flag_write(struct arm_session *s, uint64_t v)
{
    unsigned i = (unsigned)(s - s->w->s);
    volatile uint64_t *src = (volatile uint64_t *)(s->w->scratch + SC_FLAG + (size_t)i * 64u);

    *src = v;
    if (op_submit(&s->flag, s->w->scratch_mmap, (const void *)src, s->tails,
                  s->tails_host + DMESH_ARM_SLEEP_OFF(s->w->objs->worker_idx), 8u) != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Arm DMA worker %d: sleep word write not submitted; the session's poller stays awake",
                     s->w->objs->worker_idx);
        s->no_sleep = true;
        s->sl = SL_AWAKE;
        return;
    }
    s->w->n[C_FLAG]++;
}

static void session_awake(struct arm_session *s)
{
    s->sl = SL_AWAKE;
    s->wake_req = false;
    s->last_hit_ns = now_ns();
    if (s->flag.busy)
        s->clear_req = true;
    else
        flag_write(s, 0);
    poll_kick(s);
}

/* A host post that found the word set, or a new ring. */
static void session_wake(struct arm_session *s)
{
    if (!s->used || s->retiring)
        return;
    if (s->sl == SL_ASLEEP)
        session_awake(s);
    else if (s->sl == SL_ARMING || s->sl == SL_CHECK)
        s->wake_req = true;
}

static void flag_done(struct arm_session *s, bool ok)
{
    if (s->retiring) {
        if (!s->poll.busy)
            session_retire(s);
        return;
    }
    if (!ok) {
        DOCA_LOG_ERR("Arm DMA worker %d: sleep word write failed; the session's poller stays awake",
                     s->w->objs->worker_idx);
        s->no_sleep = true;
        s->sl = SL_AWAKE;
        poll_kick(s);
        return;
    }
    if (s->clear_req) {
        s->clear_req = false;
        flag_write(s, 0);
        return;
    }
    if (s->sl != SL_ARMING)
        return;
    if (s->wake_req) {
        session_awake(s);
        return;
    }
    /* The word landed: one more read sees a post the host made before
     * reading it. */
    s->sl = SL_CHECK;
    poll_kick(s);
}

static void poll_done(struct arm_session *s, bool ok)
{
    bool hit = false;

    if (s->retiring) {
        if (!s->flag.busy)
            session_retire(s);
        return;
    }
    if (!ok) {
        /* The table is gone: every ring of the session stops. */
        for (uint32_t r = 0; r < DMESH_MUX_RINGS; r++)
            if ((s->open_mask & (1u << r)) && s->ring_conn[r] != NULL && s->ring_conn[r]->arm != NULL)
                fwd_fail(s->ring_conn[r]->arm, DMESH_MUX_ERR_TAIL);
        return;
    }
    for (uint32_t m = s->open_mask; m != 0; m &= m - 1) {
        uint32_t r = (uint32_t)__builtin_ctz(m);
        struct dmesh_conn *conn = s->ring_conn[r];

        if (conn != NULL && conn->arm != NULL)
            hit |= fwd_tail(conn->arm, s->shadow[r]);
    }
    if (dmesh_arm_sleep_on() && !s->no_sleep) {
        uint64_t now = now_ns();

        if (hit)
            s->last_hit_ns = now;
        if (s->sl == SL_CHECK) {
            if (hit || s->wake_req) {
                session_awake(s);
            } else {
                s->sl = SL_ASLEEP;
                s->w->n[C_SLEEP]++;
            }
            return;
        }
        if (s->sl == SL_AWAKE && now - s->last_hit_ns >= s->w->idle_ns && !s->flag.busy) {
            s->sl = SL_ARMING;
            s->wake_req = false;
            flag_write(s, 1);
            if (s->sl == SL_ARMING)
                return;
        }
    }
    poll_kick(s);
}

/* A slot's event: wait for a value other than the last one read. */
static void aw_wait_done(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd);

static void aw_wait(struct aw_slot *a, uint64_t value)
{
    struct doca_sync_event_task_wait_neq *task;
    doca_error_t r;

    if (a->waiting)
        return;
    r = doca_sync_event_task_wait_neq_alloc_init(a->se, value, ~0ull, (union doca_data){.ptr = a}, &task);
    if (r == DOCA_SUCCESS) {
        r = doca_task_submit(doca_sync_event_task_wait_neq_as_doca_task(task));
        if (r != DOCA_SUCCESS)
            doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    }
    if (r != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Arm DMA worker %d slot %u: wake wait not submitted: %s", a->w->objs->worker_idx, a->idx,
                     doca_error_get_name(r));
        return;
    }
    a->waiting = true;
}

/* A host post found its worker's poller asleep: wake the flow's session (all
 * of the worker's, if the flow left it meanwhile). */
static void aw_wait_done(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd)
{
    struct aw_slot *a = ud.ptr;
    struct arm_worker *w = a->w;
    uint64_t v = *(volatile uint64_t *)(w->aw_words + (size_t)a->idx * 64u);
    struct dmesh_arm_conn *ac = w->objs->conns[a->idx].arm;

    (void)cd;
    doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    a->waiting = false;
    w->n[C_WAKE]++;
    if (ac != NULL && ac->fwd_open && ac->f.s != NULL)
        session_wake(ac->f.s);
    else
        for (unsigned i = 0; i < ARM_SESS; i++)
            session_wake(&w->s[i]);
    aw_wait(a, v);
}

static void aw_wait_failed(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd)
{
    struct aw_slot *a = ud.ptr;

    (void)cd;
    doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    a->waiting = false;
    DOCA_LOG_ERR("Arm DMA worker %d slot %u: wake wait failed", a->w->objs->worker_idx, a->idx);
}

/* One event per connection slot, its word in the worker's memory, a wait on
 * it always posted on the worker's data PE (host_fwd.c makes the same). */
static doca_error_t aw_init(struct arm_worker *w)
{
    struct objects *objs = w->objs;
    const char *step = "", *idle = getenv("DMESH_ARM_IDLE_US");
    doca_error_t r;

    if (w->aw_mmap != NULL)
        return DOCA_SUCCESS;
    if (objs->worker_idx < 0 || (unsigned)objs->worker_idx >= DMESH_ARM_SLEEP_WORKERS)
        return DOCA_ERROR_INVALID_VALUE;
    w->idle_ns = (uint64_t)(idle != NULL && *idle != '\0' ? strtoul(idle, NULL, 10) : ARM_IDLE_US) * 1000ull;
#define AW_TRY(call, name) do { step = name; if ((r = (call)) != DOCA_SUCCESS) goto fail; } while (0)
    AW_TRY(alloc_buffer_and_set_mmap(&w->aw_mmap, objs->dev, (void **)&w->aw_words,
                                     (size_t)DMESH_MAX_CONNECTIONS * 64u, DOCA_ACCESS_FLAG_PCI_READ_WRITE),
           "event words");
    memset(w->aw_words, 0, (size_t)DMESH_MAX_CONNECTIONS * 64u);
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; i++) {
        struct aw_slot *a = &w->aw[i];
        struct doca_ctx *ctx;

        a->w = w;
        a->idx = i;
        AW_TRY(doca_sync_event_create(&a->se), "event create");
        AW_TRY(doca_sync_event_add_publisher_location_remote_pci(a->se), "event publisher");
        AW_TRY(doca_sync_event_add_subscriber_location_cpu(a->se, objs->dev), "event subscriber");
        AW_TRY(doca_sync_event_set_addr(a->se, (uint64_t *)(uintptr_t)(w->aw_words + (size_t)i * 64u)), "event word");
        ctx = doca_sync_event_as_ctx(a->se);
        AW_TRY(doca_pe_connect_ctx(objs->consumer_pe, ctx), "event PE");
        AW_TRY(doca_sync_event_task_wait_neq_set_conf(a->se, aw_wait_done, aw_wait_failed, 2), "event wait");
        AW_TRY(doca_ctx_start(ctx), "event start");
        AW_TRY(doca_sync_event_export_to_remote_pci(a->se, objs->dev, &a->desc, &a->desc_len), "event export");
        aw_wait(a, 0);
    }
#undef AW_TRY
    DOCA_LOG_INFO("Arm DMA: worker %d sleeps after %lu us of still tails; %u slot events (export %zu B)",
                  objs->worker_idx, (unsigned long)(w->idle_ns / 1000ull), DMESH_MAX_CONNECTIONS, w->aw[0].desc_len);
    return DOCA_SUCCESS;
fail:
    DOCA_LOG_ERR("Arm DMA worker %d: sleep: %s failed: %s", objs->worker_idx, step, doca_error_get_name(r));
    return r;                      /* left allocated: the worker fails its start */
}

size_t dmesh_arm_wake_ready(struct dmesh_conn *conn, uint8_t *out, size_t cap)
{
    struct arm_worker *w = (struct arm_worker *)conn->objs->arm;
    struct dmesh_arm_wake_ready *m = (struct dmesh_arm_wake_ready *)out;
    struct aw_slot *a;
    size_t len;

    if (w == NULL || w->aw_mmap == NULL)
        return 0;
    a = &w->aw[slot_of(conn)];
    len = sizeof(*m) + a->desc_len;
    if (len > cap) {
        DOCA_LOG_ERR("flow %u: wake READY of %zu B exceeds %zu B", conn->flow_id, len, cap);
        return 0;
    }
    memset(m, 0, sizeof(*m));
    m->magic = DMESH_ARM_WAKE_MAGIC;
    m->tag = a->tag;
    m->sleep_off = DMESH_ARM_SLEEP_OFF(conn->objs->worker_idx);
    m->se_desc_len = (uint32_t)a->desc_len;
    memcpy(m->descs, a->desc, a->desc_len);
    return len;
}

static doca_error_t session_get(struct arm_worker *w, struct dmesh_conn *conn, struct arm_session **out)
{
    uint64_t key, epoch;
    struct arm_session *s = NULL;
    void *base = NULL;
    size_t len = 0;
    doca_error_t r;

    if (conn->key.session_id != 0) {
        key = conn->key.session_id;
        epoch = conn->key.session_epoch;
    } else {
        key = (uint64_t)(uintptr_t)conn->session;
        epoch = conn->session->epoch;
    }
    for (unsigned i = 0; i < ARM_SESS; i++)
        if (w->s[i].used && !w->s[i].retiring && w->s[i].key == key && w->s[i].epoch == epoch) {
            *out = &w->s[i];
            return DOCA_SUCCESS;
        }
    for (unsigned i = 0; i < ARM_SESS && s == NULL; i++)
        if (!w->s[i].used)
            s = &w->s[i];
    if (s == NULL)
        return DOCA_ERROR_FULL;
    if (conn->pending_tails == NULL || conn->pending_tails->desc_len == 0)
        return DOCA_ERROR_BAD_STATE;
    r = doca_mmap_create_from_export(NULL, conn->pending_tails->desc, conn->pending_tails->desc_len,
                                     w->objs->dev, &s->tails);
    if (r == DOCA_SUCCESS)
        r = doca_mmap_start(s->tails);
    if (r == DOCA_SUCCESS)
        r = doca_mmap_get_memrange(s->tails, &base, &len);
    if (r == DOCA_SUCCESS && len < DMESH_TAILS_BYTES)
        r = DOCA_ERROR_INVALID_VALUE;
    if (r == DOCA_SUCCESS && dmesh_arm_sleep_on() && len < DMESH_ARM_SLEEP_OFF(w->objs->worker_idx) + 8u)
        r = DOCA_ERROR_INVALID_VALUE;
    if (r != DOCA_SUCCESS) {
        if (s->tails != NULL)
            (void)doca_mmap_destroy(s->tails);
        s->tails = NULL;
        return r;
    }
    s->used = true;
    s->retiring = false;
    s->key = key;
    s->epoch = epoch;
    s->tails_host = base;
    s->rings = 0;
    s->open_mask = 0;
    memset(s->ring_conn, 0, sizeof(s->ring_conn));
    s->sl = SL_AWAKE;
    s->wake_req = s->clear_req = s->no_sleep = false;
    s->last_hit_ns = now_ns();
    if (dmesh_arm_sleep_on())
        flag_write(s, 0);           /* an earlier poller of the page may have left it set */
    *out = s;
    return DOCA_SUCCESS;
}

/* The flow's ring leaves its session's polls. */
static void session_leave(struct dmesh_arm_conn *ac)
{
    struct arm_session *s = ac->f.s;

    if (s == NULL)
        return;
    s->open_mask &= ~(1u << ac->f.ring);
    if (s->ring_conn[ac->f.ring] == ac->conn)
        s->ring_conn[ac->f.ring] = NULL;
    ac->f.s = NULL;
    if (--s->rings == 0) {
        if (s->poll.busy || s->flag.busy)
            s->retiring = true;     /* the transfer in flight retires it */
        else
            session_retire(s);
    }
}

doca_error_t dmesh_arm_fwd_init(struct objects *objs)
{
    struct arm_worker *w;
    doca_error_t r = worker_get(objs, true, &w);

    if (r == DOCA_SUCCESS && dmesh_arm_sleep_on())
        r = aw_init(w);
    if (r == DOCA_SUCCESS)
        DOCA_LOG_INFO("Arm DMA: worker %d copies host -> DPU itself (no DPA thread)", objs->worker_idx);
    return r;
}

doca_error_t dmesh_arm_fwd_add(struct dmesh_conn *conn)
{
    struct arm_worker *w = (struct arm_worker *)conn->objs->arm;
    struct dmesh_arm_conn *ac;
    struct arm_session *s;
    uint32_t ring = conn->flow_id - 1;
    void *base = NULL;
    size_t len = 0;
    doca_error_t r;

    if (w == NULL || conn->mux)
        return DOCA_ERROR_BAD_STATE;
    if (ring >= DMESH_MUX_RINGS)
        return DOCA_ERROR_INVALID_VALUE;
    r = conn_get(conn, &ac);
    if (r != DOCA_SUCCESS)
        return r;
    r = doca_mmap_get_memrange(conn->ring_mmap, &base, &len);
    if (r == DOCA_SUCCESS && conn->ring_off + 64u * (DMA_RING_SIZE + 1) > len)
        r = DOCA_ERROR_INVALID_VALUE;
    if (r != DOCA_SUCCESS)
        return r;
    r = session_get(w, conn, &s);
    if (r != DOCA_SUCCESS)
        return r;
    if (s->ring_conn[ring] != NULL) {
        DOCA_LOG_ERR("Arm DMA worker %d: ring %u of the session still holds a flow", w->objs->worker_idx, ring);
        if (s->rings == 0)
            session_retire(s);
        return DOCA_ERROR_IN_USE;
    }
    memset(&ac->f, 0, sizeof(ac->f));
    ac->f.ring_host = (uint8_t *)base + conn->ring_off;
    ac->f.host_base = (uint64_t)(uintptr_t)conn->sndbuf.buf;
    ac->f.host_len = conn->sndbuf.size;
    ac->fwd_open = true;
    ac->f.s = s;
    ac->f.ring = ring;
    s->ring_conn[ring] = conn;
    s->open_mask |= 1u << ring;
    s->rings++;
    conn->mux = true;
    conn->mux_close_sent = false;
    conn->mux_pod = NULL;
    conn->mux_ring = (uint8_t)ring;
    conn->mux_error = 0;
    conn->mux_received = 0;
    conn->rx_consumed_pos_published = 0;
    free(conn->pending_tails);
    conn->pending_tails = NULL;
    DOCA_LOG_INFO("Flow slot %u (flow %u): host -> DPU by the Arm core of worker %d", slot_of(conn), conn->flow_id,
                  w->objs->worker_idx);
    if (dmesh_arm_sleep_on()) {
        struct aw_slot *a = &w->aw[slot_of(conn)];

        if (++a->tag == 0)
            a->tag = 1;
        session_wake(s);
        if (s->sl != SL_AWAKE)
            return DOCA_SUCCESS;     /* the wake reads the new ring's tail */
    }
    poll_kick(s);
    return DOCA_SUCCESS;
}

static void fwd_finish(struct dmesh_arm_conn *ac)
{
    ac->fwd_open = false;
    log_counts(ac->w);
    conn_maybe_destroy(ac);
}

doca_error_t dmesh_arm_fwd_del_step(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (!conn->mux || ac == NULL || !ac->fwd_open)
        return DOCA_SUCCESS;
    if (!ac->f.closing) {
        ac->f.closing = true;
        conn->mux_close_sent = true;
        ac->f.deadline = now_ns() + ARM_QUIESCE_NS;
        session_leave(ac);
        return DOCA_ERROR_AGAIN;
    }
    if (ac->fbusy != 0 && now_ns() <= ac->f.deadline)
        return DOCA_ERROR_AGAIN;
    if (ac->fbusy != 0) {
        DOCA_LOG_ERR("flow %u: %u Arm forward transfers still in flight after %d ms; flushed", conn->flow_id,
                     ac->fbusy, DMESH_DPA_QUIESCE_TIMEOUT_MS);
        conn_stop(ac);
    }
    fwd_finish(ac);
    return DOCA_SUCCESS;
}

void dmesh_arm_fwd_release(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (ac != NULL && ac->fwd_open) {
        session_leave(ac);
        conn_stop(ac);
        fwd_finish(ac);
    } else if (ac != NULL) {
        conn_maybe_destroy(ac);     /* a setup that failed before the ring opened */
    }
    conn->mux = conn->mux_close_sent = false;
    conn->mux_error = 0;
}

doca_error_t dmesh_arm_fwd_rx_consumed(struct dmesh_conn *conn, uint32_t pos)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (!conn->mux || ac == NULL || !ac->fwd_open || ac->f.closing)
        return DOCA_SUCCESS;
    ac->f.released = pos % BUFFER_SIZE;
    if (ac->f.blocked)
        fwd_copy(ac);
    return DOCA_SUCCESS;
}

uint32_t dmesh_arm_fwd_error(struct dmesh_conn *conn)
{
    return conn->mux_error;
}

/*
 * Reverse: the reverse DPA thread's steps (device/ec_rev_kernel.c), each host
 * access a DMA: a batch's copy once the host has room; once it and every
 * batch before it landed, its descriptor; once that landed, a new value of
 * the flow slot's wake word. The host's cursor is read when the last value
 * read leaves too little room.
 */

static void rev_issue(struct dmesh_arm_conn *ac);

static void rev_fail(struct dmesh_arm_conn *ac, const char *why)
{
    if (ac->r.failed)
        return;
    ac->r.failed = true;
    DOCA_LOG_ERR("flow %u: Arm reverse stopped (%s)", ac->conn->flow_id, why);
}

/* The host has a free descriptor slot for batch seq and room for its bytes
 * (ec_rev_kernel.c ec_room). */
static bool rev_room(const struct dmesh_arm_conn *ac, uint64_t seq, const struct rev_b *b)
{
    uint32_t gap = 0;

    if (b->len == 0)
        return seq - ac->r.cseq <= DMESH_EC_DESC_N - 1;
    if (b->pos < ac->r.end)
        gap = ac->r.ring - ac->r.end;
    else if (ac->r.gap_seq != 0 && ac->r.cseq + 1 < ac->r.gap_seq)
        gap = ac->r.gap;
    return seq - ac->r.cseq <= DMESH_EC_DESC_N - 2 && b->cum - ac->r.cbytes + gap <= ac->r.ring;
}

static void rev_cursor(struct dmesh_arm_conn *ac)
{
    if (ac->stopped || ac->r.cur_busy)
        return;
    if (op_submit(&ac->rcur, ac->conn->rcvbuf.mmap, ac->r.win + DMESH_PUSH_CURSOR_OFF, ac->w->scratch_mmap,
                  ac->sc + SC_CUR, 24u) != DOCA_SUCCESS) {
        rev_fail(ac, "cursor read not submitted");
        return;
    }
    ac->r.cur_busy = true;
    ac->rbusy++;
    ac->w->n[C_RCUR]++;
}

/* The descriptor of each batch whose copy, and every copy before it, landed. */
static void rev_landed(struct dmesh_arm_conn *ac)
{
    while (ac->r.copied < ac->r.issued && (ac->r.b[ac->r.copied % ARM_RQ].st & B_COPIED))
        ac->r.copied++;
    while (!ac->stopped && !ac->r.failed && ac->r.desc_sub < ac->r.copied) {
        uint64_t seq = ac->r.desc_sub + 1;
        uint32_t idx = (uint32_t)((seq - 1) % ARM_RQ);
        struct rev_b *b = &ac->r.b[idx];
        volatile struct dmesh_push_desc *d = (volatile struct dmesh_push_desc *)(ac->sc + SC_RDESC + idx * 16u);

        d->seq = seq;
        d->pos = b->pos;
        d->len = b->len;
        if (op_submit(&ac->rdesc[idx], ac->w->scratch_mmap, (const void *)d, ac->conn->rcvbuf.mmap,
                      ac->r.win + (seq % DMESH_PUSH_DESC_N) * 16u, 16u) != DOCA_SUCCESS) {
            rev_fail(ac, "descriptor write not submitted");
            return;
        }
        ac->r.desc_sub = seq;
        ac->rbusy++;
        ac->w->n[C_RDESC]++;
    }
}

/* A new value of the wake word for each batch whose descriptor, and every
 * descriptor before it, landed. */
static void rev_wake(struct dmesh_arm_conn *ac)
{
    while (ac->r.desc_done < ac->r.desc_sub && (ac->r.b[ac->r.desc_done % ARM_RQ].st & B_DESC))
        ac->r.desc_done++;
    while (!ac->stopped && !ac->r.failed && ac->r.woke < ac->r.desc_done) {
        uint64_t seq = ac->r.woke + 1;
        uint32_t idx = (uint32_t)((seq - 1) % ARM_RQ);
        volatile uint64_t *v = (volatile uint64_t *)(ac->sc + SC_SE + idx * 8u);

        *v = ac->w->wid << 48 | ++ac->w->publishes;
        if (op_submit(&ac->rse[idx], ac->w->scratch_mmap, (const void *)v, ac->conn->ec_se_mmap, ac->r.se_host,
                      8u) != DOCA_SUCCESS) {
            rev_fail(ac, "wake word write not submitted");
            return;
        }
        ac->r.woke = seq;
        ac->rbusy++;
        ac->w->n[C_RSE]++;
    }
}

/* Batches published in order: their staging is the writer's again. */
static void rev_published(struct dmesh_arm_conn *ac)
{
    uint64_t p = ac->r.published;

    while (p < ac->r.woke && (ac->r.b[p % ARM_RQ].st & B_WOKE))
        p++;
    if (p == ac->r.published)
        return;
    ac->r.published = p;
    ac->r.pub_bytes = ac->r.b[(p - 1) % ARM_RQ].cum;
    ac->conn->push_seq = p;
    ac->conn->pushed_bytes = ac->r.pub_bytes;
}

/* Batches the host has room for, in order; the end of stream needs no copy. */
static void rev_issue(struct dmesh_arm_conn *ac)
{
    while (!ac->stopped && !ac->r.failed && ac->r.issued < ac->r.tail) {
        uint64_t seq = ac->r.issued + 1;
        uint32_t idx = (uint32_t)((seq - 1) % ARM_RQ);
        struct rev_b *b = &ac->r.b[idx];

        if (!rev_room(ac, seq, b)) {
            if (!ac->r.cur_busy)
                ac->w->n[C_RROOM_WAIT]++;
            rev_cursor(ac);
            return;
        }
        ac->r.issued = seq;
        if (b->len == 0) {
            b->st |= B_COPIED;
            rev_landed(ac);
            continue;
        }
        if (b->pos < ac->r.end) {
            ac->r.gap = ac->r.ring - ac->r.end;
            ac->r.gap_seq = seq;
        }
        ac->r.end = b->pos + b->len;
        if (op_submit(&ac->rdata[idx], ac->conn->tx_staging_mmap, (const void *)(uintptr_t)b->src,
                      ac->conn->rcvbuf.mmap, ac->r.win + DMESH_PUSH_DATA_OFF + b->pos, b->len) != DOCA_SUCCESS) {
            rev_fail(ac, "copy not submitted");
            return;
        }
        ac->rbusy++;
        ac->w->n[C_RCOPY]++;
    }
}

static void rev_done(struct dmesh_arm_conn *ac, uint16_t kind, uint16_t idx, bool ok)
{
    if (kind == K_RCUR)
        ac->r.cur_busy = false;
    if (!ok) {
        rev_fail(ac, "a transfer failed");
        return;
    }
    switch (kind) {
    case K_RDATA:
        ac->r.b[idx].st |= B_COPIED;
        rev_landed(ac);
        break;
    case K_RDESC:
        ac->r.b[idx].st |= B_DESC;
        rev_wake(ac);
        break;
    case K_RSE:
        ac->r.b[idx].st |= B_WOKE;
        rev_published(ac);
        rev_issue(ac);
        break;
    case K_RCUR: {
        const volatile struct dmesh_push_cursor *c = (const volatile struct dmesh_push_cursor *)(ac->sc + SC_CUR);
        uint64_t seq = c->consumed_seq, bytes = c->consumed_bytes;

        if (c->magic == DMESH_PUSH_FC_MAGIC) {
            if (seq > ac->r.published)
                seq = ac->r.published;
            if (bytes > ac->r.pub_bytes)
                bytes = ac->r.pub_bytes;
            if (seq > ac->r.cseq)
                ac->r.cseq = seq;
            if (bytes > ac->r.cbytes)
                ac->r.cbytes = bytes;
        }
        rev_issue(ac);
        break;
    }
    }
}

doca_error_t dmesh_arm_rev_init(struct objects *objs)
{
    struct arm_worker *w;
    doca_error_t r = worker_get(objs, false, &w);

    if (r == DOCA_SUCCESS)
        DOCA_LOG_INFO("Arm DMA: worker %d copies DPU -> host itself (no DPA thread)", objs->worker_idx);
    return r;
}

doca_error_t dmesh_arm_rev_conn_setup(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac;
    void *base = NULL;
    size_t len = 0;
    doca_error_t r;

    if (conn->objs->arm == NULL || conn->pending_tails == NULL || conn->flow_id == 0 || conn->flow_id > 32)
        return DOCA_ERROR_BAD_STATE;
    r = conn_get(conn, &ac);
    if (r != DOCA_SUCCESS)
        return r;
    r = doca_mmap_create_from_export(NULL, conn->pending_tails->desc, conn->pending_tails->desc_len,
                                     conn->objs->dev, &conn->ec_se_mmap);
    if (r == DOCA_SUCCESS)
        r = doca_mmap_start(conn->ec_se_mmap);
    if (r == DOCA_SUCCESS)
        r = doca_mmap_get_memrange(conn->ec_se_mmap, &base, &len);
    if (r == DOCA_SUCCESS && len < DMESH_TAILS_ALLOC)
        r = DOCA_ERROR_INVALID_VALUE;   /* the page holds the slots' wake words */
    if (r != DOCA_SUCCESS) {
        DOCA_LOG_ERR("flow %u: tail table page for the Arm reverse path: %s", conn->flow_id, doca_error_get_name(r));
        if (conn->ec_se_mmap != NULL)
            (void)doca_mmap_destroy(conn->ec_se_mmap);
        conn->ec_se_mmap = NULL;
        return r;
    }
    memset(&ac->r, 0, sizeof(ac->r));
    ac->rev_open = true;
    conn->ec_se_addr = (uint64_t)(uintptr_t)base + DMESH_EC_SE_OFF(conn->flow_id);
    conn->ec = true;
    conn->ec_ready = false;
    conn->ec_issued_seq = conn->ec_issued_bytes = 0;
    conn->ec_quiesce_ns = 0;
    conn->ec_gen = 1;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_arm_rev_conn_handles(struct dmesh_conn *conn, uint32_t ring)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (conn->ec_ready)
        return DOCA_SUCCESS;
    if (!conn->ec || ac == NULL || !ac->rev_open || conn->tx_staging_mmap == NULL || conn->rcvbuf.mmap == NULL ||
        conn->ec_se_mmap == NULL || conn->rcvbuf.size < DMESH_PUSH_DATA_OFF + (size_t)ring)
        return DOCA_ERROR_BAD_STATE;
    ac->r.ready = true;
    ac->r.ring = ring;
    ac->r.win = conn->rcvbuf.buf;
    ac->r.se_host = (uint8_t *)(uintptr_t)conn->ec_se_addr;
    conn->ec_ready = true;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_arm_rev_post(struct dmesh_conn *conn, uint64_t seq, uint32_t pos, uint32_t len, uint64_t src_addr,
                                uint64_t cum_bytes)
{
    struct dmesh_arm_conn *ac = conn->arm;
    struct rev_b *b;

    if (ac == NULL || !ac->r.ready)
        return DOCA_ERROR_BAD_STATE;
    if (ac->r.failed)
        return DOCA_SUCCESS;        /* the worker learns it from dmesh_arm_rev_reap */
    if (seq != ac->r.tail + 1 || ac->r.tail - ac->r.published >= ARM_RQ || (uint64_t)pos + len > ac->r.ring) {
        rev_fail(ac, "malformed batch");
        return DOCA_SUCCESS;
    }
    b = &ac->r.b[(seq - 1) % ARM_RQ];
    *b = (struct rev_b){.src = src_addr, .cum = cum_bytes, .pos = pos, .len = len};
    ac->r.tail = seq;
    rev_issue(ac);
    return DOCA_SUCCESS;
}

int dmesh_arm_rev_reap(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (ac == NULL || !conn->ec)
        return 0;
    return ac->r.failed ? -1 : 0;
}

doca_error_t dmesh_arm_rev_quiesce_step(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (!conn->ec || ac == NULL || !ac->rev_open || conn->ec_issued_seq == 0)
        return DOCA_SUCCESS;
    if (ac->rbusy == 0 && (ac->r.failed || ac->r.published == conn->ec_issued_seq))
        return DOCA_SUCCESS;
    if (ac->r.deadline == 0)
        ac->r.deadline = now_ns() + ARM_QUIESCE_NS;
    if (now_ns() <= ac->r.deadline)
        return DOCA_ERROR_AGAIN;
    DOCA_LOG_ERR("flow %u: Arm reverse holds batches %lu..%lu after 1 s; releasing", conn->flow_id,
                 (unsigned long)ac->r.published + 1, (unsigned long)conn->ec_issued_seq);
    return DOCA_SUCCESS;
}

void dmesh_arm_rev_conn_reset(struct dmesh_conn *conn)
{
    struct dmesh_arm_conn *ac = conn->arm;

    if (ac != NULL && ac->rev_open) {
        if (conn->ec_issued_seq != 0)
            DOCA_LOG_INFO("flow %u: %lu batches (%lu bytes) by the Arm core, %lu published", conn->flow_id,
                          (unsigned long)conn->ec_issued_seq, (unsigned long)conn->ec_issued_bytes,
                          (unsigned long)ac->r.published);
        if (ac->rbusy != 0)
            conn_stop(ac);
        ac->rev_open = false;
        ac->r.ready = false;
        log_counts(ac->w);
        conn_maybe_destroy(ac);
    } else if (ac != NULL && !ac->fwd_open) {
        conn_maybe_destroy(ac);     /* a setup that failed before either direction opened */
    }
    if (conn->ec_se_mmap != NULL) {
        (void)doca_mmap_destroy(conn->ec_se_mmap);
        conn->ec_se_mmap = NULL;
    }
    conn->ec = false;
    conn->ec_ready = false;
    conn->ec_se_h = 0;
    conn->ec_se_addr = 0;
    conn->ec_gen = 0;
    conn->ec_issued_seq = conn->ec_issued_bytes = 0;
    conn->ec_quiesce_ns = 0;
}

/*
 * Completions
 */

static void task_done(struct doca_dma_task_memcpy *task, union doca_data ud, bool ok)
{
    struct arm_op *op = ud.ptr;
    struct dmesh_arm_conn *ac;

    op->busy = false;
    op_put(op);
    if (op->kind == K_POLL) {
        poll_done(op->owner, ok);
        return;
    }
    if (op->kind == K_FLAG) {
        flag_done(op->owner, ok);
        return;
    }
    ac = op->owner;
    if (!ok && !ac->stopped)
        DOCA_LOG_ERR("flow %u: Arm DMA task failed: %s", ac->conn->flow_id,
                     doca_error_get_name(doca_task_get_status(doca_dma_task_memcpy_as_task(task))));
    switch (op->kind) {
    case K_FCOPY:
    case K_FDESC:
    case K_FCTRL:
        ac->fbusy--;
        if (op->kind == K_FCTRL)
            ac->f.ctrl_busy = false;
        if (ac->stopped)
            return;
        if (op->kind == K_FCOPY)
            fwd_copy_done(ac, op->idx, ok);
        else if (op->kind == K_FDESC)
            fwd_desc_done(ac, op->idx, ok);
        else
            fwd_ctrl_done(ac, ok);
        return;
    default:
        ac->rbusy--;
        if (op->kind == K_RCUR)
            ac->r.cur_busy = false;
        if (ac->stopped)
            return;
        rev_done(ac, op->kind, op->idx, ok);
        return;
    }
}

#endif /* DOCA_ARCH_DPU */
