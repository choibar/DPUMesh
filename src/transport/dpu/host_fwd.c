/* Host -> DPU by the host CPU: the worker's side (host_fwd.h). */
#include "host_fwd.h"

#include <stdlib.h>
#include <string.h>

#include <doca_build_config.h>

int dmesh_host_fwd_on(void)
{
    static int on = -1;

    if (on < 0) {
        const char *v = getenv("DMESH_HOST_FWD");
        on = v != NULL && strcmp(v, "1") == 0;
    }
    return on;
}

#ifdef DOCA_ARCH_DPU

#include <doca_ctx.h>
#include <doca_log.h>
#include <doca_mmap.h>
#include <doca_pe.h>
#include <doca_sync_event.h>

#include "buffer.h"
#include "dma.h"
#include "dpa.h"
#include "object.h"

DOCA_LOG_REGISTER(HOST_FWD);

#define HF_AUX_SLOT 64u            /* per slot: [0] the sync event's word, [8] the reader's release */

struct hf_slot {
    struct objects *objs;
    unsigned idx;
    struct doca_sync_event *se;
    const uint8_t *se_desc;
    size_t se_desc_len;
    bool waiting;
    uint16_t tag;
    struct dmesh_conn *conn;       /* the slot's flow while the host copies to it */
    uint32_t bytes;                /* delivered so far (low 32 bits) */
    uint16_t posts;
    uint64_t wakes, stale;
};

struct dmesh_host_fwd_worker {
    struct doca_mmap *aux_mmap;
    uint8_t *aux;
    const void *pool_desc, *aux_desc;
    size_t pool_desc_len, aux_desc_len;
    struct hf_slot s[DMESH_MAX_CONNECTIONS];
};

static volatile uint64_t *slot_word(struct dmesh_host_fwd_worker *w, unsigned i, unsigned word)
{
    return (volatile uint64_t *)(w->aux + (size_t)i * HF_AUX_SLOT + 8u * word);
}

static void wait_done(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd);

/* One wait on the slot's word, from the value last seen. */
static void slot_wait(struct hf_slot *s, uint64_t value)
{
    struct doca_sync_event_task_wait_neq *task;
    doca_error_t r;

    if (s->waiting)
        return;
    r = doca_sync_event_task_wait_neq_alloc_init(s->se, value, ~0ull, (union doca_data){.ptr = s}, &task);
    if (r == DOCA_SUCCESS) {
        r = doca_task_submit(doca_sync_event_task_wait_neq_as_doca_task(task));
        if (r != DOCA_SUCCESS)
            doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    }
    if (r != DOCA_SUCCESS) {
        DOCA_LOG_ERR("worker %d slot %u: host copy wait not submitted: %s", s->objs->worker_idx, s->idx,
                     doca_error_get_name(r));
        return;
    }
    s->waiting = true;
}

/* The host set the slot's event: the bytes past what was delivered are in
 * the staging. A value of an earlier flow of the slot (another tag) is not. */
static void wait_done(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd)
{
    struct hf_slot *s = ud.ptr;
    struct dmesh_host_fwd_worker *w = s->objs->hf;
    uint64_t v = *slot_word(w, s->idx, 0);
    struct dmesh_conn *conn = s->conn;

    (void)cd;
    doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    s->waiting = false;
    if (conn != NULL && (uint16_t)(v >> 48) == s->tag) {
        uint32_t bytes = (uint32_t)v - s->bytes;
        uint16_t posts = (uint16_t)((uint16_t)(v >> 32) - s->posts);
        uint32_t pos = s->bytes % BUFFER_SIZE;

        s->wakes++;
        while (bytes != 0) {
            uint32_t n = bytes < BUFFER_SIZE - pos ? bytes : BUFFER_SIZE - pos;

            dmesh_doca_conn_received(conn, pos, n, 1);
            pos = (pos + n) % BUFFER_SIZE;
            bytes -= n;
            s->bytes += n;
        }
        s->posts += posts;
        conn->mux_received += posts;
    } else if (v != 0) {
        s->stale++;
    }
    slot_wait(s, v);
}

static void wait_failed(struct doca_sync_event_task_wait_neq *task, union doca_data ud, union doca_data cd)
{
    struct hf_slot *s = ud.ptr;

    (void)cd;
    doca_task_free(doca_sync_event_task_wait_neq_as_doca_task(task));
    s->waiting = false;
    DOCA_LOG_ERR("worker %d slot %u: host copy wait failed", s->objs->worker_idx, s->idx);
}

doca_error_t dmesh_host_fwd_init(struct objects *objs)
{
    struct dmesh_host_fwd_worker *w;
    const char *step = "";
    doca_error_t r;

    if (objs->hf != NULL)
        return DOCA_SUCCESS;
    w = calloc(1, sizeof(*w));
    if (w == NULL)
        return DOCA_ERROR_NO_MEMORY;
#define HF_TRY(call, name) do { step = name; if ((r = (call)) != DOCA_SUCCESS) goto fail; } while (0)
    HF_TRY(alloc_buffer_and_set_mmap(&w->aux_mmap, objs->dev, (void **)&w->aux,
                                     (size_t)DMESH_MAX_CONNECTIONS * HF_AUX_SLOT, DOCA_ACCESS_FLAG_PCI_READ_WRITE),
           "aux memory");
    memset(w->aux, 0, (size_t)DMESH_MAX_CONNECTIONS * HF_AUX_SLOT);
    HF_TRY(doca_mmap_export_pci(w->aux_mmap, objs->dev, &w->aux_desc, &w->aux_desc_len), "aux export");
    HF_TRY(doca_mmap_export_pci(objs->fwd_pool_mmap, objs->dev, &w->pool_desc, &w->pool_desc_len), "staging export");
    objs->hf = w;
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; i++) {
        struct hf_slot *s = &w->s[i];
        struct doca_ctx *ctx;

        s->objs = objs;
        s->idx = i;
        HF_TRY(doca_sync_event_create(&s->se), "event create");
        HF_TRY(doca_sync_event_add_publisher_location_remote_pci(s->se), "event publisher");
        HF_TRY(doca_sync_event_add_subscriber_location_cpu(s->se, objs->dev), "event subscriber");
        HF_TRY(doca_sync_event_set_addr(s->se, (uint64_t *)(uintptr_t)slot_word(w, i, 0)), "event word");
        ctx = doca_sync_event_as_ctx(s->se);
        HF_TRY(doca_pe_connect_ctx(objs->consumer_pe, ctx), "event PE");
        HF_TRY(doca_sync_event_task_wait_neq_set_conf(s->se, wait_done, wait_failed, 2), "event wait");
        HF_TRY(doca_ctx_start(ctx), "event start");
        HF_TRY(doca_sync_event_export_to_remote_pci(s->se, objs->dev, &s->se_desc, &s->se_desc_len), "event export");
        slot_wait(s, 0);
    }
#undef HF_TRY
    DOCA_LOG_INFO("Host copies: worker %d waits on %u slot events (staging export %zu B, event export %zu B)",
                  objs->worker_idx, DMESH_MAX_CONNECTIONS, w->pool_desc_len, w->s[0].se_desc_len);
    return DOCA_SUCCESS;
fail:
    DOCA_LOG_ERR("worker %d: host copies: %s failed: %s", objs->worker_idx, step, doca_error_get_name(r));
    return r;                      /* left allocated: the worker fails its start */
}

doca_error_t dmesh_host_fwd_add(struct dmesh_conn *conn)
{
    struct dmesh_host_fwd_worker *w = conn->objs->hf;
    struct hf_slot *s;
    unsigned i = (unsigned)(conn - conn->objs->conns);

    if (w == NULL || conn->mux)
        return DOCA_ERROR_BAD_STATE;
    s = &w->s[i];
    s->tag++;
    if (s->tag == 0)
        s->tag = 1;
    s->bytes = 0;
    s->posts = 0;
    s->conn = conn;
    *slot_word(w, i, 1) = 0;
    conn->mux = true;
    conn->mux_close_sent = false;
    conn->mux_pod = NULL;
    conn->mux_error = 0;
    conn->mux_received = 0;
    conn->rx_consumed_pos_published = 0;
    free(conn->pending_tails);
    conn->pending_tails = NULL;
    DOCA_LOG_INFO("Flow slot %u (flow %u): host -> DPU by the host (tag %u)", i, conn->flow_id, s->tag);
    return DOCA_SUCCESS;
}

size_t dmesh_host_fwd_ready(struct dmesh_conn *conn, uint8_t *out, size_t cap)
{
    struct dmesh_host_fwd_worker *w = conn->objs->hf;
    unsigned i = (unsigned)(conn - conn->objs->conns);
    struct hf_slot *s;
    struct dmesh_host_fwd_ready *m = (struct dmesh_host_fwd_ready *)out;
    size_t len;

    if (w == NULL)
        return 0;
    s = &w->s[i];
    len = sizeof(*m) + w->pool_desc_len + w->aux_desc_len + s->se_desc_len;
    if (len > cap) {
        DOCA_LOG_ERR("flow %u: host copy READY of %zu B exceeds %zu B", conn->flow_id, len, cap);
        return 0;
    }
    memset(m, 0, sizeof(*m));
    m->magic = DMESH_HOST_FWD_MAGIC;
    m->tag = s->tag;
    m->staging_addr = (uint64_t)(uintptr_t)conn->dma_buffer;
    m->release_addr = (uint64_t)(uintptr_t)slot_word(w, i, 1);
    m->staging_len = BUFFER_SIZE;
    m->pool_desc_len = (uint32_t)w->pool_desc_len;
    m->aux_desc_len = (uint32_t)w->aux_desc_len;
    m->se_desc_len = (uint32_t)s->se_desc_len;
    memcpy(m->descs, w->pool_desc, w->pool_desc_len);
    memcpy(m->descs + w->pool_desc_len, w->aux_desc, w->aux_desc_len);
    memcpy(m->descs + w->pool_desc_len + w->aux_desc_len, s->se_desc, s->se_desc_len);
    return len;
}

doca_error_t dmesh_host_fwd_del_step(struct dmesh_conn *conn)
{
    struct dmesh_host_fwd_worker *w = conn->objs->hf;
    struct hf_slot *s;

    if (!conn->mux || w == NULL)
        return DOCA_SUCCESS;
    s = &w->s[conn - conn->objs->conns];
    if (s->conn == conn) {
        DOCA_LOG_INFO("flow %u: host copies delivered %u posts in %lu wakes (stale %lu)", conn->flow_id,
                      (unsigned)s->posts, (unsigned long)s->wakes, (unsigned long)s->stale);
        s->conn = NULL;            /* a late value carries this flow's tag: ignored */
        s->wakes = s->stale = 0;
    }
    conn->mux_close_sent = true;
    return DOCA_SUCCESS;
}

void dmesh_host_fwd_release(struct dmesh_conn *conn)
{
    struct dmesh_host_fwd_worker *w = conn->objs->hf;

    if (w != NULL && w->s[conn - conn->objs->conns].conn == conn)
        w->s[conn - conn->objs->conns].conn = NULL;
    conn->mux = conn->mux_close_sent = false;
    conn->mux_error = 0;
}

/* The host reads this word when its next copy would not fit. */
doca_error_t dmesh_host_fwd_rx_consumed(struct dmesh_conn *conn, uint32_t pos)
{
    struct dmesh_host_fwd_worker *w = conn->objs->hf;

    if (!conn->mux || conn->mux_close_sent || w == NULL)
        return DOCA_SUCCESS;
    __atomic_store_n(slot_word(w, (unsigned)(conn - conn->objs->conns), 1), (uint64_t)pos, __ATOMIC_RELEASE);
    return DOCA_SUCCESS;
}

#endif /* DOCA_ARCH_DPU */
