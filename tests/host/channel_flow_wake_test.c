/* Flow wake against a fake SDK: every flow id's PE and sync event over the
 * id's word of the session page, started with the session, all or none;
 * a wait task armed on the word's current value and completed once the word
 * changes; and the stop, which reads the PE's events and destroys the sync
 * event before its PE. */
#include <assert.h>
#include <stdio.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include "src/transport/host/channel.c"

#define SLOTS_N DMESH_MAX_FLOWS

struct fake_se;
struct fake_pe {
    int fd, requests;
    struct fake_se *se;
};
struct fake_wait {
    struct fake_se *se;
    uint64_t value;
    union doca_data data;
    int submitted;
};
struct fake_se {
    struct fake_pe *pe;
    enum doca_ctx_states state;
    uint64_t *addr;
    int destroyed, stuck, remote_pub, cpu_sub;
    uint64_t stopped_ms;
    doca_sync_event_task_wait_neq_completion_cb_t done, failed;
    struct fake_wait *pending;
};

static struct fake_se events[2 * SLOTS_N];
static unsigned nevents, live_pes, live_events, waits_alloc, waits_freed;
static unsigned fail_start_at; /* 1-based sync event whose start fails, 0: none */
static uint64_t stop_ms;       /* how long a stop takes */
static int faults;

doca_error_t doca_pe_create(struct doca_pe **pe)
{
    struct fake_pe *p = calloc(1, sizeof(*p));
    p->fd = eventfd(0, EFD_NONBLOCK);
    ++live_pes;
    *pe = (struct doca_pe *)p;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_set_event_mode(struct doca_pe *pe, enum doca_pe_event_mode mode)
{
    (void)pe;
    assert(mode == DOCA_PE_EVENT_MODE_PROGRESS_ALL);
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_destroy(struct doca_pe *pe)
{
    struct fake_pe *p = (struct fake_pe *)pe;
    if (p->se != NULL && !p->se->destroyed)
        ++faults; /* its sync event goes first */
    close(p->fd);
    free(p);
    --live_pes;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_get_notification_handle(const struct doca_pe *pe,
                                             doca_notification_handle_t *handle)
{
    *handle = ((const struct fake_pe *)pe)->fd;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_request_notification(struct doca_pe *pe)
{
    ++((struct fake_pe *)pe)->requests;
    return DOCA_SUCCESS;
}
doca_error_t doca_pe_clear_notification(struct doca_pe *pe, doca_notification_handle_t handle)
{
    (void)pe;
    (void)handle;
    return DOCA_SUCCESS;
}

/* The sync event starts, completes a wait whose word changed, and on a stop
 * flushes its wait and goes idle (unless stuck), all on its own PE. */
uint8_t doca_pe_progress(struct doca_pe *pe)
{
    struct fake_se *se = ((struct fake_pe *)pe)->se;
    if (se == NULL || se->destroyed)
        return 0;
    if (se->state == DOCA_CTX_STATE_STARTING) {
        se->state = DOCA_CTX_STATE_RUNNING;
        return 1;
    }
    struct fake_wait *w = se->pending;
    if (se->state == DOCA_CTX_STATE_STOPPING) {
        if (w != NULL) {
            se->pending = NULL;
            se->failed((struct doca_sync_event_task_wait_neq *)w, w->data,
                       (union doca_data){0});
            return 1;
        }
        if (!se->stuck && dmesh_monotonic_ms() - se->stopped_ms >= stop_ms)
            se->state = DOCA_CTX_STATE_IDLE;
        return 0;
    }
    if (se->state == DOCA_CTX_STATE_RUNNING && w != NULL && *se->addr != w->value) {
        se->pending = NULL;
        se->done((struct doca_sync_event_task_wait_neq *)w, w->data, (union doca_data){0});
        return 1;
    }
    return 0;
}

doca_error_t doca_sync_event_create(struct doca_sync_event **event)
{
    assert(nevents < 2 * SLOTS_N);
    struct fake_se *se = &events[nevents++];
    memset(se, 0, sizeof(*se));
    se->state = DOCA_CTX_STATE_IDLE;
    ++live_events;
    *event = (struct doca_sync_event *)se;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_add_publisher_location_remote_pci(struct doca_sync_event *event)
{
    ((struct fake_se *)event)->remote_pub = 1;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_add_subscriber_location_cpu(struct doca_sync_event *event,
                                                         struct doca_dev *dev)
{
    (void)dev;
    ((struct fake_se *)event)->cpu_sub = 1;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_set_addr(struct doca_sync_event *event, uint64_t *addr)
{
    ((struct fake_se *)event)->addr = addr;
    return DOCA_SUCCESS;
}
struct doca_ctx *doca_sync_event_as_ctx(struct doca_sync_event *event)
{
    return (struct doca_ctx *)event;
}
doca_error_t doca_pe_connect_ctx(struct doca_pe *pe, struct doca_ctx *ctx)
{
    struct fake_se *se = (struct fake_se *)ctx;
    se->pe = (struct fake_pe *)pe;
    se->pe->se = se;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_task_wait_neq_set_conf(
    struct doca_sync_event *event, doca_sync_event_task_wait_neq_completion_cb_t completion_cb,
    doca_sync_event_task_wait_neq_completion_cb_t error_cb, uint32_t num_tasks)
{
    struct fake_se *se = (struct fake_se *)event;
    assert(num_tasks >= 1);
    se->done = completion_cb;
    se->failed = error_cb;
    return DOCA_SUCCESS;
}
doca_error_t doca_ctx_start(struct doca_ctx *ctx)
{
    struct fake_se *se = (struct fake_se *)ctx;
    if (fail_start_at && (unsigned)(se - events) + 1 == fail_start_at)
        return DOCA_ERROR_NO_MEMORY;
    assert(se->state == DOCA_CTX_STATE_IDLE && se->pe && se->addr && se->remote_pub &&
           se->cpu_sub);
    se->state = DOCA_CTX_STATE_STARTING;
    return DOCA_ERROR_IN_PROGRESS;
}
doca_error_t doca_ctx_stop(struct doca_ctx *ctx)
{
    struct fake_se *se = (struct fake_se *)ctx;
    if (se->state != DOCA_CTX_STATE_IDLE)
        se->state = DOCA_CTX_STATE_STOPPING;
    se->stopped_ms = dmesh_monotonic_ms();
    return DOCA_ERROR_IN_PROGRESS;
}
doca_error_t doca_ctx_get_state(const struct doca_ctx *ctx, enum doca_ctx_states *state)
{
    *state = ((const struct fake_se *)ctx)->state;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_destroy(struct doca_sync_event *event)
{
    struct fake_se *se = (struct fake_se *)event;
    if (se->state != DOCA_CTX_STATE_IDLE || se->pending != NULL)
        ++faults;
    se->destroyed = 1;
    --live_events;
    return DOCA_SUCCESS;
}
doca_error_t doca_sync_event_task_wait_neq_alloc_init(
    struct doca_sync_event *event, uint64_t wait_val, uint64_t mask, union doca_data user_data,
    struct doca_sync_event_task_wait_neq **task)
{
    struct fake_wait *w = calloc(1, sizeof(*w));
    assert(mask == ~0ull && ((struct fake_se *)event)->state == DOCA_CTX_STATE_RUNNING);
    w->se = (struct fake_se *)event;
    w->value = wait_val;
    w->data = user_data;
    ++waits_alloc;
    *task = (struct doca_sync_event_task_wait_neq *)w;
    return DOCA_SUCCESS;
}
struct doca_task *doca_sync_event_task_wait_neq_as_doca_task(
    struct doca_sync_event_task_wait_neq *task)
{
    return (struct doca_task *)task;
}
doca_error_t doca_task_submit(struct doca_task *task)
{
    struct fake_wait *w = (struct fake_wait *)task;
    assert(!w->submitted && w->se->pending == NULL);
    w->submitted = 1;
    w->se->pending = w;
    return DOCA_SUCCESS;
}
void doca_task_free(struct doca_task *task)
{
    free(task);
    ++waits_freed;
}

static uint64_t session_page[DMESH_SESSION_PAGE_BYTES / 8];

static struct channel *new_channel(void)
{
    struct channel *channel = allocate_channel();
    assert(channel);
    memset(session_page, 0, sizeof(session_page));
    channel->session_page.base = session_page;
    nevents = 0;
    return channel;
}

int main(void)
{
    /* Every id's wake runs over its own word of the session page. */
    struct channel *channel = new_channel();
    assert(start_wakes(channel) == 0);
    assert(live_pes == SLOTS_N && live_events == SLOTS_N);
    for (uint32_t id = 1; id <= SLOTS_N; ++id) {
        struct flow_wake *wake = &flow_of(channel, id)->wake;
        struct fake_se *se = (struct fake_se *)wake->event;
        assert(se->state == DOCA_CTX_STATE_RUNNING);
        assert((uint8_t *)se->addr == (uint8_t *)session_page + DMESH_WAKE_WORD_OFFSET(id));
        assert(channel_flow_fd(channel, id) == ((struct fake_pe *)wake->engine)->fd);
    }

    /* One wait task at a time, on the word's value when armed; every arm
     * requests the engine's notification. */
    struct flow_wake *wake = &flow_of(channel, 3)->wake;
    struct fake_se *se = (struct fake_se *)wake->event;
    struct fake_pe *pe = (struct fake_pe *)wake->engine;
    assert(channel_flow_arm(channel, 3) == 0 && wake->is_waiting && se->pending->value == 0);
    assert(channel_flow_arm(channel, 3) == 0 && waits_alloc == 1 && pe->requests == 2);
    channel_flow_progress(channel, 3);
    assert(wake->is_waiting && waits_freed == 0); /* the word did not change */
    *se->addr = (UINT64_C(2) << 48) | 1;          /* the DPA published a batch */
    channel_flow_progress(channel, 3);
    assert(!wake->is_waiting && waits_freed == 1);
    assert(channel_flow_arm(channel, 3) == 0 &&
           se->pending->value == ((UINT64_C(2) << 48) | 1));
    assert(waits_alloc == 2 && pe->requests == 3);

    /* The stop flushes the pending wait and destroys each sync event before
     * its engine, however many calls the SDK's milliseconds take. */
    stop_ms = 5;
    assert(stop_wakes(channel) == 0);
    stop_ms = 0;
    assert(live_pes == 0 && live_events == 0 && waits_freed == waits_alloc && faults == 0);
    free(channel);

    /* An id whose sync event cannot start fails the session, and the stop
     * leaves no wake behind. */
    channel = new_channel();
    fail_start_at = 5;
    errno = 0;
    assert(start_wakes(channel) == -1 && errno == ENOMEM);
    assert(stop_wakes(channel) == 0);
    assert(live_pes == 0 && live_events == 0 && faults == 0);
    fail_start_at = 0;
    free(channel);

    /* A sync event that does not stop is retained with its engine, and the
     * stop can be tried again. */
    channel = new_channel();
    assert(start_wakes(channel) == 0);
    se = (struct fake_se *)flow_of(channel, 7)->wake.event;
    se->stuck = 1;
    assert(stop_wakes(channel) == -1);
    assert(flow_of(channel, 7)->wake.event != NULL && live_pes == 1 && live_events == 1 &&
           faults == 0);
    se->stuck = 0;
    assert(stop_wakes(channel) == 0);
    assert(live_pes == 0 && live_events == 0 && faults == 0);
    free(channel);

    puts("channel flow wake: every id's sync event over its word, one wait at a time, all or "
         "the session fails, retained when it does not stop: PASS");
    return 0;
}
