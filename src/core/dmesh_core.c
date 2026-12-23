/*
 * The public API: channels and QPs over the channel's flows (flow.h) and send
 * memory (send_stream.h).
 *
 * No thread runs in the background. A QP's poller (dmesh_poll_qp) drains the
 * QP's flow. The channel's poller (dmesh_accept) does the session's work and
 * drains the flows no QP has: server flows whose stream has not come yet, and
 * closing flows. Every fd is armed only when its poller is about to sleep.
 */
#include "dmesh_core.h"

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

#include "flow.h"
#include "send_stream.h"
#include "service_resolve.h"
#include "session_protocol.h"

/* How soon a sleeping poller looks again for what raises no fd, and how late it
 * looks in any case, should a wake ever be missed. */
#define REPOLL_NS   100000ull
#define BACKSTOP_NS 200000000ull

#define DRAIN_BATCH 16  /* events taken from a flow at once */
#define DRAIN_LIMIT 256 /* ... and in one pass */

/* How long a graceful close waits for the DPU to copy what was sent. */
#define CLOSE_DEADLINE_NS  5000000000ull
#define CLOSE_MIN_PAUSE_NS 1000l
#define CLOSE_MAX_PAUSE_NS 50000l

/* A power of two. The DPU has at most DMESH_WINDOW_BATCHES batches out, and one
 * end of stream follows them. */
#define INBOX_SIZE 256u
_Static_assert(INBOX_SIZE > DMESH_WINDOW_BATCHES, "an inbox never overflows");

enum connection_state {
    CONNECTION_FREE = 0,
    CONNECTION_WAITING, /* a server flow's stream, until dmesh_accept takes it */
    CONNECTION_OPEN,    /* the application has its QP */
    CONNECTION_CLOSING  /* the QP is gone, the flow not yet closed */
};

/* Whether a sender that found no space has to be told when there is some. */
enum space_wait {
    SPACE_NOT_AWAITED = 0,
    SPACE_AWAITED,
    SPACE_FREED /* DMESH_EVENT_TX_READY is due */
};

struct fragment {
    int32_t token;
    uint32_t bytes; /* 0 = end of stream */
};

/* The state of a flow id's connection. The groups are on cache lines of their
 * own since different threads write them. */
struct dmesh_connection {
    struct dmesh_context *context;
    uint32_t flow_id;
    _Atomic enum connection_state state;
    int epoll_fd; /* the QP's readiness fd over the next two and the flow's; -1 = none */
    int event_fd; /* other threads write it to wake the poller */
    int timer_fd; /* the backstop, or an earlier look */
    atomic_bool has_waiter; /* the application asked for the fd */

    dmesh_qp_t qp __attribute__((aligned(64)));
    struct send_stream stream; /* the sender's */

    /* The sender's wait for space, ended by the thread that frees some. */
    _Atomic enum space_wait space_wait __attribute__((aligned(64)));
    _Atomic uint64_t awaited_freed; /* where stream.freed ends the wait */
    _Atomic int error;              /* the errno of a broken flow; sticky */

    /* The poller's. */
    atomic_bool is_draining __attribute__((aligned(64)));
    atomic_bool is_asleep; /* armed and not polled since */
    atomic_bool has_request;
    bool has_reported_error;
    bool is_repolling;          /* timer_fd fires after REPOLL_NS */
    _Atomic uint32_t inbox_end; /* received and not yet polled: [inbox_start, inbox_end) */
    _Atomic uint32_t inbox_start;
    char prepare_target[sizeof(((dmesh_scale_t *)0)->target)]; /* a PREPARE event's buf */
    dmesh_scale_t scale;                                       /* a SCALE event's buf */
    struct fragment inbox[INBOX_SIZE];
};

struct dmesh_context {
    dmesh_channel_t channel;
    struct dmesh_flows *flows;
    const uint8_t *receive_memory;
    bool exits_on_loss;
    _Atomic int error; /* the errno of the failed session; sticky */
    /* The channel's readiness fd: over the session's fd, listen_timer_fd and
     * the fds of the flows that no QP has. */
    int listen_epoll_fd;
    int listen_timer_fd;
    /* The streams that wait for dmesh_accept: only its thread uses these. */
    uint32_t accept_start;
    uint32_t accept_end;
    uint32_t accept_queue[DMESH_MAX_FLOWS];

    pthread_mutex_t wake_lock; /* a QP's fds, against wakes for it from other QPs' threads */
    struct send_pool pool;
    _Atomic uint32_t waiting_senders; /* connections with SPACE_AWAITED */
    _Atomic uint32_t block_waiters;   /* those among them that need a block: bit (id - 1) */
    _Atomic uint32_t next_block_waiter;

    struct dmesh_connection connections[DMESH_MAX_FLOWS];
};

static int fail(int error)
{
    errno = error;
    return -1;
}

static uint64_t monotonic_ns(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000000000ull + (uint64_t)now.tv_nsec;
}

static uint32_t flow_bit(uint32_t flow_id)
{
    return UINT32_C(1) << (flow_id - 1);
}

static bool has_qp(const struct dmesh_connection *connection)
{
    return atomic_load_explicit(&connection->state, memory_order_acquire) == CONNECTION_OPEN;
}

/* ---- Waking ---- */

/* Makes the QP's fd readable, for a caller on whose watch the QP cannot be
 * destroyed. */
static void wake(struct dmesh_connection *connection)
{
    uint64_t one = 1;

    if (atomic_load(&connection->has_waiter))
        (void)!write(connection->event_fd, &one, sizeof(one));
}

/* The same from a thread that has nothing to do with the QP. */
static void wake_other(struct dmesh_connection *connection)
{
    pthread_mutex_lock(&connection->context->wake_lock);
    wake(connection);
    pthread_mutex_unlock(&connection->context->wake_lock);
}

static void wake_all(struct dmesh_context *context)
{
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        wake_other(&context->connections[i]);
}

/* A failed session never recovers: no connection can work or open any more, and
 * a server would wait forever. So the process ends and its supervisor starts it
 * again on a new session, or, when it asked to stay, every poller learns of it. */
static void check_session(struct dmesh_context *context)
{
    int error = dmesh_flows_error(context->flows);
    int none = 0;

    if (error == 0 || !atomic_compare_exchange_strong(&context->error, &none, error))
        return;
    if (context->exits_on_loss) {
        fprintf(stderr,
                "dpumesh: transport lost (%s); exiting for a restart "
                "(DPUMESH_EXIT_ON_LOSS=0 keeps the process)\n",
                strerror(error));
        _exit(DMESH_EXIT_LOST);
    }
    fprintf(stderr, "dpumesh: transport lost (%s)\n", strerror(error));
    wake_all(context);
}

/* ---- Waiting for send space ---- */

/* A sender that waits raises its flag first and then looks for space once more,
 * and whoever frees space frees it first and then looks for the flag. All of it
 * is sequentially consistent, so one of the two sees the other. */

static void leave_waiters(struct dmesh_connection *connection)
{
    atomic_fetch_sub(&connection->context->waiting_senders, 1);
    atomic_fetch_and(&connection->context->block_waiters, ~flow_bit(connection->flow_id));
}

static void cancel_space_wait(struct dmesh_connection *connection)
{
    /* Only this thread, the sender, starts a wait. */
    if (atomic_load_explicit(&connection->space_wait, memory_order_relaxed) ==
        SPACE_NOT_AWAITED)
        return;
    if (atomic_exchange(&connection->space_wait, SPACE_NOT_AWAITED) == SPACE_AWAITED)
        leave_waiters(connection);
}

/* Returns whether the sender waited: then its poller has to run. */
static bool end_space_wait(struct dmesh_connection *connection)
{
    enum space_wait awaited = SPACE_AWAITED;

    if (!atomic_compare_exchange_strong(&connection->space_wait, &awaited, SPACE_FREED))
        return false;
    leave_waiters(connection);
    return true;
}

static bool is_awaited_space_freed(struct dmesh_connection *connection)
{
    return atomic_load(&connection->stream.freed) >= atomic_load(&connection->awaited_freed);
}

static void wait_for_space(struct dmesh_connection *connection,
                           const struct send_shortage *shortage)
{
    struct dmesh_context *context = connection->context;

    cancel_space_wait(connection);
    atomic_store(&connection->awaited_freed, shortage->freed);
    atomic_fetch_add(&context->waiting_senders, 1);
    atomic_store(&connection->space_wait, SPACE_AWAITED);
    if (shortage->is_pool_empty)
        atomic_fetch_or(&context->block_waiters, flow_bit(connection->flow_id));

    if (is_awaited_space_freed(connection) ||
        (shortage->is_pool_empty && !send_pool_is_empty(&context->pool))) {
        if (end_space_wait(connection))
            wake(connection);
        return;
    }
    /* A poller that sleeps does not see what the DPU copies: nothing raises its
     * fd for that. It sleeps on only while no sender waits (arm). */
    if (shortage->is_pool_empty)
        wake_all(context);
    else if (atomic_load(&connection->is_asleep))
        wake(connection);
}

/* A block that came back to the pool is for one of the waiting senders, each in
 * its turn. */
static void wake_block_waiter(void *owner)
{
    struct dmesh_context *context = owner;
    uint32_t waiters;

    while ((waiters = atomic_load(&context->block_waiters)) != 0) {
        uint32_t next = atomic_fetch_add(&context->next_block_waiter, 1) % DMESH_MAX_FLOWS;
        while ((waiters & (UINT32_C(1) << next)) == 0)
            next = (next + 1) % DMESH_MAX_FLOWS;
        /* Whoever clears the bit has the turn. The wait can be over even so,
         * when its sender canceled it. */
        uint32_t bit = UINT32_C(1) << next;
        if ((atomic_fetch_and(&context->block_waiters, ~bit) & bit) != 0 &&
            end_space_wait(&context->connections[next])) {
            wake_other(&context->connections[next]);
            return;
        }
    }
}

/* ---- Receiving ---- */

static void push_fragment(struct dmesh_connection *connection, int32_t token, uint32_t bytes)
{
    uint32_t end = atomic_load_explicit(&connection->inbox_end, memory_order_relaxed);

    connection->inbox[end % INBOX_SIZE] = (struct fragment){token, bytes};
    atomic_store_explicit(&connection->inbox_end, end + 1, memory_order_release);
}

static bool pop_fragment(struct dmesh_connection *connection, struct fragment *fragment)
{
    uint32_t start = atomic_load_explicit(&connection->inbox_start, memory_order_relaxed);

    if (start == atomic_load_explicit(&connection->inbox_end, memory_order_acquire))
        return false;
    *fragment = connection->inbox[start % INBOX_SIZE];
    atomic_store_explicit(&connection->inbox_start, start + 1, memory_order_relaxed);
    return true;
}

/* Starts a flow id's next connection. */
static void reset_connection(struct dmesh_connection *connection)
{
    atomic_store(&connection->space_wait, SPACE_NOT_AWAITED);
    atomic_store(&connection->error, 0);
    atomic_store(&connection->is_asleep, false);
    atomic_store(&connection->has_request, false);
    connection->has_reported_error = false;
    connection->is_repolling = false;
    atomic_store(&connection->inbox_start, 0);
    atomic_store(&connection->inbox_end, 0);
}

static void receive(struct dmesh_connection *connection, int32_t token, uint32_t bytes)
{
    struct dmesh_context *context = connection->context;

    switch (atomic_load_explicit(&connection->state, memory_order_acquire)) {
    case CONNECTION_CLOSING:
        dmesh_flow_release(context->flows, token);
        return;
    case CONNECTION_FREE: /* a server flow gets its stream */
        reset_connection(connection);
        atomic_store(&connection->state, CONNECTION_WAITING);
        context->accept_queue[context->accept_end++ % DMESH_MAX_FLOWS] = connection->flow_id;
        break;
    default:
        break;
    }
    push_fragment(connection, token, bytes);
}

static void handle_event(struct dmesh_connection *connection,
                         const struct dmesh_flow_event *event)
{
    int none = 0;

    switch (event->type) {
    case DMESH_FLOW_RECEIVED:
        receive(connection, event->received.token, event->received.bytes);
        break;
    case DMESH_FLOW_SENT:
        send_stream_units_freed(&connection->stream, event->sent.sends, event->sent.end);
        if (atomic_load(&connection->space_wait) == SPACE_AWAITED &&
            is_awaited_space_freed(connection))
            (void)end_space_wait(connection);
        break;
    case DMESH_FLOW_FAILED:
        atomic_compare_exchange_strong(&connection->error, &none, event->error);
        break;
    case DMESH_FLOW_REQUESTED:
        atomic_store(&connection->has_request, true);
        break;
    case DMESH_FLOW_CLOSED:
        break;
    }
}

/* The DPU uses nothing of the flow any more. */
static void free_connection(struct dmesh_connection *connection)
{
    struct dmesh_context *context = connection->context;

    send_stream_return_blocks(&context->pool, &connection->stream);
    atomic_store(&connection->state, CONNECTION_FREE);
    dmesh_flow_free(context->flows, connection->flow_id);
}

/* Takes the flow's events and returns whether there were any. A second thread
 * that comes meanwhile, the poller while a sender waits in dmesh_send_fin or the
 * reverse, leaves them to the first. */
static bool drain(struct dmesh_connection *connection)
{
    struct dmesh_flow_event events[DRAIN_BATCH];
    bool is_closed = false;
    int drained = 0;
    int count;

    if (atomic_exchange_explicit(&connection->is_draining, true, memory_order_acquire))
        return false;
    while (!is_closed && drained < DRAIN_LIMIT &&
           (count = dmesh_flow_poll(connection->context->flows, connection->flow_id, events,
                                    DRAIN_BATCH)) > 0) {
        for (int i = 0; i < count; ++i)
            handle_event(connection, &events[i]);
        is_closed = events[count - 1].type == DMESH_FLOW_CLOSED;
        drained += count;
    }
    atomic_store_explicit(&connection->is_draining, false, memory_order_release);
    if (is_closed)
        free_connection(connection); /* last: another thread can use the flow id at once */
    return drained > 0;
}

/* ---- Readiness fds ---- */

static bool watch(int epoll_fd, int fd, uint32_t tag)
{
    struct epoll_event event = {.events = EPOLLIN, .data.u32 = tag};

    return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event) == 0;
}

static void set_timer(int timer_fd, uint64_t first_ns, uint64_t interval_ns)
{
    struct itimerspec times = {
        .it_value = {(time_t)(first_ns / 1000000000), (long)(first_ns % 1000000000)},
        .it_interval = {(time_t)(interval_ns / 1000000000), (long)(interval_ns % 1000000000)},
    };

    (void)timerfd_settime(timer_fd, 0, &times, NULL);
}

static void clear_fd(int fd)
{
    uint64_t count;

    (void)!read(fd, &count, sizeof(count));
}

/* Tags of the fds in an epoll set. Flows have their ids. */
enum { TAG_EVENT = DMESH_MAX_FLOWS + 1, TAG_TIMER, TAG_SESSION };

static void close_fds(struct dmesh_connection *connection)
{
    pthread_mutex_lock(&connection->context->wake_lock);
    atomic_store(&connection->has_waiter, false);
    close(connection->epoll_fd);
    close(connection->event_fd);
    close(connection->timer_fd);
    connection->epoll_fd = -1;
    pthread_mutex_unlock(&connection->context->wake_lock);
}

/* Moves the flow's fd from the channel's epoll set to one of the QP's own. A QP
 * without fds, when the process has no more, can be polled all the same. */
static void open_fds(struct dmesh_connection *connection)
{
    struct dmesh_context *context = connection->context;
    int flow_fd = dmesh_flow_fd(context->flows, connection->flow_id);

    (void)epoll_ctl(context->listen_epoll_fd, EPOLL_CTL_DEL, flow_fd, NULL);
    connection->event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    connection->timer_fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    connection->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (!watch(connection->epoll_fd, connection->event_fd, TAG_EVENT) ||
        !watch(connection->epoll_fd, connection->timer_fd, TAG_TIMER) ||
        !watch(connection->epoll_fd, flow_fd, connection->flow_id))
        close_fds(connection);
}

/* Settles what made the QP's fd readable. Returns whether the flow's fd did,
 * which the next arm settles. */
static bool settle_fds(struct dmesh_connection *connection)
{
    struct epoll_event events[3];
    int count = epoll_wait(connection->epoll_fd, events, 3, 0);
    bool was_raised = false;

    for (int i = 0; i < count; ++i) {
        if (events[i].data.u32 == TAG_EVENT)
            clear_fd(connection->event_fd);
        else if (events[i].data.u32 == TAG_TIMER)
            clear_fd(connection->timer_fd);
        else
            was_raised = true;
    }
    return was_raised;
}

/* Prepares the poller's sleep on the QP's fd. The poller has to drain once more
 * after it: what came before the arm raises nothing. */
static void arm(struct dmesh_connection *connection)
{
    struct dmesh_context *context = connection->context;

    if (!atomic_load_explicit(&connection->has_waiter, memory_order_acquire))
        return;
    if (atomic_load(&context->error) != 0) {
        wake(connection); /* nothing else will: the caller comes back for the error */
        return;
    }
    bool was_raised = settle_fds(connection);
    /* Before the look at waiting_senders. A sender counts itself there before it
     * looks at is_asleep, so one of the two sees the other. */
    atomic_store(&connection->is_asleep, true);
    bool is_copying = dmesh_flow_arm(context->flows, connection->flow_id, was_raised);
    if (is_copying && atomic_load(&context->waiting_senders) > 0) {
        /* Nothing raises an fd when the DPU has copied sent bytes, and a sender
         * waits for their space. */
        atomic_store_explicit(&connection->is_asleep, false, memory_order_relaxed);
        set_timer(connection->timer_fd, REPOLL_NS, BACKSTOP_NS);
        connection->is_repolling = true;
    } else if (connection->is_repolling) {
        set_timer(connection->timer_fd, BACKSTOP_NS, BACKSTOP_NS);
        connection->is_repolling = false;
    }
}

/* The fd starts readable, so that a caller who sleeps first still polls once. */
int dmesh_qp_fd(dmesh_qp_t *qp)
{
    if (qp == NULL || qp->eq == NULL)
        return fail(EINVAL);
    struct dmesh_connection *connection = qp->eq;
    if (connection->epoll_fd < 0)
        return -1;
    if (!atomic_exchange(&connection->has_waiter, true))
        set_timer(connection->timer_fd, BACKSTOP_NS, BACKSTOP_NS);
    wake(connection);
    return connection->epoll_fd;
}

/* ---- Polling a QP ---- */

static dmesh_event_t plain_event(struct dmesh_connection *connection, dmesh_event_type_t type)
{
    return (dmesh_event_t){.qp = &connection->qp, .type = type, ._rx_token = -1};
}

/* The caller takes the event once. A retry that found space meanwhile has
 * canceled the wait, and with it the event. */
static bool take_freed_space(struct dmesh_connection *connection)
{
    enum space_wait freed = SPACE_FREED;

    return atomic_load_explicit(&connection->space_wait, memory_order_relaxed) == SPACE_FREED &&
           atomic_compare_exchange_strong(&connection->space_wait, &freed, SPACE_NOT_AWAITED);
}

static int take_requests(struct dmesh_connection *connection, dmesh_event_t *events,
                         int max_events)
{
    struct dmesh_flow_request request;
    int count = 0;

    if (!atomic_load_explicit(&connection->has_request, memory_order_relaxed))
        return 0;
    atomic_store(&connection->has_request, false);
    while (count < max_events &&
           dmesh_flow_take_request(connection->context->flows, connection->flow_id, &request)) {
        bool is_scale = request.type == DMESH_SESSION_SCALE;
        char *target = is_scale ? connection->scale.target : connection->prepare_target;
        char ip[INET_ADDRSTRLEN];
        dmesh_event_t *event = &events[count++];

        inet_ntop(AF_INET, &request.ip, ip, sizeof(ip));
        snprintf(target, sizeof(connection->scale.target), "%s:%u", ip, (unsigned)request.port);
        if (is_scale) {
            connection->scale.token = request.token;
            connection->scale.count = request.count;
            *event = plain_event(connection, DMESH_EVENT_SCALE);
            event->buf = (const uint8_t *)&connection->scale;
            event->len = sizeof(connection->scale);
        } else {
            *event = plain_event(connection, DMESH_EVENT_PREPARE);
            event->buf = (const uint8_t *)target;
            event->len = (uint32_t)strlen(target);
        }
    }
    if (count == max_events) /* there may be more */
        atomic_store(&connection->has_request, true);
    return count;
}

static bool take_fragment(struct dmesh_connection *connection, dmesh_event_t *event)
{
    struct fragment fragment;

    if (!pop_fragment(connection, &fragment))
        return false;
    if (fragment.bytes == 0) {
        connection->qp.peer_closed = 1;
        *event = plain_event(connection, DMESH_EVENT_RECV_FIN);
        return true;
    }
    event->qp = &connection->qp;
    event->type = DMESH_EVENT_RECV;
    event->buf = connection->context->receive_memory + fragment.token;
    event->len = fragment.bytes;
    event->_rx_token = fragment.token;
    return true;
}

/* A broken flow comes first, so that a sender does not retry on it. Freed space
 * comes before received data, so that a QP that reads a lot still writes. */
static int take_events(struct dmesh_connection *connection, dmesh_event_t *events,
                       int max_events)
{
    int count = 0;

    if (!connection->has_reported_error &&
        atomic_load_explicit(&connection->error, memory_order_acquire) != 0) {
        connection->has_reported_error = true;
        events[count++] = plain_event(connection, DMESH_EVENT_TX_ERROR);
    }
    if (count < max_events && take_freed_space(connection))
        events[count++] = plain_event(connection, DMESH_EVENT_TX_READY);
    count += take_requests(connection, events + count, max_events - count);
    while (count < max_events && take_fragment(connection, &events[count]))
        ++count;
    return count;
}

int dmesh_poll_qp(dmesh_qp_t *qp, dmesh_event_t *events, int max_events)
{
    if (qp == NULL || qp->eq == NULL || events == NULL || max_events <= 0)
        return fail(EINVAL);
    struct dmesh_connection *connection = qp->eq;

    if (atomic_load_explicit(&connection->is_asleep, memory_order_relaxed))
        atomic_store_explicit(&connection->is_asleep, false, memory_order_relaxed);
    (void)drain(connection);
    int count = take_events(connection, events, max_events);
    if (count > 0)
        return count;
    arm(connection);
    (void)drain(connection);
    count = take_events(connection, events, max_events);
    if (count > 0)
        return count;
    int error = atomic_load(&connection->context->error);
    return error == 0 ? 0 : fail(error);
}

void dmesh_qp_wake_if_pending(dmesh_qp_t *qp)
{
    struct dmesh_connection *connection = qp->eq;

    if (atomic_load(&connection->inbox_start) != atomic_load(&connection->inbox_end) ||
        atomic_load(&connection->space_wait) == SPACE_FREED ||
        atomic_load(&connection->has_request) ||
        (atomic_load(&connection->error) != 0 && !connection->has_reported_error))
        wake(connection);
}

void dmesh_release_rx_buffer(dmesh_channel_t *channel, dmesh_event_t *event)
{
    if (channel == NULL || event == NULL || event->_rx_token < 0)
        return;
    dmesh_flow_release(channel->ctx->flows, event->_rx_token);
    event->_rx_token = -1;
    event->buf = NULL;
}

int dmesh_spare_ready(dmesh_qp_t *qp)
{
    if (qp == NULL || qp->eq == NULL || qp->role != DMESH_ROLE_CLIENT)
        return fail(EINVAL);
    return dmesh_flow_spare_ready(qp->eq->context->flows, qp->eq->flow_id);
}

int dmesh_scale_ack(dmesh_qp_t *qp, uint32_t token, uint32_t applied)
{
    if (qp == NULL || qp->eq == NULL || qp->role != DMESH_ROLE_CLIENT)
        return fail(EINVAL);
    return dmesh_flow_scale_ack(qp->eq->context->flows, qp->eq->flow_id, token, applied);
}

/* ---- Sending ---- */

static int check_can_send(const dmesh_qp_t *qp)
{
    if (qp == NULL || qp->eq == NULL)
        return fail(EINVAL);
    int error = atomic_load_explicit(&qp->eq->error, memory_order_acquire);
    if (error != 0)
        return fail(error);
    return qp->eq->stream.reserved_bytes == 0 ? 0 : fail(EDEADLK);
}

void *dmesh_alloc(dmesh_qp_t *qp, uint32_t len)
{
    struct send_shortage shortage;

    if (check_can_send(qp) != 0)
        return NULL;
    if (len == 0 || len > SEND_BLOCK_BYTES) {
        errno = EINVAL;
        return NULL;
    }
    struct dmesh_connection *connection = qp->eq;
    uint8_t *buffer =
        send_stream_reserve(&connection->context->pool, &connection->stream, len, &shortage);
    if (buffer != NULL) {
        cancel_space_wait(connection);
    } else {
        wait_for_space(connection, &shortage);
        errno = EAGAIN;
    }
    return buffer;
}

/* Submits every committed byte. dmesh_alloc made sure that the ring has room, so
 * a failure is a fault. What it leaves goes with the next call. */
static int submit(struct dmesh_connection *connection)
{
    struct send_unit unit;

    while (send_stream_next_unit(&connection->stream, &unit)) {
        if (dmesh_flow_send(connection->context->flows, connection->flow_id, unit.offset,
                            unit.bytes, unit.end) != 0)
            return fail(EBADMSG);
        send_stream_unit_submitted(&connection->stream, &unit);
        ++connection->qp.seq;
    }
    return 0;
}

int dmesh_post_send(dmesh_qp_t *qp, const void *buf, uint32_t len)
{
    if (qp == NULL || qp->eq == NULL)
        return fail(EINVAL);
    struct dmesh_connection *connection = qp->eq;
    struct send_stream *stream = &connection->stream;

    if (stream->reserved_bytes == 0 || buf != stream->reserved || len == 0 ||
        len > stream->reserved_bytes)
        return fail(EINVAL);
    int error = atomic_load_explicit(&connection->error, memory_order_acquire);
    if (error != 0)
        return fail(error);
    send_stream_commit(stream, len);
    return submit(connection);
}

int dmesh_flush(dmesh_qp_t *qp)
{
    return check_can_send(qp) == 0 ? submit(qp->eq) : -1;
}

/* ---- Closing ---- */

/* Waits until the DPU copied everything submitted. Nobody else may be polling,
 * so this drains the flow; the poller has to be told what that brought. */
static int wait_until_copied(struct dmesh_connection *connection)
{
    uint64_t deadline_ns = monotonic_ns() + CLOSE_DEADLINE_NS;
    struct timespec pause = {.tv_nsec = CLOSE_MIN_PAUSE_NS};

    while (send_stream_is_in_flight(&connection->stream)) {
        if (drain(connection)) {
            wake(connection);
            continue;
        }
        if (monotonic_ns() >= deadline_ns || atomic_load(&connection->context->error) != 0)
            return fail(EBADMSG);
        nanosleep(&pause, NULL);
        pause.tv_nsec *= 2;
        if (pause.tv_nsec > CLOSE_MAX_PAUSE_NS)
            pause.tv_nsec = CLOSE_MAX_PAUSE_NS;
    }
    return 0;
}

int dmesh_send_fin(dmesh_qp_t *qp)
{
    if (check_can_send(qp) != 0 || submit(qp->eq) != 0 || wait_until_copied(qp->eq) != 0)
        return -1;
    if (qp->fin_sent)
        return 0;
    if (dmesh_flow_shutdown(qp->eq->context->flows, qp->eq->flow_id) != 0)
        return errno == EAGAIN ? -1 : fail(EBADMSG);
    ++qp->seq;
    qp->fin_sent = 1;
    return 0;
}

/* Takes the QP from the application. The flow's fd is the channel's again before
 * the connection is, since from then on its id can be used for a new one. */
static void release_qp(struct dmesh_connection *connection, enum connection_state next_state)
{
    struct dmesh_context *context = connection->context;
    struct fragment fragment;

    connection->qp.eq = NULL;
    while (pop_fragment(connection, &fragment))
        dmesh_flow_release(context->flows, fragment.token);
    if (connection->epoll_fd >= 0)
        close_fds(connection);
    (void)watch(context->listen_epoll_fd, dmesh_flow_fd(context->flows, connection->flow_id),
                connection->flow_id);
    if (next_state == CONNECTION_FREE)
        free_connection(connection);
    else
        atomic_store(&connection->state, next_state);
}

/* Closes a QP, the first error of which is reported. An abort differs from a
 * graceful close in that it waits for nothing: what the DPU has not copied is
 * lost. */
static int close_qp(dmesh_qp_t *qp, bool is_graceful)
{
    if (qp == NULL)
        return 0;
    struct dmesh_connection *connection = qp->eq;
    struct dmesh_flows *flows = connection->context->flows;
    enum connection_state next_state = CONNECTION_CLOSING;
    int error = 0;

    if (is_graceful && (submit(connection) != 0 || wait_until_copied(connection) != 0))
        error = errno;
    cancel_space_wait(connection); /* the blocks it gives back are for others */
    send_stream_discard(&connection->stream);
    if (qp->role == DMESH_ROLE_CLIENT && qp->seq == 0) {
        /* Nothing was sent, so the flow id can be free on return. */
        if (dmesh_flow_disconnect(flows, connection->flow_id) == 0)
            next_state = CONNECTION_FREE;
        else if (error == 0)
            error = errno;
    } else if (dmesh_flow_close(flows, connection->flow_id) != 0 && error == 0) {
        error = errno == EAGAIN ? EAGAIN : EBADMSG;
    }
    if (!send_stream_is_in_flight(&connection->stream))
        send_stream_return_blocks(&connection->context->pool, &connection->stream);
    release_qp(connection, next_state);
    return error == 0 ? 0 : fail(error);
}

int dmesh_destroy_qp(dmesh_qp_t *qp)
{
    return close_qp(qp, true);
}

int dmesh_abort_qp(dmesh_qp_t *qp)
{
    return close_qp(qp, false);
}

/* ---- Opening ---- */

/* Gives the application a QP on the connection. */
static dmesh_qp_t *open_qp(struct dmesh_connection *connection, int role, int service_id)
{
    struct dmesh_context *context = connection->context;

    connection->qp = (dmesh_qp_t){
        .ep = &context->channel,
        .eq = connection,
        .role = role,
        .local_port = dmesh_flow_port(context->flows, connection->flow_id),
        .dst_service = (int16_t)service_id,
        .remote_pod = role == DMESH_ROLE_CLIENT ? DMESH_POD_BLANK : 0,
        .remote_port =
            role == DMESH_ROLE_CLIENT ? DMESH_PORT_BLANK : (uint16_t)connection->flow_id,
        .rx_slot = -1,
    };
    open_fds(connection);
    atomic_store(&connection->state, CONNECTION_OPEN);
    return &connection->qp;
}

dmesh_qp_t *dmesh_qp_open(dmesh_channel_t *channel, int service_id)
{
    struct dmesh_context *context = channel->ctx;
    int error = atomic_load(&context->error);
    uint32_t flow_id = error == 0 ? dmesh_flow_reserve(context->flows) : 0;

    if (flow_id == 0) {
        errno = error != 0 ? error : errno;
        return NULL;
    }
    /* Open first: the channel's poller leaves the flow alone from its start. */
    struct dmesh_connection *connection = &context->connections[flow_id - 1];
    reset_connection(connection);
    dmesh_qp_t *qp = open_qp(connection, DMESH_ROLE_CLIENT, service_id);
    if (dmesh_flow_connect(context->flows, flow_id, service_id) == 0)
        return qp;
    error = errno;
    release_qp(connection, CONNECTION_FREE);
    check_session(context);
    int session_error = atomic_load(&context->error);
    errno = session_error != 0 ? session_error : error;
    return NULL;
}

dmesh_qp_t *dmesh_create_qp(dmesh_channel_t *channel, const char *target)
{
    if (channel == NULL) {
        errno = EINVAL;
        return NULL;
    }
    int service_id = dmesh_target_resolve(target);
    if (service_id < 0) {
        int error = errno;
        fprintf(stderr, "dpumesh: '%s' did not resolve: %s\n", target != NULL ? target : "",
                strerror(error));
        errno = error;
        return NULL;
    }
    return dmesh_qp_open(channel, service_id);
}

/* ---- The channel's poller ---- */

int dmesh_channel_fd(dmesh_channel_t *channel)
{
    return channel != NULL ? channel->ctx->listen_epoll_fd : fail(EINVAL);
}

/* Returns the flows whose fd is readable. The next arm settles those and the
 * session's. */
static uint32_t settle_channel_fds(struct dmesh_context *context)
{
    struct epoll_event events[DMESH_MAX_FLOWS + 2];
    int count = epoll_wait(context->listen_epoll_fd, events, DMESH_MAX_FLOWS + 2, 0);
    uint32_t raised_flows = 0;

    for (int i = 0; i < count; ++i) {
        if (events[i].data.u32 == TAG_TIMER)
            clear_fd(context->listen_timer_fd);
        else if (events[i].data.u32 != TAG_SESSION)
            raised_flows |= flow_bit(events[i].data.u32);
    }
    return raised_flows;
}

/* Prepares the sleep on the channel's fd. As for a QP, look again after it. */
static void arm_channel(struct dmesh_context *context, uint32_t raised_flows)
{
    if (atomic_load(&context->error) != 0) {
        set_timer(context->listen_timer_fd, 1, 0); /* the caller comes back for the error */
        return;
    }
    for (uint32_t flow_id = 1; flow_id <= DMESH_MAX_FLOWS; ++flow_id)
        if (!has_qp(&context->connections[flow_id - 1]))
            (void)dmesh_flow_arm(context->flows, flow_id,
                                 (raised_flows & flow_bit(flow_id)) != 0);
    bool is_armed = dmesh_flows_arm(context->flows) == 0;
    set_timer(context->listen_timer_fd, is_armed ? BACKSTOP_NS : REPOLL_NS, 0);
}

/* The session's work, and the flows without a QP. */
static void drain_channel(struct dmesh_context *context)
{
    uint32_t active = dmesh_flows_progress(context->flows);

    check_session(context);
    /* Only this thread learns what happened to a flow without data; the QP's
     * poller has to look. */
    for (uint32_t news = dmesh_flows_take_news(context->flows); news != 0; news &= news - 1)
        wake_other(&context->connections[__builtin_ctz(news)]);
    for (; active != 0; active &= active - 1) {
        struct dmesh_connection *connection = &context->connections[__builtin_ctz(active)];
        if (!has_qp(connection))
            (void)drain(connection);
    }
}

static dmesh_qp_t *accept_next(struct dmesh_context *context)
{
    drain_channel(context);
    if (context->accept_start == context->accept_end) {
        errno = EAGAIN;
        return NULL;
    }
    uint32_t flow_id = context->accept_queue[context->accept_start++ % DMESH_MAX_FLOWS];
    return open_qp(&context->connections[flow_id - 1], DMESH_ROLE_SERVER,
                   dmesh_flows_service(context->flows));
}

dmesh_qp_t *dmesh_accept(dmesh_channel_t *channel)
{
    if (channel == NULL) {
        errno = EINVAL;
        return NULL;
    }
    struct dmesh_context *context = channel->ctx;
    uint32_t raised_flows = settle_channel_fds(context);
    dmesh_qp_t *qp = accept_next(context);
    if (qp == NULL) {
        arm_channel(context, raised_flows);
        qp = accept_next(context);
    }
    int error = atomic_load(&context->error);
    if (qp == NULL && error != 0)
        errno = error;
    return qp;
}

/* ---- The channel ---- */

/* The fd is readable until the first dmesh_accept, which arms the session. */
static int open_listen_fds(struct dmesh_context *context)
{
    context->listen_timer_fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    context->listen_epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (!watch(context->listen_epoll_fd, context->listen_timer_fd, TAG_TIMER) ||
        !watch(context->listen_epoll_fd, dmesh_flows_fd(context->flows), TAG_SESSION))
        return -1;
    for (uint32_t flow_id = 1; flow_id <= DMESH_MAX_FLOWS; ++flow_id)
        if (!watch(context->listen_epoll_fd, dmesh_flow_fd(context->flows, flow_id), flow_id))
            return -1;
    set_timer(context->listen_timer_fd, 1, 0);
    return 0;
}

static int close_context(struct dmesh_context *context)
{
    struct fragment fragment;

    /* Streams that no dmesh_accept took. */
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        while (pop_fragment(&context->connections[i], &fragment))
            dmesh_flow_release(context->flows, fragment.token);
    close(context->listen_epoll_fd);
    close(context->listen_timer_fd);
    context->listen_epoll_fd = context->listen_timer_fd = -1;
    if (dmesh_flows_close(context->flows) != 0)
        return -1;
    pthread_mutex_destroy(&context->wake_lock);
    free(context);
    return 0;
}

dmesh_channel_t *dmesh_create_channel(void)
{
    struct dmesh_context *context = aligned_alloc(64, sizeof(*context));
    const char *exits_on_loss = getenv("DPUMESH_EXIT_ON_LOSS");

    if (context == NULL)
        return NULL;
    memset(context, 0, sizeof(*context));
    if (dmesh_flows_open(SEND_MEMORY_BYTES, &context->flows) != 0) {
        free(context);
        return NULL;
    }
    context->channel = (dmesh_channel_t){.ctx = context, .block_size = SEND_BLOCK_BYTES};
    context->receive_memory = dmesh_flows_receive_memory(context->flows);
    context->exits_on_loss = exits_on_loss == NULL || strcmp(exits_on_loss, "0") != 0;
    pthread_mutex_init(&context->wake_lock, NULL);
    send_pool_init(&context->pool, dmesh_flows_send_memory(context->flows), wake_block_waiter,
                   context);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i) {
        struct dmesh_connection *connection = &context->connections[i];
        connection->context = context;
        connection->flow_id = i + 1;
        connection->epoll_fd = -1;
        send_stream_init(&connection->stream);
    }
    if (open_listen_fds(context) != 0) {
        int error = errno;
        (void)close_context(context);
        errno = error;
        return NULL;
    }
    return &context->channel;
}

int dmesh_destroy_channel(dmesh_channel_t *channel)
{
    if (channel == NULL)
        return 0;
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        if (has_qp(&channel->ctx->connections[i]))
            return fail(EBUSY);
    return close_context(channel->ctx);
}

int dmesh_post_max(dmesh_channel_t *channel)
{
    return channel->block_size;
}
