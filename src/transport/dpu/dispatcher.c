#define _GNU_SOURCE
#include "dispatcher.h"
#include "placement.h"
#include "object.h"
#include "../peer/local_control_session.h"
#include "../peer/peer_identity.h"
#include "../peer/peer_p2c.h"
#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <sched.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <linux/perf_event.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* Only control messages cross these queues. In particular no DMA descriptor,
 * payload, data completion or credit update visits the dispatcher. */
#define QUEUE_SIZE 128u
#define MIGRATE_SOURCE_BUSY_MIN_PERMILLE_DEFAULT 800u
#define MIGRATE_BUSY_DIFF_MIN_PERMILLE_DEFAULT 150u
enum command { OPEN = 100, CLOSE, LOST, RETIRED, BACKEND_DEMAND, DRAIN, SHUTDOWN, OVERLOAD };
struct message {
    struct dmesh_flow_key key;
    struct dmesh_flow_location location;
    uint16_t type;
    int32_t status;
    size_t length;
    /* OPEN: the session's tail table, for the worker's pod mux thread. */
    struct dmesh_tails_export tails;
    unsigned char payload[DMESH_SESSION_MAX_PAYLOAD];
};
struct queue {
    pthread_mutex_t lock;
    _Atomic unsigned count;
    unsigned head;
    struct message messages[QUEUE_SIZE];
};
struct dmesh_worker_mailbox {
    struct dmesh_dispatcher *dispatcher;
    struct queue requests, replies;
    int fd;
    _Atomic bool ready, departed;
    struct objects *objs;       /* the worker's objects: its slots' flow_stats */
    _Atomic int tid;            /* the worker thread, for its busy time */
    uint64_t busy_ticks;        /* its CPU ticks at the last flow-stat sample */
    int busy_tid;
    bool busy_sampled, instr_sampled;
    /* DMESH_WORKER_INSTR=1: a counter of the thread's retired instructions
     * (instr_tid's), and its value at the last sample. */
    int instr_fd, instr_tid;
    uint64_t instr_prev;
    /* DMESH_AUTOSCALE: the instructions per second the worker measured its
     * client flows to retire over its last load period; how many periods
     * in a row that was over the threshold (worker thread only); and until
     * when the dispatcher takes no further action for this worker. */
    _Atomic uint64_t self_instr_ps, self_instr_ms;
    unsigned over_count;
    uint64_t act_after_ms;
};
struct assignment {
    bool used, opening, ready, close_pending, lost_pending, shut_pending;
    uint64_t shut_descs;           /* SHUTDOWN's descriptor count */
    struct objects *control;
    struct dmesh_session *session;
    struct dmesh_flow_key key;
    struct dmesh_flow_location location;
    uint32_t backend_token;
    /* Migration: a draining flow was told to GOAWAY; its host reconnects and
     * the reconnect is steered (struct steer) to another worker. */
    bool draining, drain_pending;
    uint32_t mode, dst_ip;
    uint16_t dst_port;
    uint64_t pair;              /* client flows: pair_key(); 0 for backends */
    uint64_t ready_ms;
    /* Flow statistics: the proxy's counters at the last sample, and the
     * rates over the last DMESH_FLOWSTAT_MS. */
    uint64_t stat_ns, stat_prev[DMESH_FLOW_STATS];
    unsigned rps, cpu_permille, cpu_ns_per_req, residence_us, backend_us;
    /* Retired instructions per request over the last period that had
     * requests (kept through idle periods); 0 while the proxy counts none.
     * stat_valid: rps and instr_per_req hold a measured period. */
    unsigned instr_per_req;
    bool stat_valid;
    /* Spare mode: the old flow waits (until spare_deadline_ms) for the spare
     * that replaces it; the spare remembers the flow it replaces. */
    bool awaiting_spare, replaces;
    bool peer_spare; /* Pin the peer handshake through timeout/ACK even if topology changes. */
    uint64_t moved_ms;          /* when a migration placed this flow here, else 0 */
    uint64_t spare_deadline_ms;
    uint32_t spare_worker;
    size_t replaced;
    struct dmesh_flow_key replaced_key;
};
/* The next client OPEN of `session` to dst goes to `worker`, until expiry. */
struct steer {
    struct dmesh_session *session;
    uint64_t session_epoch, expires_ms;
    uint32_t dst_ip, worker;
    uint16_t dst_port;
    bool replaces;              /* spare mode: the flow at `replaced` waits */
    size_t replaced;
    struct dmesh_flow_key replaced_key;
    uint64_t instr_ps;          /* the migrating flow's measured cost */
};
/* Flow scaling: the stream count asked of one session's clients of a
 * destination. The entry stays after its ACK, so a count is asked once. It
 * travels on a client flow to that destination (flow_id/generation). */
struct scale {
    struct objects *control;
    struct dmesh_session *session;
    uint64_t session_epoch, sent_ms;
    uint32_t dst_ip, count, token, applied, flow_id, generation;
    uint16_t dst_port;
    bool pending, acked, scaled_in;
};
struct dmesh_dispatcher {
    struct local_control_session *local_control;
    const struct dmesh_dispatch_peer_ops *peer_ops;
    void *peer_node;
    size_t count, cursor, p2c_cursor;
    bool p2c;
    uint32_t next_backend_token;
    /* controls[0, count) pair with the workers; controls[count,
     * control_count) serve dedicated host functions' representors. */
    size_t control_count;
    struct objects **controls;
    struct dmesh_worker_mailbox *workers;
    struct dmesh_worker_load *loads;
    struct assignment *flows; /* worker-local slot reservation table */
    struct pollfd *pollfds;
    struct dmesh_placement_policy policy;
    /* DMESH_MIGRATE_PERIOD_MS: minimum ready age before a client flow can
     * drain and reconnect to a worker passing the CPU and load-benefit gates.
     * DMESH_MIGRATE_MAX caps the total (0 = unlimited). */
    uint64_t migrate_period_ms, steer_ms;
    unsigned migrate_source_busy_min_permille, migrate_busy_diff_min_permille;
    unsigned long migrate_max, migrations;
    struct steer steers[DMESH_MAX_CONNECTIONS];
    /* DMESH_SCALE_AFTER_MS: once a client flow has been ready this long, ask
     * its session's clients of that destination for DMESH_SCALE_COUNT
     * streams (default 2); DMESH_SCALE_IN_AFTER_MS later, for one again (0 =
     * never). A mechanism test; the policy deciding when comes later. */
    uint64_t scale_after_ms, scale_in_after_ms;
    unsigned scale_count;
    uint32_t next_scale_token;
    struct scale scales[DMESH_MAX_CONNECTIONS];
    /* DMESH_FLOWSTAT_MS (default 1000, 0 = off): sample every client flow's
     * statistics and each worker's busy time this often; DMESH_FLOWSTAT_LOG=1
     * also logs them. */
    uint64_t flowstat_ms, flowstat_next_ms, flowstat_ns;
    bool flowstat_log, worker_instr;
    /* Mean instructions per second of the client flows measured last period:
     * the cost placement assumes for a flow not yet measured. */
    uint64_t flow_instr_mean;
    /* DMESH_AUTOSCALE=1: a worker whose client flows retire more than
     * DMESH_OVERLOAD_PCT (80) percent of DMESH_SATURATION_INSTR_PS (2.2e9)
     * instructions per second for DMESH_OVERLOAD_PERIODS (2) periods of
     * DMESH_LOAD_MS (1000) in a row reports itself overloaded. The dispatcher
     * then migrates flows away until the worker is under the threshold, to
     * workers that stay under it; when that cannot be done it scales out the
     * destination of the largest flow left. It waits
     * DMESH_AUTOSCALE_COOLDOWN_MS (3000) before acting for that worker again,
     * and DMESH_FLOW_COOLDOWN_MS (30000) before migrating a migrated flow
     * again. Migrations use a spare connection unless DMESH_MIGRATE_SPARE=0. */
    bool autoscale, migrate_spare;
    uint64_t overload_instr_ps, load_ms, cooldown_ms, flow_cooldown_ms;
    unsigned overload_periods;
    int fd;
    pthread_t thread;
    _Atomic unsigned remaining;
    pthread_mutex_t sdk_lock;   /* see dmesh_dispatch_sdk_lock */
};

static const struct dmesh_dispatch_peer_ops *configured_peer_ops;
int dmesh_dispatcher_set_peer_ops(const struct dmesh_dispatch_peer_ops *ops)
{
    if (!ops || !ops->start || !ops->progress || !ops->free || configured_peer_ops)
        return EINVAL;
    configured_peer_ops = ops;
    return 0;
}

/* Read-only membership snapshots for Rust routing before any backend exists.
 * A retired endpoint stays known for DMESH_LISTENER_GRACE_MS, so a restarting
 * DMA server is refused rather than dialled over TCP, then is forgotten: its
 * address may belong to a different, TCP workload by then (Pod IPs are
 * reused). */
#define LISTENER_GRACE_MS_DEFAULT 30000u
struct listener_membership {
    struct dmesh_dispatcher *dispatcher;
    uint32_t ip;
    uint16_t port;
    uint64_t retired_ms;      /* 0 while a session listens */
    struct listener_membership *next;
};
static pthread_mutex_t membership_lock = PTHREAD_MUTEX_INITIALIZER;
static struct listener_membership *memberships;
static uint64_t membership_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}
static uint64_t listener_grace_ms(void)
{
    static uint64_t grace = UINT64_MAX;
    if (grace == UINT64_MAX) {
        const char *env = getenv("DMESH_LISTENER_GRACE_MS");
        char *end = NULL;
        unsigned long long v = env && *env ? strtoull(env, &end, 10) : 0;
        grace = env && *env && end && !*end ? (uint64_t)v : LISTENER_GRACE_MS_DEFAULT;
    }
    return grace;
}
int dmesh_dispatch_listener_known(uint32_t ip, uint16_t port)
{
    uint64_t now = membership_now_ms(), grace = listener_grace_ms();
    pthread_mutex_lock(&membership_lock);
    int known = 0;
    for (struct listener_membership **p = &memberships; *p;) {
        struct listener_membership *m = *p;
        if (m->retired_ms && now - m->retired_ms >= grace) { *p = m->next; free(m); continue; }
        if (m->ip == ip && m->port == port) known = 1;
        p = &m->next;
    }
    pthread_mutex_unlock(&membership_lock);
    return known;
}
int dmesh_dispatch_listener_live(uint32_t ip, uint16_t port)
{
    int live = 0;
    pthread_mutex_lock(&membership_lock);
    for (const struct listener_membership *m = memberships; m; m = m->next)
        if (m->ip == ip && m->port == port && !m->retired_ms) { live = 1; break; }
    pthread_mutex_unlock(&membership_lock);
    return live;
}

static int remember_listener(struct dmesh_dispatcher *d, uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&membership_lock);
    for (struct listener_membership *m = memberships; m; m = m->next)
        if (m->dispatcher == d && m->ip == ip && m->port == port) {
            m->retired_ms = 0;
            pthread_mutex_unlock(&membership_lock); return 0;
        }
    struct listener_membership *m = malloc(sizeof(*m));
    if (m) {
        *m = (struct listener_membership){d, ip, port, 0, memberships};
        memberships = m;
    }
    pthread_mutex_unlock(&membership_lock);
    return m ? 0 : ENOMEM;
}
static void retire_listener(struct dmesh_dispatcher *d, uint32_t ip, uint16_t port)
{
    pthread_mutex_lock(&membership_lock);
    for (struct listener_membership *m = memberships; m; m = m->next)
        if (m->dispatcher == d && m->ip == ip && m->port == port && !m->retired_ms)
            m->retired_ms = membership_now_ms();
    pthread_mutex_unlock(&membership_lock);
}
static void forget_listeners(struct dmesh_dispatcher *d)
{
    pthread_mutex_lock(&membership_lock);
    struct listener_membership **p = &memberships;
    while (*p) {
        struct listener_membership *m = *p;
        if (m->dispatcher == d) { *p = m->next; free(m); }
        else p = &m->next;
    }
    pthread_mutex_unlock(&membership_lock);
}

static uint64_t realtime_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec * 1000000000u + (uint64_t)ts.tv_nsec;
}
static uint64_t env_u64(const char *name, uint64_t fallback)
{
    const char *env = getenv(name);
    char *end = NULL;
    unsigned long long v = env && *env ? strtoull(env, &end, 10) : 0;
    return env && *env && end && !*end ? (uint64_t)v : fallback;
}
static unsigned env_permille(const char *name, unsigned fallback)
{
    const char *env = getenv(name);
    if (!env || !*env) return fallback;
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(env, &end, 10);
    if (*env < '0' || *env > '9' || errno || end == env || *end || value > 1000) {
        fprintf(stderr, "[dispatcher] %s must be an integer in 0..1000; using %u\n", name, fallback);
        return fallback;
    }
    return (unsigned)value;
}
static void migration_cpu_configure(struct dmesh_dispatcher *d)
{
    d->migrate_source_busy_min_permille = env_permille("DMESH_MIGRATE_SOURCE_BUSY_MIN_PERMILLE",
                                                    MIGRATE_SOURCE_BUSY_MIN_PERMILLE_DEFAULT);
    d->migrate_busy_diff_min_permille = env_permille("DMESH_MIGRATE_BUSY_DIFF_MIN_PERMILLE",
                                                  MIGRATE_BUSY_DIFF_MIN_PERMILLE_DEFAULT);
}
static void wake(int fd)
{
    uint64_t one = 1;
    ssize_t n;
    do { n = write(fd, &one, sizeof(one)); } while (n < 0 && errno == EINTR);
    /* EAGAIN means a wake is already pending. */
}
static void clear(int fd) { uint64_t n; while (read(fd, &n, sizeof(n)) > 0) {} }
static bool push(struct queue *q, const struct message *m)
{
    pthread_mutex_lock(&q->lock);
    unsigned count = atomic_load_explicit(&q->count, memory_order_relaxed);
    bool ok = count < QUEUE_SIZE;
    if (ok) {
        q->messages[(q->head + count) % QUEUE_SIZE] = *m;
        atomic_fetch_add_explicit(&q->count, 1, memory_order_release);
    }
    pthread_mutex_unlock(&q->lock);
    return ok;
}
static bool admit(struct dmesh_worker_mailbox *b, const struct message *m)
{
    struct queue *q = &b->requests;
    pthread_mutex_lock(&q->lock);
    unsigned n = atomic_load_explicit(&q->count, memory_order_relaxed);
    bool ok = !atomic_load(&b->departed) && n < QUEUE_SIZE;
    if (ok) {
        q->messages[(q->head + n) % QUEUE_SIZE] = *m;
        atomic_fetch_add_explicit(&q->count, 1, memory_order_release);
    }
    pthread_mutex_unlock(&q->lock);
    return ok;
}
static bool peek(struct queue *q, struct message *m, bool consume)
{
    if (!atomic_load_explicit(&q->count, memory_order_acquire)) return false;
    pthread_mutex_lock(&q->lock);
    bool ok = atomic_load_explicit(&q->count, memory_order_relaxed) != 0;
    if (ok) {
        *m = q->messages[q->head];
        if (consume) {
            q->head = (q->head + 1) % QUEUE_SIZE;
            atomic_fetch_sub_explicit(&q->count, 1, memory_order_release);
        }
    }
    pthread_mutex_unlock(&q->lock);
    return ok;
}
static bool same_key(const struct dmesh_flow_key *a, const struct dmesh_flow_key *b)
{
    return a->session_id == b->session_id && a->session_epoch == b->session_epoch &&
           a->flow_id == b->flow_id && a->generation == b->generation;
}
static struct assignment *find(struct dmesh_dispatcher *d, struct dmesh_session *s, uint32_t id)
{
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i)
        if (d->flows[i].used && d->flows[i].session == s && d->flows[i].key.flow_id == id)
            return &d->flows[i];
    return NULL;
}
static uint64_t session_id(struct dmesh_dispatcher *d, struct objects *o, struct dmesh_session *s)
{
    for (size_t i = 0; i < d->control_count; ++i)
        if (d->controls[i] == o)
            return 1 + i * DMESH_MAX_SESSIONS + (size_t)(s - o->sessions);
    abort();
}
static void reply_error(struct objects *o, struct dmesh_session *s,
                        const struct dmesh_session_header *h, int error)
{
    /* If the SDK send queue is full the caller can retry OPEN. No resource has
     * been admitted on this path. Lifecycle replies use the retained queues. */
    (void)dmesh_session_send(o, s, DMESH_SESSION_ERROR, h->flow_id, h->generation, NULL, 0, error);
}

/* All listener state is accessed by dispatch_main only. */
static struct dmesh_session *listener(struct dmesh_dispatcher *d, uint32_t ip, uint16_t port)
{
    for (size_t c = 0; c < d->control_count; ++c)
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            struct dmesh_session *s = &d->controls[c]->sessions[i];
            if (s->occupied && s->negotiated && !s->closing &&
                s->listen_ip == ip && s->listen_port == port) return s;
        }
    return NULL;
}

/* A listening session is closing: its address starts its grace period unless
 * another session already listens there. Idempotent. */
static void retire_session_listener(struct dmesh_dispatcher *d, struct dmesh_session *s)
{
    if (s->listen_port && !listener(d, s->listen_ip, s->listen_port))
        retire_listener(d, s->listen_ip, s->listen_port);
}

/* Ask listener s for a backend flow on worker, unless one is requested or
 * open there. Returns whether a request was queued. */
static bool backend_demand_session(struct dmesh_dispatcher *d, size_t worker, struct dmesh_session *s)
{
    if (!s || s->backend[worker].token || !atomic_load(&d->workers[worker].ready) ||
        atomic_load(&d->workers[worker].departed) ||
        d->loads[worker].assigned >= DMESH_MAX_CONNECTIONS) return false;
    /* Never wrap a token: delayed requests must not alias a new operation. */
    if (d->next_backend_token == UINT32_MAX) return false;
    s->backend[worker].token = ++d->next_backend_token;
    s->backend[worker].sent = false;
    return true;
}

static void backend_demand(struct dmesh_dispatcher *d, size_t worker, const struct message *m)
{
    uint32_t ip = dmesh_session_get_u32(m->payload);
    uint16_t port = (uint16_t)dmesh_session_get_u32(m->payload + 4);
    (void)backend_demand_session(d, worker, listener(d, ip, port));
}

/* A client flow of a pair that other workers already serve was placed on
 * owner: open there the backends those workers hold, so its first requests
 * do not wait for backend setup. The other workers' backends stand for what
 * the pair uses; one never used waits in the proxy's registry. Reads the
 * loads[].pair_flows that pair_restrict() filled for this placement. */
static void backend_follow(struct dmesh_dispatcher *d, size_t owner)
{
    unsigned queued = 0;
    for (size_t c = 0; c < d->control_count; ++c)
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            struct dmesh_session *s = &d->controls[c]->sessions[i];
            if (!s->occupied || !s->negotiated || s->closing || !s->listen_port) continue;
            for (size_t w = 0; w < d->count; ++w) {
                if (w == owner || !d->loads[w].pair_flows || !s->backend[w].token) continue;
                queued += backend_demand_session(d, owner, s);
                break;
            }
        }
    if (queued)
        fprintf(stderr, "[dispatcher] backend-follow worker=%zu listeners=%u unix_ns=%llu\n",
                owner, queued, (unsigned long long)realtime_ns());
}

int dmesh_dispatch_backend_request(struct objects *o, uint32_t ip, uint16_t port)
{
    if (!o || !o->mailbox || !ip || !port) return EINVAL;
    struct message m = {.type = BACKEND_DEMAND, .length = 8};
    dmesh_session_put_u32(m.payload, ip);
    dmesh_session_put_u32(m.payload + 4, port);
    if (!push(&o->mailbox->replies, &m)) return EAGAIN;
    wake(o->mailbox->dispatcher->fd);
    return 0;
}

static void flush_listeners(struct dmesh_dispatcher *d)
{
    for (size_t c = 0; c < d->control_count; ++c) {
        struct objects *o = d->controls[c];
        for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
            struct dmesh_session *s = &o->sessions[i];
            if (s->occupied && s->closing) retire_session_listener(d, s);
            if (!s->occupied || s->closing) continue;
            if (s->listen_pending && dmesh_session_send(o, s, DMESH_SESSION_LISTEN_ACK,
                    0, 1, NULL, 0, s->listen_status) == DOCA_SUCCESS) s->listen_pending = false;
            for (size_t owner = 0; owner < d->count; ++owner) {
                if (!s->backend[owner].token || s->backend[owner].sent) continue;
                uint8_t payload[4]; dmesh_session_put_u32(payload, (uint32_t)owner);
                if (dmesh_session_send(o, s, DMESH_SESSION_BACKEND_REQUEST, 0,
                        s->backend[owner].token, payload, sizeof(payload), 0) == DOCA_SUCCESS)
                    s->backend[owner].sent = true;
            }
        }
    }
}

/* A svc-to-svc pair: the source workload and the destination service. Client
 * flows of one pair are spread over workers, so a scaled-out pair gets the
 * extra cores it was scaled for. */
static uint64_t pair_key(const struct dmesh_flow_id *flow)
{
    uint64_t h = 1469598103934665603ull;            /* FNV-1a */
    for (size_t i = 0; i < sizeof(flow->src_workload) && flow->src_workload[i]; ++i)
        h = (h ^ (uint8_t)flow->src_workload[i]) * 1099511628211ull;
    const uint8_t dst[6] = {(uint8_t)(flow->dst_ip >> 24), (uint8_t)(flow->dst_ip >> 16),
                            (uint8_t)(flow->dst_ip >> 8), (uint8_t)flow->dst_ip,
                            (uint8_t)(flow->dst_port >> 8), (uint8_t)flow->dst_port};
    for (size_t i = 0; i < sizeof(dst); ++i)
        h = (h ^ dst[i]) * 1099511628211ull;
    return h ? h : 1;
}

/* Fills loads[].pending_instr_ps: each client flow placed but not yet
 * measured (opening, or ready less than two statistics periods) is assumed to
 * cost the mean measured flow, and a migration steered to a worker but not yet
 * reconnected costs what the migrating flow measured, so placements between
 * two samples spread instead of all landing on the worker that looked least
 * loaded. */
static void pending_instr(struct dmesh_dispatcher *d)
{
    for (size_t w = 0; w < d->count; ++w) {
        unsigned pending = 0;
        for (size_t s = 0; s < DMESH_MAX_CONNECTIONS; ++s) {
            const struct assignment *a = &d->flows[w * DMESH_MAX_CONNECTIONS + s];
            if (a->used && !a->backend_token && !a->stat_valid &&
                a->mode == DMESH_FLOW_MODE_CLIENT)
                ++pending;
        }
        d->loads[w].pending_instr_ps = pending * d->flow_instr_mean;
    }
    uint64_t now = membership_now_ms();
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        const struct steer *st = &d->steers[i];
        if (st->session && now < st->expires_ms && st->worker < d->count)
            d->loads[st->worker].pending_instr_ps += st->instr_ps;
    }
}

/* Fills loads[].pair_flows with the pair's client flows per worker, opening
 * ones included, and leaves eligible only the workers holding the fewest: a
 * pair never doubles up on a worker while another has room and none of it.
 * Returns that fewest count. */
static unsigned pair_restrict(struct dmesh_dispatcher *d, uint64_t pair)
{
    unsigned fewest = UINT_MAX;
    for (size_t w = 0; w < d->count; ++w) {
        struct dmesh_worker_load *l = &d->loads[w];
        l->pair_flows = 0;
        for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot) {
            const struct assignment *a = &d->flows[w * DMESH_MAX_CONNECTIONS + slot];
            if (a->used && a->pair == pair) ++l->pair_flows;
        }
        if (l->eligible && l->assigned < l->capacity && l->pair_flows < fewest)
            fewest = l->pair_flows;
    }
    for (size_t w = 0; w < d->count; ++w)
        if (d->loads[w].pair_flows > fewest) d->loads[w].eligible = false;
    return fewest;
}

static bool take_steer(struct dmesh_dispatcher *d, struct dmesh_session *s,
                       uint32_t dst_ip, uint16_t dst_port, struct steer *out)
{
    uint64_t now = membership_now_ms();
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        struct steer *st = &d->steers[i];
        if (!st->session) continue;
        if (now >= st->expires_ms) { memset(st, 0, sizeof(*st)); continue; }
        if (st->session == s && st->session_epoch == s->epoch &&
            st->dst_ip == dst_ip && st->dst_port == dst_port) {
            *out = *st;
            memset(st, 0, sizeof(*st));
            return true;
        }
    }
    return false;
}
static struct scale *find_scale(struct dmesh_dispatcher *d, const struct dmesh_session *s,
                                uint32_t ip, uint16_t port)
{
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        struct scale *e = &d->scales[i];
        if (e->session == s && e->session_epoch == s->epoch &&
            e->dst_ip == ip && e->dst_port == port) return e;
    }
    return NULL;
}

/* The flow-scaling hook: ask session s's clients of ip:port to keep count
 * streams to it, on the client flow `via` (NULL: the flow the entry used
 * before). count is clamped to the eligible workers, the most streams the
 * pair placement can put on distinct workers. Returns the count asked, or
 * -1 when no entry is free. */
static int dmesh_scale(struct dmesh_dispatcher *d, struct objects *o, struct dmesh_session *s,
                       uint32_t ip, uint16_t port, unsigned count, const struct dmesh_flow_key *via)
{
    unsigned eligible = 0;
    for (size_t w = 0; w < d->count; ++w)
        eligible += atomic_load(&d->workers[w].ready) && !atomic_load(&d->workers[w].departed);
    if (count > eligible) count = eligible;
    if (count < 1) count = 1;
    struct scale *e = find_scale(d, s, ip, port);
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS && !e; ++i) {
        struct scale *f = &d->scales[i];
        if (!f->session || !f->session->occupied || f->session->closing ||
            f->session->epoch != f->session_epoch) e = f;
    }
    if (!e) return -1;
    if (!++d->next_scale_token) ++d->next_scale_token;
    bool same = e->session == s && e->session_epoch == s->epoch;
    bool scaled_in = same && e->scaled_in;
    uint32_t flow_id = via ? via->flow_id : same ? e->flow_id : 0;
    uint32_t generation = via ? via->generation : same ? e->generation : 0;
    *e = (struct scale){.control = o, .session = s, .session_epoch = s->epoch,
        .dst_ip = ip, .dst_port = port, .count = count, .token = d->next_scale_token,
        .flow_id = flow_id, .generation = generation, .pending = true, .scaled_in = scaled_in};
    return (int)count;
}

static bool scale_rides(const struct assignment *a, const struct scale *e)
{
    return a->used && a->session == e->session && a->ready && !a->draining && !a->backend_token &&
           !a->close_pending && !a->lost_pending &&
           a->mode == DMESH_FLOW_MODE_CLIENT &&
           a->dst_ip == e->dst_ip && a->dst_port == e->dst_port;
}

/* The client flow a SCALE travels on: the one it was asked on or, once that
 * one is gone, another of the session's ready client flows to the
 * destination. NULL while the session has none: the SCALE waits for one. */
static struct assignment *scale_flow(struct dmesh_dispatcher *d, struct scale *e)
{
    struct assignment *a = find(d, e->session, e->flow_id);
    if (a && a->key.generation == e->generation && scale_rides(a, e)) return a;
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        a = &d->flows[i];
        if (scale_rides(a, e)) {
            e->flow_id = a->key.flow_id;
            e->generation = a->key.generation;
            return a;
        }
    }
    return NULL;
}

/* A SCALE unacknowledged this long is sent again: the flow it went on may
 * have closed before its host took it. A host applies a count idempotently. */
#define SCALE_RESEND_MS 1000

static void flush_scales(struct dmesh_dispatcher *d)
{
    uint64_t now = membership_now_ms();
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        struct scale *e = &d->scales[i];
        if (e->session && !e->pending && !e->acked && e->sent_ms && now - e->sent_ms >= SCALE_RESEND_MS)
            e->pending = true;
        if (!e->pending) continue;
        if (!e->session->occupied || e->session->closing || e->session->epoch != e->session_epoch) {
            e->pending = false;
            continue;
        }
        struct assignment *a = scale_flow(d, e);
        if (!a) continue;
        uint8_t payload[8];
        dmesh_session_put_u32(payload, e->count);
        dmesh_session_put_u32(payload + 4, e->token);
        if (dmesh_session_send(e->control, e->session, DMESH_SESSION_SCALE, a->key.flow_id,
                               a->key.generation, payload, sizeof(payload), 0) != DOCA_SUCCESS) continue;
        e->pending = false;
        e->sent_ms = now;
        fprintf(stderr, "[dispatcher] scale session=%lu/%lu flow=%u/%u dst=%08x:%u count=%u token=%u unix_ns=%llu\n",
                session_id(d, e->control, e->session), e->session_epoch, a->key.flow_id,
                a->key.generation, e->dst_ip, e->dst_port, e->count, e->token,
                (unsigned long long)realtime_ns());
    }
}

static void scale_due(struct dmesh_dispatcher *d)
{
    if (!d->scale_after_ms) return;
    uint64_t now = membership_now_ms();
    for (unsigned i = 0; d->scale_in_after_ms && i < DMESH_MAX_CONNECTIONS; ++i) {
        struct scale *e = &d->scales[i];
        if (!e->session || e->pending || e->scaled_in || e->count < 2 || !e->sent_ms ||
            now - e->sent_ms < d->scale_in_after_ms) continue;
        if (dmesh_scale(d, e->control, e->session, e->dst_ip, e->dst_port, 1, NULL) > 0)
            e->scaled_in = true;
    }
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        struct assignment *a = &d->flows[i];
        if (!a->used || !a->ready || a->backend_token || a->close_pending || a->lost_pending ||
            a->session->closing ||
            a->mode != DMESH_FLOW_MODE_CLIENT ||
            now - a->ready_ms < d->scale_after_ms ||
            find_scale(d, a->session, a->dst_ip, a->dst_port))
            continue;
        (void)dmesh_scale(d, a->control, a->session, a->dst_ip, a->dst_port, d->scale_count, &a->key);
    }
}

static uint64_t monotonic_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* A thread's user + system CPU in clock ticks, or UINT64_MAX when unreadable. */
static uint64_t thread_ticks(int tid)
{
    char path[64], line[512];
    snprintf(path, sizeof(path), "/proc/self/task/%d/stat", tid);
    FILE *f = fopen(path, "r");
    if (!f) return UINT64_MAX;
    char *ok = fgets(line, sizeof(line), f);
    fclose(f);
    char *p = ok ? strrchr(line, ')') : NULL;
    unsigned long utime = 0, stime = 0;
    /* After "pid (comm)": state, then fields 4..13, then utime and stime. */
    if (!p || sscanf(p + 1, " %*c %*d %*d %*d %*d %*d %*u %*u %*u %*u %*u %lu %lu",
                     &utime, &stime) != 2) return UINT64_MAX;
    return (uint64_t)utime + stime;
}

/* DMESH_WORKER_INSTR: the instructions per second worker w's thread retired
 * over the last period, all of its work counted (flows, backend connections,
 * the DMA driver), from a counter opened on the thread when its tid is known.
 * The event matches the proxy's per-flow counter (INST_RETIRED, user and
 * kernel), so the two compare. */
static void worker_instr_sample(struct dmesh_dispatcher *d, size_t w, int tid, uint64_t period)
{
    struct dmesh_worker_mailbox *m = &d->workers[w];
    d->loads[w].worker_instr_ps = 0;
    d->loads[w].worker_instr_valid = false;
    if (tid != m->instr_tid) {
        if (m->instr_fd >= 0) close(m->instr_fd);
        m->instr_fd = -1;
        m->instr_tid = tid;
        m->instr_sampled = false;
        if (!tid) return;
        struct perf_event_attr attr = {.type = PERF_TYPE_RAW, .size = sizeof(attr),
                                       .config = 0x08 /* INST_RETIRED */, .exclude_hv = 1};
        m->instr_fd = (int)syscall(SYS_perf_event_open, &attr, tid, -1, -1, PERF_FLAG_FD_CLOEXEC);
        if (m->instr_fd < 0)
            fprintf(stderr, "[dispatcher] worker=%zu instruction counter: %s\n", w, strerror(errno));
        m->instr_prev = 0;
    }
    uint64_t v;
    if (m->instr_fd < 0 || read(m->instr_fd, &v, sizeof(v)) != (ssize_t)sizeof(v)) {
        m->instr_sampled = false;
        return;
    }
    if (period && m->instr_sampled && v >= m->instr_prev) {
        d->loads[w].worker_instr_ps = (v - m->instr_prev) * 1000000000ull / period;
        d->loads[w].worker_instr_valid = true;
    }
    m->instr_prev = v;
    m->instr_sampled = true;
}

/* Samples every ready client flow's statistics and each worker's busy time,
 * into the assignments and loads[] that placement sees. */
static void flowstat_due(struct dmesh_dispatcher *d)
{
    if (!d->flowstat_ms) return;
    uint64_t now_ms = membership_now_ms();
    if (now_ms < d->flowstat_next_ms) return;
    d->flowstat_next_ms = now_ms + d->flowstat_ms;
    uint64_t now = monotonic_ns(), period = d->flowstat_ns ? now - d->flowstat_ns : 0;
    d->flowstat_ns = now;
    unsigned flows[d->count];
    uint64_t instr_total = 0, measured = 0;
    for (size_t w = 0; w < d->count; ++w) {
        d->loads[w].rps = d->loads[w].flow_cpu_permille = 0;
        d->loads[w].flow_instr_ps = 0;
        flows[w] = 0;
    }
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        struct assignment *a = &d->flows[i];
        if (!a->used || !a->ready || a->backend_token ||
            a->mode != DMESH_FLOW_MODE_CLIENT)
            continue;
        size_t w = a->location.worker;
        const struct dmesh_conn *c = &d->workers[w].objs->conns[a->location.slot];
        uint64_t v[DMESH_FLOW_STATS];
        for (int k = 0; k < DMESH_FLOW_STATS; ++k)
            v[k] = __atomic_load_n(&c->flow_stats[k], __ATOMIC_RELAXED);
        /* The first sample, or counters that restarted, only set a baseline. */
        bool baseline = !a->stat_ns || v[0] < a->stat_prev[0] || v[1] < a->stat_prev[1];
        uint64_t dt = now - a->stat_ns;
        if (!baseline && dt) {
            uint64_t req = v[0] - a->stat_prev[0], cpu = v[1] - a->stat_prev[1];
            a->rps = (unsigned)(req * 1000000000ull / dt);
            a->cpu_permille = (unsigned)(cpu * 1000 / dt);
            a->cpu_ns_per_req = req ? (unsigned)(cpu / req) : 0;
            a->residence_us = req ? (unsigned)((v[2] - a->stat_prev[2]) / req / 1000) : 0;
            a->backend_us = req ? (unsigned)((v[3] - a->stat_prev[3]) / req / 1000) : 0;
            if (req) a->instr_per_req = (unsigned)((v[4] - a->stat_prev[4]) / req);
            a->stat_valid = true;
            d->loads[w].rps += a->rps;
            d->loads[w].flow_cpu_permille += a->cpu_permille;
            d->loads[w].flow_instr_ps += (uint64_t)a->rps * a->instr_per_req;
            instr_total += (uint64_t)a->rps * a->instr_per_req;
            ++measured;
            ++flows[w];
            if (d->flowstat_log)
                fprintf(stderr, "[dispatcher] flowstat worker=%zu slot=%u flow=%u/%u session=%lu/%lu pair=%016llx rps=%u cpu_permille=%u cpu_ns_per_req=%u residence_us=%u backend_us=%u instr_per_req=%u unix_ns=%llu\n",
                        w, a->location.slot, a->key.flow_id, a->key.generation,
                        a->key.session_id, a->key.session_epoch, (unsigned long long)a->pair,
                        a->rps, a->cpu_permille, a->cpu_ns_per_req, a->residence_us,
                        a->backend_us, a->instr_per_req, (unsigned long long)realtime_ns());
        }
        a->stat_ns = now;
        memcpy(a->stat_prev, v, sizeof(v));
    }
    d->flow_instr_mean = measured ? instr_total / measured : 0;
    long hz = sysconf(_SC_CLK_TCK);
    for (size_t w = 0; w < d->count; ++w) {
        int tid = atomic_load(&d->workers[w].tid);
        uint64_t ticks = tid ? thread_ticks(tid) : UINT64_MAX;
        d->loads[w].busy_valid = period && hz > 0 && ticks != UINT64_MAX &&
            d->workers[w].busy_sampled && d->workers[w].busy_tid == tid && ticks >= d->workers[w].busy_ticks;
        if (d->loads[w].busy_valid)
            d->loads[w].busy_permille = (unsigned)((ticks - d->workers[w].busy_ticks) *
                1000000000000ull / (uint64_t)hz / period);
        else d->loads[w].busy_permille = 0;
        d->workers[w].busy_ticks = ticks;
        d->workers[w].busy_sampled = ticks != UINT64_MAX;
        d->workers[w].busy_tid = tid;
        if (d->worker_instr) worker_instr_sample(d, w, tid, period);
        if (d->flowstat_log && period)
            fprintf(stderr, "[dispatcher] workerstat worker=%zu flows=%u rps=%u flow_cpu_permille=%u busy_permille=%u flow_instr_ps=%llu worker_instr_ps=%llu unix_ns=%llu\n",
                    w, flows[w], d->loads[w].rps, d->loads[w].flow_cpu_permille,
                    d->loads[w].busy_permille, (unsigned long long)d->loads[w].flow_instr_ps,
                    (unsigned long long)d->loads[w].worker_instr_ps,
                    (unsigned long long)realtime_ns());
    }
    pending_instr(d);
    if (d->peer_ops && d->peer_ops->load_publish && d->flowstat_ms <= UINT64_MAX/3000000ull)
        d->peer_ops->load_publish(d->peer_node,d->loads,d->count,d->flowstat_ms*1000000ull);
}

static int select_peer_worker(struct dmesh_dispatcher *d,const struct dmesh_flow_spec *f,size_t cursor)
{
    if (d->p2c && !f->migration)
        return peer_stride_select(d->loads, d->count, cursor);
    if (d->flowstat_ms && d->policy.select==dmesh_placement_least_instructions.select &&
        d->peer_ops && d->peer_ops->load_select) {
        int selected=d->peer_ops->load_select(d->peer_node,f,d->loads,d->count,cursor);
        if (selected!=-2) return selected;
    }
    int selected = d->policy.select(f,d->loads,d->count,cursor,d->policy.context);
    if (f->migration && selected >= 0) {
        if (f->current_worker >= d->count || (size_t)selected >= d->count) return -1;
        const struct dmesh_worker_load *current = &d->loads[f->current_worker];
        const struct dmesh_worker_load *target = &d->loads[selected];
        uint64_t current_load = current->flow_instr_ps + current->pending_instr_ps;
        uint64_t target_load = target->flow_instr_ps + target->pending_instr_ps;
        /* Assigned-flow/cursor tie breaks are useful for new OPENs, but are
         * not a load reduction that justifies draining an existing flow. */
        if (target_load >= current_load) return -1;
    }
    return selected;
}
static bool filter_peer_workers(struct dmesh_dispatcher *d,const struct dmesh_flow_spec *f)
{
    return d->peer_ops && d->peer_ops->filter_workers &&
           d->peer_ops->filter_workers(d->peer_node,f,d->loads,d->count);
}

/* Both paths place the reconnect under the pair and pending-load rules.
 * Destinations with a remote endpoint additionally require healthy lanes,
 * a measured source/target CPU gap and a lower destination load. */
static int migration_target(struct dmesh_dispatcher *d, const struct assignment *a, bool *remote)
{
    size_t from = a->location.worker;
    if (from >= d->count) return -1;
    for (size_t w = 0; w < d->count; ++w)
        d->loads[w].eligible = w != from && atomic_load(&d->workers[w].ready) &&
                               !atomic_load(&d->workers[w].departed);
    pending_instr(d);
    struct dmesh_flow_spec spec = {
        .session_id = a->key.session_id, .session_epoch = a->key.session_epoch,
        .flow_id = a->key.flow_id, .generation = a->key.generation, .mode = a->mode,
        .service_ip = a->dst_ip, .service_port = a->dst_port,
        .migration = true, .current_worker = (uint32_t)from,
    };
    int to = -1;
    *remote = filter_peer_workers(d, &spec);
    if (*remote) {
        const struct dmesh_worker_load *source = &d->loads[from];
        if (!source->busy_valid || source->busy_permille < d->migrate_source_busy_min_permille)
            goto restore_eligibility;
        for (size_t w = 0; w < d->count; ++w) {
            struct dmesh_worker_load *target = &d->loads[w];
            target->eligible &= target->busy_valid && source->busy_permille >= target->busy_permille &&
                source->busy_permille - target->busy_permille >= d->migrate_busy_diff_min_permille;
        }
    }
    pair_restrict(d, a->pair);
    size_t cursor = (from + 1) % d->count;
    to = *remote ? select_peer_worker(d, &spec, cursor) :
        d->policy.select(&spec, d->loads, d->count, cursor, d->policy.context);
    if (d->flowstat_log) {
        /* Each worker as eligible:measured+pending instructions per second. */
        char loads[1024];
        size_t n = 0;
        for (size_t w = 0; w < d->count && n < sizeof(loads); ++w)
            n += (size_t)snprintf(loads + n, sizeof(loads) - n, "%s%d:%llu+%llu", w ? "," : "",
                                  d->loads[w].eligible, (unsigned long long)d->loads[w].flow_instr_ps,
                                  (unsigned long long)d->loads[w].pending_instr_ps);
        fprintf(stderr, "[dispatcher] migrate-target flow=%u/%u from=%zu to=%d loads=%s unix_ns=%llu\n",
                a->key.flow_id, a->key.generation, from, to, loads, (unsigned long long)realtime_ns());
    }
restore_eligibility:
    for (size_t w = 0; w < d->count; ++w)
        d->loads[w].eligible = atomic_load(&d->workers[w].ready) && !atomic_load(&d->workers[w].departed);
    return to >= 0 && (size_t)to != from ? to : -1;
}

/* Abort preparation without touching the source connection. Invalidate every
 * outstanding replacement so a late READY cannot complete a subsequent try. */
static void migration_abort(struct dmesh_dispatcher *d, size_t index, uint64_t now)
{
    struct assignment *old = &d->flows[index];
    for (unsigned j = 0; j < DMESH_MAX_CONNECTIONS; ++j) {
        struct steer *st = &d->steers[j];
        if (st->session && st->replaced == index && same_key(&st->replaced_key, &old->key))
            memset(st, 0, sizeof(*st));
    }
    for (size_t j = 0; j < d->count * DMESH_MAX_CONNECTIONS; ++j) {
        struct assignment *a = &d->flows[j];
        if (a->replaces && a->replaced == index && same_key(&a->replaced_key, &old->key))
            a->replaces = false;
    }
    old->awaiting_spare = old->draining = old->drain_pending = false;
    old->ready_ms = now; /* Pace retries, including unsupported Host bindings. */
}

/* The load worker w last reported, or 0 once the report is three periods
 * old: an idle event-mode worker sleeps and stops reporting. */
static uint64_t self_load(struct dmesh_dispatcher *d, size_t w, uint64_t now)
{
    uint64_t at = atomic_load(&d->workers[w].self_instr_ms);
    return at && now - at <= 3 * d->load_ms ? atomic_load(&d->workers[w].self_instr_ps) : 0;
}

/* A client flow that may be drained or scaled now. */
static bool movable(const struct assignment *a)
{
    return a->used && a->ready && !a->draining && !a->backend_token &&
           !a->close_pending && !a->lost_pending && !a->session->closing &&
           a->mode == DMESH_FLOW_MODE_CLIENT;
}

/* Starts the migration of movable flow i to migration_target(). With limit,
 * the target must stay under that many instructions per second with the
 * flow's cost added to what its thread reported, or it is refused. False
 * when nothing was started. */
static bool migrate_flow(struct dmesh_dispatcher *d, size_t i, uint64_t now, uint64_t limit,
                         uint64_t cost_ps)
{
    struct assignment *a = &d->flows[i];
    size_t from = a->location.worker;
    bool remote;
    int target = migration_target(d, a, &remote);
    if (target < 0) return false;
    if (remote) {
        /* Peer PREPARE and the next OPEN share a session/destination key. */
        for (size_t j = 0; j < d->count * DMESH_MAX_CONNECTIONS; ++j) {
            const struct assignment *other = &d->flows[j];
            if (other->used && other->awaiting_spare && other->session == a->session &&
                other->dst_ip == a->dst_ip && other->dst_port == a->dst_port) return false;
        }
    }
    struct steer *st = NULL;
    for (unsigned j = 0; j < DMESH_MAX_CONNECTIONS && !st; ++j)
        if (!d->steers[j].session || now >= d->steers[j].expires_ms) st = &d->steers[j];
    if (!st) return false;
    size_t to = (size_t)target;
    if (limit) {
        /* What the target reported, plus the flows already steered to it
         * that have not reconnected there yet. */
        uint64_t coming = 0;
        for (unsigned j = 0; j < DMESH_MAX_CONNECTIONS; ++j)
            if (d->steers[j].session && now < d->steers[j].expires_ms && d->steers[j].worker == to)
                coming += d->steers[j].instr_ps;
        if (self_load(d, to, now) + coming + cost_ps >= limit) return false;
    }
    uint64_t cost = a->stat_valid ? (uint64_t)a->rps * a->instr_per_req : d->flow_instr_mean;
    *st = (struct steer){.session = a->session, .session_epoch = a->session->epoch,
        .expires_ms = now + d->steer_ms, .dst_ip = a->dst_ip, .dst_port = a->dst_port,
        .worker = (uint32_t)to, .replaces = remote || d->migrate_spare, .replaced = i,
        .replaced_key = a->key, .instr_ps = cost};
    a->draining = true;
    a->peer_spare = remote;
    if (st->replaces) {
        if (dmesh_session_send(a->control, a->session, DMESH_SESSION_PREPARE, a->key.flow_id,
                               a->key.generation, NULL, 0, 0) == DOCA_SUCCESS) {
            a->spare_worker = (uint32_t)to;
            a->awaiting_spare = true;
            a->spare_deadline_ms = now + d->steer_ms;
        } else if (remote) {
            migration_abort(d, i, now);
            return false;
        } else {
            st->replaces = false;
            a->drain_pending = true;
        }
    } else {
        a->drain_pending = true;
    }
    ++d->migrations;
    fprintf(stderr, "[dispatcher] migrate session=%lu/%lu flow=%u/%u from=%zu slot=%u to=%zu n=%lu unix_ns=%llu\n",
            a->key.session_id, a->key.session_epoch, a->key.flow_id, a->key.generation,
            from, a->location.slot, to, d->migrations, (unsigned long long)realtime_ns());
    return true;
}

static void migrate_due(struct dmesh_dispatcher *d)
{
    if (d->count < 2) return;
    uint64_t now = membership_now_ms();
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        struct assignment *a = &d->flows[i];
        if (a->used && a->awaiting_spare && now >= a->spare_deadline_ms) {
            if (a->peer_spare) {
                migration_abort(d, i, now);
            } else {
                a->awaiting_spare = false;
                a->drain_pending = true;
            }
            fprintf(stderr, "[dispatcher] spare-timeout flow=%u/%u unix_ns=%llu\n",
                    a->key.flow_id, a->key.generation, (unsigned long long)realtime_ns());
        }
    }
    if (!d->migrate_period_ms) return;
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        if (d->migrate_max && d->migrations >= d->migrate_max) return;
        if (!movable(&d->flows[i]) || now - d->flows[i].ready_ms < d->migrate_period_ms) continue;
        (void)migrate_flow(d, i, now, 0, 0);
    }
}

/* What a measured client flow costs its worker: the instructions per second
 * it retires or, while the proxy counts no instructions, its CPU time. */
static uint64_t flow_cost(const struct dmesh_dispatcher *d, const struct assignment *a)
{
    if (!a->used || !a->ready || a->backend_token || !a->stat_valid ||
        a->mode != DMESH_FLOW_MODE_CLIENT) return 0;
    return d->flow_instr_mean ? (uint64_t)a->rps * a->instr_per_req : a->cpu_permille;
}

/* Worker w reported its client flows over the threshold, at load
 * instructions per second. Migration first: flows are moved away until the
 * worker is under the threshold, each to the placement policy's worker if
 * that one stays under the threshold with the flow added. Each step takes
 * the smallest flow that alone gets the worker under, or failing that the
 * largest; a flow no worker has room for is passed over, and so is one a
 * migration placed here less than flow_cooldown_ms ago. If the worker is
 * still over after that, the destination of its largest remaining flow is
 * scaled out, so that the flow no worker could take whole is split. */
static void overload(struct dmesh_dispatcher *d, size_t w, const struct message *m)
{
    uint64_t load = dmesh_session_get_u64(m->payload), now = membership_now_ms();
    struct dmesh_worker_mailbox *b = &d->workers[w];
    if (!d->autoscale || now < b->act_after_ms) return;
    size_t base = w * DMESH_MAX_CONNECTIONS;
    uint64_t total = 0, cost[DMESH_MAX_CONNECTIONS];
    bool open[DMESH_MAX_CONNECTIONS];   /* may still be migrated in this pass */
    unsigned flows = 0, moved_flows = 0, count = 0, share = 0;
    const char *why = "";
    bool scaled = false;
    for (size_t s = 0; s < DMESH_MAX_CONNECTIONS; ++s) {
        const struct assignment *a = &d->flows[base + s];
        cost[s] = flow_cost(d, a);
        total += cost[s];
        flows += cost[s] != 0;
        open[s] = cost[s] && movable(a) && !(a->moved_ms && now - a->moved_ms < d->flow_cooldown_ms);
    }
    /* Flow costs as shares of the reported load (the two are measured over
     * different periods), and what must leave to get under the threshold. */
    for (size_t s = 0; total && s < DMESH_MAX_CONNECTIONS; ++s)
        cost[s] = (uint64_t)((unsigned __int128)cost[s] * load / total);
    uint64_t need = load >= d->overload_instr_ps ? load - d->overload_instr_ps + 1 : 1, moved = 0;
    while (moved < need) {
        size_t pick = SIZE_MAX;
        for (size_t s = 0; s < DMESH_MAX_CONNECTIONS; ++s) {
            if (!open[s]) continue;
            bool covers = cost[s] >= need - moved, best = pick != SIZE_MAX && cost[pick] >= need - moved;
            if (pick == SIZE_MAX || (covers && (!best || cost[s] < cost[pick])) ||
                (!covers && !best && cost[s] > cost[pick])) pick = s;
        }
        if (pick == SIZE_MAX) break;
        open[pick] = false;
        if (!migrate_flow(d, base + pick, now, d->overload_instr_ps, cost[pick])) continue;
        moved += cost[pick];
        ++moved_flows;
    }
    if (moved < need) {
        /* Migration alone does not get the worker under: split the largest
         * flow still here, if its clients can take one more stream and some
         * other worker is under the threshold. */
        size_t largest = SIZE_MAX;
        for (size_t s = 0; s < DMESH_MAX_CONNECTIONS; ++s)
            if (cost[s] && movable(&d->flows[base + s]) && (largest == SIZE_MAX || cost[s] > cost[largest]))
                largest = s;
        if (largest == SIZE_MAX) {
            why = flows ? "no flow left to move or split" : "no measured flow";
        } else {
            struct assignment *a = &d->flows[base + largest];
            share = (unsigned)(cost[largest] * 100 / (load ? load : 1));
            unsigned eligible = 0;
            bool room = false;
            for (size_t i = 0; i < d->count; ++i) {
                bool up = atomic_load(&d->workers[i].ready) && !atomic_load(&d->workers[i].departed);
                eligible += up;
                room |= up && i != w && self_load(d, i, now) < d->overload_instr_ps;
            }
            struct scale *e = find_scale(d, a->session, a->dst_ip, a->dst_port);
            /* Clients that applied a SCALE to none of their connections
             * keep one stream; an unacknowledged SCALE is still being sent. */
            bool refused = e && e->acked && !e->applied;
            count = e ? e->count : 1;
            if (!room) why = "no worker below the threshold";
            else if (e && !e->acked) why = "scale in flight";
            else if (refused) why = "clients do not scale";
            else if (count >= eligible) why = "on every worker";
            else if (dmesh_scale(d, a->control, a->session, a->dst_ip, a->dst_port, count + 1, &a->key) > (int)count) {
                scaled = true;
                ++count;
            } else why = "no scale entry";
        }
    }
    const char *action = scaled ? (moved_flows ? "migrate+scale" : "scale") : moved_flows ? "migrate" : "none";
    if (scaled || moved_flows) b->act_after_ms = now + d->cooldown_ms;
    fprintf(stderr, "[dispatcher] overload worker=%zu instr_ps=%llu threshold=%llu flows=%u largest_share=%u action=%s count=%u moved=%u why=\"%s\" unix_ns=%llu\n",
            w, (unsigned long long)load, (unsigned long long)d->overload_instr_ps, flows, share,
            action, count, moved_flows, why, (unsigned long long)realtime_ns());
}

void dmesh_dispatcher_request(struct objects *o, struct dmesh_session *s,
                              const struct dmesh_session_header *h, const void *payload)
{
    struct dmesh_dispatcher *d = o->dispatcher;
    struct peer_local_registration registration = {0};
    if (d->local_control && !peer_authority_session(
            local_control_session_authority(d->local_control), session_id(d, o, s),
            s->epoch, &registration)) {
        s->closing = true;
        dmesh_dispatcher_session_lost(o, s);
        return;
    }
    if (h->type == DMESH_SESSION_LISTEN) {
        const uint8_t *p = payload;
        uint32_t ip = dmesh_session_get_u32(p), port = dmesh_session_get_u32(p + 4);
        struct dmesh_session *existing = listener(d, ip, (uint16_t)port);
        s->listen_status = (!ip || !port || port > UINT16_MAX) ? EINVAL :
            ((existing && existing != s) || (s->listen_port &&
                (s->listen_ip != ip || s->listen_port != port))) ? EADDRINUSE : 0;
        if (d->local_control && ip != htonl(registration.pod_ip))
            s->listen_status = EACCES;
        if (!s->listen_status) s->listen_status = remember_listener(d, ip, (uint16_t)port);
        if (!s->listen_status) { s->listen_ip = ip; s->listen_port = (uint16_t)port; }
        s->listen_pending = true;
        return;
    }
    if (h->type == DMESH_SESSION_BACKEND_REJECT) {
        uint32_t worker = dmesh_session_get_u32(payload);
        if (worker < d->count && s->backend[worker].token == h->generation) {
            /* Only a request without an admitted flow may be rejected. */
            bool admitted = false;
            for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot) {
                struct assignment *a = &d->flows[worker * DMESH_MAX_CONNECTIONS + slot];
                admitted |= a->used && a->session == s && a->backend_token == h->generation;
            }
            if (!admitted) s->backend[worker].token = 0;
        }
        return;
    }
    if (h->type == DMESH_SESSION_SCALE_ACK) {
        for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
            struct scale *e = &d->scales[i];
            if (e->session != s || e->session_epoch != s->epoch ||
                e->token != dmesh_session_get_u32(payload))
                continue;
            e->acked = true;
            e->applied = dmesh_session_get_u32(payload + 4);
            fprintf(stderr, "[dispatcher] scale-ack session=%lu/%lu dst=%08x:%u count=%u applied=%u unix_ns=%llu\n",
                    session_id(d, o, s), s->epoch, e->dst_ip, e->dst_port, e->count, e->applied,
                    (unsigned long long)realtime_ns());
        }
        return;
    }
    if (!h->flow_id || h->flow_id > DMESH_MAX_CONNECTIONS) return;
    unsigned idx = h->flow_id - 1;
    struct assignment *a = find(d, s, h->flow_id);
    if (h->type == DMESH_SESSION_SHUTDOWN) {
        if (a && a->key.generation == h->generation) {
            a->shut_descs = dmesh_session_get_u64(payload);
            a->shut_pending = true;  /* durable like CLOSE */
        }
        return;
    }
    if (h->type == DMESH_SESSION_SPARE_READY) {
        if (!a || a->key.generation != h->generation || !a->replaces) return;
        struct assignment *old = &d->flows[a->replaced];
        if (old->used && same_key(&old->key, &a->replaced_key) && old->awaiting_spare) {
            if (old->peer_spare) {
                if (!a->ready || a->close_pending || a->lost_pending || a->draining || s->closing ||
                    old->close_pending || old->lost_pending) return;
                uint64_t now = membership_now_ms();
                struct dmesh_flow_spec spec = {.session_id = old->key.session_id,
                    .session_epoch = old->key.session_epoch, .mode = old->mode,
                    .service_ip = old->dst_ip, .service_port = old->dst_port};
                for (size_t w = 0; w < d->count; ++w) d->loads[w].eligible = true;
                filter_peer_workers(d, &spec);
                if (now >= old->spare_deadline_ms || a->location.worker != old->spare_worker ||
                    !d->loads[a->location.worker].eligible || !atomic_load(&d->workers[a->location.worker].ready) ||
                    atomic_load(&d->workers[a->location.worker].departed)) {
                    migration_abort(d, a->replaced, now);
                    return;
                }
            }
            old->awaiting_spare = false;
            old->drain_pending = true;
            fprintf(stderr, "[dispatcher] spare-ready flow=%u/%u owner=%u replaces=%u/%u unix_ns=%llu\n",
                    h->flow_id, h->generation, a->location.worker, old->key.flow_id,
                    old->key.generation, (unsigned long long)realtime_ns());
        }
        a->replaces = false;
        return;
    }
    if (h->type == DMESH_SESSION_CLOSE) {
        if (a && a->key.generation == h->generation) {
            a->close_pending = true; /* durable, including queue saturation */
        } else if (!a && h->generation >= s->generation[idx]) {
            s->generation[idx] = h->generation;
            s->closed[idx] = true;
            s->close_status[idx] = 0;
            s->close_pending[idx] = true;
        } else {
            (void)dmesh_session_send(o, s, DMESH_SESSION_CLOSED, h->flow_id,
                                     h->generation, NULL, 0, 0);
        }
        return;
    }
    bool backend = h->type == DMESH_SESSION_BACKEND_OPEN;
    uint32_t requested_worker = 0, request_token = 0;
    size_t base = sizeof(struct dmesh_export_metadata_msg) + (backend ? 8 : 0);
    if ((h->type != DMESH_SESSION_OPEN && !backend) || h->payload_len != base) {
        reply_error(o, s, h, EINVAL); return;
    }
    if (h->generation < s->generation[idx] ||
        (h->generation == s->generation[idx] && s->closed[idx])) {
        reply_error(o, s, h, ESTALE); return;
    }
    if (a) {
        if (a->key.generation != h->generation) reply_error(o, s, h, EBUSY);
        else if (a->ready)
            (void)dmesh_session_send(o, s, DMESH_SESSION_READY, h->flow_id, h->generation, NULL, 0, 0);
        return;
    }
    if (s->close_pending[idx]) { reply_error(o, s, h, EBUSY); return; }
    if (backend) {
        requested_worker = dmesh_session_get_u32(payload);
        request_token = dmesh_session_get_u32((const uint8_t *)payload + 4);
        if (requested_worker >= d->count || !request_token ||
            s->backend[requested_worker].token != request_token) {
            reply_error(o, s, h, ESTALE); return;
        }
        /* A malicious/duplicated reply may not admit a second flow. */
        for (unsigned slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot) {
            struct assignment *b = &d->flows[requested_worker * DMESH_MAX_CONNECTIONS + slot];
            if (b->used && b->session == s && b->backend_token == request_token) {
                reply_error(o, s, h, EBUSY); return;
            }
        }
        payload = (const uint8_t *)payload + 8;
    }
    struct dmesh_export_metadata_msg metadata;
    memcpy(&metadata, payload, sizeof(metadata));
    if (d->local_control) {
        /* A host-provided workload label is not evidence. The L7 bridge must
         * obtain the complete verified identity through the session lookup. */
        memset(metadata.flow.src_workload, 0, sizeof(metadata.flow.src_workload));
        metadata.flow.src_ip = htonl(registration.pod_ip);
    }
    bool backend_mode = metadata.flow.mode == DMESH_FLOW_MODE_BACKEND;
    if (!DMESH_FLOW_MODE_VALID(metadata.flow.mode) || backend != backend_mode ||
        (backend && (metadata.flow.dst_ip != s->listen_ip ||
            metadata.flow.dst_port != s->listen_port))) {
        reply_error(o, s, h, EINVAL); return;
    }
    struct dmesh_flow_spec spec = {
        .session_id = session_id(d, o, s), .session_epoch = s->epoch,
        .flow_id = h->flow_id, .generation = h->generation, .mode = metadata.flow.mode,
        .service_ip = metadata.flow.dst_ip, .service_port = metadata.flow.dst_port,
    };
    uint64_t pair = backend ? 0 : pair_key(&metadata.flow);
    for (size_t i = 0; i < d->count; ++i)
        d->loads[i].eligible = atomic_load(&d->workers[i].ready) && !atomic_load(&d->workers[i].departed);
    bool remote = false;
    if (!backend) {
        pending_instr(d);
        remote = filter_peer_workers(d, &spec);
    }
    unsigned pair_fewest = backend ? 0 : pair_restrict(d, pair);
    int owner;
    if (backend) owner = (int)requested_worker;
    else if (remote) owner = select_peer_worker(d, &spec, d->p2c ? d->p2c_cursor : d->cursor);
    else owner = d->policy.select(&spec, d->loads, d->count, d->cursor, d->policy.context);
    for (size_t i = 0; i < d->count; ++i)   /* the steer below sees every worker */
        d->loads[i].eligible = atomic_load(&d->workers[i].ready) && !atomic_load(&d->workers[i].departed);
    if (!backend) filter_peer_workers(d,&spec); /* A saved steer may predate lane failure. */
    struct steer steer = {0};
    int steered = !backend && take_steer(d, s, metadata.flow.dst_ip, metadata.flow.dst_port, &steer) ?
        (int)steer.worker : -1;
    if (steered >= 0 && d->loads[steered].eligible &&
        d->loads[steered].assigned < DMESH_MAX_CONNECTIONS)
        owner = steered;
    else
        steered = -1;
    if (!backend && steered < 0 && steer.replaces &&
        steer.replaced < d->count * DMESH_MAX_CONNECTIONS) {
        struct assignment *old = &d->flows[steer.replaced];
        if (old->used && same_key(&old->key, &steer.replaced_key) && old->awaiting_spare && old->peer_spare)
            migration_abort(d, steer.replaced, membership_now_ms());
    }
    if (owner < 0 || (size_t)owner >= d->count || !d->loads[owner].eligible ||
        d->loads[owner].assigned >= DMESH_MAX_CONNECTIONS) {
        reply_error(o, s, h, ENOSPC); return;
    }
    unsigned slot;
    for (slot = 0; slot < DMESH_MAX_CONNECTIONS; ++slot)
        if (!d->flows[owner * DMESH_MAX_CONNECTIONS + slot].used) break;
    if (slot == DMESH_MAX_CONNECTIONS) { reply_error(o, s, h, ENOSPC); return; }
    a = &d->flows[owner * DMESH_MAX_CONNECTIONS + slot];
    *a = (struct assignment){.used = true, .opening = true, .control = o, .session = s,
        .key = {spec.session_id, spec.session_epoch, h->flow_id, h->generation},
        .location = {.worker = (uint32_t)owner, .slot = slot, .ownership_epoch = 1},
        .backend_token = request_token, .mode = metadata.flow.mode,
        .dst_ip = metadata.flow.dst_ip, .dst_port = metadata.flow.dst_port, .pair = pair,
        .moved_ms = steered >= 0 ? membership_now_ms() : 0,
        .replaces = steered >= 0 && steer.replaces, .replaced = steer.replaced,
        .replaced_key = steer.replaced_key};
    struct message m = {.key = a->key, .location = a->location, .type = OPEN, .length = sizeof(metadata),
                        .tails = s->tails};
    memcpy(m.payload, &metadata, sizeof(metadata));
    if (!admit(&d->workers[owner], &m)) {
        memset(a, 0, sizeof(*a)); reply_error(o, s, h, EAGAIN); return;
    }
    ++d->loads[owner].assigned;
    ++d->loads[owner].opening;
    if (remote && d->p2c) d->p2c_cursor = peer_stride_next(owner, d->count);
    else if (!backend) d->cursor = ((size_t)owner + 1) % d->count;
    if (!backend) backend_follow(d, (size_t)owner);
    s->generation[idx] = h->generation;
    s->closed[idx] = false;
    s->close_status[idx] = 0;
    wake(d->workers[owner].fd);
    fprintf(stderr, "[dispatcher] session=%lu/%lu flow=%u/%u owner=%d slot=%u epoch=1 backend=%d steered=%d pair=%016llx pair_on_owner=%u pair_fewest=%u unix_ns=%llu\n",
            a->key.session_id, a->key.session_epoch, h->flow_id, h->generation, owner, slot, backend,
            steered >= 0, (unsigned long long)pair, backend ? 0 : d->loads[owner].pair_flows,
            pair_fewest, (unsigned long long)realtime_ns());
}

void dmesh_dispatcher_session_lost(struct objects *o, struct dmesh_session *s)
{
    struct dmesh_dispatcher *d = o->dispatcher;
    peer_authority_retire_session(local_control_session_authority(d->local_control),
                                   session_id(d, o, s), s->epoch);
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i)
        if (d->flows[i].used && d->flows[i].session == s) d->flows[i].lost_pending = true;
    retire_session_listener(d, s);
}
bool dmesh_dispatcher_session_busy(struct objects *o, struct dmesh_session *s)
{
    struct dmesh_dispatcher *d = o->dispatcher;
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i)
        if (d->flows[i].used && d->flows[i].session == s) return true;
    return false;
}
bool dmesh_dispatcher_accepting(struct objects *o)
{
    struct dmesh_dispatcher *d = o->dispatcher;
    for (size_t i = 0; i < d->count; ++i)
        if (atomic_load(&d->workers[i].ready) && !atomic_load(&d->workers[i].departed)) return true;
    return false;
}

int dmesh_dispatcher_registration_required(struct objects *o)
{
    return o && o->dispatcher && o->dispatcher->local_control != NULL;
}

int dmesh_dispatcher_register(struct objects *o, struct dmesh_session *s,
                              const void *payload, size_t length)
{
    if (!o || !o->dispatcher || !s || !s->registration_challenged ||
        !payload || length != sizeof(struct dmesh_registration_assertion_msg))
        return EINVAL;

    struct dmesh_registration_assertion_msg assertion;
    memcpy(&assertion, payload, sizeof(assertion));
    struct dmesh_dispatcher *d = o->dispatcher;
    return local_control_session_register(d->local_control, session_id(d, o, s), s->epoch,
                                          s->registration_nonce, &assertion);
}

int dmesh_dispatcher_register_function(struct objects *o, struct dmesh_session *s)
{
    if (!o || !o->dispatcher || !o->dedicated_function || !s || !s->registration_challenged)
        return EINVAL;
    struct dmesh_dispatcher *d = o->dispatcher;
    struct peer_authority *authority = local_control_session_authority(d->local_control);
    uint64_t id = session_id(d, o, s);
    int error = peer_authority_register_function(authority, id, s->epoch, o->function_vhca,
                                                 s->registration_nonce);
    struct peer_local_registration r;
    if (!error && peer_authority_session(authority, id, s->epoch, &r))
        fprintf(stderr, "[dispatcher] session %llu on SF vhca %u is Pod %s (%s/%s, sa %s, %s, service %s)\n",
                (unsigned long long)id, o->function_vhca, r.identity.pod_uid, r.identity.namespace_name,
                r.identity.workload, r.identity.service_account, r.identity.pod_ip,
                r.identity.service_name[0] ? r.identity.service_name : "-");
    return error;
}

struct peer_authority *dmesh_dispatch_worker_authority(struct objects *o)
{
    if (!o || !o->mailbox)
        return NULL;
    return local_control_session_authority(o->mailbox->dispatcher->local_control);
}

int dmesh_dispatch_flow_origin(struct objects *o, unsigned slot, struct peer_flow_origin *out)
{
    if (!o || !out || slot >= DMESH_MAX_CONNECTIONS)
        return -EINVAL;
    memset(out, 0, sizeof(*out));

    struct peer_authority *authority = dmesh_dispatch_worker_authority(o);
    if (!authority)
        return 0;

    const struct dmesh_conn *conn = &o->conns[slot];
    struct peer_local_registration r;
    if (conn->state != DMESH_CONN_RUNNING ||
        !peer_authority_session(authority, conn->key.session_id, conn->key.session_epoch, &r))
        return -ESTALE;

    out->session_id = r.session_id;
    out->session_epoch = r.session_epoch;
    out->generation = r.peer.generation;
    out->channel_slot = r.peer.slot;
    memcpy(out->pod_uid, r.identity.pod_uid, sizeof(out->pod_uid));
    memcpy(out->namespace_name, r.identity.namespace_name, sizeof(out->namespace_name));
    memcpy(out->service_account, r.identity.service_account, sizeof(out->service_account));
    memcpy(out->service_name, r.identity.service_name, sizeof(out->service_name));
    return 1;
}

static void advance_peer_authority(struct dmesh_dispatcher *d)
{
    if (!d->local_control)
        return;

    local_control_session_progress(d->local_control);
    if (d->peer_ops)
        d->peer_ops->progress(d->peer_node);
    struct peer_authority *authority = local_control_session_authority(d->local_control);
    unsigned cursor = 0;
    struct peer_local_registration r;
    while (peer_authority_retiring(authority, &cursor, &r)) {
        bool busy = false;
        for (size_t c = 0; c < d->control_count; ++c) {
            struct objects *o = d->controls[c];
            for (unsigned i = 0; i < DMESH_MAX_SESSIONS; ++i) {
                struct dmesh_session *s = &o->sessions[i];
                if (!s->occupied || s->epoch != r.session_epoch ||
                    session_id(d, o, s) != r.session_id)
                    continue;

                if (!s->closing) {
                    s->closing = true;
                    dmesh_dispatcher_session_lost(o, s);
                }
                busy |= dmesh_dispatcher_session_busy(o, s) || s->sends_pending != 0;
            }
        }
        /* At this layer a flow reservation is retained until the owning
         * worker acknowledges reader detachment and physical DMA retirement. */
        if (!busy)
            (void)peer_authority_retired_done(authority, r.session_id, r.session_epoch);
    }
}
static void flush_commands(struct dmesh_dispatcher *d)
{
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        struct assignment *a = &d->flows[i];
        if (!a->used) continue;
        if (a->drain_pending) {
            struct message m = {.key = a->key, .location = a->location, .type = DRAIN};
            if (push(&d->workers[a->location.worker].requests, &m)) {
                a->drain_pending = false;
                wake(d->workers[a->location.worker].fd);
            }
        }
        if (!a->lost_pending && !a->close_pending && !a->shut_pending) continue;
        struct message m = {.key = a->key, .location = a->location,
                            .type = a->lost_pending ? LOST : a->close_pending ? CLOSE : SHUTDOWN};
        if (m.type == SHUTDOWN) { m.length = 8; dmesh_session_put_u64(m.payload, a->shut_descs); }
        if (push(&d->workers[a->location.worker].requests, &m)) {
            if (m.type == LOST) a->lost_pending = false;
            else if (m.type == CLOSE) a->close_pending = false;
            a->shut_pending = false;     /* sent, or moot after a close or loss */
            wake(d->workers[a->location.worker].fd);
        }
    }
}
static void flush_replies(struct dmesh_dispatcher *d)
{
    for (size_t w = 0; w < d->count; ++w) {
        struct message m;
        while (peek(&d->workers[w].replies, &m, false)) {
            if (m.type == BACKEND_DEMAND || m.type == OVERLOAD) {
                if (m.type == OVERLOAD) overload(d, w, &m);
                else backend_demand(d, w, &m);
                (void)peek(&d->workers[w].replies, &m, true);
                continue;
            }
            struct assignment *a = m.location.slot < DMESH_MAX_CONNECTIONS ?
                &d->flows[w * DMESH_MAX_CONNECTIONS + m.location.slot] : NULL;
            if (a && a->used && same_key(&a->key, &m.key) &&
                a->location.ownership_epoch == m.location.ownership_epoch) {
                struct dmesh_session *s = a->session;
                unsigned idx = m.key.flow_id - 1;
                if (m.type == RETIRED) {
                    s->closed[idx] = true;
                    s->close_status[idx] = 0;
                    s->close_pending[idx] = !s->closing;
                    if (a->backend_token && s->backend[w].token == a->backend_token)
                        s->backend[w].token = 0;
                    --d->loads[w].assigned;
                    if (a->opening) --d->loads[w].opening;
                    memset(a, 0, sizeof(*a));
                } else if (!s->closing) {
                    doca_error_t r = dmesh_session_send(a->control, s, m.type, m.key.flow_id,
                        m.key.generation, m.payload, m.length, m.status);
                    if (r == DOCA_ERROR_AGAIN || r == DOCA_ERROR_NO_MEMORY || r == DOCA_ERROR_IN_PROGRESS)
                        break; /* retain until accepted/disconnected */
                    if (r != DOCA_SUCCESS) {
                        s->closing = true;
                        dmesh_dispatcher_session_lost(a->control, s);
                    }
                    if (r == DOCA_SUCCESS && m.type == DMESH_SESSION_READY) {
                        a->ready = true;
                        a->ready_ms = membership_now_ms();
                        if (a->opening) { a->opening = false; --d->loads[w].opening; }
                    }
                }
            }
            (void)peek(&d->workers[w].replies, &m, true);
        }
    }
}

pthread_mutex_t *dmesh_dispatch_sdk_lock(struct objects *o)
{
    return o && o->mailbox ? &o->mailbox->dispatcher->sdk_lock : NULL;
}
unsigned dmesh_dispatch_worker_count(struct objects *o)
{
    return o && o->mailbox ? (unsigned)o->mailbox->dispatcher->count : 1;
}
int dmesh_dispatch_worker_fd(struct objects *o) { return o->mailbox->fd; }
void dmesh_dispatch_worker_arm(struct objects *o) { clear(o->mailbox->fd); }
void dmesh_dispatch_worker_ready(struct objects *o)
{
    atomic_store(&o->mailbox->tid, (int)syscall(SYS_gettid));
    atomic_store(&o->mailbox->ready, true);
    wake(o->mailbox->dispatcher->fd);
}
void dmesh_dispatch_worker_drain(struct objects *o)
{
    struct dmesh_worker_mailbox *b = o->mailbox;
    if (!atomic_load_explicit(&b->requests.count, memory_order_acquire)) return;
    clear(b->fd);
    struct message m;
    while (peek(&b->requests, &m, true)) {
        if (m.location.worker != (uint32_t)o->worker_idx || m.location.slot >= DMESH_MAX_CONNECTIONS) continue;
        struct dmesh_conn *c = &o->conns[m.location.slot];
        if (m.type == OPEN) {
            /* Dispatcher reserves this exact slot until RETIRED. */
            if (c->state != DMESH_CONN_FREE || c->key.session_id) abort();
            memset(c, 0, sizeof(*c));
            c->objs = o; c->key = m.key; c->location = m.location;
            c->flow_id = m.key.flow_id; c->generation = m.key.generation;
            c->multiplexed = true;
            /* Worker-local lifecycle state, never the dispatcher's session.
             * Native multiplexed flows use MsgQ, not a peer Comch consumer;
             * no SDK connection pointer crosses the thread boundary. */
            c->session = &o->sessions[m.location.slot];
            memset(c->session, 0, sizeof(*c->session));
            c->pending_metadata = malloc(sizeof(*c->pending_metadata));
            if (m.tails.desc_len && (c->pending_tails = malloc(sizeof(m.tails))) != NULL)
                *c->pending_tails = m.tails;
            if (c->pending_metadata && (!m.tails.desc_len || c->pending_tails)) {
                memcpy(c->pending_metadata, m.payload, sizeof(*c->pending_metadata));
                c->state = DMESH_CONN_NEW;
            } else { c->error_status = ENOMEM; c->state = DMESH_CONN_ERROR; }
        } else if (same_key(&c->key, &m.key) &&
                   c->location.ownership_epoch == m.location.ownership_epoch && c->state != DMESH_CONN_FREE) {
            if (m.type == DRAIN) { c->migrate_requested = o->migrate_pending = true; continue; }
            if (m.type == SHUTDOWN) {
                c->host_shut_descs = dmesh_session_get_u64(m.payload);
                c->host_shut = true;
                continue;
            }
            if (m.type == LOST) c->session->closing = true;
            if (m.type == CLOSE) c->close_requested = true;
            c->state = DMESH_CONN_CLOSING;
        }
    }
}
void dmesh_dispatch_worker_flow_stats(struct objects *o, int slot, const uint64_t *counters)
{
    if (!o || slot < 0 || slot >= DMESH_MAX_CONNECTIONS) return;
    for (int i = 0; i < DMESH_FLOW_STATS; ++i)
        __atomic_store_n(&o->conns[slot].flow_stats[i], counters[i], __ATOMIC_RELAXED);
}

uint64_t dmesh_dispatch_worker_load_period_ms(struct objects *o)
{
    if (!o || !o->mailbox || !o->mailbox->dispatcher->autoscale) return 0;
    return o->mailbox->dispatcher->load_ms;
}

void dmesh_dispatch_worker_load(struct objects *o, uint64_t instr_ps)
{
    if (!o || !o->mailbox) return;
    struct dmesh_worker_mailbox *b = o->mailbox;
    struct dmesh_dispatcher *d = b->dispatcher;
    atomic_store(&b->self_instr_ps, instr_ps);
    atomic_store(&b->self_instr_ms, membership_now_ms());
    if (!d->autoscale || instr_ps < d->overload_instr_ps) { b->over_count = 0; return; }
    if (++b->over_count < d->overload_periods) return;
    struct message m = {.type = OVERLOAD, .length = 8};
    dmesh_session_put_u64(m.payload, instr_ps);
    if (push(&b->replies, &m)) wake(d->fd);
}

int dmesh_dispatch_worker_take_migrations(struct objects *o, int32_t *slots, int max)
{
    if (!o || !o->migrate_pending) return 0;
    int n = 0;
    bool more = false;
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        struct dmesh_conn *c = &o->conns[i];
        if (!c->migrate_requested) continue;
        if (n == max) { more = true; break; }
        c->migrate_requested = false;
        slots[n++] = (int32_t)i;
    }
    o->migrate_pending = more;
    return n;
}
doca_error_t dmesh_dispatch_reply(struct dmesh_conn *c, uint16_t type,
                                  const void *payload, size_t length, int32_t status)
{
    if (length > DMESH_SESSION_MAX_PAYLOAD) return DOCA_ERROR_INVALID_VALUE;
    struct message m = {.key = c->key, .location = c->location,
                        .type = type, .status = status, .length = length};
    if (length) memcpy(m.payload, payload, length);
    if (!push(&c->objs->mailbox->replies, &m)) return DOCA_ERROR_AGAIN;
    wake(c->objs->mailbox->dispatcher->fd);
    return DOCA_SUCCESS;
}
void dmesh_dispatch_worker_flush(struct objects *o)
{
    for (unsigned i = 0; i < DMESH_MAX_CONNECTIONS; ++i) {
        struct dmesh_conn *c = &o->conns[i];
        if (!c->key.session_id) continue;
        if (c->state == DMESH_CONN_FREE) {
            if (dmesh_dispatch_reply(c, RETIRED, NULL, 0, 0) == DOCA_SUCCESS) {
                memset(c->session, 0, sizeof(*c->session));
                memset(&c->key, 0, sizeof(c->key));
            }
        } else if (c->session->close_pending[c->flow_id - 1]) {
            if (dmesh_dispatch_reply(c, DMESH_SESSION_CLOSED, NULL, 0,
                                     c->session->close_status[c->flow_id - 1]) == DOCA_SUCCESS)
                c->session->close_pending[c->flow_id - 1] = false;
        }
    }
}
void dmesh_dispatch_worker_depart(struct objects *o)
{
    struct dmesh_worker_mailbox *b = o->mailbox;
    if (!b) return;
    atomic_store(&b->ready, false);
    atomic_store(&b->departed, true);
    struct dmesh_dispatcher *d = b->dispatcher;
    o->mailbox = NULL;
    wake(d->fd);
    /* Last reference release: the dispatcher may free d immediately. */
    atomic_fetch_sub(&d->remaining, 1);
}
bool dmesh_dispatch_worker_stop_admission(struct objects *o)
{
    struct dmesh_worker_mailbox *b = o->mailbox;
    if (!b) return true;
    pthread_mutex_lock(&b->requests.lock);
    atomic_store(&b->departed, true);
    atomic_store(&b->ready, false);
    bool empty = atomic_load(&b->requests.count) == 0;
    pthread_mutex_unlock(&b->requests.lock);
    wake(b->dispatcher->fd);
    return empty;
}

static void *dispatch_main(void *arg)
{
    struct dmesh_dispatcher *d = arg;
    pthread_setname_np(pthread_self(), "dmesh-control");
    const char *pool_mode=getenv("DPUMESH_PEER_POOL");
    if(pool_mode && !strcmp(pool_mode,"node-h2"))
        fprintf(stderr,"[dispatcher] peer-control cpu=%d load_period_ms=%llu\n",
            sched_getcpu(),(unsigned long long)d->flowstat_ms);
    struct pollfd *fds = d->pollfds;
    while (atomic_load(&d->remaining)) {
        clear(d->fd);
        advance_peer_authority(d);
        pthread_mutex_lock(&d->sdk_lock);
        for (size_t i = 0; i < d->control_count; ++i) {
            (void)dmesh_doca_ctrl_arm(d->controls[i]);
            (void)dmesh_doca_ctrl_drain(d->controls[i]);
        }
        flush_replies(d);
        flowstat_due(d);
        migrate_due(d);
        scale_due(d);
        flush_commands(d);
        flush_listeners(d);
        flush_scales(d);
        for (size_t i = 0; i < d->control_count; ++i) dmesh_sessions_advance(d->controls[i]);
        pthread_mutex_unlock(&d->sdk_lock);
        /* Retry pending SDK sends/HELLO deadlines without busy polling. */
        (void)poll(fds, d->control_count + 1, 10);
    }
    forget_listeners(d);
    peer_authority_retire_all(local_control_session_authority(d->local_control));
    advance_peer_authority(d);
    /* No worker can retain exported buffers here: failed cleanup deliberately
     * retains its mailbox reference. Retire idle physical sessions last. */
    for (size_t i = 0; i < d->control_count; ++i)
        for (unsigned s = 0; s < DMESH_MAX_SESSIONS; ++s)
            d->controls[i]->sessions[s].closing = true;
    flush_replies(d);
    for (size_t i = 0; i < d->count * DMESH_MAX_CONNECTIONS; ++i) {
        if (d->flows[i].used) {
            fprintf(stderr, "[dispatcher] retaining unacknowledged flow reservation at shutdown\n");
            free(fds); return NULL;
        }
    }
    for (size_t i = 0; i < d->control_count; ++i) {
        struct objects *o = d->controls[i];
        for (unsigned pass = 0; pass < 100; ++pass) {
            (void)dmesh_doca_ctrl_drain(o);
            dmesh_sessions_advance(o);
        }
        if (cleanup_objects(o) != DOCA_SUCCESS) {
            fprintf(stderr, "[dispatcher] retaining control resources after cleanup failure\n");
            free(fds); return NULL;
        }
        free(o);
    }
    free(fds);
    for (size_t i = 0; i < d->count; ++i) {
        close(d->workers[i].fd);
        if (d->workers[i].instr_fd >= 0) close(d->workers[i].instr_fd);
        pthread_mutex_destroy(&d->workers[i].requests.lock);
        pthread_mutex_destroy(&d->workers[i].replies.lock);
    }
    if (d->peer_ops && d->peer_ops->free(&d->peer_node)) {
        fprintf(stderr, "[dispatcher] retaining node runtime after incomplete RDMA retirement\n");
        return NULL;
    }
    if (local_control_session_free(d->local_control)) {
        fprintf(stderr, "[dispatcher] retaining peer control with unretired registrations\n");
        return NULL;
    }
    close(d->fd); free(d->controls); free(d->workers); free(d->loads); free(d->flows);
    pthread_mutex_destroy(&d->sdk_lock);
    free(d);
    return NULL;
}

static int control_thread_attr(pthread_attr_t *attr)
{
    const char *mode=getenv("DPUMESH_PEER_POOL");
    if(!mode || strcmp(mode,"node-h2")) return 0;
    const char *value=getenv("DMESH_CONTROL_CPU");
    unsigned long core=0;char *end;
    if(value) {
        errno=0;core=strtoul(value,&end,10);
        if(errno || end==value || *end || core>=CPU_SETSIZE) return EINVAL;
    }
    cpu_set_t set;CPU_ZERO(&set);CPU_SET(core,&set);
    return pthread_attr_setaffinity_np(attr,sizeof(set),&set);
}

doca_error_t dmesh_dispatcher_start(struct objects **controls, struct objects **workers,
                                  size_t count, struct dmesh_dispatcher **out)
{
    return dmesh_dispatcher_start_functions(controls, workers, count, NULL, 0, out);
}

doca_error_t dmesh_dispatcher_start_functions(struct objects **controls, struct objects **workers,
                                            size_t count, struct objects **functions,
                                            size_t function_count, struct dmesh_dispatcher **out)
{
    if (!count || count > 128 || !controls || !workers || !out ||
        function_count > DMESH_MAX_FUNCTIONS || (function_count && !functions))
        return DOCA_ERROR_INVALID_VALUE;
    for (size_t i = 0; i < function_count; ++i)
        if (!functions[i] || !functions[i]->dedicated_function) return DOCA_ERROR_INVALID_VALUE;
    struct dmesh_dispatcher *d = calloc(1, sizeof(*d));
    if (!d) return DOCA_ERROR_NO_MEMORY;
    if (pthread_mutex_init(&d->sdk_lock, NULL) != 0) { free(d); return DOCA_ERROR_NO_MEMORY; }
    d->count = count; d->fd = -1;
    d->control_count = count + function_count;
    d->controls = calloc(d->control_count, sizeof(*d->controls));
    d->workers = calloc(count, sizeof(*d->workers));
    d->loads = calloc(count, sizeof(*d->loads));
    d->flows = calloc(count * DMESH_MAX_CONNECTIONS, sizeof(*d->flows));
    d->pollfds = calloc(d->control_count + 1, sizeof(*d->pollfds));
    if (!d->controls || !d->workers || !d->loads || !d->flows || !d->pollfds) goto fail;
    if (local_control_session_new((unsigned)d->control_count * DMESH_MAX_SESSIONS, &d->local_control))
        goto fail;
    /* A function's sessions have no identity but the signed binding. */
    if (function_count && !d->local_control) {
        fprintf(stderr, "[dispatcher] dedicated functions need DMESH_PEER_REGISTRATION=1\n");
        goto fail;
    }
    for (size_t i = 0; i < function_count; ++i) {
        int fd = -1;
        if (dmesh_doca_ctrl_get_fd(functions[i], &fd) != DOCA_SUCCESS) goto fail;
        d->pollfds[count + i + 1] = (struct pollfd){.fd = fd, .events = POLLIN};
        d->controls[count + i] = functions[i];
    }
    size_t initialized = 0;
    d->policy = dmesh_placement_least_instructions;
    d->migrate_period_ms = env_u64("DMESH_MIGRATE_PERIOD_MS", 0);
    d->migrate_max = (unsigned long)env_u64("DMESH_MIGRATE_MAX", 0);
    d->steer_ms = env_u64("DMESH_MIGRATE_STEER_MS", 5000);
    migration_cpu_configure(d);
    d->migrate_spare = env_u64("DMESH_MIGRATE_SPARE", env_u64("DMESH_AUTOSCALE", 0) != 0) != 0;
    if (d->migrate_period_ms)
        fprintf(stderr, "[dispatcher] migration period=%llums max=%lu steer=%llums local_spare=%d peer_spare=1 peer_source_busy_min_permille=%u busy_diff_min_permille=%u\n",
                (unsigned long long)d->migrate_period_ms, d->migrate_max,
                (unsigned long long)d->steer_ms, d->migrate_spare,
                d->migrate_source_busy_min_permille, d->migrate_busy_diff_min_permille);
    d->flowstat_ms = env_u64("DMESH_FLOWSTAT_MS", 1000);
    d->flowstat_log = env_u64("DMESH_FLOWSTAT_LOG", 0) != 0;
    const char *peer_device = getenv("DPUMESH_PEER_RDMA_DEVICE");
    const char *peer_pool = getenv("DPUMESH_PEER_POOL");
    d->p2c = peer_device && *peer_device && peer_pool && !strcmp(peer_pool, "node-h2") && peer_p2c_mode() == 1;
    d->worker_instr = env_u64("DMESH_WORKER_INSTR", d->p2c) != 0;
    d->scale_after_ms = env_u64("DMESH_SCALE_AFTER_MS", 0);
    d->scale_in_after_ms = env_u64("DMESH_SCALE_IN_AFTER_MS", 0);
    d->scale_count = (unsigned)env_u64("DMESH_SCALE_COUNT", 2);
    if (d->scale_after_ms)
        fprintf(stderr, "[dispatcher] scaling after=%llums count=%u in_after=%llums\n",
                (unsigned long long)d->scale_after_ms, d->scale_count,
                (unsigned long long)d->scale_in_after_ms);
    d->autoscale = env_u64("DMESH_AUTOSCALE", 0) != 0;
    d->overload_instr_ps = env_u64("DMESH_SATURATION_INSTR_PS", 2200000000ull) / 100 *
                           env_u64("DMESH_OVERLOAD_PCT", 80);
    d->overload_periods = (unsigned)env_u64("DMESH_OVERLOAD_PERIODS", 2);
    d->load_ms = env_u64("DMESH_LOAD_MS", 1000);
    d->cooldown_ms = env_u64("DMESH_AUTOSCALE_COOLDOWN_MS", 3000);
    d->flow_cooldown_ms = env_u64("DMESH_FLOW_COOLDOWN_MS", 30000);
    if (d->autoscale && (!d->load_ms || !d->overload_instr_ps)) goto fail;
    if (d->autoscale)
        fprintf(stderr, "[dispatcher] autoscale threshold=%llu instr/s periods=%u load_ms=%llu cooldown=%llums flow_cooldown=%llums spare=%d\n",
                (unsigned long long)d->overload_instr_ps, d->overload_periods,
                (unsigned long long)d->load_ms, (unsigned long long)d->cooldown_ms,
                (unsigned long long)d->flow_cooldown_ms, d->migrate_spare);
    /* DMESH_FLOW_PLACEMENT: where OPENs (scale-out streams included) and
     * migrations go. least-instr (default) without instruction counting
     * places as least-flows does. */
    const char *policy = getenv("DMESH_FLOW_PLACEMENT");
    if (policy && strcmp(policy, "round-robin") == 0) d->policy = dmesh_placement_round_robin;
    else if (policy && strcmp(policy, "first-eligible") == 0) d->policy = dmesh_placement_first_eligible;
    else if (policy && strcmp(policy, "least-flows") == 0) d->policy = dmesh_placement_least_flows;
    else if (policy && strcmp(policy, "least-instr") != 0) goto fail;
    d->fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (d->fd < 0) goto fail;
    d->pollfds[0] = (struct pollfd){.fd = d->fd, .events = POLLIN};
    for (size_t i = 0; i < count; ++i) d->workers[i].fd = d->workers[i].instr_fd = -1;
    for (size_t i = 0; i < count; ++i) {
        struct dmesh_worker_mailbox *b = &d->workers[i];
        b->dispatcher = d;
        atomic_init(&b->ready, false);
        atomic_init(&b->departed, false);
        atomic_init(&b->self_instr_ps, 0);
        atomic_init(&b->self_instr_ms, 0);
        atomic_init(&b->requests.count, 0);
        atomic_init(&b->replies.count, 0);
        pthread_mutex_init(&b->requests.lock, NULL);
        pthread_mutex_init(&b->replies.lock, NULL);
        ++initialized;
        b->fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (b->fd < 0) goto fail_initialized;
        int fd = -1;
        if (dmesh_doca_ctrl_get_fd(controls[i], &fd) != DOCA_SUCCESS) goto fail_initialized;
        d->pollfds[i + 1] = (struct pollfd){.fd = fd, .events = POLLIN};
        d->controls[i] = controls[i];
        d->loads[i].capacity = DMESH_MAX_CONNECTIONS;
    }
    atomic_init(&d->remaining, (unsigned)count);
    for (size_t i = 0; i < count; ++i) {
        controls[i]->dispatcher = d;
        workers[i]->mailbox = &d->workers[i];
        workers[i]->worker_idx = (int)i;
        d->workers[i].objs = workers[i];
    }
    for (size_t i = 0; i < function_count; ++i) functions[i]->dispatcher = d;
    d->peer_ops = configured_peer_ops;
    if ((peer_device && *peer_device && !d->peer_ops) ||
        (d->peer_ops && d->peer_ops->start(d->local_control, workers, count, &d->peer_node))) {
        for (size_t i = 0; i < count; ++i) { controls[i]->dispatcher = NULL; workers[i]->mailbox = NULL; }
        for (size_t i = 0; i < function_count; ++i) functions[i]->dispatcher = NULL;
        /* A failed SDK startup may retain device mappings; preserve its
         * authority/control owner instead of freeing pointers it still uses. */
        if (d->peer_node) return DOCA_ERROR_INITIALIZATION;
        goto fail_initialized;
    }
    pthread_attr_t attr;
    int thread_error=pthread_attr_init(&attr);
    if(!thread_error) {
        thread_error=control_thread_attr(&attr);
        if(!thread_error) thread_error=pthread_create(&d->thread,&attr,dispatch_main,d);
        pthread_attr_destroy(&attr);
    }
    if (thread_error) {
        fprintf(stderr,"[dispatcher] control thread/CPU setup failed: %s\n",strerror(thread_error));
        for (size_t i = 0; i < count; ++i) { controls[i]->dispatcher = NULL; workers[i]->mailbox = NULL; }
        for (size_t i = 0; i < function_count; ++i) functions[i]->dispatcher = NULL;
        if (d->peer_node) return DOCA_ERROR_INITIALIZATION;
        goto fail_initialized;
    }
    pthread_detach(d->thread);
    *out = d;
    return DOCA_SUCCESS;
fail_initialized:
    for (size_t i = 0; i < initialized; ++i) {
        if (d->workers[i].fd >= 0) close(d->workers[i].fd);
        pthread_mutex_destroy(&d->workers[i].requests.lock);
        pthread_mutex_destroy(&d->workers[i].replies.lock);
    }
fail:
    (void)local_control_session_free(d->local_control);
    if (d->fd >= 0) close(d->fd);
    pthread_mutex_destroy(&d->sdk_lock);
    free(d->pollfds); free(d->controls); free(d->workers); free(d->loads); free(d->flows); free(d);
    return DOCA_ERROR_INITIALIZATION;
}
