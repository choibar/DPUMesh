/*
 * Ordinary sockets over the DPU, for programs run under LD_PRELOAD. A TCP
 * connect to an address of $DPUMESH_TARGETS and a listen on $DPUMESH_PORT become
 * a QP and the channel; every other descriptor stays the kernel's.
 *
 * The application's descriptor becomes a duplicate of one end of a socket pair,
 * so that poll, epoll and select work on it unchanged. The mesh writes a byte to
 * the other end when there is something to receive or accept. While the QP has no
 * send space, the application's end has a full send buffer, so it does not poll
 * writable. No stream byte passes through the pair.
 *
 * A dispatcher thread waits for the channel and all QPs and moves their events
 * into the sockets. A thread that found nothing to do in its socket call does
 * the same for its own socket first, before it sleeps or returns EAGAIN.
 */
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#include "src/core/dmesh_core.h"
#include "src/core/service_resolve.h"

#define MAX_FDS            65536 /* a mesh socket has no descriptor beyond */
#define EVENT_BATCH        64
#define CHANNEL_RETRY_MS   5000   /* after a channel did not come up */
#define SOCKET_BUFFER_SIZE 262144 /* what SO_SNDBUF and SO_RCVBUF report */
#define PAIR_BUFFER_SIZE   1024   /* small, since it is filled to block sends */
/* How many batches one receive call takes from the QP before it waits. */
#define DRAINS_PER_RECEIVE 2

/* ---- libc's own functions ---- */

/* clang-format off */
#define INTERCEPTED_FUNCTIONS(X) \
    X(connect) X(listen) X(accept4) X(close) X(shutdown) \
    X(read) X(recvfrom) X(recvmsg) X(readv) \
    X(write) X(sendto) X(sendmsg) X(writev) X(sendfile) \
    X(getsockopt) X(setsockopt) X(getsockname) X(getpeername) \
    X(fcntl) X(ioctl) X(dup) X(dup3)
/* clang-format on */

#define DECLARE_REAL(name) static __typeof__(name) *real_##name;
#define FIND_REAL(name)    real_##name = dlsym(RTLD_NEXT, #name);

INTERCEPTED_FUNCTIONS(DECLARE_REAL)

static void find_real_functions(void)
{
    INTERCEPTED_FUNCTIONS(FIND_REAL)
}

/* Another library's constructor can call one before ours ran. */
static void ensure_real_functions(void)
{
    static pthread_once_t once = PTHREAD_ONCE_INIT;

    pthread_once(&once, find_real_functions);
}

/* ---- Sockets ---- */

/* Received bytes that the application has not read. They stay in the QP's
 * receive memory until then. */
struct fragment {
    dmesh_event_t event;
    uint32_t position; /* of the next byte to read */
    struct fragment *next;
};

struct mesh_socket {
    dmesh_qp_t *qp; /* NULL for a listener, and once the stream broke */
    int qp_fd;      /* in the dispatcher's wait set, or -1 */
    int app_end;    /* the application's descriptors are duplicates of it */
    int mesh_end;
    bool is_listener;
    bool is_nonblocking;
    bool is_read_shut;
    bool is_write_shut;
    bool has_peer_ended;
    bool is_send_blocked;    /* the application's end does not poll writable */
    bool resets_on_close;    /* SO_LINGER with no time */
    bool is_orphaned;        /* inherited by a fork, without a dispatcher */
    int error;               /* of the stream; every later call reports it */
    long receive_timeout_ms; /* 0 = none */
    long send_timeout_ms;
    int family; /* of the application's socket: AF_INET or AF_INET6 */
    uint16_t local_port;
    uint16_t peer_port;
    uint32_t peer_ip; /* the address connected to; 0 for an accepted stream */
    struct fragment *first_fragment;
    struct fragment *last_fragment;
    pthread_mutex_t lock;
    pthread_mutex_t send_lock; /* keeps the bytes of parallel sends apart */

    /* Under table_lock. */
    int descriptors; /* the application's */
    int references;  /* calls in progress, and one until the socket is torn down */

    struct mesh_socket *next;        /* in a queue */
    struct mesh_socket *next_locked; /* by a fork */
    bool is_locked_by_fork;
};

struct socket_queue {
    struct mesh_socket *first;
    struct mesh_socket *last;
};

/* Lock order: a socket's send_lock (its holder only tries poll_lock), poll_lock,
 * then queue_lock or a socket's lock, then table_lock. */
static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;
static struct mesh_socket *sockets[MAX_FDS]; /* by descriptor */

static pthread_mutex_t queue_lock = PTHREAD_MUTEX_INITIALIZER;
static struct socket_queue accepted_sockets; /* for accept() */
static struct socket_queue closed_sockets;   /* for the dispatcher */

static pthread_mutex_t channel_lock = PTHREAD_MUTEX_INITIALIZER; /* of its creation */
static dmesh_channel_t *channel;
static int wait_set = -1; /* the channel, close_fd and every QP, tagged with its socket */
static int close_fd = -1; /* tells the dispatcher of closed_sockets */
static char channel_tag, close_tag;
/* Who holds it takes streams from the channel and events from the QPs. */
static pthread_mutex_t poll_lock = PTHREAD_MUTEX_INITIALIZER;

/* Before the first listen, streams wait for it. After the listener was closed
 * nobody will accept them. */
static struct mesh_socket *_Atomic listener;
static atomic_bool was_listener_closed;

static int fail(int error)
{
    errno = error;
    return -1;
}

static long now_ms(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec * 1000L + now.tv_nsec / 1000000L;
}

/* ---- The descriptor table ---- */

/* The mesh socket behind a descriptor, or NULL for a kernel one. Pair with
 * put_socket. Every intercepted call comes through here first. */
static struct mesh_socket *get_socket(int fd)
{
    ensure_real_functions();
    if (fd < 0 || fd >= MAX_FDS)
        return NULL;
    pthread_mutex_lock(&table_lock);
    struct mesh_socket *sock = sockets[fd];
    if (sock != NULL)
        ++sock->references;
    pthread_mutex_unlock(&table_lock);
    return sock;
}

static void put_socket(struct mesh_socket *sock)
{
    pthread_mutex_lock(&table_lock);
    bool is_unused = --sock->references == 0;
    pthread_mutex_unlock(&table_lock);
    if (is_unused) {
        pthread_mutex_destroy(&sock->send_lock);
        pthread_mutex_destroy(&sock->lock);
        free(sock);
    }
}

/* Makes fd, a duplicate of the socket's app_end or -1, one of its descriptors.
 * Returns fd. One that does not fit the table is closed: untracked, it would be
 * a kernel socket that leads nowhere. */
static int track_fd(struct mesh_socket *sock, int fd)
{
    if (fd >= MAX_FDS) {
        real_close(fd);
        return fail(EMFILE);
    }
    if (fd >= 0) {
        pthread_mutex_lock(&table_lock);
        sockets[fd] = sock;
        ++sock->descriptors;
        pthread_mutex_unlock(&table_lock);
    }
    return fd;
}

/* Replaces the kernel socket behind the application's fd. */
static int take_over_fd(int fd, struct mesh_socket *sock)
{
    int fd_flags = real_fcntl(fd, F_GETFD);

    if (fd_flags < 0)
        return -1;
    if (fd >= MAX_FDS)
        return fail(EMFILE);
    if (real_dup3(sock->app_end, fd, (fd_flags & FD_CLOEXEC) != 0 ? O_CLOEXEC : 0) < 0)
        return -1;
    (void)track_fd(sock, fd);
    return 0;
}

static struct mesh_socket *new_socket(dmesh_qp_t *qp, int family)
{
    const int size = PAIR_BUFFER_SIZE;
    int ends[2];
    struct mesh_socket *sock = calloc(1, sizeof(*sock));

    if (sock == NULL)
        return NULL;
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, ends) != 0) {
        free(sock);
        return NULL;
    }
    (void)real_setsockopt(ends[0], SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
    (void)real_setsockopt(ends[1], SOL_SOCKET, SO_RCVBUF, &size, sizeof(size));
    pthread_mutex_init(&sock->lock, NULL);
    pthread_mutex_init(&sock->send_lock, NULL);
    sock->app_end = ends[0];
    sock->mesh_end = ends[1];
    sock->qp = qp;
    sock->qp_fd = -1;
    sock->family = family;
    sock->references = 1;
    if (qp != NULL) {
        sock->local_port = qp->local_port;
        sock->peer_port = qp->remote_port;
    }
    return sock;
}

/* Ends what new_socket began. Calls in progress keep the memory. */
static void discard_socket(struct mesh_socket *sock)
{
    real_close(sock->mesh_end);
    real_close(sock->app_end);
    put_socket(sock);
}

/* ---- What the application's descriptor polls ---- */

static void signal_readable(struct mesh_socket *sock)
{
    /* A full buffer means that it is readable already. */
    ssize_t written = real_write(sock->mesh_end, "", 1);
    (void)written;
}

static void clear_readable(struct mesh_socket *sock)
{
    uint8_t signals[256];

    while (real_read(sock->app_end, signals, sizeof(signals)) > 0)
        ;
}

/* Fills the send buffer of the application's end, so that it does not poll
 * writable. Under the socket's lock. */
static int block_sends(struct mesh_socket *sock)
{
    static const uint8_t filler[65536];

    if (sock->is_send_blocked)
        return 0;
    while (real_write(sock->app_end, filler, sizeof(filler)) > 0 || errno == EINTR)
        ;
    if (errno != EAGAIN) {
        sock->error = errno;
        return -1;
    }
    sock->is_send_blocked = true;
    return 0;
}

/* Under the socket's lock. */
static void unblock_sends(struct mesh_socket *sock)
{
    uint8_t filler[4096];

    if (!sock->is_send_blocked)
        return;
    while (real_read(sock->mesh_end, filler, sizeof(filler)) > 0)
        ;
    sock->is_send_blocked = false;
}

/* Waits until the application's end polls `events`. EAGAIN at the deadline, of
 * which 0 is none. A socket torn down meanwhile counts as ready: the caller's
 * next attempt finds its error. */
static int wait_until_ready(struct mesh_socket *sock, short events, long deadline_ms)
{
    struct pollfd app_end = {.fd = sock->app_end, .events = events};
    long timeout_ms = deadline_ms != 0 ? deadline_ms - now_ms() : -1;

    if (deadline_ms != 0 && timeout_ms <= 0)
        return fail(EAGAIN);
    int count = poll(&app_end, 1, (int)timeout_ms);
    if (count == 0)
        return fail(EAGAIN);
    return count > 0 ? 0 : -1;
}

/* ---- Queues ---- */

static void push_socket(struct socket_queue *queue, struct mesh_socket *sock)
{
    pthread_mutex_lock(&queue_lock);
    sock->next = NULL;
    if (queue->first == NULL)
        queue->first = sock;
    else
        queue->last->next = sock;
    queue->last = sock;
    pthread_mutex_unlock(&queue_lock);
}

static struct mesh_socket *pop_socket(struct socket_queue *queue)
{
    pthread_mutex_lock(&queue_lock);
    struct mesh_socket *sock = queue->first;
    if (sock != NULL)
        queue->first = sock->next;
    pthread_mutex_unlock(&queue_lock);
    return sock;
}

/* The dispatcher closes the QP: that waits for the DPU, and close() does not. */
static void queue_close(struct mesh_socket *sock)
{
    const uint64_t one = 1;

    push_socket(&closed_sockets, sock);
    ssize_t written = real_write(close_fd, &one, sizeof(one));
    (void)written;
}

static void close_unaccepted(void)
{
    struct mesh_socket *sock;

    while ((sock = pop_socket(&accepted_sockets)) != NULL)
        queue_close(sock);
}

/* ---- Events into sockets, under poll_lock ---- */

static void release_fragments(struct fragment *fragment)
{
    while (fragment != NULL) {
        struct fragment *next = fragment->next;
        dmesh_release_rx_buffer(channel, &fragment->event);
        free(fragment);
        fragment = next;
    }
}

/* Everything received and not read. */
static struct fragment *take_fragments(struct mesh_socket *sock)
{
    pthread_mutex_lock(&sock->lock);
    struct fragment *unread = sock->first_fragment;
    sock->first_fragment = NULL;
    pthread_mutex_unlock(&sock->lock);
    return unread;
}

static int watch_qp(struct mesh_socket *sock)
{
    struct epoll_event event = {.events = EPOLLIN, .data.ptr = sock};
    int fd = dmesh_qp_fd(sock->qp);

    if (fd < 0 || epoll_ctl(wait_set, EPOLL_CTL_ADD, fd, &event) != 0)
        return -1;
    sock->qp_fd = fd;
    return 0;
}

/* Takes the QP out of its socket for the caller to end it. A call that still
 * runs, and every later one, reports the error. */
static dmesh_qp_t *detach_qp(struct mesh_socket *sock)
{
    pthread_mutex_lock(&sock->lock);
    dmesh_qp_t *qp = sock->qp;
    sock->qp = NULL;
    if (sock->error == 0)
        sock->error = ECONNRESET;
    unblock_sends(sock);
    signal_readable(sock);
    pthread_mutex_unlock(&sock->lock);
    if (sock->qp_fd >= 0)
        (void)epoll_ctl(wait_set, EPOLL_CTL_DEL, sock->qp_fd, NULL);
    sock->qp_fd = -1;
    return qp;
}

static void break_stream(struct mesh_socket *sock)
{
    dmesh_abort_qp(detach_qp(sock));
    /* The Service may have moved: the next connect asks DNS again. */
    if (sock->peer_ip != 0)
        dmesh_target_invalidate(sock->peer_ip, sock->peer_port);
}

/* Queues received bytes for the application, or drops what it does not read any
 * more. Returns false when the stream is broken. */
static bool add_fragment(struct mesh_socket *sock, dmesh_event_t *event)
{
    struct fragment *fragment = malloc(sizeof(*fragment));

    pthread_mutex_lock(&sock->lock);
    bool is_wanted = !sock->is_read_shut;
    if (is_wanted && fragment == NULL)
        sock->error = ENOMEM;
    else if (is_wanted && sock->has_peer_ended && sock->error == 0)
        sock->error = EPROTO;
    bool is_broken = is_wanted && sock->error != 0;
    bool is_kept = is_wanted && !is_broken;
    if (is_kept) {
        *fragment = (struct fragment){.event = *event};
        if (sock->first_fragment == NULL)
            sock->first_fragment = fragment;
        else
            sock->last_fragment->next = fragment;
        sock->last_fragment = fragment;
    }
    pthread_mutex_unlock(&sock->lock);
    if (!is_kept) {
        dmesh_release_rx_buffer(channel, event);
        free(fragment);
    }
    return !is_broken;
}

/* Moves one batch of its QP's events into the socket. Returns the number of
 * events, or -1 when the stream broke. A caller that is about to read the socket
 * itself needs no signal. */
static int take_events(struct mesh_socket *sock, bool needs_signal)
{
    dmesh_event_t events[EVENT_BATCH];
    bool has_input = false;
    bool is_broken = false;
    int count = dmesh_poll_qp(sock->qp, events, EVENT_BATCH);

    for (int i = 0; i < count; ++i) {
        switch (events[i].type) {
        case DMESH_EVENT_RECV:
            is_broken |= !add_fragment(sock, &events[i]);
            has_input = true;
            break;
        case DMESH_EVENT_RECV_FIN:
            pthread_mutex_lock(&sock->lock);
            sock->has_peer_ended = true;
            pthread_mutex_unlock(&sock->lock);
            has_input = true;
            break;
        case DMESH_EVENT_TX_READY:
            pthread_mutex_lock(&sock->lock);
            unblock_sends(sock);
            pthread_mutex_unlock(&sock->lock);
            break;
        case DMESH_EVENT_TX_ERROR:
            pthread_mutex_lock(&sock->lock);
            if (sock->error == 0)
                sock->error = EIO;
            unblock_sends(sock);
            signal_readable(sock);
            pthread_mutex_unlock(&sock->lock);
            break;
        case DMESH_EVENT_PREPARE:
        case DMESH_EVENT_SCALE:
            /* A socket opens no streams of its own: the DPU's wait for the
             * spare times out, and it scales without this client. */
            break;
        }
    }
    if (has_input && needs_signal)
        signal_readable(sock);
    return is_broken ? -1 : count;
}

/* Queues the streams that the channel has for accept(). One that nobody can
 * accept is reset. */
static bool take_streams(bool needs_signal)
{
    bool has_stream = false;
    dmesh_qp_t *qp;

    while ((qp = dmesh_accept(channel)) != NULL) {
        struct mesh_socket *sock = NULL;
        if (atomic_load(&listener) != NULL || !atomic_load(&was_listener_closed))
            sock = new_socket(qp, AF_INET);
        if (sock != NULL && watch_qp(sock) != 0) {
            discard_socket(sock);
            sock = NULL;
        }
        if (sock == NULL) {
            dmesh_abort_qp(qp);
            continue;
        }
        push_socket(&accepted_sockets, sock);
        has_stream = true;
        /* After the push: a listen() before it has seen no stream. */
        struct mesh_socket *listening = atomic_load(&listener);
        if (listening != NULL && needs_signal)
            signal_readable(listening);
    }
    return has_stream;
}

/* Does the dispatcher's work for one socket in the caller's thread, unless the
 * dispatcher is at work. Returns whether there was something. For a QP it takes
 * one batch and leaves the rest to the dispatcher. */
static bool take_in_call(struct mesh_socket *sock)
{
    int count = 0;

    if (pthread_mutex_trylock(&poll_lock) != 0)
        return false;
    if (sock->is_listener) {
        count = take_streams(false);
    } else if (sock->qp != NULL) {
        count = take_events(sock, false);
        dmesh_qp_wake_if_pending(sock->qp);
        if (count < 0)
            break_stream(sock);
    }
    pthread_mutex_unlock(&poll_lock);
    return count != 0;
}

/* ---- The dispatcher ---- */

static void drain_qp(struct mesh_socket *sock)
{
    int count = 1;

    while (sock->qp != NULL && count > 0) {
        count = take_events(sock, true);
        if (count < 0)
            break_stream(sock);
    }
}

/* Ends a socket whose last descriptor was closed. */
static void tear_down(struct mesh_socket *sock)
{
    pthread_mutex_lock(&poll_lock);
    if (sock->is_listener)
        close_unaccepted(); /* a stream can have come since close() */
    dmesh_qp_t *qp = detach_qp(sock);
    release_fragments(take_fragments(sock));
    if (sock->resets_on_close)
        dmesh_abort_qp(qp);
    else
        dmesh_destroy_qp(qp);
    discard_socket(sock);
    pthread_mutex_unlock(&poll_lock);
}

/* Closed sockets come last: another event of the same batch can be theirs. */
static void *dispatch(void *unused)
{
    struct epoll_event ready[EVENT_BATCH];
    struct mesh_socket *sock;

    for (;;) {
        bool has_closed = false;
        int count = epoll_wait(wait_set, ready, EVENT_BATCH, -1);
        for (int i = 0; i < count; ++i) {
            void *tag = ready[i].data.ptr;
            if (tag == &close_tag) {
                has_closed = true;
                continue;
            }
            pthread_mutex_lock(&poll_lock);
            if (tag == &channel_tag)
                (void)take_streams(true);
            else
                drain_qp(tag);
            pthread_mutex_unlock(&poll_lock);
        }
        if (has_closed) {
            uint64_t closes;
            ssize_t count_read = real_read(close_fd, &closes, sizeof(closes));
            (void)count_read;
            while ((sock = pop_socket(&closed_sockets)) != NULL)
                tear_down(sock);
        }
    }
    return unused;
}

static int add_to_wait_set(int fd, void *tag)
{
    struct epoll_event event = {.events = EPOLLIN, .data.ptr = tag};

    return epoll_ctl(wait_set, EPOLL_CTL_ADD, fd, &event);
}

/* Under channel_lock. */
static int open_channel(void)
{
    pthread_t thread;

    channel = dmesh_create_channel();
    if (channel == NULL)
        return -1;
    wait_set = epoll_create1(EPOLL_CLOEXEC);
    close_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (add_to_wait_set(dmesh_channel_fd(channel), &channel_tag) == 0 &&
        add_to_wait_set(close_fd, &close_tag) == 0 &&
        pthread_create(&thread, NULL, dispatch, NULL) == 0) {
        pthread_detach(thread);
        return 0;
    }
    real_close(close_fd);
    real_close(wait_set);
    dmesh_destroy_channel(channel);
    channel = NULL;
    return -1;
}

/* The process has one channel, from its first mesh socket on. A failure is not
 * final: the next call tries again. */
static bool ensure_channel(void)
{
    pthread_mutex_lock(&channel_lock);
    bool is_open = channel != NULL || open_channel() == 0;
    pthread_mutex_unlock(&channel_lock);
    return is_open;
}

/* ---- fork ---- */

/* A forked child has no dispatcher, so its inherited mesh sockets cannot work.
 * They report ECONNRESET, and the child's next mesh socket opens a channel of
 * its own. All locks are held across the fork, so that the child finds every
 * structure whole. */
static struct mesh_socket *locked_sockets;

static void lock_before_fork(void)
{
    struct mesh_socket *sock;

    pthread_mutex_lock(&channel_lock);
    pthread_mutex_lock(&table_lock);
    locked_sockets = NULL;
    for (int fd = 0; fd < MAX_FDS; ++fd) {
        sock = sockets[fd];
        if (sock == NULL || sock->is_locked_by_fork)
            continue;
        sock->is_locked_by_fork = true;
        ++sock->references; /* it must not go while its locks are awaited */
        sock->next_locked = locked_sockets;
        locked_sockets = sock;
    }
    pthread_mutex_unlock(&table_lock);
    for (sock = locked_sockets; sock != NULL; sock = sock->next_locked)
        pthread_mutex_lock(&sock->send_lock);
    pthread_mutex_lock(&poll_lock);
    pthread_mutex_lock(&queue_lock);
    for (sock = locked_sockets; sock != NULL; sock = sock->next_locked)
        pthread_mutex_lock(&sock->lock);
    pthread_mutex_lock(&table_lock);
}

static void unlock_after_fork(void)
{
    struct mesh_socket *next;

    pthread_mutex_unlock(&table_lock);
    for (struct mesh_socket *sock = locked_sockets; sock != NULL; sock = next) {
        next = sock->next_locked;
        sock->is_locked_by_fork = false;
        pthread_mutex_unlock(&sock->lock);
        pthread_mutex_unlock(&sock->send_lock);
        put_socket(sock);
    }
    pthread_mutex_unlock(&queue_lock);
    pthread_mutex_unlock(&poll_lock);
    pthread_mutex_unlock(&channel_lock);
}

/* Only async-signal-safe calls are allowed here, so the parent's channel is
 * dropped, not destroyed. */
static void reset_in_child(void)
{
    if (channel != NULL) {
        real_close(wait_set);
        real_close(close_fd);
        channel = NULL;
    }
    atomic_store(&listener, NULL);
    atomic_store(&was_listener_closed, false);
    accepted_sockets.first = NULL;
    closed_sockets.first = NULL;
    for (struct mesh_socket *sock = locked_sockets; sock != NULL; sock = sock->next_locked) {
        sock->is_orphaned = true;
        sock->qp = NULL;
        sock->error = ECONNRESET;
        sock->first_fragment = NULL;
        sock->references = 2;       /* its own, and the one of lock_before_fork */
        real_close(sock->mesh_end); /* the parent has its own */
        sock->mesh_end = -1;
    }
    unlock_after_fork();
}

__attribute__((constructor)) static void initialize(void)
{
    ensure_real_functions();
    (void)pthread_atfork(lock_before_fork, unlock_after_fork, reset_in_child);
}

/* ---- Connecting ---- */

/* The IPv4 destination of an address, which can be IPv4-mapped IPv6: dual-stack
 * sockets name IPv4 peers so. */
static bool ipv4_destination(const struct sockaddr *address, socklen_t length,
                             struct sockaddr_in *destination)
{
    if (address == NULL)
        return false;
    if (address->sa_family == AF_INET && length >= sizeof(struct sockaddr_in)) {
        memcpy(destination, address, sizeof(*destination));
        return true;
    }
    const struct sockaddr_in6 *ipv6 = (const struct sockaddr_in6 *)address;
    if (address->sa_family != AF_INET6 || length < sizeof(*ipv6) ||
        !IN6_IS_ADDR_V4MAPPED(&ipv6->sin6_addr))
        return false;
    *destination = (struct sockaddr_in){.sin_family = AF_INET, .sin_port = ipv6->sin6_port};
    memcpy(&destination->sin_addr, &ipv6->sin6_addr.s6_addr[12], sizeof(destination->sin_addr));
    return true;
}

static bool is_stream_socket(int fd)
{
    int type = 0;
    socklen_t size = sizeof(type);

    return real_getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &size) == 0 && type == SOCK_STREAM;
}

static bool is_fd_nonblocking(int fd)
{
    int flags = real_fcntl(fd, F_GETFL);

    return flags >= 0 && (flags & O_NONBLOCK) != 0;
}

static void log_connect(const struct sockaddr_in *destination, const char *outcome)
{
    char ip[INET_ADDRSTRLEN];

    inet_ntop(AF_INET, &destination->sin_addr, ip, sizeof(ip));
    fprintf(stderr, "[dmesh_preload] %s:%u %s\n", ip, ntohs(destination->sin_port), outcome);
}

/* Opening a channel can take long, so connects do not all try. */
static bool ensure_channel_for_connect(const struct sockaddr_in *destination)
{
    static _Atomic long retry_at_ms;
    long now = now_ms();

    if (now < atomic_load(&retry_at_ms))
        return false;
    if (ensure_channel())
        return true;
    atomic_store(&retry_at_ms, now + CHANNEL_RETRY_MS);
    log_connect(destination,
                "refused: the channel is unavailable, and the mesh is the only path");
    return false;
}

static int connect_over_mesh(int fd, int family, const struct sockaddr_in *destination,
                             int service_id)
{
    uint16_t port = ntohs(destination->sin_port);
    dmesh_qp_t *qp = dmesh_qp_open(channel, service_id);

    if (qp == NULL) {
        dmesh_target_invalidate(destination->sin_addr.s_addr, port);
        return -1;
    }
    struct mesh_socket *sock = new_socket(qp, family);
    if (sock == NULL) {
        dmesh_destroy_qp(qp);
        return fail(ENOMEM);
    }
    sock->is_nonblocking = is_fd_nonblocking(fd);
    sock->peer_ip = destination->sin_addr.s_addr;
    sock->peer_port = port;
    if (take_over_fd(fd, sock) != 0) {
        dmesh_destroy_qp(qp);
        discard_socket(sock);
        return fail(ENOMEM);
    }
    /* Last, since the dispatcher can end the stream from here on. */
    pthread_mutex_lock(&poll_lock);
    if (watch_qp(sock) != 0)
        break_stream(sock);
    pthread_mutex_unlock(&poll_lock);
    return 0;
}

int connect(int fd, const struct sockaddr *address, socklen_t length)
{
    struct sockaddr_in destination;
    struct mesh_socket *sock = get_socket(fd);

    if (sock != NULL) {
        put_socket(sock);
        return fail(EISCONN);
    }
    if (!ipv4_destination(address, length, &destination) || !is_stream_socket(fd))
        return real_connect(fd, address, length);
    /* A meshed Pod has no path around the mesh, so without a channel the connect
     * is refused. */
    if (!ensure_channel_for_connect(&destination))
        return fail(ENETUNREACH);
    int service_id =
        dmesh_target_member(destination.sin_addr.s_addr, ntohs(destination.sin_port));
    if (service_id >= 0)
        return connect_over_mesh(fd, address->sa_family, &destination, service_id);
    if (errno == ENOENT) {
        log_connect(&destination, "is not meshed: kernel TCP");
        return real_connect(fd, address, length);
    }
    /* Kernel TCP would lead a meshed Service around the mesh exactly when name
     * resolution is broken. */
    log_connect(&destination, errno == EINVAL ? "refused: DPUMESH_TARGETS is malformed"
                                              : "refused: a listed target has no DNS answer");
    return fail(EHOSTUNREACH);
}

/* ---- Accepting ---- */

/* The port a kernel socket is bound to, IPv4 or IPv6, and its family; -1 when
 * it has none. */
static int bound_port(int fd, int *family)
{
    union {
        struct sockaddr any;
        struct sockaddr_in ipv4;
        struct sockaddr_in6 ipv6;
    } address;
    socklen_t size = sizeof(address);

    if (real_getsockname(fd, &address.any, &size) != 0)
        return -1;
    *family = address.any.sa_family;
    if (*family == AF_INET)
        return ntohs(address.ipv4.sin_port);
    return *family == AF_INET6 ? ntohs(address.ipv6.sin6_port) : -1;
}

int listen(int fd, int backlog)
{
    struct mesh_socket *existing = get_socket(fd);
    int port = dmesh_served_port();
    int family;

    if (existing != NULL)
        put_socket(existing);
    /* The bind was the kernel's, which reserves the port: a second server on it
     * fails. */
    if (existing != NULL || port < 0 || bound_port(fd, &family) != port)
        return real_listen(fd, backlog);
    if (!ensure_channel())
        return fail(EADDRNOTAVAIL);
    struct mesh_socket *sock = new_socket(NULL, family);
    if (sock == NULL)
        return fail(ENOMEM);
    sock->is_listener = true;
    sock->is_nonblocking = is_fd_nonblocking(fd);
    sock->local_port = (uint16_t)port;
    if (take_over_fd(fd, sock) != 0) {
        discard_socket(sock);
        return fail(ENOMEM);
    }
    atomic_store(&was_listener_closed, false);
    atomic_store(&listener, sock);
    pthread_mutex_lock(&queue_lock);
    bool has_streams = accepted_sockets.first != NULL; /* that signaled nobody */
    pthread_mutex_unlock(&queue_lock);
    if (has_streams)
        signal_readable(sock);
    return 0;
}

/* Writes a socket name in the socket's family. A socket has no IP address of its
 * own to tell: ip 0 becomes loopback. */
static int write_name(const struct mesh_socket *sock, uint32_t ip, uint16_t port,
                      struct sockaddr *address, socklen_t *length)
{
    union {
        struct sockaddr_in ipv4;
        struct sockaddr_in6 ipv6;
    } name = {0};
    socklen_t size = sizeof(name.ipv4);

    if (address == NULL || length == NULL)
        return fail(EFAULT);
    if (ip == 0)
        ip = htonl(INADDR_LOOPBACK);
    if (sock->family == AF_INET6) {
        size = sizeof(name.ipv6);
        name.ipv6.sin6_family = AF_INET6;
        name.ipv6.sin6_port = htons(port);
        memset(&name.ipv6.sin6_addr.s6_addr[10], 0xff, 2);
        memcpy(&name.ipv6.sin6_addr.s6_addr[12], &ip, sizeof(ip));
    } else {
        name.ipv4.sin_family = AF_INET;
        name.ipv4.sin_port = htons(port);
        name.ipv4.sin_addr.s_addr = ip;
    }
    memcpy(address, &name, *length < size ? *length : size);
    *length = size;
    return 0;
}

/* The next stream, or NULL with errno. */
static struct mesh_socket *wait_for_stream(struct mesh_socket *listening)
{
    struct mesh_socket *sock;

    while ((sock = pop_socket(&accepted_sockets)) == NULL) {
        /* What is queued after the clear signals again. */
        clear_readable(listening);
        if ((sock = pop_socket(&accepted_sockets)) != NULL)
            break;
        if (listening->is_nonblocking) {
            errno = EAGAIN;
            return NULL;
        }
        if (!take_in_call(listening) && wait_until_ready(listening, POLLIN, 0) != 0)
            return NULL;
    }
    return sock;
}

static int accept_stream(struct mesh_socket *listening, struct sockaddr *address,
                         socklen_t *length, int flags)
{
    if (!listening->is_listener)
        return fail(EINVAL);
    if (listening->is_orphaned)
        return fail(listening->error);
    struct mesh_socket *sock = wait_for_stream(listening);
    if (sock == NULL)
        return -1;
    sock->is_nonblocking = (flags & SOCK_NONBLOCK) != 0;
    sock->family = listening->family;
    int duplicate = (flags & SOCK_CLOEXEC) != 0 ? F_DUPFD_CLOEXEC : F_DUPFD;
    int fd = track_fd(sock, real_fcntl(sock->app_end, duplicate, 0));
    if (fd < 0)
        queue_close(sock);
    else if (address != NULL && length != NULL)
        (void)write_name(sock, 0, sock->peer_port, address, length);
    return fd;
}

int accept4(int fd, struct sockaddr *address, socklen_t *length, int flags)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_accept4(fd, address, length, flags);
    int accepted = accept_stream(sock, address, length, flags);
    put_socket(sock);
    return accepted;
}

int accept(int fd, struct sockaddr *address, socklen_t *length)
{
    return accept4(fd, address, length, 0);
}

/* ---- Receiving ---- */

/* Copies out received bytes without waiting. Returns their number, 0 at the end
 * of the stream, or -1. Under the socket's lock. */
static ssize_t read_fragment(struct mesh_socket *sock, void *buffer, size_t bytes, bool peeks)
{
    struct fragment *fragment = sock->first_fragment;

    if (sock->is_read_shut)
        return 0;
    if (fragment == NULL) {
        if (sock->error != 0)
            return fail(sock->error);
        if (sock->has_peer_ended)
            return 0;
        /* Under the lock: what arrives from here on signals again. */
        clear_readable(sock);
        return fail(EAGAIN);
    }
    if (bytes > fragment->event.len - fragment->position)
        bytes = fragment->event.len - fragment->position;
    memcpy(buffer, fragment->event.buf + fragment->position, bytes);
    if (!peeks)
        fragment->position += (uint32_t)bytes;
    if (fragment->position == fragment->event.len) {
        sock->first_fragment = fragment->next;
        dmesh_release_rx_buffer(channel, &fragment->event);
        free(fragment);
    }
    /* Edge-triggered pollers need a new signal for what is left. */
    if (sock->first_fragment != NULL || sock->has_peer_ended || sock->error != 0)
        signal_readable(sock);
    return (ssize_t)bytes;
}

static ssize_t receive(struct mesh_socket *sock, void *buffer, size_t bytes, int flags)
{
    bool peeks = (flags & MSG_PEEK) != 0;
    bool waits_for_all = (flags & MSG_WAITALL) != 0 && !peeks;
    bool blocks = !sock->is_nonblocking && (flags & MSG_DONTWAIT) == 0;
    long timeout_ms = sock->receive_timeout_ms; /* of the whole call */
    long deadline_ms = timeout_ms > 0 ? now_ms() + timeout_ms : 0;
    size_t received = 0;
    int drains_left = DRAINS_PER_RECEIVE;

    if (sock->is_listener)
        return fail(ENOTCONN);
    if (bytes == 0)
        return 0;
    for (;;) {
        pthread_mutex_lock(&sock->lock);
        ssize_t count =
            read_fragment(sock, (uint8_t *)buffer + received, bytes - received, peeks);
        pthread_mutex_unlock(&sock->lock);
        if (count > 0) {
            received += (size_t)count;
            if (!waits_for_all || received == bytes)
                return (ssize_t)received;
            drains_left = DRAINS_PER_RECEIVE;
            continue;
        }
        int error = count < 0 ? errno : 0;
        if (error == EAGAIN && drains_left > 0 && take_in_call(sock)) {
            --drains_left;
            continue;
        }
        if (error == EAGAIN && blocks) {
            if (wait_until_ready(sock, POLLIN, deadline_ms) == 0) {
                drains_left = DRAINS_PER_RECEIVE;
                continue;
            }
            error = errno;
        }
        return error == 0 || received > 0 ? (ssize_t)received : fail(error);
    }
}

static ssize_t receive_vector(struct mesh_socket *sock, const struct iovec *vector,
                              size_t count, int flags)
{
    ssize_t received = 0;

    for (size_t i = 0; i < count; ++i) {
        ssize_t bytes = receive(sock, vector[i].iov_base, vector[i].iov_len,
                                received > 0 ? flags | MSG_DONTWAIT : flags);
        if (bytes < 0)
            return received > 0 ? received : -1;
        received += bytes;
        if ((size_t)bytes < vector[i].iov_len)
            break;
    }
    return received;
}

ssize_t read(int fd, void *buffer, size_t bytes)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_read(fd, buffer, bytes);
    ssize_t received = receive(sock, buffer, bytes, 0);
    put_socket(sock);
    return received;
}

ssize_t recvfrom(int fd, void *buffer, size_t bytes, int flags, struct sockaddr *source,
                 socklen_t *source_length)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_recvfrom(fd, buffer, bytes, flags, source, source_length);
    if (source != NULL && source_length != NULL)
        *source_length = 0;
    ssize_t received = receive(sock, buffer, bytes, flags);
    put_socket(sock);
    return received;
}

ssize_t recv(int fd, void *buffer, size_t bytes, int flags)
{
    return recvfrom(fd, buffer, bytes, flags, NULL, NULL);
}

/* What a program built with _FORTIFY_SOURCE calls for these three: the last
 * size is the buffer's, and a read past it ends the program. */
_Noreturn void __chk_fail(void);

static size_t checked_size(size_t bytes, size_t buffer_bytes)
{
    if (bytes > buffer_bytes)
        __chk_fail();
    return bytes;
}

ssize_t __read_chk(int fd, void *buffer, size_t bytes, size_t buffer_bytes)
{
    return read(fd, buffer, checked_size(bytes, buffer_bytes));
}

ssize_t __recv_chk(int fd, void *buffer, size_t bytes, size_t buffer_bytes, int flags)
{
    return recv(fd, buffer, checked_size(bytes, buffer_bytes), flags);
}

ssize_t __recvfrom_chk(int fd, void *buffer, size_t bytes, size_t buffer_bytes, int flags,
                       struct sockaddr *source, socklen_t *source_length)
{
    return recvfrom(fd, buffer, checked_size(bytes, buffer_bytes), flags, source,
                    source_length);
}

ssize_t recvmsg(int fd, struct msghdr *message, int flags)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_recvmsg(fd, message, flags);
    message->msg_controllen = 0;
    message->msg_flags = 0;
    ssize_t received = receive_vector(sock, message->msg_iov, message->msg_iovlen, flags);
    put_socket(sock);
    return received;
}

ssize_t readv(int fd, const struct iovec *vector, int count)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_readv(fd, vector, count);
    ssize_t received =
        count >= 0 ? receive_vector(sock, vector, (size_t)count, 0) : fail(EINVAL);
    put_socket(sock);
    return received;
}

/* ---- Sending ---- */

/* The next byte to send. */
struct send_cursor {
    const struct iovec *vector;
    size_t offset;
    size_t bytes_left;
};

static void gather(struct send_cursor *cursor, uint8_t *to, size_t bytes)
{
    cursor->bytes_left -= bytes;
    while (bytes > 0) {
        size_t part = cursor->vector->iov_len - cursor->offset;
        if (part == 0) {
            ++cursor->vector;
            cursor->offset = 0;
            continue;
        }
        if (part > bytes)
            part = bytes;
        memcpy(to, (const uint8_t *)cursor->vector->iov_base + cursor->offset, part);
        cursor->offset += part;
        to += part;
        bytes -= part;
    }
}

/* Posts as much as finds space. One post spans vector elements, so that a header
 * and its payload go in one DMA copy. Returns 0, or the errno that stopped it;
 * after EAGAIN the descriptor does not poll writable until there is space. Under
 * the socket's lock. */
static int post_bytes(struct mesh_socket *sock, struct send_cursor *cursor)
{
    if (sock->error != 0)
        return sock->error;
    if (sock->is_write_shut)
        return EPIPE;
    const size_t post_max = (size_t)channel->block_size;
    while (cursor->bytes_left > 0) {
        uint32_t bytes =
            (uint32_t)(cursor->bytes_left < post_max ? cursor->bytes_left : post_max);
        uint8_t *buffer = dmesh_alloc(sock->qp, bytes);
        if (buffer == NULL) {
            int error = errno;
            return error == EAGAIN && block_sends(sock) != 0 ? sock->error : error;
        }
        unblock_sends(sock); /* the space came before its TX_READY */
        gather(cursor, buffer, bytes);
        if (dmesh_post_send(sock->qp, buffer, bytes) != 0) {
            sock->error = errno;
            return sock->error;
        }
    }
    return 0;
}

static ssize_t send_vector(struct mesh_socket *sock, const struct iovec *vector, size_t count,
                           int flags)
{
    struct send_cursor cursor = {.vector = vector};
    int error;

    if (sock->is_listener)
        return fail(ENOTCONN);
    for (size_t i = 0; i < count; ++i) {
        if (vector[i].iov_len > SSIZE_MAX - cursor.bytes_left)
            return fail(EINVAL);
        cursor.bytes_left += vector[i].iov_len;
    }
    const size_t bytes = cursor.bytes_left;
    if (bytes == 0)
        return 0;

    pthread_mutex_lock(&sock->send_lock);
    bool blocks = !sock->is_nonblocking && (flags & MSG_DONTWAIT) == 0;
    long timeout_ms = sock->send_timeout_ms; /* of the whole call */
    long deadline_ms = timeout_ms > 0 ? now_ms() + timeout_ms : 0;
    for (;;) {
        pthread_mutex_lock(&sock->lock);
        error = post_bytes(sock, &cursor);
        pthread_mutex_unlock(&sock->lock);
        if (error != EAGAIN || !blocks)
            break;
        if (!take_in_call(sock) && wait_until_ready(sock, POLLOUT, deadline_ms) != 0) {
            error = errno;
            break;
        }
    }
    pthread_mutex_unlock(&sock->send_lock);
    if (error == 0 || cursor.bytes_left < bytes)
        return (ssize_t)(bytes - cursor.bytes_left);
    return fail(error);
}

static ssize_t send_bytes(struct mesh_socket *sock, const void *buffer, size_t bytes, int flags)
{
    struct iovec vector = {(void *)buffer, bytes};

    return send_vector(sock, &vector, 1, flags);
}

ssize_t sendto(int fd, const void *buffer, size_t bytes, int flags,
               const struct sockaddr *destination, socklen_t length)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_sendto(fd, buffer, bytes, flags, destination, length);
    ssize_t sent = send_bytes(sock, buffer, bytes, flags); /* it is connected */
    put_socket(sock);
    return sent;
}

ssize_t send(int fd, const void *buffer, size_t bytes, int flags)
{
    return sendto(fd, buffer, bytes, flags, NULL, 0);
}

ssize_t write(int fd, const void *buffer, size_t bytes)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_write(fd, buffer, bytes);
    ssize_t sent = send_bytes(sock, buffer, bytes, 0);
    put_socket(sock);
    return sent;
}

ssize_t sendmsg(int fd, const struct msghdr *message, int flags)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_sendmsg(fd, message, flags);
    ssize_t sent = send_vector(sock, message->msg_iov, message->msg_iovlen, flags);
    put_socket(sock);
    return sent;
}

ssize_t writev(int fd, const struct iovec *vector, int count)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_writev(fd, vector, count);
    ssize_t sent = count >= 0 ? send_vector(sock, vector, (size_t)count, 0) : fail(EINVAL);
    put_socket(sock);
    return sent;
}

/* With an offset the file's own position stays; without, it ends after the last
 * byte that was sent. */
static ssize_t send_file(struct mesh_socket *sock, int file, off_t *offset, size_t bytes)
{
    uint8_t buffer[8192];
    size_t total = 0;
    ssize_t sent = 0;

    while (total < bytes) {
        size_t wanted = bytes - total < sizeof(buffer) ? bytes - total : sizeof(buffer);
        ssize_t count = offset != NULL ? pread(file, buffer, wanted, *offset)
                                       : real_read(file, buffer, wanted);
        sent = count > 0 ? send_bytes(sock, buffer, (size_t)count, 0) : count;
        size_t taken = sent > 0 ? (size_t)sent : 0;
        total += taken;
        if (offset != NULL)
            *offset += (off_t)taken;
        else if (count > 0 && taken < (size_t)count)
            (void)lseek(file, (off_t)taken - (off_t)count, SEEK_CUR);
        if (taken == 0 || taken < (size_t)count)
            break;
    }
    return total > 0 ? (ssize_t)total : sent;
}

ssize_t sendfile(int fd, int file, off_t *offset, size_t bytes)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_sendfile(fd, file, offset, bytes);
    ssize_t sent = send_file(sock, file, offset, bytes);
    put_socket(sock);
    return sent;
}

/* ---- Closing ---- */

int close(int fd)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_close(fd);
    pthread_mutex_lock(&table_lock);
    sockets[fd] = NULL;
    bool was_last = --sock->descriptors == 0;
    pthread_mutex_unlock(&table_lock);
    real_close(fd);
    if (was_last && sock->is_orphaned) {
        discard_socket(sock);
    } else if (was_last) {
        if (atomic_load(&listener) == sock) {
            atomic_store(&listener, NULL);
            atomic_store(&was_listener_closed, true);
            close_unaccepted();
        }
        queue_close(sock);
    }
    put_socket(sock);
    return 0;
}

static int shut_write(struct mesh_socket *sock)
{
    pthread_mutex_lock(&sock->lock);
    bool is_failed = !sock->is_write_shut && sock->qp != NULL && dmesh_send_fin(sock->qp) != 0;
    sock->is_write_shut = true;
    if (is_failed) {
        /* Whether the peer sees the end is unknown, and a second try would not
         * tell. The error stays, so that later calls and pollers see it. */
        if (sock->error == 0)
            sock->error = ECONNRESET;
        unblock_sends(sock);
        signal_readable(sock);
    }
    pthread_mutex_unlock(&sock->lock);
    return is_failed ? fail(ECONNRESET) : 0;
}

static int shut_socket(struct mesh_socket *sock, int how)
{
    if (sock->is_listener)
        return fail(ENOTCONN);
    if (how != SHUT_RD && how != SHUT_WR && how != SHUT_RDWR)
        return fail(EINVAL);
    if (how != SHUT_RD && shut_write(sock) != 0)
        return -1;
    if (how != SHUT_WR) {
        pthread_mutex_lock(&sock->lock);
        sock->is_read_shut = true;
        pthread_mutex_unlock(&sock->lock);
        release_fragments(take_fragments(sock));
        signal_readable(sock); /* readers find the end of the stream */
    }
    return 0;
}

int shutdown(int fd, int how)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_shutdown(fd, how);
    int result = shut_socket(sock, how);
    put_socket(sock);
    return result;
}

/* ---- Descriptor flags and duplicates ---- */

/* The application's descriptors share the flags of app_end, which has to stay
 * nonblocking: O_NONBLOCK is kept beside it. */
int fcntl(int fd, int command, ...)
{
    struct mesh_socket *sock = get_socket(fd);
    va_list arguments;
    int result;

    /* Taken also when there is none, as libc does. */
    va_start(arguments, command);
    void *argument = va_arg(arguments, void *);
    va_end(arguments);
    if (sock == NULL)
        return real_fcntl(fd, command, argument);

    switch (command) {
    case F_GETFL:
        result = real_fcntl(fd, F_GETFL);
        if (result >= 0 && !sock->is_nonblocking)
            result &= ~O_NONBLOCK;
        break;
    case F_SETFL:
        sock->is_nonblocking = ((intptr_t)argument & O_NONBLOCK) != 0;
        result = 0;
        break;
    case F_DUPFD:
    case F_DUPFD_CLOEXEC:
        result = (int)(intptr_t)argument < MAX_FDS
                     ? track_fd(sock, real_fcntl(fd, command, argument))
                     : fail(EMFILE);
        break;
    default:
        result = real_fcntl(fd, command, argument);
        break;
    }
    put_socket(sock);
    return result;
}

/* On a 64-bit system these are the same functions. */
int fcntl64(int fd, int command, ...) __attribute__((alias("fcntl")));
ssize_t sendfile64(int fd, int file, off64_t *offset, size_t bytes)
    __attribute__((alias("sendfile")));

int dup(int fd)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_dup(fd);
    int duplicate = track_fd(sock, real_dup(fd));
    put_socket(sock);
    return duplicate;
}

/* Closes the mesh socket that a dup2 onto its descriptor replaces. */
static void make_room(int fd, int new_fd)
{
    struct mesh_socket *replaced = fd != new_fd ? get_socket(new_fd) : NULL;

    if (replaced == NULL)
        return;
    put_socket(replaced);
    close(new_fd);
}

int dup3(int fd, int new_fd, int flags)
{
    struct mesh_socket *sock = get_socket(fd);

    make_room(fd, new_fd);
    int duplicate = real_dup3(fd, new_fd, flags);
    if (sock != NULL) {
        duplicate = track_fd(sock, duplicate);
        put_socket(sock);
    }
    return duplicate;
}

int dup2(int fd, int new_fd)
{
    if (fd != new_fd)
        return dup3(fd, new_fd, 0);
    return fcntl(fd, F_GETFD) < 0 ? -1 : fd; /* where dup3 fails */
}

int ioctl(int fd, unsigned long request, ...)
{
    struct mesh_socket *sock = get_socket(fd);
    size_t unread = 0;
    va_list arguments;
    int result = 0;

    va_start(arguments, request);
    int *argument = va_arg(arguments, void *);
    va_end(arguments);
    if (sock == NULL)
        return real_ioctl(fd, request, argument);

    if (request == FIONBIO && argument != NULL) {
        sock->is_nonblocking = *argument != 0;
    } else if (request == FIONREAD && argument != NULL) {
        pthread_mutex_lock(&sock->lock);
        for (const struct fragment *fragment = sock->first_fragment; fragment != NULL;
             fragment = fragment->next)
            unread += fragment->event.len - fragment->position;
        pthread_mutex_unlock(&sock->lock);
        *argument = unread < INT_MAX ? (int)unread : INT_MAX;
    } else {
        result = real_ioctl(fd, request, argument);
    }
    put_socket(sock);
    return result;
}

/* ---- Options and names ---- */

/* Options without a meaning here, such as TCP_NODELAY, are accepted. */
int setsockopt(int fd, int level, int option, const void *value, socklen_t size)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_setsockopt(fd, level, option, value, size);
    if (level == SOL_SOCKET && value != NULL && size >= sizeof(struct timeval) &&
        (option == SO_RCVTIMEO || option == SO_SNDTIMEO)) {
        const struct timeval *time = value;
        long timeout_ms = time->tv_sec * 1000L + time->tv_usec / 1000L;
        if (option == SO_RCVTIMEO)
            sock->receive_timeout_ms = timeout_ms;
        else
            sock->send_timeout_ms = timeout_ms;
    }
    if (level == SOL_SOCKET && value != NULL && size >= sizeof(struct linger) &&
        option == SO_LINGER) {
        const struct linger *linger = value;
        sock->resets_on_close = linger->l_onoff != 0 && linger->l_linger == 0;
    }
    put_socket(sock);
    return 0;
}

union option_value {
    int number;
    struct timeval time;
    struct linger linger;
};

/* Returns the option's size. An unknown option reads as off. */
static socklen_t read_socket_option(const struct mesh_socket *sock, int option,
                                    union option_value *value)
{
    long timeout_ms;

    switch (option) {
    case SO_TYPE:
        value->number = SOCK_STREAM;
        break;
    case SO_DOMAIN: /* some runtimes read addresses by it */
        value->number = sock->family;
        break;
    case SO_PROTOCOL:
        value->number = IPPROTO_TCP;
        break;
    case SO_ACCEPTCONN:
        value->number = sock->is_listener;
        break;
    case SO_SNDBUF:
    case SO_RCVBUF: /* programs size their buffers by it */
        value->number = SOCKET_BUFFER_SIZE;
        break;
    case SO_RCVTIMEO:
    case SO_SNDTIMEO:
        timeout_ms = option == SO_RCVTIMEO ? sock->receive_timeout_ms : sock->send_timeout_ms;
        value->time = (struct timeval){timeout_ms / 1000, timeout_ms % 1000 * 1000};
        return sizeof(value->time);
    case SO_LINGER:
        value->linger = (struct linger){.l_onoff = sock->resets_on_close};
        return sizeof(value->linger);
    }
    return sizeof(value->number);
}

int getsockopt(int fd, int level, int option, void *value, socklen_t *size)
{
    struct mesh_socket *sock = get_socket(fd);
    union option_value current = {0};
    socklen_t current_size = sizeof(current.number);

    if (sock == NULL)
        return real_getsockopt(fd, level, option, value, size);
    if (level == SOL_SOCKET)
        current_size = read_socket_option(sock, option, &current);
    if (value != NULL && size != NULL && *size >= current_size) {
        memcpy(value, &current, current_size);
        *size = current_size;
    }
    put_socket(sock);
    return 0;
}

int getsockname(int fd, struct sockaddr *address, socklen_t *length)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_getsockname(fd, address, length);
    int result = write_name(sock, 0, sock->local_port, address, length);
    put_socket(sock);
    return result;
}

int getpeername(int fd, struct sockaddr *address, socklen_t *length)
{
    struct mesh_socket *sock = get_socket(fd);

    if (sock == NULL)
        return real_getpeername(fd, address, length);
    int result = sock->is_listener
                     ? fail(ENOTCONN)
                     : write_name(sock, sock->peer_ip, sock->peer_port, address, length);
    put_socket(sock);
    return result;
}
