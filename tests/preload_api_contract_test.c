/* The preload façade over a scripted native API: the façade's source is included,
 * so that the tests see its sockets, and no device is needed. */
#include <assert.h>

#include "src/facade/dmesh_preload.c"

/* ---- The native API ---- */

static dmesh_channel_t fake_channel = {.block_size = 4};
static dmesh_qp_t fake_qp = {
    .ep = &fake_channel,
    .role = DMESH_ROLE_CLIENT,
    .local_port = 7,
};

static atomic_int allocs, posts, releases, wakes, destroys;
static atomic_int allocs_to_fail;
static atomic_bool fails_every_alloc, fails_fin;
static atomic_int active_polls, most_active_polls, poll_delay_us;
static atomic_bool was_destroyed_during_poll;
static uint8_t reservation[64];
static uint8_t posted[256];
static size_t posted_bytes;
static dmesh_event_t events_to_poll[16];
static int event_count, next_event;
static int served_port = -1;
static uint32_t meshed_ip; /* network order; 0 = nothing is meshed */
static uint16_t meshed_port;

int dmesh_served_port(void)
{
    return served_port;
}

int dmesh_target_member(uint32_t ip, uint16_t port)
{
    if (meshed_ip != 0 && ip == meshed_ip && port == meshed_port)
        return 7;
    errno = ENOENT;
    return -1;
}

void dmesh_target_invalidate(uint32_t ip, uint16_t port)
{
    (void)ip;
    (void)port;
}

dmesh_channel_t *dmesh_create_channel(void)
{
    return &fake_channel;
}

int dmesh_destroy_channel(dmesh_channel_t *destroyed)
{
    (void)destroyed;
    return 0;
}

int dmesh_channel_fd(dmesh_channel_t *of)
{
    (void)of;
    return -1;
}

dmesh_qp_t *dmesh_accept(dmesh_channel_t *of)
{
    (void)of;
    errno = EAGAIN;
    return NULL;
}

/* A real fd, so that a connected socket can be watched. */
int dmesh_qp_fd(dmesh_qp_t *qp)
{
    static int fd = -1;

    (void)qp;
    if (fd < 0)
        fd = eventfd(0, EFD_CLOEXEC);
    return fd;
}

void dmesh_qp_wake_if_pending(dmesh_qp_t *qp)
{
    (void)qp;
    ++wakes;
}

dmesh_qp_t *dmesh_qp_open(dmesh_channel_t *of, int service_id)
{
    assert(of == &fake_channel && service_id == 7);
    return &fake_qp;
}

int dmesh_destroy_qp(dmesh_qp_t *qp)
{
    (void)qp;
    ++destroys;
    if (active_polls != 0)
        was_destroyed_during_poll = true;
    return 0;
}

int dmesh_abort_qp(dmesh_qp_t *qp)
{
    (void)qp;
    return 0;
}

int dmesh_send_fin(dmesh_qp_t *qp)
{
    (void)qp;
    errno = EIO;
    return fails_fin ? -1 : 0;
}

int dmesh_poll_qp(dmesh_qp_t *qp, dmesh_event_t *events, int max_events)
{
    int active = ++active_polls;
    int most = most_active_polls;
    int count = 0;

    assert(qp == &fake_qp);
    while (active > most && !atomic_compare_exchange_weak(&most_active_polls, &most, active))
        ;
    if (poll_delay_us > 0)
        usleep((useconds_t)poll_delay_us);
    while (count < max_events && next_event < event_count)
        events[count++] = events_to_poll[next_event++];
    --active_polls;
    return count;
}

void *dmesh_alloc(dmesh_qp_t *qp, uint32_t len)
{
    int failures = allocs_to_fail;

    assert(qp == &fake_qp && len <= sizeof(reservation));
    ++allocs;
    while (failures > 0 &&
           !atomic_compare_exchange_weak(&allocs_to_fail, &failures, failures - 1))
        ;
    if (failures > 0 || fails_every_alloc) {
        errno = EAGAIN;
        return NULL;
    }
    return reservation;
}

int dmesh_post_send(dmesh_qp_t *qp, const void *buf, uint32_t len)
{
    (void)qp;
    assert(buf == reservation && posted_bytes + len <= sizeof(posted));
    memcpy(posted + posted_bytes, buf, len);
    posted_bytes += len;
    ++posts;
    return 0;
}

void dmesh_release_rx_buffer(dmesh_channel_t *of, dmesh_event_t *event)
{
    assert(of == &fake_channel && event->_rx_token >= 0);
    event->_rx_token = -1;
    ++releases;
}

/* ---- Helpers ---- */

static struct mesh_socket *new_test_socket(void)
{
    allocs = posts = releases = wakes = destroys = 0;
    allocs_to_fail = 0;
    fails_every_alloc = fails_fin = false;
    active_polls = most_active_polls = poll_delay_us = 0;
    was_destroyed_during_poll = false;
    posted_bytes = 0;
    event_count = next_event = 0;
    channel = &fake_channel;
    struct mesh_socket *sock = new_socket(&fake_qp, AF_INET);
    assert(sock != NULL);
    return sock;
}

static void free_test_socket(struct mesh_socket *sock)
{
    release_fragments(sock->first_fragment);
    assert(sock->references == 1);
    discard_socket(sock);
}

/* A descriptor of the application. */
static int new_fd(struct mesh_socket *sock)
{
    int fd = track_fd(sock, real_dup(sock->app_end));

    assert(fd >= 0);
    return fd;
}

/* What close() does, without the dispatcher. */
static void drop_fd(int fd)
{
    pthread_mutex_lock(&table_lock);
    assert(sockets[fd] != NULL);
    --sockets[fd]->descriptors;
    sockets[fd] = NULL;
    pthread_mutex_unlock(&table_lock);
    real_close(fd);
}

/* For a socket that an intercepted call made. */
static struct mesh_socket *peek_socket(int fd)
{
    struct mesh_socket *sock = get_socket(fd);

    assert(sock != NULL);
    put_socket(sock);
    return sock;
}

static bool polls(const struct mesh_socket *sock, short events)
{
    struct pollfd app_end = {.fd = sock->app_end, .events = events};

    return poll(&app_end, 1, 0) > 0 && (app_end.revents & events) != 0;
}

static void emit(dmesh_event_type_t type)
{
    assert(event_count < (int)(sizeof(events_to_poll) / sizeof(events_to_poll[0])));
    events_to_poll[event_count++] =
        (dmesh_event_t){.qp = &fake_qp, .type = type, ._rx_token = -1};
}

static void emit_received(const char *bytes)
{
    emit(DMESH_EVENT_RECV);
    events_to_poll[event_count - 1].buf = (const uint8_t *)bytes;
    events_to_poll[event_count - 1].len = (uint32_t)strlen(bytes);
    events_to_poll[event_count - 1]._rx_token = event_count;
}

/* The dispatcher's pass over a QP that woke. */
static void dispatch_qp(struct mesh_socket *sock)
{
    pthread_mutex_lock(&poll_lock);
    drain_qp(sock);
    pthread_mutex_unlock(&poll_lock);
}

static void expect_received(struct mesh_socket *sock, const char *bytes, int flags)
{
    char buffer[32];
    size_t length = strlen(bytes);

    assert(receive(sock, buffer, length, flags | MSG_DONTWAIT) == (ssize_t)length);
    assert(memcmp(buffer, bytes, length) == 0);
}

static void expect_receive_error(struct mesh_socket *sock, int error)
{
    char byte;

    errno = 0;
    assert(receive(sock, &byte, 1, MSG_DONTWAIT) == -1 && errno == error);
}

static void expect_send_error(struct mesh_socket *sock, int error)
{
    errno = 0;
    assert(send_bytes(sock, "x", 1, MSG_DONTWAIT) == -1 && errno == error);
}

static void expect_posted(const char *bytes, int in_posts)
{
    assert(posted_bytes == strlen(bytes) && memcmp(posted, bytes, posted_bytes) == 0);
    assert(posts == in_posts);
}

/* ---- Sending ---- */

/* A send is cut into posts of the native limit, here 4 bytes, and each goes out
 * by itself: batching is the library's. */
static void test_send_in_posts(void)
{
    struct mesh_socket *sock = new_test_socket();

    assert(send_bytes(sock, "abcdefghij", 10, 0) == 10);
    assert(allocs == 3);
    expect_posted("abcdefghij", 3);
    assert(send_bytes(sock, "k", 1, 0) == 1 && send_bytes(sock, "l", 1, 0) == 1);
    expect_posted("abcdefghijkl", 5);
    free_test_socket(sock);
}

/* A gather write fills each post across the vector's elements: 3, 5 and 2 bytes
 * are 4 + 4 + 2, not one post for each element. */
static void test_gather_write(void)
{
    struct mesh_socket *sock = new_test_socket();
    struct iovec vector[] = {{"abc", 3}, {"", 0}, {"defgh", 5}, {"ij", 2}};

    assert(send_vector(sock, vector, 4, 0) == 10 && allocs == 3);
    expect_posted("abcdefghij", 3);
    free_test_socket(sock);
}

/* What found no space is not consumed: the retry after TX_READY sends the whole
 * stream once and in order. */
static void test_gather_write_without_space(void)
{
    struct mesh_socket *sock = new_test_socket();
    struct iovec vector[] = {{"head", 4}, {"payload", 7}};

    allocs_to_fail = 1;
    errno = 0;
    assert(send_vector(sock, vector, 2, MSG_DONTWAIT) == -1 && errno == EAGAIN);
    assert(posted_bytes == 0);
    emit(DMESH_EVENT_TX_READY);
    dispatch_qp(sock);
    assert(send_vector(sock, vector, 2, MSG_DONTWAIT) == 11);
    expect_posted("headpayload", 3);
    free_test_socket(sock);
}

/* The descriptor polls writable exactly while there is space. */
static void test_poll_writable(void)
{
    struct mesh_socket *sock = new_test_socket();

    allocs_to_fail = 1;
    assert(polls(sock, POLLOUT));
    expect_send_error(sock, EAGAIN);
    assert(allocs == 1 && !polls(sock, POLLOUT));
    emit(DMESH_EVENT_TX_READY);
    dispatch_qp(sock);
    assert(polls(sock, POLLOUT));
    assert(send_bytes(sock, "x", 1, MSG_DONTWAIT) == 1 && allocs == 2);
    expect_posted("x", 1);

    /* A send that finds space before its TX_READY ends the wait as well. */
    allocs_to_fail = 1;
    expect_send_error(sock, EAGAIN);
    assert(!polls(sock, POLLOUT));
    assert(send_bytes(sock, "y", 1, MSG_DONTWAIT) == 1 && polls(sock, POLLOUT));
    free_test_socket(sock);
}

struct sender {
    struct mesh_socket *sock;
    atomic_bool is_done;
    ssize_t result;
};

static void *send_blocking(void *argument)
{
    struct sender *sender = argument;

    sender->result = send_bytes(sender->sock, "blocking", 8, 0);
    sender->is_done = true;
    return NULL;
}

/* A blocking send sleeps until TX_READY. */
static void test_blocking_send(void)
{
    struct sender sender = {.sock = new_test_socket()};
    pthread_t thread;

    allocs_to_fail = 1;
    assert(pthread_create(&thread, NULL, send_blocking, &sender) == 0);
    for (int i = 0; i < 1000 && allocs == 0; ++i)
        usleep(1000);
    usleep(20000);
    assert(allocs == 1 && !sender.is_done);
    emit(DMESH_EVENT_TX_READY);
    dispatch_qp(sender.sock);
    assert(pthread_join(thread, NULL) == 0);
    assert(sender.result == 8 && allocs == 3);
    expect_posted("blocking", 2);
    free_test_socket(sender.sock);
}

static void test_send_timeout(void)
{
    struct mesh_socket *sock = new_test_socket();

    sock->send_timeout_ms = 20;
    fails_every_alloc = true;
    long start = now_ms();
    errno = 0;
    assert(send_bytes(sock, "x", 1, 0) == -1 && errno == EAGAIN);
    long elapsed = now_ms() - start;
    assert(elapsed >= 10 && elapsed < 500 && allocs == 1);
    free_test_socket(sock);
}

static void test_send_error_event(void)
{
    struct mesh_socket *sock = new_test_socket();

    emit(DMESH_EVENT_TX_ERROR);
    dispatch_qp(sock);
    expect_send_error(sock, EIO);
    assert(polls(sock, POLLIN));
    free_test_socket(sock);
}

/* A file is read no further than what was sent, with and without an offset. */
static void test_sendfile(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);
    FILE *file = tmpfile();
    off_t offset = 2;

    assert(file != NULL && fputs("0123456789", file) >= 0 && fflush(file) == 0);
    assert(lseek(fileno(file), 0, SEEK_SET) == 0);
    assert(sendfile(fd, fileno(file), &offset, 100) == 8 && offset == 10);
    assert(lseek(fileno(file), 0, SEEK_CUR) == 0);
    expect_posted("23456789", 2);
    assert(sendfile(fd, fileno(file), NULL, 3) == 3);
    assert(lseek(fileno(file), 0, SEEK_CUR) == 3);
    sock->is_nonblocking = true;
    fails_every_alloc = true;
    errno = 0;
    assert(sendfile(fd, fileno(file), NULL, 3) == -1 && errno == EAGAIN);
    assert(lseek(fileno(file), 0, SEEK_CUR) == 3);
    offset = 5;
    assert(sendfile(fd, fileno(file), &offset, 3) == -1 && offset == 5);
    fclose(file);
    drop_fd(fd);
    free_test_socket(sock);
}

/* ---- Receiving ---- */

/* The receive memory is held until its last byte is read. */
static void test_partial_receive(void)
{
    struct mesh_socket *sock = new_test_socket();
    char byte;

    emit_received("abcdef");
    dispatch_qp(sock);
    assert(polls(sock, POLLIN));
    expect_received(sock, "ab", MSG_PEEK);
    expect_received(sock, "ab", 0);
    assert(releases == 0);
    expect_received(sock, "cdef", 0);
    assert(releases == 1);
    expect_receive_error(sock, EAGAIN);
    assert(!polls(sock, POLLIN));

    emit(DMESH_EVENT_RECV_FIN);
    dispatch_qp(sock);
    for (int i = 0; i < 2; ++i) {
        assert(polls(sock, POLLIN));
        assert(receive(sock, &byte, 1, MSG_DONTWAIT) == 0);
    }
    free_test_socket(sock);
}

static void test_receive_across_fragments(void)
{
    struct mesh_socket *sock = new_test_socket();
    char buffer[8];

    emit_received("a");
    emit_received("b");
    dispatch_qp(sock);
    expect_received(sock, "ab", MSG_WAITALL);
    assert(releases == 2);

    /* What came is returned, also when it is not all. */
    emit_received("cd");
    dispatch_qp(sock);
    assert(receive(sock, buffer, 8, MSG_WAITALL | MSG_DONTWAIT) == 2);
    assert(memcmp(buffer, "cd", 2) == 0);
    free_test_socket(sock);
}

static void test_receive_in_fortified_program(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);
    char buffer[8];

    emit_received("abcdef");
    dispatch_qp(sock);
    assert(__read_chk(fd, buffer, 2, sizeof(buffer)) == 2);
    assert(__recv_chk(fd, buffer + 2, 2, sizeof(buffer) - 2, 0) == 2);
    assert(__recvfrom_chk(fd, buffer + 4, 4, sizeof(buffer) - 4, 0, NULL, NULL) == 2);
    assert(memcmp(buffer, "abcdef", 6) == 0);
    drop_fd(fd);
    free_test_socket(sock);
}

/* One batch of events writes one signal. */
static void test_one_signal_per_batch(void)
{
    struct mesh_socket *sock = new_test_socket();
    const char *bytes[] = {"a", "b", "c", "d", "e"};
    uint8_t signals[16];

    for (int i = 0; i < 5; ++i)
        emit_received(bytes[i]);
    dispatch_qp(sock);
    assert(real_read(sock->app_end, signals, sizeof(signals)) == 1);
    expect_received(sock, "abcde", MSG_WAITALL);
    assert(releases == 5);
    free_test_socket(sock);
}

/* A receive that finds nothing takes the events itself, blocking or not. */
static void test_receive_takes_events(void)
{
    for (int flags = 0; flags <= MSG_DONTWAIT; flags += MSG_DONTWAIT) {
        struct mesh_socket *sock = new_test_socket();
        char byte = 0;
        emit_received("x");
        assert(receive(sock, &byte, 1, flags) == 1 && byte == 'x');
        assert(wakes == 1 && releases == 1);
        free_test_socket(sock);
    }
}

static void test_receive_timeout(void)
{
    struct mesh_socket *sock = new_test_socket();
    char byte;

    sock->receive_timeout_ms = 20;
    long start = now_ms();
    errno = 0;
    assert(receive(sock, &byte, 1, 0) == -1 && errno == EAGAIN);
    long elapsed = now_ms() - start;
    assert(elapsed >= 10 && elapsed < 500);
    free_test_socket(sock);
}

static void test_data_after_end_of_stream(void)
{
    struct mesh_socket *sock = new_test_socket();

    emit(DMESH_EVENT_RECV_FIN);
    emit_received("x");
    dispatch_qp(sock);
    assert(sock->error == EPROTO && sock->qp == NULL && releases == 1);
    expect_receive_error(sock, EPROTO);
    free_test_socket(sock);
}

static void *take_in_thread(void *argument)
{
    return take_in_call(argument) ? argument : NULL;
}

static void wait_for_poll(void)
{
    for (int i = 0; i < 1000 && active_polls == 0; ++i)
        usleep(100);
    assert(active_polls == 1);
}

/* One thread at a time polls a QP; another does not wait for it. */
static void test_one_consumer(void)
{
    struct mesh_socket *sock = new_test_socket();
    void *has_taken;
    pthread_t thread;

    poll_delay_us = 30000;
    emit_received("q");
    assert(pthread_create(&thread, NULL, take_in_thread, sock) == 0);
    wait_for_poll();
    assert(!take_in_call(sock));
    assert(pthread_join(thread, &has_taken) == 0 && has_taken == sock);
    assert(most_active_polls == 1);
    expect_received(sock, "q", 0);
    free_test_socket(sock);
}

/* ---- Connecting and accepting ---- */

/* A dual-stack client names an IPv4 service by an IPv4-mapped address. It is
 * meshed like an IPv4 one, and the names read back in the socket's family. A
 * real IPv6 destination is the kernel's. */
static void test_connect_to_mapped_address(void)
{
    struct sockaddr_in6 to = {.sin6_family = AF_INET6, .sin6_port = htons(3550)};
    struct sockaddr_in6 loopback = {
        .sin6_family = AF_INET6, .sin6_port = htons(3550), .sin6_addr = IN6ADDR_LOOPBACK_INIT};
    struct sockaddr_in6 peer;
    socklen_t size = sizeof(peer);
    int value = 0;

    free_test_socket(new_test_socket());
    wait_set = epoll_create1(EPOLL_CLOEXEC);
    assert(wait_set >= 0 && inet_pton(AF_INET, "10.99.1.1", &meshed_ip) == 1);
    meshed_port = 3550;
    /* Nonblocking: a connect that goes to the kernel fails the test at once. */
    int fd = socket(AF_INET6, SOCK_STREAM | SOCK_NONBLOCK, 0);
    assert(fd >= 0 && inet_pton(AF_INET6, "::ffff:10.99.1.1", &to.sin6_addr) == 1);
    assert(connect(fd, (struct sockaddr *)&to, sizeof(to)) == 0);
    struct mesh_socket *sock = peek_socket(fd);
    assert(sock->qp == &fake_qp && sock->family == AF_INET6 && sock->is_nonblocking);
    assert(connect(fd, (struct sockaddr *)&to, sizeof(to)) == -1 && errno == EISCONN);

    assert(getpeername(fd, (struct sockaddr *)&peer, &size) == 0 && size == sizeof(peer));
    assert(peer.sin6_family == AF_INET6 && peer.sin6_port == htons(3550));
    assert(memcmp(&peer.sin6_addr, &to.sin6_addr, sizeof(peer.sin6_addr)) == 0);
    size = sizeof(value);
    assert(getsockopt(fd, SOL_SOCKET, SO_DOMAIN, &value, &size) == 0 && value == AF_INET6);
    assert(getsockopt(fd, SOL_SOCKET, SO_PROTOCOL, &value, &size) == 0 && value == IPPROTO_TCP);
    assert(getsockopt(fd, SOL_SOCKET, SO_ERROR, &value, &size) == 0 && value == 0);
    assert(getsockopt(fd, SOL_SOCKET, SO_SNDBUF, &value, &size) == 0 && value > 0);
    drop_fd(fd);
    (void)detach_qp(sock);
    free_test_socket(sock);

    fd = socket(AF_INET6, SOCK_STREAM, 0);
    (void)connect(fd, (struct sockaddr *)&loopback, sizeof(loopback)); /* refused */
    assert(get_socket(fd) == NULL);
    real_close(fd);
    meshed_ip = 0;
    real_close(wait_set);
    wait_set = -1;
}

/* A server bound to [::] listens over the mesh, and accepts with IPv6 names. */
static void test_ipv6_listener(void)
{
    struct sockaddr_in6 name = {.sin6_family = AF_INET6, .sin6_addr = IN6ADDR_ANY_INIT};
    socklen_t size = sizeof(name);
    int value = 0;

    struct mesh_socket *stream = new_test_socket();
    int fd = socket(AF_INET6, SOCK_STREAM, 0);
    assert(fd >= 0 && bind(fd, (struct sockaddr *)&name, sizeof(name)) == 0);
    assert(real_getsockname(fd, (struct sockaddr *)&name, &size) == 0);
    served_port = ntohs(name.sin6_port);
    assert(listen(fd, 16) == 0);
    struct mesh_socket *listening = peek_socket(fd);
    assert(listening->is_listener && listening->family == AF_INET6 && listener == listening);
    memset(&name, 0, sizeof(name));
    assert(getsockname(fd, (struct sockaddr *)&name, &size) == 0);
    assert(name.sin6_family == AF_INET6 && ntohs(name.sin6_port) == served_port);
    size = sizeof(value);
    assert(getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &value, &size) == 0 && value == 1);

    stream->peer_port = 40001;
    push_socket(&accepted_sockets, stream);
    size = sizeof(name);
    int accepted = accept4(fd, (struct sockaddr *)&name, &size, SOCK_NONBLOCK | SOCK_CLOEXEC);
    assert(accepted >= 0 && peek_socket(accepted) == stream);
    assert(size == sizeof(name) && name.sin6_family == AF_INET6 &&
           ntohs(name.sin6_port) == 40001 && IN6_IS_ADDR_V4MAPPED(&name.sin6_addr));
    size = sizeof(value);
    assert(getsockopt(accepted, SOL_SOCKET, SO_DOMAIN, &value, &size) == 0 &&
           value == AF_INET6);
    assert((fcntl(accepted, F_GETFL) & O_NONBLOCK) != 0 && fcntl(accepted, F_GETFD) != 0);

    assert(fcntl(fd, F_SETFL, O_NONBLOCK) == 0);
    assert(accept(fd, NULL, NULL) == -1 && errno == EAGAIN);
    assert(accept(accepted, NULL, NULL) == -1 && errno == EINVAL);
    drop_fd(accepted);
    free_test_socket(stream);
    listener = NULL;
    drop_fd(fd);
    free_test_socket(listening);
    served_port = -1;
}

/* ---- Closing ---- */

/* Unread bytes, and those that come later, are dropped and their memory is given
 * back. */
static void test_shutdown_read(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);
    char byte;

    emit_received("before");
    dispatch_qp(sock);
    assert(shutdown(fd, SHUT_RD) == 0 && sock->is_read_shut);
    assert(sock->first_fragment == NULL && releases == 1);
    emit_received("after");
    dispatch_qp(sock);
    assert(sock->first_fragment == NULL && releases == 2 && sock->error == 0);
    assert(recv(fd, &byte, 1, MSG_DONTWAIT) == 0);
    errno = 0;
    assert(shutdown(fd, 99) == -1 && errno == EINVAL);
    drop_fd(fd);
    free_test_socket(sock);
}

/* A failed end of stream is an error that stays. */
static void test_shutdown_write(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);

    assert(shutdown(fd, SHUT_WR) == 0 && sock->is_write_shut && sock->error == 0);
    expect_send_error(sock, EPIPE);
    drop_fd(fd);
    free_test_socket(sock);

    sock = new_test_socket();
    fd = new_fd(sock);
    fails_fin = true;
    errno = 0;
    assert(shutdown(fd, SHUT_WR) == -1 && errno == ECONNRESET);
    assert(sock->is_write_shut && sock->error == ECONNRESET && polls(sock, POLLIN));
    expect_send_error(sock, ECONNRESET);
    drop_fd(fd);
    free_test_socket(sock);
}

/* The QP goes only after the thread that polls it is done. */
static void test_close_waits_for_consumer(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);
    pthread_t thread;

    poll_delay_us = 30000;
    assert(get_socket(fd) == sock); /* the thread's call */
    drop_fd(fd);
    assert(pthread_create(&thread, NULL, take_in_thread, sock) == 0);
    wait_for_poll();
    tear_down(sock);
    assert(pthread_join(thread, NULL) == 0);
    assert(destroys == 1 && !was_destroyed_during_poll && most_active_polls == 1);

    /* The memory stays for the call, which finds an error. */
    assert(sock->references == 1);
    expect_receive_error(sock, ECONNRESET);
    expect_send_error(sock, ECONNRESET);
    put_socket(sock);
}

/* ---- Descriptors ---- */

static void test_descriptor_flags(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);

    assert((fcntl(fd, F_GETFL) & O_NONBLOCK) == 0); /* the application's view */
    assert(fcntl(fd, F_SETFL, O_NONBLOCK) == 0 && (fcntl(fd, F_GETFL) & O_NONBLOCK) != 0);
    assert(fcntl64(fd, F_SETFL, 0) == 0 && (fcntl64(fd, F_GETFL) & O_NONBLOCK) == 0);
    assert(sock->references == 1);
    drop_fd(fd);
    free_test_socket(sock);
}

/* Every duplicate is tracked, and there is none that the table cannot hold. */
static void test_duplicates(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);
    int kernel_fd = real_dup(STDERR_FILENO);

    errno = 0;
    assert(fcntl(fd, F_DUPFD_CLOEXEC, MAX_FDS) == -1 && errno == EMFILE);
    assert(sock->descriptors == 1);
    int duplicates[] = {dup(fd), fcntl(fd, F_DUPFD, 0), dup2(fd, kernel_fd)};
    assert(duplicates[2] == kernel_fd && sock->descriptors == 4);
    assert(dup2(fd, fd) == fd && dup3(fd, fd, 0) == -1 && errno == EINVAL);
    assert(sock->descriptors == 4);
    for (int i = 0; i < 3; ++i) {
        assert(peek_socket(duplicates[i]) == sock);
        assert(close(duplicates[i]) == 0);
    }
    assert(sock->descriptors == 1 && peek_socket(fd) == sock);
    drop_fd(fd);
    free_test_socket(sock);
}

static void test_take_over_keeps_cloexec(void)
{
    for (int fd_flags = 0; fd_flags <= FD_CLOEXEC; fd_flags += FD_CLOEXEC) {
        struct mesh_socket *sock = new_test_socket();
        int fd = real_dup(STDERR_FILENO);
        assert(fd >= 0 && real_fcntl(fd, F_SETFD, fd_flags) == 0);
        assert(take_over_fd(fd, sock) == 0);
        assert(real_fcntl(fd, F_GETFD) == fd_flags);
        assert(sockets[fd] == sock && sock->descriptors == 1);
        drop_fd(fd);
        free_test_socket(sock);
    }
}

/* ---- fork ---- */

/* The child's inherited sockets fail, and closing them needs no dispatcher. The
 * handlers are called here without a fork. */
static void test_fork(void)
{
    struct mesh_socket *sock = new_test_socket();
    int fd = new_fd(sock);

    lock_before_fork();
    unlock_after_fork();
    assert(sock->references == 1 && !sock->is_locked_by_fork);
    lock_before_fork();
    reset_in_child();
    assert(channel == NULL && sock->references == 1);
    assert(sock->is_orphaned && sock->qp == NULL && polls(sock, POLLIN));
    expect_receive_error(sock, ECONNRESET);
    expect_send_error(sock, ECONNRESET);
    assert(close(fd) == 0 && get_socket(fd) == NULL);
    assert(closed_sockets.first == NULL);
}

int main(void)
{
    test_send_in_posts();
    test_gather_write();
    test_gather_write_without_space();
    test_poll_writable();
    test_blocking_send();
    test_send_timeout();
    test_send_error_event();
    test_sendfile();
    test_partial_receive();
    test_receive_across_fragments();
    test_receive_in_fortified_program();
    test_one_signal_per_batch();
    test_receive_takes_events();
    test_receive_timeout();
    test_data_after_end_of_stream();
    test_one_consumer();
    test_connect_to_mapped_address();
    test_ipv6_listener();
    test_shutdown_read();
    test_shutdown_write();
    test_close_waits_for_consumer();
    test_descriptor_flags();
    test_duplicates();
    test_take_over_keeps_cloexec();
    test_fork();
    puts("preload_api_contract_test: PASS");
    return 0;
}
