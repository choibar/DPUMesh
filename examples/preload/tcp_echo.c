/* An ordinary epoll echo server: tcp_echo [port]. */
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define EVENT_BATCH 64
#define BACKLOG     512

static bool write_all(int fd, const char *bytes, size_t length)
{
    while (length > 0) {
        ssize_t written = write(fd, bytes, length);
        if (written > 0) {
            bytes += written;
            length -= (size_t)written;
        } else if (written < 0 && errno == EAGAIN) {
            struct pollfd writable = {.fd = fd, .events = POLLOUT};
            (void)poll(&writable, 1, -1);
        } else if (written == 0 || errno != EINTR) {
            return false;
        }
    }
    return true;
}

/* Echoes what has arrived. Returns false at the end of the connection. */
static bool echo(int fd)
{
    static char buffer[65536];

    for (;;) {
        ssize_t received = read(fd, buffer, sizeof(buffer));
        if (received > 0 && !write_all(fd, buffer, (size_t)received))
            return false;
        if (received == 0)
            return false;
        if (received < 0 && errno != EINTR)
            return errno == EAGAIN;
    }
}

static int watch(int epoll_fd, int fd)
{
    struct epoll_event event = {.events = EPOLLIN, .data.fd = fd};

    return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event);
}

static int listen_on(int port)
{
    struct sockaddr_in address = {
        .sin_family = AF_INET,
        .sin_port = htons((uint16_t)port),
        .sin_addr.s_addr = htonl(INADDR_ANY),
    };
    const int on = 1;
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);

    if (fd < 0 || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on)) != 0 ||
        bind(fd, (struct sockaddr *)&address, sizeof(address)) != 0 || listen(fd, BACKLOG) != 0)
        return -1;
    return fd;
}

int main(int argc, char **argv)
{
    int port = argc > 1 ? atoi(argv[1]) : 9095;
    struct epoll_event events[EVENT_BATCH];
    int listener = listen_on(port);
    int epoll_fd = epoll_create1(0);

    signal(SIGPIPE, SIG_IGN);
    if (listener < 0 || epoll_fd < 0 || watch(epoll_fd, listener) != 0) {
        perror("tcp_echo");
        return 1;
    }
    printf("tcp_echo: listening on %d\n", port);
    fflush(stdout);
    for (;;) {
        int count = epoll_wait(epoll_fd, events, EVENT_BATCH, -1);
        for (int i = 0; i < count; ++i) {
            int fd = events[i].data.fd;
            if (fd != listener) {
                if (!echo(fd))
                    close(fd);
                continue;
            }
            while ((fd = accept4(listener, NULL, NULL, SOCK_NONBLOCK)) >= 0)
                (void)watch(epoll_fd, fd);
        }
    }
}
