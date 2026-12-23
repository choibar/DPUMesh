/* An ordinary blocking socket client for an echo server, tcp_client <ip> <port>.
 * It reads commands from its standard input:
 *
 *   RUN <messages> <bytes> <connections>
 *   QUIT
 *
 * A run sends the messages one at a time on each connection, one thread per
 * connection, compares every reply, and prints
 *
 *   RESULT <ok> <failed> <p50 us> <p99 us> <messages/s>
 */
#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define MAX_CONNECTIONS   1024
#define MAX_MESSAGE_BYTES (1 << 20)
#define REPLY_TIMEOUT_S   5 /* a lost reply is a failure, not a hang */

struct connection {
    const struct sockaddr_in *server;
    pthread_t thread;
    long bytes;
    long first_message;
    long messages;
    uint32_t *latencies_us; /* of the good messages */
    long ok;
};

static uint64_t now_us(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000000u + (uint64_t)now.tv_nsec / 1000u;
}

static bool write_all(int fd, const char *bytes, long length)
{
    while (length > 0) {
        ssize_t written = write(fd, bytes, (size_t)length);
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
            return false;
        bytes += written;
        length -= written;
    }
    return true;
}

static bool read_all(int fd, char *bytes, long length)
{
    while (length > 0) {
        ssize_t received = read(fd, bytes, (size_t)length);
        if (received < 0 && errno == EINTR)
            continue;
        if (received <= 0)
            return false;
        bytes += received;
        length -= received;
    }
    return true;
}

static int connect_to(const struct sockaddr_in *server)
{
    const struct timeval timeout = {.tv_sec = REPLY_TIMEOUT_S};
    struct sockaddr_in peer = {0};
    socklen_t size = sizeof(peer);
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0)
        return -1;
    if (connect(fd, (const struct sockaddr *)server, sizeof(*server)) != 0 ||
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) != 0 ||
        getpeername(fd, (struct sockaddr *)&peer, &size) != 0) {
        close(fd);
        return -1;
    }
    if (peer.sin_addr.s_addr != server->sin_addr.s_addr || peer.sin_port != server->sin_port)
        fprintf(stderr, "tcp_client: getpeername is not the address it connected to\n");
    return fd;
}

/* Ends at the first failure: a late reply would be taken for the next one. */
static void *run_connection(void *argument)
{
    struct connection *connection = argument;
    size_t length = (size_t)connection->bytes;
    char *message = malloc(length);
    char *reply = malloc(length);
    int fd = message != NULL && reply != NULL ? connect_to(connection->server) : -1;

    while (fd >= 0 && connection->ok < connection->messages) {
        long number = connection->first_message + connection->ok;
        for (long i = 0; i < connection->bytes; ++i)
            message[i] = (char)(number * 131 ^ i * 7);
        uint64_t start = now_us();
        if (!write_all(fd, message, connection->bytes) ||
            !read_all(fd, reply, connection->bytes) || memcmp(message, reply, length) != 0) {
            fprintf(stderr, "tcp_client: message %ld failed: %s\n", number, strerror(errno));
            break;
        }
        connection->latencies_us[connection->ok++] = (uint32_t)(now_us() - start);
    }
    if (fd >= 0)
        close(fd);
    free(message);
    free(reply);
    return NULL;
}

static int compare(const void *left, const void *right)
{
    uint32_t a = *(const uint32_t *)left;
    uint32_t b = *(const uint32_t *)right;

    return (a > b) - (a < b);
}

static long clamp(long value, long low, long high)
{
    return value < low ? low : value > high ? high : value;
}

static void run(const struct sockaddr_in *server, long messages, long bytes, long count)
{
    static struct connection connections[MAX_CONNECTIONS];
    uint32_t *latencies_us;
    long first_message = 0, started = 0, ok = 0;

    messages = clamp(messages, 1, INT32_MAX);
    count = clamp(count, 1, messages < MAX_CONNECTIONS ? messages : MAX_CONNECTIONS);
    latencies_us = calloc((size_t)messages, sizeof(*latencies_us));
    if (latencies_us == NULL) {
        printf("RESULT 0 %ld 0 0 0\n", messages);
        return;
    }
    uint64_t start = now_us();
    for (; started < count; ++started) {
        struct connection *connection = &connections[started];
        *connection = (struct connection){
            .server = server,
            .bytes = clamp(bytes, 1, MAX_MESSAGE_BYTES),
            .first_message = first_message,
            .messages = messages / count + (started < messages % count),
            .latencies_us = latencies_us + first_message,
        };
        first_message += connection->messages;
        if (pthread_create(&connection->thread, NULL, run_connection, connection) != 0)
            break;
    }
    /* The latencies of all connections move together for the sort. */
    for (long i = 0; i < started; ++i) {
        pthread_join(connections[i].thread, NULL);
        memmove(latencies_us + ok, connections[i].latencies_us,
                (size_t)connections[i].ok * sizeof(*latencies_us));
        ok += connections[i].ok;
    }
    uint64_t elapsed_us = now_us() - start;
    qsort(latencies_us, (size_t)ok, sizeof(*latencies_us), compare);
    printf("RESULT %ld %ld %u %u %lu\n", ok, messages - ok, latencies_us[ok / 2],
           latencies_us[ok * 99 / 100], (unsigned long)ok * 1000000u / (elapsed_us + 1));
    free(latencies_us);
}

int main(int argc, char **argv)
{
    struct sockaddr_in server = {.sin_family = AF_INET};
    char line[256];

    if (argc != 3 || inet_pton(AF_INET, argv[1], &server.sin_addr) != 1) {
        fprintf(stderr, "usage: %s <ip> <port>\n", argv[0]);
        return 1;
    }
    server.sin_port = htons((uint16_t)atoi(argv[2]));
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IOLBF, 0);
    while (fgets(line, sizeof(line), stdin) != NULL && strncmp(line, "QUIT", 4) != 0) {
        long messages, bytes, connections;
        if (sscanf(line, "RUN %ld %ld %ld", &messages, &bytes, &connections) == 3)
            run(&server, messages, bytes, connections);
        else
            fprintf(stderr, "tcp_client: RUN <messages> <bytes> <connections>, or QUIT\n");
    }
    return 0;
}
