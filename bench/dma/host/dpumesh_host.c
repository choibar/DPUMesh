/*
 * The host side of the DMA benchmark: streams fixed-size messages to
 * dpumesh_dpu over the native API, each thread on a QP of its own.
 *
 *   BENCH_MODE      sink: the DPU counts what arrives. echo: it sends every
 *                   byte back, and each message's round trip is timed. (sink)
 *   BENCH_THREADS   1..32 (1)
 *   BENCH_SIZE      bytes of a message, at least 8 (8192)
 *   BENCH_DURATION  seconds (10)
 *   BENCH_WINDOW    echo: bytes in flight per thread (262144)
 *   BENCH_SERVICE   target, which dpumesh_dpu ignores (192.0.2.1:9000)
 *
 * and the library's DPUMESH_* variables. Prints a HOST_BENCH_RATE line every
 * second and HOST_BENCH_DONE at the end. The DMA rates in them are estimates
 * from the message size: the DPU's own count is the truth.
 */
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <dpumesh/dmesh.h>

#define MAX_THREADS        32
#define EVENT_BATCH        64
#define POSTS_PER_PASS     64    /* before the QP is polled again */
#define COPY_MAX_BYTES     8064u /* of one forward DMA */
#define STAMP_BYTES        ((uint32_t)sizeof(uint64_t))
#define LATENCY_BUCKETS    (1u << 20) /* 1 us each */
#define LAST_REPLIES_S     1.0        /* echo: how long the end waits for them */
#define WATCHDOG_S         15.0       /* workers are stopped this long after their time */
#define IDLE_WAIT_MS       1
#define CHANNEL_WAIT_MS    100
#define RUN_START_S        0.5 /* time to connect the QPs, and more for each */
#define RUN_START_PER_QP_S 0.05

struct config {
    int threads;
    bool is_echo;
    uint32_t message_bytes;
    uint32_t window_bytes;
    double duration_s;
    const char *target;
};

struct counters {
    uint64_t posts;
    uint64_t sent_bytes;
    uint64_t received_bytes;
    uint64_t received_messages;
};

struct worker {
    const struct config *config;
    dmesh_channel_t *channel;
    const atomic_bool *must_stop;
    int index;
    double start_at;
    pthread_t thread;
    atomic_bool is_done;
    bool has_failed;
    double elapsed_s;

    /* Written by the worker, read by the reports. */
    _Atomic uint64_t posts;
    _Atomic uint64_t received_bytes;
    _Atomic uint64_t received_messages;

    dmesh_qp_t *qp;
    bool is_blocked; /* no send space until DMESH_EVENT_TX_READY */
    uint64_t send_waits;
    uint64_t in_flight; /* echo: bytes sent and not yet back */
    /* The reply that is being received: messages come back as one byte stream,
     * cut anywhere. */
    uint32_t reply_bytes;
    uint8_t reply_stamp[STAMP_BYTES];
    uint64_t latency_sum_ns;
    uint32_t latency_max_us;
    uint32_t *latencies; /* histogram */
};

static uint64_t now_ns(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000000000u + (uint64_t)now.tv_nsec;
}

static double now_s(void)
{
    return (double)now_ns() / 1e9;
}

static void wait_readable(int fd, int timeout_ms)
{
    struct pollfd readable = {.fd = fd, .events = POLLIN};

    (void)poll(&readable, 1, timeout_ms);
}

/* ---- Workers ---- */

/* The first bytes of a message are the time it was sent. */
static void record_latency(struct worker *worker)
{
    uint64_t sent_at;

    memcpy(&sent_at, worker->reply_stamp, sizeof(sent_at));
    uint64_t latency_ns = now_ns() - sent_at;
    uint32_t us = (uint32_t)(latency_ns / 1000);
    worker->latency_sum_ns += latency_ns;
    if (us > worker->latency_max_us)
        worker->latency_max_us = us;
    ++worker->latencies[us < LATENCY_BUCKETS ? us : LATENCY_BUCKETS - 1];
    ++worker->received_messages;
}

static void read_replies(struct worker *worker, const uint8_t *bytes, uint32_t length)
{
    const uint32_t message_bytes = worker->config->message_bytes;

    worker->in_flight -= length;
    while (length > 0) {
        uint32_t position = worker->reply_bytes;
        uint32_t part = message_bytes - position < length ? message_bytes - position : length;
        if (position < STAMP_BYTES)
            memcpy(worker->reply_stamp + position, bytes,
                   part < STAMP_BYTES - position ? part : STAMP_BYTES - position);
        bytes += part;
        length -= part;
        worker->reply_bytes += part;
        if (worker->reply_bytes == message_bytes) {
            record_latency(worker);
            worker->reply_bytes = 0;
        }
    }
}

/* Takes all events. Returns their number, or -1 when the stream ended. */
static int take_events(struct worker *worker)
{
    dmesh_event_t events[EVENT_BATCH];
    int total = 0;
    int count;

    while ((count = dmesh_poll_qp(worker->qp, events, EVENT_BATCH)) > 0) {
        total += count;
        for (int i = 0; i < count; ++i) {
            if (events[i].type == DMESH_EVENT_RECV) {
                worker->received_bytes += events[i].len;
                if (worker->config->is_echo)
                    read_replies(worker, events[i].buf, events[i].len);
                dmesh_release_rx_buffer(worker->channel, &events[i]);
            } else if (events[i].type == DMESH_EVENT_TX_READY) {
                ++worker->send_waits;
                worker->is_blocked = false;
            } else if (events[i].type == DMESH_EVENT_RECV_FIN ||
                       events[i].type == DMESH_EVENT_TX_ERROR) {
                fprintf(stderr, "worker %d: the stream ended (event %d)\n", worker->index,
                        events[i].type);
                return -1;
            }
        }
    }
    return total;
}

static bool can_post(const struct worker *worker)
{
    const struct config *config = worker->config;

    return !worker->is_blocked &&
           (!config->is_echo ||
            worker->in_flight + config->message_bytes <= config->window_bytes);
}

/* Returns the number of messages posted, or -1. */
static int post_messages(struct worker *worker)
{
    const uint32_t message_bytes = worker->config->message_bytes;
    int posts = 0;

    while (posts < POSTS_PER_PASS && can_post(worker)) {
        uint8_t *buffer = dmesh_alloc(worker->qp, message_bytes);
        if (buffer == NULL && errno == EAGAIN) {
            worker->is_blocked = true;
            break;
        }
        uint64_t sent_at = now_ns();
        if (buffer != NULL)
            memcpy(buffer, &sent_at, sizeof(sent_at));
        if (buffer == NULL || dmesh_post_send(worker->qp, buffer, message_bytes) != 0) {
            fprintf(stderr, "worker %d: send: %s\n", worker->index, strerror(errno));
            return -1;
        }
        worker->in_flight += message_bytes;
        ++worker->posts;
        ++posts;
    }
    return posts;
}

/* Returns false on a failure. */
static bool stream_messages(struct worker *worker)
{
    int fd = dmesh_qp_fd(worker->qp);
    double start = now_s();
    double now = start;
    double end = start + worker->config->duration_s;

    while (now < end && !atomic_load(worker->must_stop)) {
        int posts = post_messages(worker);
        int events = posts >= 0 ? take_events(worker) : -1;
        if (events < 0)
            return false;
        if (posts == 0 && events == 0)
            wait_readable(fd, IDLE_WAIT_MS); /* bounded, to see the end */
        now = now_s();
    }
    worker->elapsed_s = now - start;
    /* So that both sides count the same bytes. */
    while (worker->config->is_echo && worker->in_flight > 0 && now_s() < end + LAST_REPLIES_S) {
        if (take_events(worker) < 0)
            break;
        wait_readable(fd, IDLE_WAIT_MS);
    }
    return true;
}

static void *run_worker(void *argument)
{
    struct worker *worker = argument;

    worker->qp = dmesh_create_qp(worker->channel, worker->config->target);
    if (worker->qp != NULL && dmesh_qp_fd(worker->qp) >= 0) {
        while (now_s() < worker->start_at)
            usleep(100);
        worker->has_failed = !stream_messages(worker);
    } else {
        fprintf(stderr, "worker %d: connect: %s\n", worker->index, strerror(errno));
        worker->has_failed = true;
    }
    dmesh_destroy_qp(worker->qp);
    worker->is_done = true;
    return NULL;
}

/* ---- The channel ---- */

struct channel_thread {
    dmesh_channel_t *channel;
    atomic_bool must_stop;
    pthread_t thread;
};

/* The channel's work, which dmesh_accept() does; a client gets no stream. */
static void *run_channel(void *argument)
{
    struct channel_thread *self = argument;

    while (!atomic_load(&self->must_stop)) {
        if (dmesh_accept(self->channel) == NULL && errno != EAGAIN) {
            fprintf(stderr, "channel: %s\n", strerror(errno));
            break;
        }
        wait_readable(dmesh_channel_fd(self->channel), CHANNEL_WAIT_MS);
    }
    return NULL;
}

/* ---- Reports ---- */

static double gbps(uint64_t bytes, double seconds)
{
    return (double)bytes * 8.0 / seconds / 1e9;
}

static double copies_per_message(const struct config *config)
{
    return (config->message_bytes + COPY_MAX_BYTES - 1) / COPY_MAX_BYTES;
}

static struct counters sum_counters(struct worker *workers, const struct config *config)
{
    struct counters sum = {0};

    for (int i = 0; i < config->threads; ++i) {
        sum.posts += workers[i].posts;
        sum.received_bytes += workers[i].received_bytes;
        sum.received_messages += workers[i].received_messages;
    }
    sum.sent_bytes = sum.posts * config->message_bytes;
    return sum;
}

static void print_rate(const struct config *config, const struct counters *now,
                       const struct counters *before, double seconds)
{
    double messages_per_s = (double)(now->posts - before->posts) / seconds;

    if (now->posts == before->posts && now->received_bytes == before->received_bytes)
        return;
    fprintf(stderr, "HOST_BENCH_RATE tx: %.0f msg/s (%.0f DMA/s, %.2f Gbps)", messages_per_s,
            messages_per_s * copies_per_message(config),
            gbps(now->sent_bytes - before->sent_bytes, seconds));
    if (config->is_echo)
        fprintf(stderr, ", rx: %.0f msg/s (%.2f Gbps)",
                (double)(now->received_messages - before->received_messages) / seconds,
                gbps(now->received_bytes - before->received_bytes, seconds));
    fputc('\n', stderr);
}

static uint32_t percentile_us(const struct worker *workers, int threads, uint64_t samples,
                              double fraction)
{
    uint64_t target = (uint64_t)((double)samples * fraction);
    uint64_t seen = 0;
    uint32_t us = 0;

    for (; us < LATENCY_BUCKETS; ++us) {
        for (int i = 0; i < threads; ++i)
            seen += workers[i].latencies[us];
        if (seen >= target && seen > 0)
            break;
    }
    return us;
}

/* Returns the number of failed workers. */
static int print_result(const struct config *config, struct worker *workers)
{
    struct counters sum = sum_counters(workers, config);
    uint64_t latency_sum_ns = 0, send_waits = 0;
    uint32_t latency_max_us = 0;
    double elapsed_s = 0;
    int failed = 0;

    for (int i = 0; i < config->threads; ++i) {
        const struct worker *worker = &workers[i];
        latency_sum_ns += worker->latency_sum_ns;
        send_waits += worker->send_waits;
        failed += worker->has_failed;
        if (worker->latency_max_us > latency_max_us)
            latency_max_us = worker->latency_max_us;
        if (worker->elapsed_s > elapsed_s)
            elapsed_s = worker->elapsed_s;
    }
    if (elapsed_s <= 0)
        elapsed_s = config->duration_s;
    printf("HOST_BENCH_DONE mode=%s threads=%d size=%u wall_sec=%.2f posts=%lu "
           "tx_msg_per_sec=%.0f tx_dma_per_sec=%.0f tx_gbps=%.2f rx_msg_per_sec=%.0f "
           "rx_gbps=%.2f tx_ready_events=%lu failed=%d",
           config->is_echo ? "echo" : "sink", config->threads, config->message_bytes, elapsed_s,
           sum.posts, (double)sum.posts / elapsed_s,
           (double)sum.posts * copies_per_message(config) / elapsed_s,
           gbps(sum.sent_bytes, elapsed_s), (double)sum.received_messages / elapsed_s,
           gbps(sum.received_bytes, elapsed_s), send_waits, failed);
    if (sum.received_messages > 0)
        printf(" rtt_avg_us=%.1f rtt_p50_us=%u rtt_p99_us=%u rtt_max_us=%u",
               (double)latency_sum_ns / (double)sum.received_messages / 1e3,
               percentile_us(workers, config->threads, sum.received_messages, 0.50),
               percentile_us(workers, config->threads, sum.received_messages, 0.99),
               latency_max_us);
    printf("\n");
    return failed;
}

/* ---- The run ---- */

static bool are_done(const struct worker *workers, int threads)
{
    for (int i = 0; i < threads; ++i)
        if (!workers[i].is_done)
            return false;
    return true;
}

/* Returns false when a worker did not start. */
static bool run_workers(const struct config *config, dmesh_channel_t *channel,
                        struct worker *workers)
{
    static atomic_bool must_stop;
    double start = now_s();
    double start_at = start + RUN_START_S + RUN_START_PER_QP_S * config->threads;
    struct counters before = {0};

    for (int i = 0; i < config->threads; ++i) {
        workers[i] = (struct worker){
            .config = config,
            .channel = channel,
            .must_stop = &must_stop,
            .index = i,
            .start_at = start_at,
            .latencies = calloc(LATENCY_BUCKETS, sizeof(*workers[i].latencies)),
        };
        if (workers[i].latencies == NULL ||
            pthread_create(&workers[i].thread, NULL, run_worker, &workers[i]) != 0)
            return false;
    }
    for (double last = start; !are_done(workers, config->threads);) {
        sleep(1);
        double now = now_s();
        struct counters sum = sum_counters(workers, config);
        print_rate(config, &sum, &before, now - last);
        before = sum;
        last = now;
        if (now - start > config->duration_s + WATCHDOG_S)
            atomic_store(&must_stop, true);
    }
    for (int i = 0; i < config->threads; ++i)
        pthread_join(workers[i].thread, NULL);
    return true;
}

static const char *setting(const char *name, const char *fallback)
{
    const char *value = getenv(name);

    return value != NULL && *value != '\0' ? value : fallback;
}

int main(void)
{
    static struct worker workers[MAX_THREADS];
    struct config config = {
        .threads = atoi(setting("BENCH_THREADS", "1")),
        .is_echo = strcmp(setting("BENCH_MODE", "sink"), "echo") == 0,
        .message_bytes = (uint32_t)atoi(setting("BENCH_SIZE", "8192")),
        .window_bytes = (uint32_t)atoi(setting("BENCH_WINDOW", "262144")),
        .duration_s = atof(setting("BENCH_DURATION", "10")),
        .target = setting("BENCH_SERVICE", "192.0.2.1:9000"),
    };
    struct channel_thread channel_thread = {0};

    if (config.threads < 1 || config.threads > MAX_THREADS ||
        config.message_bytes < STAMP_BYTES || config.duration_s <= 0 ||
        getenv("DPUMESH_SERVICE") != NULL) {
        fprintf(stderr,
                "usage: env -u DPUMESH_SERVICE BENCH_THREADS=1..%d BENCH_SIZE=8.. "
                "BENCH_DURATION=<s> BENCH_MODE=sink|echo dpumesh_host\n",
                MAX_THREADS);
        return 2;
    }
    dmesh_channel_t *channel = dmesh_create_channel();
    if (channel == NULL) {
        fprintf(stderr, "dmesh_create_channel: %s\n", strerror(errno));
        return 1;
    }
    if (config.message_bytes > (uint32_t)dmesh_post_max(channel)) {
        fprintf(stderr, "BENCH_SIZE is more than one post takes, %d\n",
                dmesh_post_max(channel));
        return 1;
    }
    channel_thread.channel = channel;
    if (pthread_create(&channel_thread.thread, NULL, run_channel, &channel_thread) != 0 ||
        !run_workers(&config, channel, workers)) {
        fprintf(stderr, "a thread did not start\n");
        return 1;
    }
    int failed = print_result(&config, workers);
    atomic_store(&channel_thread.must_stop, true);
    pthread_join(channel_thread.thread, NULL);
    dmesh_destroy_channel(channel);
    return failed > 0 ? 1 : 0;
}
