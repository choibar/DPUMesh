/*
 * dpumesh_dpu: the DPU side of the DMA benchmark, whose host side is
 * dpumesh_host. It serves flows with one worker of the DPU library, as the proxy
 * does, but without HTTP.
 *
 * Every second it prints what arrived from the host and what went back, and at the
 * end a DPU_BENCH_DONE line for the time there was traffic. `recv` counts finished
 * DMA copies, up to 8064 bytes each: the host library joins small messages, so
 * only this side knows the number of DMAs.
 *
 * Environment:
 *   DMESH_DEV_PCI        DPU function                                (03:00.1)
 *   DMESH_REP_PCI        host function whose processes connect       (0b:00.1)
 *   DMESH_SERVER_NAME    Comch server name                           (DPUMesh0)
 *   DMESH_MODE           sink: count and drop, echo: send back too   (echo)
 *   DMESH_BUSY_POLL      1: poll, 0: sleep until something arrives   (0)
 *   DMESH_ECHO_DELAY_US  send each echo this much later, as an upstream's
 *                        response would be; killing a host process then leaves
 *                        copies to its memory                        (0)
 *
 * A run needs a new process: the counts are the process's.
 */
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "shared_memory.h"
#include "worker_api.h"

#define DRAIN_BUDGET 8192 /* finished copies per pass, as in the proxy's driver */
#define HELD_ECHOES  256u /* per flow, with an echo delay */
#define WAIT_MS      1    /* copies to the host finish without an event */

static volatile sig_atomic_t stopped;

static void stop(int signal)
{
    (void)signal;
    stopped = 1;
}

static double now_seconds(void)
{
    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);
    return (double)now.tv_sec + (double)now.tv_nsec / 1e9;
}

static const char *setting(const char *name, const char *fallback)
{
    const char *value = getenv(name);

    return value != NULL && *value != '\0' ? value : fallback;
}

/* ------------------------------------------------------------------------
 * One flow
 * ------------------------------------------------------------------------ */

static bool echo;
static double echo_delay; /* seconds */

/* Echoes go through the reverse staging, a ring: byte n of the stream lies at
 * n % its size. The positions are written >= due >= sent. */
struct flow {
    bool runs;
    uint64_t written, due, sent;
    struct {
        uint64_t end; /* of the echo in the stream */
        double due_at;
    } held[HELD_ECHOES]; /* with an echo delay, oldest first */
    uint32_t held_first, held_count;
};

static uint64_t sent_bytes; /* of all flows */

static size_t min_size(size_t a, size_t b)
{
    return a < b ? a : b;
}

static void write_echo(struct flow *flow, uint8_t *ring, size_t ring_bytes, const uint8_t *data,
                       size_t bytes)
{
    const size_t offset = (size_t)(flow->written % ring_bytes);
    const size_t first = min_size(bytes, ring_bytes - offset);

    memcpy(ring + offset, data, first);
    memcpy(ring, data + first, bytes - first);
    flow->written += bytes;
    if (echo_delay == 0) {
        flow->due = flow->written;
        return;
    }
    const uint32_t last = (flow->held_first + flow->held_count++) % HELD_ECHOES;
    flow->held[last].end = flow->written;
    flow->held[last].due_at = now_seconds() + echo_delay;
}

static void send_echoes(struct dmesh_worker *worker, uint32_t slot, struct flow *flow,
                        size_t ring_bytes)
{
    while (flow->held_count > 0 && flow->held[flow->held_first].due_at <= now_seconds()) {
        flow->due = flow->held[flow->held_first].end;
        flow->held_first = (flow->held_first + 1) % HELD_ECHOES;
        flow->held_count--;
    }
    while (flow->sent < flow->due) {
        const size_t offset = (size_t)(flow->sent % ring_bytes);
        const size_t bytes = min_size((size_t)(flow->due - flow->sent), ring_bytes - offset);
        const int64_t accepted =
            dmesh_conn_send(worker, slot, (uint32_t)offset, (uint32_t)bytes);

        if (accepted <= 0)
            return; /* the next pass goes on */
        flow->sent += (uint64_t)accepted;
        sent_bytes += (uint64_t)accepted;
    }
}

/* Takes a copy only when its echo has room, so a host that does not read its
 * echoes is held back by the forward staging. */
static void serve(struct dmesh_worker *worker, uint32_t slot, struct flow *flow)
{
    size_t staging_bytes, ring_bytes;
    const uint8_t *staging = dmesh_conn_forward_staging(worker, slot, &staging_bytes);
    uint8_t *ring = dmesh_conn_reverse_staging(worker, slot, &ring_bytes);
    uint32_t offset, bytes, consumed = 0;
    uint64_t arrived; /* the ring's bytes before it are free */

    if (dmesh_conn_sent_bytes(worker, slot, &arrived) != DOCA_SUCCESS)
        return; /* the flow failed */
    while (!echo || (flow->written + DMESH_FORWARD_MAX_BYTES <= arrived + ring_bytes &&
                     flow->held_count < HELD_ECHOES)) {
        if (dmesh_conn_receive(worker, slot, &offset, &bytes) != DOCA_SUCCESS)
            break;
        if (echo)
            write_echo(flow, ring, ring_bytes, staging + offset, bytes);
        consumed = offset + bytes;
    }
    if (consumed != 0)
        dmesh_conn_release(worker, slot, consumed);
    if (echo)
        send_echoes(worker, slot, flow, ring_bytes);
}

/* Returns how many flows run. */
static unsigned serve_flows(struct dmesh_worker *worker, struct flow *flows)
{
    unsigned running = 0;

    for (uint32_t slot = 0; slot < dmesh_worker_slots(); ++slot) {
        const bool runs = dmesh_conn_get_state(worker, slot) == DMESH_CONN_RUNNING;

        if (runs && !flows[slot].runs)
            flows[slot] = (struct flow){.runs = true};
        flows[slot].runs = runs;
        if (runs) {
            serve(worker, slot, &flows[slot]);
            running++;
        }
    }
    return running;
}

/* ------------------------------------------------------------------------
 * Counts
 * ------------------------------------------------------------------------ */
struct counts {
    double at;
    uint64_t copies, received_bytes, sent_bytes;
};

static struct counts read_counts(const struct dmesh_worker *worker)
{
    const struct dmesh_worker_counters counters = dmesh_worker_get_counters(worker);

    return (struct counts){
        .at = now_seconds(),
        .copies = counters.received_copies,
        .received_bytes = counters.received_bytes,
        .sent_bytes = sent_bytes,
    };
}

static double gbps(uint64_t bytes, double seconds)
{
    return (double)bytes * 8 / seconds / 1e9;
}

static void print_counts(const char *what, const struct counts *from, const struct counts *to)
{
    const double seconds = to->at - from->at;
    const uint64_t copies = to->copies - from->copies;

    fprintf(
        stderr,
        "%s wall_sec=%.2f recv_dma=%llu recv_dma_per_sec=%.0f recv_gbps=%.2f sent_gbps=%.2f\n",
        what, seconds, (unsigned long long)copies, (double)copies / seconds,
        gbps(to->received_bytes - from->received_bytes, seconds),
        gbps(to->sent_bytes - from->sent_bytes, seconds));
}

/* ------------------------------------------------------------------------ */

static void check(doca_error_t result, const char *what)
{
    if (result == DOCA_SUCCESS)
        return;
    fprintf(stderr, "%s: %s\n", what, doca_error_get_descr(result));
    exit(1);
}

int main(void)
{
    const char *device = setting("DMESH_DEV_PCI", "03:00.1");
    const char *representor = setting("DMESH_REP_PCI", "0b:00.1");
    const char *server = setting("DMESH_SERVER_NAME", "DPUMesh0");
    const bool polls = atoi(setting("DMESH_BUSY_POLL", "0")) != 0;
    struct dmesh_worker *worker;

    echo = strcmp(setting("DMESH_MODE", "echo"), "sink") != 0;
    echo_delay = atof(setting("DMESH_ECHO_DELAY_US", "0")) / 1e6;
    signal(SIGINT, stop);
    signal(SIGTERM, stop);

    check(dmesh_workers_create(device, representor, server, 1, &worker), "create the worker");
    check(dmesh_worker_start(worker), "start the worker");
    fprintf(stderr, "dpumesh_dpu: server=%s dev=%s rep=%s mode=%s poll=%s\n", server, device,
            representor, echo ? "echo" : "sink", polls ? "busy" : "sleep");

    struct flow *flows = calloc(dmesh_worker_slots(), sizeof(*flows));
    struct pollfd ready = {.fd = dmesh_worker_fd(worker), .events = POLLIN};
    struct counts last = read_counts(worker); /* at the last report */
    struct counts first, latest;              /* around the time with traffic */
    bool had_traffic = false;

    if (flows == NULL)
        return 1;
    while (!stopped) {
        if (!polls)
            check(dmesh_worker_arm(worker), "arm the worker");
        const int drained = dmesh_worker_drain(worker, DRAIN_BUDGET);
        /* serve_flows() keeps no pointer into a slot's memory. */
        for (uint32_t slot = 0; slot < dmesh_worker_slots(); ++slot)
            if (dmesh_conn_get_state(worker, slot) == DMESH_CONN_CLOSING)
                dmesh_conn_readers_detached(worker, slot);
        dmesh_worker_advance(worker);
        const unsigned running = serve_flows(worker, flows);

        if (now_seconds() - last.at >= 1) {
            const struct counts now = read_counts(worker);
            char what[32];

            if (now.copies != last.copies || now.sent_bytes != last.sent_bytes) {
                if (!had_traffic)
                    first = last;
                had_traffic = true;
                snprintf(what, sizeof(what), "TOTAL flows=%u", running);
                print_counts(what, &last, &now);
                latest = now;
            }
            last = now;
        }
        if (!polls && drained < DRAIN_BUDGET)
            (void)poll(&ready, 1, WAIT_MS);
    }
    if (had_traffic)
        print_counts(echo ? "DPU_BENCH_DONE mode=echo" : "DPU_BENCH_DONE mode=sink", &first,
                     &latest);
    /* The DPA threads run until the process is gone. */
    fflush(NULL);
    _exit(0);
}
