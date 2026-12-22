#!/usr/bin/env python3
"""Runs the forward DPA kernel over substitutes for the device SDK.

Copies read their source only when a test completes them, which catches a host
that is allowed to reuse bytes too early. The hardware's own ordering is checked
on the testbed.
"""

from pathlib import Path
import os
import shlex
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
TRANSPORT = ROOT / "src/transport"
RING_SIZE = 256  # small enough to wrap often

SDK = r"""
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "dpa_abi.h"

typedef uint64_t doca_dpa_dev_buf_arr_t, doca_dpa_dev_completion_t;
typedef uint64_t doca_dpa_dev_comch_producer_t, doca_dpa_dev_notification_completion_t;
typedef uint32_t doca_dpa_dev_mmap_t;
typedef unsigned doca_dpa_dev_buf_t, doca_dpa_dev_completion_element_t;
#define __dpa_global__
#define __dpa_rpc__
#define DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH 1
#define DOCA_DPA_DEV_COMP_SEND 0

enum { RING_ARRAYS = 1, TAILS_ARRAY = 100, SHARED_MMAP = 1, FLOWS = 3 };

static void *storage;
static unsigned finished, retriggers;
static uint64_t clock_us;

static struct dmesh_forward_ring host_ring[FLOWS];
static uint32_t tail_table[DMESH_MAX_FLOWS];
static struct dmesh_pod_shared shared;
static unsigned release_reads;

static unsigned char src[256][8064], dst[1024 * 1024];
static struct {
    uint64_t src, dst;
    uint32_t bytes, type, consumer;
    struct dmesh_copy_done done;
} copy[1024];
static unsigned copies, completed, read_completions, acked, arms, credits;
static unsigned consumer_blocked[8];

static uint64_t doca_dpa_dev_thread_get_local_storage(void) { return (uintptr_t)storage; }
static void doca_dpa_dev_thread_retrigger(void) { ++retriggers; }
static void doca_dpa_dev_thread_finish(void) { ++finished; }
static void doca_dpa_dev_thread_notify(uint64_t starter) { (void)starter; }
/* Every look at the clock advances it, which bounds a pod activation. */
static uint64_t __dpa_thread_time(void) { return clock_us += 1000; }
static void __dpa_thread_window_writeback(void) {}
static void __dpa_thread_window_read_inv(void) {}

static unsigned doca_dpa_dev_buf_array_get_buf(uint64_t array, unsigned index)
{
    return (unsigned)(array << 16 | index);
}

static uint64_t doca_dpa_dev_buf_get_external_ptr(unsigned buf)
{
    unsigned array = buf >> 16, index = buf & 0xffff;
    struct dmesh_forward_ring *ring;

    if (array == TAILS_ARRAY) {
        assert(index < DMESH_TAIL_LINES);
        return (uintptr_t)&tail_table[index * DMESH_TAILS_PER_LINE];
    }
    assert(index <= DMESH_FORWARD_RING_SIZE);
    assert(array >= RING_ARRAYS && array < RING_ARRAYS + FLOWS);
    ring = &host_ring[array - RING_ARRAYS];
    return index == 0 ? (uintptr_t)&ring->control : (uintptr_t)&ring->descriptors[index - 1];
}

static uint64_t doca_dpa_dev_mmap_get_external_ptr(uint64_t mmap, uint64_t address)
{
    assert(mmap == SHARED_MMAP);
    if (address >= (uintptr_t)shared.staging_released)
        ++release_reads;
    return address;
}

static void doca_dpa_dev_completion_request_notification(uint64_t queue) { (void)queue; ++arms; }

static int doca_dpa_dev_get_completion(uint64_t queue, unsigned *element)
{
    (void)queue;
    assert(arms);
    if (read_completions == completed)
        return 0;
    *element = read_completions++;
    return 1;
}

static unsigned doca_dpa_dev_get_completion_type(unsigned element) { return copy[element].type; }

static void doca_dpa_dev_completion_ack(uint64_t queue, unsigned count)
{
    (void)queue;
    acked += count;
    assert(acked <= read_completions);
}

static int doca_dpa_dev_comch_producer_is_consumer_empty(uint64_t producer, unsigned consumer)
{
    (void)producer;
    assert(consumer < 8);
    return copies >= credits || consumer_blocked[consumer];
}

static void doca_dpa_dev_comch_producer_dma_copy(uint64_t producer, unsigned consumer,
                                                 uint32_t to_mmap, uint64_t to, uint32_t from_mmap,
                                                 uint64_t from, uint32_t bytes, uint8_t *immediate,
                                                 uint32_t immediate_bytes, uint64_t flags)
{
    (void)producer, (void)to_mmap, (void)from_mmap;
    assert(flags == DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH && copies < 1024);
    assert(copies - acked < DMESH_DPA_MAX_INFLIGHT);
    assert(immediate_bytes == sizeof(struct dmesh_copy_done));
    copy[copies].src = from;
    copy[copies].dst = to;
    copy[copies].bytes = bytes;
    copy[copies].consumer = consumer;
    memcpy(&copy[copies].done, immediate, immediate_bytes);
    ++copies;
}
"""

TESTS = r"""
/* The hardware finishes every copy before number n. */
static void complete_to(unsigned n)
{
    assert(n <= copies);
    for (; completed < n; ++completed)
        memcpy((void *)(uintptr_t)copy[completed].dst, (void *)(uintptr_t)copy[completed].src,
               copy[completed].bytes);
}

static void reset_sdk(void)
{
    memset(copy, 0, sizeof(copy));
    memset(dst, 0, sizeof(dst));
    copies = finished = retriggers = completed = read_completions = acked = arms = 0;
    release_reads = 0;
    credits = 1024;
}

static struct dmesh_pod_thread_state pod;
static const unsigned ring_of[FLOWS] = {0, 1, 17}; /* on both tail lines */

static void new_pod(void)
{
    reset_sdk();
    memset(&shared, 0, sizeof(shared));
    memset(&pod, 0, sizeof(pod));
    pod.tails = TAILS_ARRAY;
    pod.shared_mmap = SHARED_MMAP;
    pod.shared_address = (uintptr_t)&shared;
    storage = &pod;
}

static void open_ring(unsigned k, unsigned staging_bytes)
{
    unsigned ring = ring_of[k];

    memset(&host_ring[k], 0, sizeof(host_ring[k]));
    pod.rings[ring] = (struct dmesh_pod_ring){
        .source = {.ring = RING_ARRAYS + k,
                   .send_address = (uintptr_t)src,
                   .send_bytes = sizeof(src),
                   .staging_address = (uintptr_t)(dst + k * 65536),
                   .staging_bytes = staging_bytes,
                   .slot = 10 + k,
                   .generation = 100 + k},
        .consumer = 1 + k,
        .command = DMESH_RING_OPEN,
    };
    memset(&pod.status.rings[ring], 0, sizeof(pod.status.rings[ring]));
    memset(&shared.status.rings[ring], 0, sizeof(shared.status.rings[ring]));
    shared.staging_released[ring] = 0;
    tail_table[ring] = 0;
    pod.command_count++;
}

/* The host posts descriptors, the ring's tail, then its table entry. All bytes
 * of descriptor n are (n % 250) + 1. */
static void post(unsigned k, unsigned count, unsigned bytes)
{
    struct dmesh_forward_control *control = &host_ring[k].control;

    for (unsigned i = 0; i < count; ++i) {
        unsigned number = (unsigned)control->producer_tail;
        unsigned buffer = k * 64 + number % (k == 0 ? DMESH_FORWARD_RING_SIZE : 64);

        memset(src[buffer], number % 250 + 1, bytes);
        host_ring[k].descriptors[number % DMESH_FORWARD_RING_SIZE] =
            (struct dmesh_forward_descriptor){.address = (uintptr_t)src[buffer], .bytes = bytes};
        control->producer_tail++;
    }
    tail_table[ring_of[k]] = (uint32_t)control->producer_tail;
}

/* One flow alone: ring 0. */
static struct dmesh_pod_ring_status *const flow = &pod.status.rings[0];
static struct dmesh_forward_control *const control = &host_ring[0].control;

static void new_flow(unsigned staging_bytes)
{
    new_pod();
    open_ring(0, staging_bytes);
}

/* As if the flow's copies had come this far through the staging. */
static void place_flow(unsigned offset, unsigned released)
{
    run_forward();
    flow->staging_offset = offset;
    shared.staging_released[0] = pod.staging_released[0] = released;
}

static void test_completion_order(void)
{
    new_flow(sizeof(dst));
    run_forward();
    assert(!finished && !copies && retriggers == 1);
    post(0, 4, 16);
    credits = 2;
    run_forward();
    assert(copies == 2 && flow->submitted == 2);
    assert(copy[0].done.slot == 10 && copy[0].done.generation == 100 && copy[0].consumer == 1);
    assert(copy[1].done.offset == 16 && copy[1].done.bytes == 16);
    assert(control->consumer_head == 0 && control->completed_bytes == 0 && dst[0] == 0);
    credits = 4;
    run_forward();
    assert(copies == 4 && control->consumer_head == 0 && flow->submitted == 4);
    run_forward();
    assert(copies == 4); /* another activation repeats nothing */
    complete_to(2);
    run_forward(); /* completions are taken with no credit left */
    assert(control->consumer_head == 2 && control->completed_bytes == 32 && acked == 2);
    assert(dst[0] == 1 && dst[16] == 2);
    complete_to(4);
    run_forward();
    assert(control->consumer_head == 4 && control->completed_bytes == 64);
}

static void test_slow_reader(void)
{
    new_flow(64 * 1024);
    post(0, 10, 8064);
    run_forward();
    assert(copies == 8 && flow->staging_offset == 8 * 8064 && control->consumer_head == 0);
    complete_to(8);
    run_forward();
    assert(copies == 8 && control->consumer_head == 8 && control->completed_bytes == 8 * 8064);
    assert(dst[0] == 1); /* a completed copy is not a consumed one */
    shared.staging_released[0] = 8064;
    run_forward();
    assert(copies == 8); /* the skipped end and the copy would take the last byte */
    shared.staging_released[0] = 2 * 8064;
    run_forward();
    assert(copies == 9 && flow->staging_offset == 8064 && copy[8].dst == (uintptr_t)dst);
    complete_to(9);
    run_forward();
    assert(copies == 9 && control->consumer_head == 9 && dst[0] == 9 && dst[2 * 8064] == 3);
}

static void test_staging_edges(void)
{
    /* Exactly enough room counts as full; one more byte is enough. */
    new_flow(1024);
    place_flow(128, 256);
    post(0, 1, 128);
    run_forward();
    assert(!copies && flow->staging_offset == 128);
    shared.staging_released[0] = 257;
    run_forward();
    assert(copies == 1 && flow->staging_offset == 256 && copy[0].dst == (uintptr_t)(dst + 128));

    /* The skipped end counts too, and nothing moves while a copy cannot go. */
    new_flow(1024);
    place_flow(896, 128);
    post(0, 1, 256);
    dst[256] = 0x7e;
    run_forward();
    assert(!copies && flow->staging_offset == 896);
    shared.staging_released[0] = 256;
    run_forward();
    assert(!copies && flow->staging_offset == 896);
    shared.staging_released[0] = 257;
    credits = 0;
    run_forward();
    assert(!copies && flow->staging_offset == 896);
    credits = 1;
    run_forward();
    assert(copies == 1 && flow->staging_offset == 256 && copy[0].dst == (uintptr_t)dst);
    complete_to(1);
    assert(dst[256] == 0x7e);

    /* A copy that ends at the end skips nothing. */
    new_flow(1024);
    place_flow(896, 0);
    post(0, 1, 128);
    run_forward();
    assert(!copies);
    shared.staging_released[0] = 1;
    run_forward();
    assert(copies == 1 && flow->staging_offset == 0 && copy[0].dst == (uintptr_t)(dst + 896));
}

static void test_pipeline(void)
{
    new_flow(sizeof(dst));
    post(0, 256, 16);
    run_forward();
    assert(copies == DMESH_DPA_MAX_INFLIGHT && control->consumer_head == 0);
    assert(pod.status.fifo_full != 0);
    complete_to(copies);
    run_forward();
    assert(copies == 256 && control->consumer_head == 128);
    complete_to(256);
    run_forward();
    assert(control->consumer_head == 256);
    /* The ring wraps; only completed descriptors are overwritten. */
    for (unsigned base = 256; base < 956; base += 100) {
        post(0, 100, 16);
        run_forward();
        assert(copies == base + 100 && control->consumer_head == base);
        complete_to(base + 100);
        run_forward();
        assert(control->consumer_head == base + 100 && acked == base + 100);
        for (unsigned i = base; i < base + 100; ++i)
            assert(dst[i * 16] == i % 250 + 1);
    }
}

static void expect_failed(enum dmesh_forward_error error)
{
    assert(flow->phase == DMESH_RING_FAILED && flow->error == error && control->error == error);
    assert(shared.status.rings[0].phase == DMESH_RING_FAILED && !(pod.status.open_rings & 1));
}

static void test_errors(void)
{
    /* A failed copy is never acknowledged. */
    new_flow(sizeof(dst));
    post(0, 2, 16);
    run_forward();
    complete_to(1);
    run_forward();
    copy[1].type = 13;
    completed = 2;
    run_forward();
    expect_failed(DMESH_FORWARD_ERROR_COPY);
    assert(control->consumer_head == 1 && control->completed_bytes == 16);
    assert(flow->failed_copies == 1 && flow->inflight == 0);

    new_flow(sizeof(dst));
    post(0, 1, 16);
    host_ring[0].descriptors[0].bytes = DMESH_FORWARD_MAX_BYTES + 1;
    run_forward();
    expect_failed(DMESH_FORWARD_ERROR_DESCRIPTOR);

    new_flow(sizeof(dst));
    post(0, 1, 16);
    host_ring[0].descriptors[0].address = (uintptr_t)src + sizeof(src) - 15;
    run_forward();
    expect_failed(DMESH_FORWARD_ERROR_DESCRIPTOR);
    assert(!copies);
}

/* ------------------------------------------------------------------------ */

static void test_pod(void)
{
    struct dmesh_pod_status *status = &pod.status;
    struct dmesh_pod_ring_status *rings = pod.status.rings;
    unsigned first, waits, reads;

    new_pod();
    for (unsigned k = 0; k < FLOWS; ++k)
        open_ring(k, 65536);

    /* Idle: one read per tail line with an open ring, no ring visited. */
    run_forward();
    assert(retriggers == 1 && !copies && status->passes > 1);
    assert(status->open_rings == (1ull | 2ull | 1ull << 17));
    assert(status->commands_seen == pod.command_count);
    assert(status->tail_reads == 2 * status->passes && status->visits == 0);
    for (unsigned k = 0; k < FLOWS; ++k)
        assert(rings[ring_of[k]].phase == DMESH_RING_ACTIVE);
    /* Each activation publishes the header; a ring's line only when it stops. */
    assert(memcmp(&shared.status, status, offsetof(struct dmesh_pod_status, rings)) == 0);
    assert(shared.status.rings[0].phase == DMESH_RING_IDLE);

    /* Only the ring whose tail moved is visited. Its copies go to its worker,
     * and its head waits for their completion. */
    post(1, 3, 64);
    run_forward();
    assert(copies == 3 && status->visits == 1 && status->copies == 3);
    assert(rings[1].submitted == 3 && rings[1].inflight == 3);
    for (unsigned i = 0; i < 3; ++i) {
        assert(copy[i].consumer == 2 && copy[i].done.ring == 1 && copy[i].done.slot == 11);
        assert(copy[i].done.generation == 101 && copy[i].done.offset == i * 64);
        assert(copy[i].done.bytes == 64 && copy[i].dst == (uintptr_t)(dst + 65536 + i * 64));
    }
    assert(host_ring[1].control.consumer_head == 0 && !rings[0].submitted && !rings[17].submitted);
    complete_to(3);
    run_forward();
    assert(host_ring[1].control.consumer_head == 3 && host_ring[1].control.completed_bytes == 192);
    assert(!rings[1].inflight && dst[65536] == 1 && dst[65536 + 128] == 3 && status->visits == 1);

    /* A worker without a posted receive holds back only its own rings. */
    consumer_blocked[3] = 1;
    post(0, 2, 32);
    post(2, 2, 32);
    first = copies;
    waits = (unsigned)status->credit_waits;
    run_forward();
    assert(copies == first + 2 && status->credit_waits > waits);
    assert(rings[0].submitted == 2 && !rings[17].submitted);
    assert(copy[first].consumer == 1 && copy[first].done.ring == 0);
    consumer_blocked[3] = 0;
    run_forward();
    assert(copies == first + 4 && rings[17].submitted == 2);
    assert(copy[first + 2].consumer == 3 && copy[first + 2].done.ring == 17);
    assert(copy[first + 2].done.slot == 12 && copy[first + 3].dst == (uintptr_t)(dst + 2 * 65536 + 32));
    complete_to(copies);
    run_forward();
    assert(host_ring[0].control.consumer_head == 2 && host_ring[2].control.consumer_head == 2);
    assert(status->fifo_tail == status->fifo_head);

    /* A tail past the ring stops that ring alone. */
    tail_table[1] = (uint32_t)rings[1].submitted + DMESH_FORWARD_RING_SIZE + 1;
    run_forward();
    assert(rings[1].phase == DMESH_RING_FAILED && rings[1].error == DMESH_FORWARD_ERROR_TAIL);
    assert(host_ring[1].control.error == DMESH_FORWARD_ERROR_TAIL);
    assert(!(status->open_rings & 2) && (status->open_rings & 1));
    assert(shared.status.rings[1].phase == DMESH_RING_FAILED);
    assert(shared.status.rings[1].error == DMESH_FORWARD_ERROR_TAIL);

    /* Close: CLOSED once the ring's last copy completed; a failed ring too. */
    post(0, 1, 32);
    run_forward();
    assert(rings[0].inflight == 1);
    pod.rings[0].command = pod.rings[1].command = DMESH_RING_CLOSE;
    pod.command_count++;
    run_forward();
    assert(rings[1].phase == DMESH_RING_CLOSED && rings[0].phase == DMESH_RING_ACTIVE);
    assert(status->closing_rings & 1);
    post(0, 1, 32);
    first = copies;
    run_forward();
    assert(copies == first); /* no new copies while closing */
    complete_to(copies);
    run_forward();
    assert(rings[0].phase == DMESH_RING_CLOSED && !status->closing_rings);
    assert(host_ring[0].control.consumer_head == 3);
    assert(shared.status.rings[0].phase == DMESH_RING_CLOSED);
    assert(shared.status.rings[0].submitted == 3 && !shared.status.rings[0].inflight);
    assert(shared.status.rings[1].phase == DMESH_RING_CLOSED && !shared.status.closing_rings);
    assert(status->open_rings == 1ull << 17);

    /* The session's next flow with that id. */
    open_ring(0, 65536);
    pod.rings[0].source.generation = 200;
    post(0, 1, 16);
    run_forward();
    assert(copies == first + 1 && copy[first].done.ring == 0);
    assert(copy[first].done.generation == 200 && copy[first].done.offset == 0);

    /* Staging: what the reader gave back is read from Arm memory only when the
     * value read last leaves too little. */
    reads = release_reads;
    for (int i = 0; i < 8; ++i) {
        post(2, 1, 8064);
        run_forward();
        complete_to(copies);
        run_forward();
    }
    assert(rings[17].submitted == 10 && rings[17].staging_offset == 64 + 8 * 8064);
    assert(release_reads == reads);
    first = copies;
    post(2, 1, 8064);
    run_forward();
    assert(copies == first && rings[17].submitted == 10 && release_reads > reads);
    shared.staging_released[17] = 64 + 8 * 8064;
    run_forward();
    assert(copies == first + 1 && rings[17].submitted == 11);
    assert(copy[first].done.ring == 17 && copy[first].done.offset == 0);
    assert(pod.staging_released[17] == 64 + 8 * 8064);

    /* Stop waits for the copy in flight. */
    pod.stop = 1;
    run_forward();
    assert(!status->stopped && !finished && !shared.status.stopped);
    complete_to(copies);
    run_forward();
    assert(status->stopped && finished == 1 && shared.status.stopped);
}

int main(void)
{
    test_completion_order();
    test_slow_reader();
    test_staging_edges();
    test_pipeline();
    test_errors();
    puts("forward kernel, one flow: completion order, room, credit, wrap, errors PASS");
    test_pod();
    puts("forward kernel, several flows: tail table, workers' credit, errors, close, reopen, stop PASS");
    return 0;
}
"""

kernel = (TRANSPORT / "device/forward_kernel.c").read_text()
kernel = "\n".join(line for line in kernel.splitlines() if not line.startswith("#include"))
layout = (TRANSPORT / "common/shared_memory.h").read_text()
sized = layout.replace("DMESH_FORWARD_RING_SIZE 1024u", f"DMESH_FORWARD_RING_SIZE {RING_SIZE}u")
assert sized != layout

with tempfile.TemporaryDirectory() as directory:
    build = Path(directory)
    (build / "shared_memory.h").write_text(sized)
    (build / "test.c").write_text(SDK + kernel + TESTS)
    subprocess.run(
        shlex.split(os.environ.get("CC", "cc"))
        + [
            "-std=c11",
            "-O2",
            "-Wall",
            "-Wextra",
            f"-I{build}",
            f"-I{TRANSPORT}/dpu",
            str(build / "test.c"),
            "-o",
            str(build / "test"),
        ],
        check=True,
    )
    subprocess.run([str(build / "test")], check=True, timeout=10)
