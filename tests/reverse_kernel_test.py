#!/usr/bin/env python3
"""Run the reverse DPA thread's production kernel with delayed copies.

A copy writes the host window only when the test completes it, and a copy
the test never completes stands for one into a host process that died. The
kernel must keep publishing every other flow, and start a flow's copies only
when the host's cursor leaves room for them. Hardware behavior is verified
separately on devices.
"""

from pathlib import Path
import os
import shlex
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / "src/transport/device/reverse_kernel.c").read_text()
kernel = "\n".join(line for line in source.splitlines() if not line.startswith("#include"))
SDK = r"""
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "dpa_abi.h"
typedef uint64_t doca_dpa_dev_async_ops_t;
typedef uint32_t doca_dpa_dev_mmap_t;
typedef uint64_t doca_dpa_dev_completion_t;
typedef unsigned doca_dpa_dev_completion_element_t;
#define __dpa_global__
#define DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH 1
#define DOCA_DPA_DEV_COMP_SEND 0
#define DOCA_DPA_DEV_COMP_SEND_ERR 13
static struct dmesh_reverse_thread_state thread;
static struct dmesh_reverse_shared shared;
static unsigned retriggers;
static uint64_t clock_ns, clock_step = 1000;
static uint64_t doca_dpa_dev_thread_get_local_storage(void) { return (uintptr_t)&thread; }
static void doca_dpa_dev_thread_retrigger(void) { ++retriggers; }
/* Each read advances clock_step us; an activation ends after ACTIVATION_US. */
static uint64_t __dpa_thread_time(void) { return clock_ns += clock_step; }
static void __dpa_thread_window_writeback(void) {}
static void __dpa_thread_window_read_inv(void) {}
/* Handles are 1 + an index into these; addresses are the test's pointers. */
static void *doca_dpa_dev_mmap_get_external_ptr(doca_dpa_dev_mmap_t m, uint64_t addr)
{
    assert(m != 0);
    return (void *)(uintptr_t)addr;
}
/* Copies wait here, per queue, until the test completes them. */
struct copy { uint64_t ops, dst, src; uint32_t len, mmap_dst, mmap_src; };
static struct copy posted[256];
static unsigned nposted;
static void doca_dpa_dev_post_memcpy(doca_dpa_dev_async_ops_t ops, doca_dpa_dev_mmap_t dm, uint64_t dst,
                                     doca_dpa_dev_mmap_t sm, uint64_t src, uint32_t len, int flags)
{
    assert(flags == DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH && nposted < 256);
    posted[nposted++] = (struct copy){ops, dst, src, len, (uint32_t)dm, (uint32_t)sm};
}
/* The shared completion queue: user data and type of each completion. */
static struct { uint32_t id, type; } cq[256];
static unsigned cq_head, cq_tail, acked;
static int doca_dpa_dev_get_completion(doca_dpa_dev_completion_t c, doca_dpa_dev_completion_element_t *e)
{
    assert(c == 7);
    if (cq_head == cq_tail) return 0;
    *e = cq_head % 256;
    return 1;
}
static uint32_t doca_dpa_dev_get_completion_user_data(doca_dpa_dev_completion_element_t e) { return cq[e].id; }
static int doca_dpa_dev_get_completion_type(doca_dpa_dev_completion_element_t e) { return (int)cq[e].type; }
static void doca_dpa_dev_completion_ack(doca_dpa_dev_completion_t c, unsigned n) { (void)c; acked += n; cq_head += n; }
"""
TESTS = r"""
/* One host window per flow: slot ring at 0, data ring at DMESH_WINDOW_DATA_OFFSET. */
static unsigned char window[4][DMESH_WINDOW_DATA_OFFSET + 65536] __attribute__((aligned(64)));
static unsigned char src[4][65536];
static uint64_t wake_words[4][8];

/* The host's consumption cursor in the flow's window. */
static uint64_t *cursor(uint32_t slot) { return (uint64_t *)&window[slot][DMESH_WINDOW_CURSOR_OFFSET]; }
static void consumed(uint32_t slot, uint64_t seq, uint64_t bytes)
{
    cursor(slot)[1] = seq;
    cursor(slot)[2] = bytes;
}
/* A 64 KiB data ring. */
static void flow(uint32_t slot, uint32_t gen, uint32_t id)
{
    shared.flows[slot] = (struct dmesh_reverse_flow){.queue = 100 + id, .generation = gen,
        .queue_id = id, .staging_mmap = 1, .window_mmap = 2, .session_page_mmap = 3,
        .ring_bytes = 65536, .window_address = (uintptr_t)window[slot],
        .wake_word_address = (uintptr_t)wake_words[slot]};
    cursor(slot)[0] = DMESH_WINDOW_CURSOR_MAGIC;
    consumed(slot, 0, 0);
}
static void post(uint32_t slot, uint32_t gen, uint64_t seq, uint32_t pos, uint32_t len, uint64_t cum)
{
    shared.ring[shared.tail % DMESH_REVERSE_RING_SIZE] = (struct dmesh_reverse_entry){
        .slot = slot, .generation = gen, .sequence = seq, .bytes = len, .offset = pos,
        .staging_address = (uintptr_t)src[slot] + pos, .total_bytes = cum};
    shared.tail++;
}
/* The queue's oldest copy completes: it writes the window, then its CQE. */
static void complete(uint64_t ops, uint32_t type)
{
    for (unsigned i = 0; i < nposted; i++) {
        if (posted[i].ops != ops) continue;
        if (type == DOCA_DPA_DEV_COMP_SEND)
            memcpy((void *)(uintptr_t)posted[i].dst, (void *)(uintptr_t)posted[i].src, posted[i].len);
        memmove(&posted[i], &posted[i + 1], (nposted - i - 1) * sizeof(posted[0]));
        nposted--;
        cq[cq_tail % 256].id = (uint32_t)(ops - 100);
        cq[cq_tail++ % 256].type = type;
        return;
    }
    assert(!"no copy on that queue");
}
static uint64_t done_seq(uint32_t slot, uint32_t gen)
{
    uint64_t w = shared.progress[slot].published;
    return (w >> DMESH_GENERATION_SHIFT) == gen ? (w & ((1ull << DMESH_GENERATION_SHIFT) - 1)) : 0;
}
static const struct dmesh_batch_descriptor *desc(uint32_t slot, uint64_t seq)
{
    return (const void *)&window[slot][(seq % DMESH_WINDOW_BATCHES) * sizeof(struct dmesh_batch_descriptor)];
}

int main(void)
{
    thread.completion = 7;
    thread.wake_tag = 3;
    thread.shared_mmap = 9;
    thread.shared_address = (uintptr_t)&shared;
    for (int s = 0; s < 4; s++)
        for (int i = 0; i < 65536; i++)
            src[s][i] = (unsigned char)(s * 31 + i);

    /* A (slot 0) and B (slot 1): each flow's copies go to its own queue. */
    flow(0, 1, 64);
    flow(1, 1, 65);
    post(0, 1, 1, 0, 100, 100);
    post(1, 1, 1, 0, 200, 200);
    post(0, 1, 2, 100, 50, 150);
    post(1, 1, 2, 200, 300, 500);
    post(1, 1, 3, 500, 0, 500);          /* B's end of stream */
    run_reverse();
    assert(retriggers == 1 && shared.head == 5 && nposted == 4 && thread.copies == 4);
    assert(posted[0].ops == 164 && posted[0].dst == (uintptr_t)window[0] + DMESH_WINDOW_DATA_OFFSET && posted[0].len == 100);
    assert(posted[1].ops == 165 && posted[2].ops == 164 && posted[2].dst == (uintptr_t)window[0] + DMESH_WINDOW_DATA_OFFSET + 100);
    assert(!done_seq(0, 1) && !done_seq(1, 1) && !wake_words[1][0]);

    /* A's copy never completes (its host died). B completes and publishes,
     * in order, its end of stream last. */
    complete(165, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(done_seq(1, 1) == 1 && shared.progress[1].published_bytes == 200 && desc(1, 1)->sequence == 1 && desc(1, 1)->bytes == 200);
    assert(wake_words[1][0] == (3ull << 48 | 1));
    assert(!memcmp(window[1] + DMESH_WINDOW_DATA_OFFSET, src[1], 200));
    complete(165, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(done_seq(1, 1) == 3 && shared.progress[1].published_bytes == 500 && desc(1, 3)->sequence == 3 && desc(1, 3)->bytes == 0);
    assert(desc(1, 2)->offset == 200 && desc(1, 2)->bytes == 300 && wake_words[1][0] == (3ull << 48 | 3));
    assert(!done_seq(0, 1) && !desc(0, 1)->sequence && nposted == 2);

    /* The worker retires A's queue (seq 0) before destroying it. Whatever the
     * old queue still reports, a late copy or a flush, reaches no flow. */
    post(0, 0, 0, 0, 0, 0);
    run_reverse();
    complete(164, DOCA_DPA_DEV_COMP_SEND);
    complete(164, DOCA_DPA_DEV_COMP_SEND_ERR);
    run_reverse();
    assert(thread.stale_completions == 2 && thread.failed_copies == 0 && shared.progress[0].failed == 0);
    assert(!desc(0, 1)->sequence && !done_seq(0, 1) && !wake_words[0][0]);

    /* A's slot gets a new flow on a new queue. */
    flow(0, 2, 128);
    post(0, 2, 1, 0, 64, 64);
    run_reverse();
    assert(nposted == 1 && posted[0].ops == 228);
    complete(228, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(thread.stale_completions == 2 && done_seq(0, 2) == 1 && shared.progress[0].published_bytes == 64 && desc(0, 1)->bytes == 64);

    /* B's slot reuses its queue for its next flow (the last one finished).
     * A failed copy fails the flow; nothing after it is published. */
    flow(1, 2, 65);
    post(1, 2, 1, 0, 10, 10);
    post(1, 2, 2, 10, 10, 20);
    post(1, 2, 3, 20, 0, 20);
    run_reverse();
    complete(165, DOCA_DPA_DEV_COMP_SEND_ERR);
    complete(165, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(shared.progress[1].failed == 2 && thread.failed_copies == 1 && thread.stale_completions == 3 && !done_seq(1, 2));
    post(1, 2, 4, 20, 10, 30);
    run_reverse();
    assert(nposted == 0 && !done_seq(1, 2));

    /* A batch out of sequence, or a line of another flow, fails the flow. */
    flow(2, 1, 66);
    post(2, 1, 2, 0, 10, 10);
    run_reverse();
    assert(shared.progress[2].failed == 1 && nposted == 0);
    flow(3, 5, 67);
    post(3, 4, 1, 0, 10, 10);
    run_reverse();
    assert(shared.progress[3].failed == 4 && nposted == 0);
    flow(1, 3, 65);
    shared.flows[1].ring_bytes = 0;                    /* no batch could ever fit */
    post(1, 3, 1, 0, 10, 10);
    run_reverse();
    assert(shared.progress[1].failed == 3 && nposted == 0);

    /* A flow's full window in flight: DMESH_REVERSE_DEPTH - 2 batches, then each
     * completion publishes one, in order. */
    flow(2, 2, 130);
    for (uint64_t i = 1; i <= DMESH_REVERSE_DEPTH - 2; i++)
        post(2, 2, i, (uint32_t)(i - 1) * 4, 4, i * 4);
    while (shared.head != shared.tail) run_reverse();
    assert(nposted == DMESH_REVERSE_DEPTH - 2);
    for (uint64_t i = 1; i <= DMESH_REVERSE_DEPTH - 2; i++) {
        complete(230, DOCA_DPA_DEV_COMP_SEND);
        run_reverse();
        assert(done_seq(2, 2) == i && shared.progress[2].published_bytes == i * 4);
    }
    assert(!memcmp(window[2] + DMESH_WINDOW_DATA_OFFSET, src[2], (DMESH_REVERSE_DEPTH - 2) * 4));

    /* The host's descriptor slots: with nothing consumed, a flow's batch
     * DMESH_WINDOW_BATCHES - 1 waits; the end of stream may take one slot more. A
     * cursor without its magic is no cursor. */
    flow(3, 6, 131);
    for (uint64_t i = 1; i <= DMESH_WINDOW_BATCHES - 2; i++)
        post(3, 6, i, (uint32_t)(i - 1) * 4, 4, i * 4);
    while (shared.head != shared.tail) run_reverse();
    assert(nposted == DMESH_WINDOW_BATCHES - 2);
    for (uint64_t i = 1; i <= DMESH_WINDOW_BATCHES - 2; i++)
        complete(231, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(done_seq(3, 6) == DMESH_WINDOW_BATCHES - 2);
    post(3, 6, DMESH_WINDOW_BATCHES - 1, (DMESH_WINDOW_BATCHES - 2) * 4, 4, (DMESH_WINDOW_BATCHES - 1) * 4);
    post(3, 6, DMESH_WINDOW_BATCHES, (DMESH_WINDOW_BATCHES - 1) * 4, 0, (DMESH_WINDOW_BATCHES - 1) * 4);
    run_reverse();
    assert(nposted == 0 && (thread.waiting & 1ull << 3) && done_seq(3, 6) == DMESH_WINDOW_BATCHES - 2);
    uint64_t reads = thread.cursor_reads;
    cursor(3)[0] = 0;
    consumed(3, 2, 8);
    run_reverse();
    assert(nposted == 0 && thread.cursor_reads > reads && thread.flows[3].consumed == 0);
    cursor(3)[0] = DMESH_WINDOW_CURSOR_MAGIC;
    run_reverse();
    assert(nposted == 1 && !(thread.waiting & 1ull << 3) && thread.flows[3].consumed == 2);
    complete(231, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(done_seq(3, 6) == DMESH_WINDOW_BATCHES && desc(3, DMESH_WINDOW_BATCHES)->bytes == 0);

    /* The host's data ring: the bytes the host has not read, the batch
     * included, and the ring's end a wrap left unused while the host has not
     * read past it must fit. A cursor past what was published counts as what
     * was published. Batches 1 and 2 take [0, 48K); batch 3 wraps to 0. */
    flow(0, 3, 192);
    post(0, 3, 1, 0, 24576, 24576);
    post(0, 3, 2, 24576, 24576, 2 * 24576);
    post(0, 3, 3, 0, 24576, 3 * 24576);
    run_reverse();
    assert(nposted == 2 && (thread.waiting & 1));
    consumed(0, 9, 1ull << 30);
    complete(292, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(thread.flows[0].consumed == 1 && thread.flows[0].consumed_bytes == 24576 && !(thread.waiting & 1));
    assert(nposted == 2 && posted[1].dst == (uintptr_t)window[0] + DMESH_WINDOW_DATA_OFFSET && thread.flows[0].gap == 16384);
    /* Batch 4 at 24K: the unused end counts until the host read batch 2. */
    post(0, 3, 4, 24576, 24576, 4 * 24576);
    run_reverse();
    assert(nposted == 2 && (thread.waiting & 1));
    complete(292, DOCA_DPA_DEV_COMP_SEND);
    consumed(0, 2, 2 * 24576);
    run_reverse();
    assert(nposted == 2 && !(thread.waiting & 1));
    complete(292, DOCA_DPA_DEV_COMP_SEND);
    complete(292, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(done_seq(0, 3) == 4 && !memcmp(window[0] + DMESH_WINDOW_DATA_OFFSET, src[0], 49152));

    /* A flow that keeps waiting reads the cursor at doubling intervals: about
     * 35 reads in 2 ms (4, 8, 16, 32 us, then every 64 us), and one more read
     * after the host makes room. Batch 5 wraps again, behind batch 4 at
     * [24K, 48K): it fits once the host read batch 3. */
    clock_step = 1;
    reads = thread.cursor_reads;
    post(0, 3, 5, 0, 24576, 5 * 24576);
    run_reverse();
    assert(nposted == 0 && thread.cursor_reads - reads >= 25 && thread.cursor_reads - reads <= 40);
    consumed(0, 3, 3 * 24576);
    reads = thread.cursor_reads;
    run_reverse();
    assert(nposted == 1 && thread.cursor_reads - reads == 1 && !(thread.waiting & 1));

    /* A waiting flow whose queue is retired starts nothing more. Batch 6 at
     * 24K waits: the host has not read past the end batch 5's wrap left. */
    post(0, 3, 6, 24576, 24576, 6 * 24576);
    run_reverse();
    assert(nposted == 1 && (thread.waiting & 1));
    post(0, 0, 0, 0, 0, 0);
    consumed(0, 5, 5 * 24576);
    run_reverse();
    complete(292, DOCA_DPA_DEV_COMP_SEND);
    run_reverse();
    assert(nposted == 0 && !(thread.waiting & 1) && thread.stale_completions == 4);
    clock_step = 1000;

    assert(shared.batches == thread.batches && shared.activations == thread.activations);
    assert(shared.cursor_reads == thread.cursor_reads);
    puts("reverse DPA thread: per-flow queues, a stuck flow holds back no other, order, end of stream, "
         "retired queue, failed copy, bad entries, full window, host room (slots, bytes, cursor clamp, "
         "read backoff) PASS");
}
"""
with tempfile.TemporaryDirectory() as directory:
    c = Path(directory) / "test.c"
    exe = Path(directory) / "test"
    c.write_text(SDK + kernel + TESTS)
    subprocess.run(
        shlex.split(os.environ.get("CC", "cc"))
        + [
            "-std=c11",
            "-O2",
            "-Wall",
            "-Wextra",
            "-I" + str(root / "src/transport/common"),
            "-I" + str(root / "src/transport/dpu"),
            str(c),
            "-o",
            str(exe),
        ],
        check=True,
    )
    subprocess.run([str(exe)], check=True, timeout=5)
