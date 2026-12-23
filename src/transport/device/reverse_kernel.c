/*
 * DPU -> host: the kernel of a worker's reverse DPA thread. It copies the
 * worker's batches into the hosts' windows, publishes their descriptors and
 * wakes the hosts (dpu/dpa_abi.h, "Reverse").
 *
 * Every access to Arm or host memory resolves its external pointer anew: one
 * kept across another mmap's pointer can stall the thread.
 */
#include "doca_dpa_dev.h"
#include "doca_dpa_dev_buf.h"
#include "dpaintrin.h"

#include "dpa_abi.h"

#define ACTIVATION_US 2000u
/* A flow that waits for the host's room reads its cursor after this long,
 * doubling while there is none: a read costs the thread about 1 us. */
#define CURSOR_WAIT_MIN_US 4u
#define CURSOR_WAIT_MAX_US 64u

#define FLOW_QUEUE_INDEX(sequence) (((sequence) - 1) % DMESH_REVERSE_DEPTH)

static volatile struct dmesh_reverse_shared *shared_of(
    const struct dmesh_reverse_thread_state *thread)
{
    return (volatile struct dmesh_reverse_shared *)doca_dpa_dev_mmap_get_external_ptr(
        (doca_dpa_dev_mmap_t)thread->shared_mmap, thread->shared_address);
}

static volatile void *window_of(const struct dmesh_reverse_flow_state *flow, uint64_t offset)
{
    return (volatile void *)doca_dpa_dev_mmap_get_external_ptr(
        (doca_dpa_dev_mmap_t)flow->line.window_mmap, flow->line.window_address + offset);
}

/* Tells the host and the worker about the flow's next batch, whose copy has
 * completed (or which has none). */
static void publish_batch(struct dmesh_reverse_thread_state *thread,
                          struct dmesh_reverse_flow_state *flow, uint32_t slot)
{
    const uint64_t sequence = flow->published + 1;
    const struct dmesh_reverse_batch *batch = &flow->batches[FLOW_QUEUE_INDEX(sequence)];
    const uint64_t descriptor_offset =
        sequence % DMESH_WINDOW_BATCHES * sizeof(struct dmesh_batch_descriptor);
    volatile struct dmesh_batch_descriptor *descriptor = window_of(flow, descriptor_offset);
    volatile uint64_t *wake_word;
    volatile struct dmesh_reverse_progress *progress;

    descriptor->offset = batch->offset;
    descriptor->bytes = batch->bytes;
    __dpa_thread_window_writeback();
    descriptor->sequence = sequence;
    __dpa_thread_window_writeback();

    /* A value no earlier store had: flows share a wake word over time, and two
     * workers' threads may serve one session. */
    thread->batches++;
    wake_word = (volatile uint64_t *)doca_dpa_dev_mmap_get_external_ptr(
        (doca_dpa_dev_mmap_t)flow->line.session_page_mmap, flow->line.wake_word_address);
    *wake_word = thread->wake_tag << 48 | thread->batches;
    __dpa_thread_window_writeback();

    flow->published = sequence;
    flow->published_bytes = batch->total_bytes;
    progress = &shared_of(thread)->progress[slot];
    progress->published_bytes = batch->total_bytes;
    __dpa_thread_window_writeback();
    progress->published = (uint64_t)flow->line.generation << DMESH_GENERATION_SHIFT | sequence;
    __dpa_thread_window_writeback();
}

/* Publishes, in order, the started batches whose copy completed. A queue
 * completes in submission order; an end of stream has no copy to wait for. */
static void publish_completed(struct dmesh_reverse_thread_state *thread,
                              struct dmesh_reverse_flow_state *flow, uint32_t slot)
{
    while (flow->published != flow->started) {
        if (flow->batches[FLOW_QUEUE_INDEX(flow->published + 1)].bytes != 0) {
            if (flow->completed_copies == 0)
                return;
            flow->completed_copies--;
        }
        publish_batch(thread, flow, slot);
    }
}

/* The flow stops here: the worker reads `failed` and closes it. */
static void fail_flow(struct dmesh_reverse_thread_state *thread,
                      struct dmesh_reverse_flow_state *flow, uint32_t slot)
{
    flow->failed = 1;
    thread->waiting &= ~(1ull << slot);
    shared_of(thread)->progress[slot].failed = flow->line.generation;
    __dpa_thread_window_writeback();
}

/* Forgets a slot's flow, except for its batch buffers. */
static void clear_flow(struct dmesh_reverse_thread_state *thread,
                       struct dmesh_reverse_flow_state *flow, uint32_t slot)
{
    flow->line.generation = flow->line.queue_id = 0;
    flow->failed = 0;
    flow->ring_end = flow->gap = 0;
    flow->gap_sequence = 0;
    flow->published = flow->started = flow->taken = flow->completed_copies = 0;
    flow->published_bytes = flow->consumed = flow->consumed_bytes = 0;
    flow->cursor_read_us = 0;
    flow->cursor_wait_us = CURSOR_WAIT_MIN_US;
    thread->waiting &= ~(1ull << slot);
}

/* The slot's first entry of a new flow. Late completions of the last flow's
 * queue no longer match the queue id. */
static void load_flow(struct dmesh_reverse_thread_state *thread,
                      struct dmesh_reverse_flow_state *flow, uint32_t slot, uint32_t generation)
{
    const volatile struct dmesh_reverse_flow *line = &shared_of(thread)->flows[slot];

    clear_flow(thread, flow, slot);
    flow->line.queue = line->queue;
    flow->line.generation = line->generation;
    flow->line.queue_id = line->queue_id;
    flow->line.staging_mmap = line->staging_mmap;
    flow->line.window_mmap = line->window_mmap;
    flow->line.session_page_mmap = line->session_page_mmap;
    flow->line.ring_bytes = line->ring_bytes;
    flow->line.window_address = line->window_address;
    flow->line.wake_word_address = line->wake_word_address;
    if (flow->line.generation != generation || flow->line.ring_bytes == 0) {
        flow->line.generation = generation;
        fail_flow(thread, flow, slot);
    }
}

/* Reads how far the host got, but no further than what was published. */
static void read_cursor(struct dmesh_reverse_thread_state *thread,
                        struct dmesh_reverse_flow_state *flow, uint64_t now)
{
    const volatile struct dmesh_window_cursor *cursor;
    uint64_t magic, sequence, bytes;

    __dpa_thread_window_read_inv();
    cursor = window_of(flow, DMESH_WINDOW_CURSOR_OFFSET);
    magic = cursor->magic;
    sequence = cursor->consumed_sequence;
    bytes = cursor->consumed_bytes;
    flow->cursor_read_us = now;
    thread->cursor_reads++;
    if (magic != DMESH_WINDOW_CURSOR_MAGIC)
        return;
    if (sequence > flow->published)
        sequence = flow->published;
    if (bytes > flow->published_bytes)
        bytes = flow->published_bytes;
    if (sequence > flow->consumed)
        flow->consumed = sequence;
    if (bytes > flow->consumed_bytes)
        flow->consumed_bytes = bytes;
}

/* Whether the host has a descriptor slot for the batch and room for its bytes:
 * what it has not read, this batch, and the unused end of the ring before a
 * wrap it has not read past (this batch's own, if it wraps). */
static int host_has_room(const struct dmesh_reverse_flow_state *flow, uint64_t sequence,
                         const struct dmesh_reverse_batch *batch)
{
    const uint64_t unread_batches = sequence - flow->consumed;
    uint32_t gap = 0;

    if (batch->bytes == 0)
        return unread_batches <= DMESH_WINDOW_BATCHES - 1;
    if (batch->offset < flow->ring_end)
        gap = flow->line.ring_bytes - flow->ring_end;
    else if (flow->gap_sequence != 0 && flow->consumed + 1 < flow->gap_sequence)
        gap = flow->gap;
    return unread_batches <= DMESH_WINDOW_BATCHES - 2 &&
           batch->total_bytes - flow->consumed_bytes + gap <= flow->line.ring_bytes;
}

/* Starts the copy of a batch that has room, or publishes an end of stream. */
static void start_batch(struct dmesh_reverse_thread_state *thread,
                        struct dmesh_reverse_flow_state *flow, uint32_t slot, uint64_t sequence,
                        uint64_t staging_address)
{
    const struct dmesh_reverse_batch *batch = &flow->batches[FLOW_QUEUE_INDEX(sequence)];

    flow->started = sequence;
    if (batch->bytes == 0) {
        publish_completed(thread, flow, slot);
        return;
    }
    if (batch->offset < flow->ring_end) {
        flow->gap = flow->line.ring_bytes - flow->ring_end;
        flow->gap_sequence = sequence;
    }
    flow->ring_end = batch->offset + batch->bytes;
    doca_dpa_dev_post_memcpy(
        (doca_dpa_dev_async_ops_t)flow->line.queue, (doca_dpa_dev_mmap_t)flow->line.window_mmap,
        flow->line.window_address + DMESH_WINDOW_DATA_OFFSET + batch->offset,
        (doca_dpa_dev_mmap_t)flow->line.staging_mmap, staging_address, batch->bytes,
        DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
    thread->copies++;
}

/* Starts, in order, a waiting flow's batches that the host has room for. */
static void start_waiting(struct dmesh_reverse_thread_state *thread,
                          struct dmesh_reverse_flow_state *flow, uint32_t slot, uint64_t now)
{
    while (flow->started != flow->taken) {
        const uint64_t sequence = flow->started + 1;
        const struct dmesh_reverse_batch *batch = &flow->batches[FLOW_QUEUE_INDEX(sequence)];

        if (!host_has_room(flow, sequence, batch)) {
            if (now - flow->cursor_read_us < flow->cursor_wait_us)
                return;
            read_cursor(thread, flow, now);
            if (!host_has_room(flow, sequence, batch)) {
                if (flow->cursor_wait_us < CURSOR_WAIT_MAX_US)
                    flow->cursor_wait_us *= 2;
                return;
            }
            flow->cursor_wait_us = CURSOR_WAIT_MIN_US;
        }
        start_batch(thread, flow, slot, sequence,
                    flow->staging_address[FLOW_QUEUE_INDEX(sequence)]);
    }
    thread->waiting &= ~(1ull << slot);
}

static void take_entry(struct dmesh_reverse_thread_state *thread, uint64_t now)
{
    const volatile struct dmesh_reverse_entry *entry =
        &shared_of(thread)->ring[thread->head % DMESH_REVERSE_RING_SIZE];
    const uint32_t slot = entry->slot % DMESH_MAX_CONNECTIONS;
    const uint32_t generation = entry->generation;
    const uint64_t sequence = entry->sequence;
    const uint64_t staging_address = entry->staging_address;
    const struct dmesh_reverse_batch batch = {
        .bytes = entry->bytes,
        .offset = entry->offset,
        .total_bytes = entry->total_bytes,
    };
    struct dmesh_reverse_flow_state *flow = &thread->flows[slot];

    thread->head++;
    if (sequence == 0) { /* the worker replaces the slot's queue */
        clear_flow(thread, flow, slot);
        return;
    }
    if (generation != flow->line.generation)
        load_flow(thread, flow, slot, generation);
    if (flow->failed)
        return;
    if (sequence != flow->taken + 1 || flow->taken - flow->published >= DMESH_REVERSE_DEPTH ||
        (uint64_t)batch.offset + batch.bytes > flow->line.ring_bytes) {
        fail_flow(thread, flow, slot);
        return;
    }
    flow->batches[FLOW_QUEUE_INDEX(sequence)] = batch;
    flow->taken = sequence;
    if (flow->started + 1 == sequence && host_has_room(flow, sequence, &batch)) {
        start_batch(thread, flow, slot, sequence, staging_address);
        return;
    }
    flow->staging_address[FLOW_QUEUE_INDEX(sequence)] = staging_address;
    if (!(thread->waiting & 1ull << slot)) {
        thread->waiting |= 1ull << slot;
        start_waiting(thread, flow, slot, now);
    }
}

static void take_completions(struct dmesh_reverse_thread_state *thread)
{
    const doca_dpa_dev_completion_t queue = (doca_dpa_dev_completion_t)thread->completion;
    doca_dpa_dev_completion_element_t element;

    while (doca_dpa_dev_get_completion(queue, &element)) {
        const uint32_t queue_id = doca_dpa_dev_get_completion_user_data(element);
        const int succeeded =
            doca_dpa_dev_get_completion_type(element) == DOCA_DPA_DEV_COMP_SEND;
        const uint32_t slot = queue_id % DMESH_MAX_CONNECTIONS;
        struct dmesh_reverse_flow_state *flow = &thread->flows[slot];

        doca_dpa_dev_completion_ack(queue, 1);
        if (queue_id != flow->line.queue_id || flow->failed) {
            thread->stale_completions++;
        } else if (!succeeded) {
            thread->failed_copies++;
            fail_flow(thread, flow, slot);
        } else {
            flow->completed_copies++;
            publish_completed(thread, flow, slot);
        }
    }
}

static void publish_totals(const struct dmesh_reverse_thread_state *thread)
{
    volatile struct dmesh_reverse_shared *shared = shared_of(thread);

    shared->copies = thread->copies;
    shared->batches = thread->batches;
    shared->passes = thread->passes;
    shared->activations = thread->activations;
    shared->stale_completions = thread->stale_completions;
    shared->failed_copies = thread->failed_copies;
    shared->cursor_reads = thread->cursor_reads;
    __dpa_thread_window_writeback();
}

__dpa_global__ void run_reverse(void)
{
    struct dmesh_reverse_thread_state *thread = (void *)doca_dpa_dev_thread_get_local_storage();
    const uint64_t start = __dpa_thread_time();
    uint64_t now;

    thread->activations++;
    do {
        const uint64_t taken_before = thread->head;
        uint64_t tail;

        now = __dpa_thread_time();
        __dpa_thread_window_read_inv();
        tail = shared_of(thread)->tail;
        while (thread->head != tail)
            take_entry(thread, now);
        if (thread->head != taken_before) {
            shared_of(thread)->head = thread->head; /* the worker may reuse the entries */
            __dpa_thread_window_writeback();
        }
        take_completions(thread);
        for (uint64_t waiting = thread->waiting; waiting != 0; waiting &= waiting - 1) {
            const uint32_t slot = (uint32_t)__builtin_ctzll(waiting);

            start_waiting(thread, &thread->flows[slot], slot, now);
        }
        thread->passes++;
    } while (now - start <= ACTIVATION_US);
    publish_totals(thread);
    /* The worker's entries raise no completion: run again at once. */
    doca_dpa_dev_thread_retrigger();
}
