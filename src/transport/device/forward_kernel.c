/*
 * Host -> DPU: the kernels that copy what the host posted on its forward rings
 * into the flows' staging on the Arm side. One thread serves every flow of one
 * pod (dpu/dpa_abi.h).
 *
 * A copy is one producer DMA whose immediate (struct dmesh_copy_done) reaches
 * the flow's worker after the bytes. Every copy asks for a completion: the host
 * may reuse a descriptor and its bytes only after the completion, which is when
 * the ring's consumer_head moves past it.
 */
#include "doca_dpa_dev.h"
#include "doca_dpa_dev_buf.h"
#include "doca_dpa_dev_comch_msgq.h"
#include "dpaintrin.h"

#include "dpa_abi.h"

/* An activation is bounded: the SDK's watchdog kills a kernel that never
 * returns. A host that posts a descriptor raises no completion, so a kernel
 * asks to run again at once instead of waiting for an event. */
#define ACTIVATION_US 20000u

#define NO_ROOM UINT32_MAX

/* Starts a thread: nothing else completes on one that has not run yet. */
__dpa_rpc__ uint64_t start_thread_rpc(doca_dpa_dev_notification_completion_t starter)
{
    doca_dpa_dev_thread_notify(starter);
    return 0;
}

/* Entry `index` of a ring's buf array. Callers that touch several rings resolve
 * it on every access: a pointer kept across another mmap's costs about twice as
 * much per read. */
static void *ring_entry(const struct dmesh_forward_source *source, uint32_t index)
{
    return (void *)doca_dpa_dev_buf_get_external_ptr(
        doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)source->ring, index));
}

static struct dmesh_forward_control *ring_control(const struct dmesh_forward_source *source)
{
    return ring_entry(source, 0);
}

static const volatile struct dmesh_forward_descriptor *ring_descriptor(
    const struct dmesh_forward_source *source, uint64_t number)
{
    return ring_entry(source, (uint32_t)(number % DMESH_FORWARD_RING_SIZE) + 1);
}

/* The descriptor names bytes of the host's send memory that one copy can take. */
static int descriptor_valid(const struct dmesh_forward_source *source, uint64_t address,
                            uint64_t bytes)
{
    return bytes != 0 && bytes <= DMESH_FORWARD_MAX_BYTES && address >= source->send_address &&
           address - source->send_address <= source->send_bytes &&
           bytes <= source->send_bytes - (address - source->send_address);
}

/* Where a copy goes in the flow's staging ring, whose reader gave back
 * everything up to `released`: at `offset`, or at the start when the end is too
 * short for it. One byte always stays free, so that equal positions only ever
 * mean an empty ring. */
static uint32_t staging_place(const struct dmesh_forward_source *source, uint32_t offset,
                              uint32_t released, uint32_t bytes)
{
    const uint32_t size = (uint32_t)source->staging_bytes;
    const uint32_t unread = (offset + size - released) % size;
    const uint32_t skipped = bytes > size - offset ? size - offset : 0;

    if (size - unread <= skipped + bytes)
        return NO_ROOM;
    return skipped != 0 ? 0 : offset;
}

/* FLUSH submits the copy at once; leaving out OPTIMIZE_REPORTS asks for its
 * completion. */
static void submit_copy(uint64_t producer, uint32_t consumer,
                        const struct dmesh_forward_source *source, uint16_t ring,
                        uint64_t address, uint32_t offset, uint32_t bytes)
{
    struct dmesh_copy_done done = {
        .slot = (uint16_t)source->slot,
        .ring = ring,
        .generation = source->generation,
        .offset = offset,
        .bytes = bytes,
    };

    doca_dpa_dev_comch_producer_dma_copy(
        (doca_dpa_dev_comch_producer_t)producer, consumer,
        (doca_dpa_dev_mmap_t)source->staging_mmap, source->staging_address + offset,
        (doca_dpa_dev_mmap_t)source->host_mmap, address, bytes, (uint8_t *)&done, sizeof(done),
        DOCA_DPA_DEV_SUBMIT_FLAG_FLUSH);
}

/* Takes one completion: 1 for a copy that succeeded, -1 for one that failed, 0
 * when there is none. Each one taken asks for the next notification, which is
 * what re-arms the queue. */
static int take_completion(uint64_t queue)
{
    doca_dpa_dev_completion_element_t element;
    int succeeded;

    if (!doca_dpa_dev_get_completion((doca_dpa_dev_completion_t)queue, &element))
        return 0;
    succeeded = doca_dpa_dev_get_completion_type(element) == DOCA_DPA_DEV_COMP_SEND;
    doca_dpa_dev_completion_ack((doca_dpa_dev_completion_t)queue, 1);
    doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)queue);
    return succeeded ? 1 : -1;
}

static uint32_t next_offset(const struct dmesh_forward_source *source, uint32_t offset,
                            uint32_t bytes)
{
    return offset + bytes == source->staging_bytes ? 0 : offset + bytes;
}

static void *pod_shared(const struct dmesh_pod_thread_state *pod, uint64_t offset)
{
    return (void *)doca_dpa_dev_mmap_get_external_ptr((doca_dpa_dev_mmap_t)pod->shared_mmap,
                                                      pod->shared_address + offset);
}

/* Copies part of the thread's status to the Arm's copy of it. */
static void publish_status(const struct dmesh_pod_thread_state *pod, uint64_t offset,
                           uint32_t bytes)
{
    volatile uint64_t *to = pod_shared(pod, offsetof(struct dmesh_pod_shared, status) + offset);
    const uint64_t *from = (const uint64_t *)((const char *)&pod->status + offset);

    for (uint32_t i = 0; i < bytes / sizeof(uint64_t); ++i)
        to[i] = from[i];
    __dpa_thread_window_writeback();
}

static void publish_header(const struct dmesh_pod_thread_state *pod)
{
    publish_status(pod, 0, offsetof(struct dmesh_pod_status, rings));
}

static void publish_ring(const struct dmesh_pod_thread_state *pod, uint32_t ring)
{
    publish_status(pod, offsetof(struct dmesh_pod_status, rings[ring]),
                   sizeof(struct dmesh_pod_ring_status));
}

static uint32_t read_staging_released(const struct dmesh_pod_thread_state *pod, uint32_t ring)
{
    const volatile uint64_t *released =
        pod_shared(pod, offsetof(struct dmesh_pod_shared, staging_released[ring]));

    return (uint32_t)*released;
}

static void fail_ring(struct dmesh_pod_thread_state *pod, uint32_t ring,
                      enum dmesh_forward_error error)
{
    pod->status.rings[ring].error = error;
    pod->status.rings[ring].phase = DMESH_RING_FAILED;
    pod->status.open_rings &= ~(1ull << ring);
    ring_control(&pod->rings[ring].source)->error = error;
    publish_ring(pod, ring);
}

/* Completions arrive in submission order: each one is the FIFO's head. */
static void take_completions(struct dmesh_pod_thread_state *pod)
{
    int completion;

    while ((completion = take_completion(pod->completion)) != 0) {
        struct dmesh_pod_ring_status *status;
        uint32_t ring, bytes;

        if (pod->status.fifo_head == pod->status.fifo_tail) {
            pod->status.stray_completions++;
            continue;
        }
        ring = pod->fifo[pod->status.fifo_head % DMESH_DPA_MAX_INFLIGHT].ring;
        bytes = pod->fifo[pod->status.fifo_head % DMESH_DPA_MAX_INFLIGHT].bytes;
        pod->status.fifo_head++;
        status = &pod->status.rings[ring];
        status->inflight--;
        if (completion < 0) {
            pod->status.failed_copies++;
            status->failed_copies++;
        }
        if (status->phase != DMESH_RING_ACTIVE)
            continue;
        if (completion < 0) {
            fail_ring(pod, ring, DMESH_FORWARD_ERROR_COPY);
        } else {
            struct dmesh_forward_control *control = ring_control(&pod->rings[ring].source);

            status->completed++;
            status->completed_bytes += bytes;
            control->completed_bytes = status->completed_bytes;
            control->consumer_head = status->completed;
            __dpa_thread_window_writeback();
        }
    }
}

static void take_commands(struct dmesh_pod_thread_state *pod)
{
    pod->status.commands_seen = pod->command_count;
    for (uint32_t ring = 0; ring < DMESH_POD_RINGS; ++ring) {
        struct dmesh_pod_ring_status *status = &pod->status.rings[ring];
        const uint64_t command = pod->rings[ring].command;

        if (command == DMESH_RING_OPEN && status->phase == DMESH_RING_IDLE) {
            status->phase = DMESH_RING_ACTIVE;
            pod->staging_released[ring] = 0;
            pod->status.open_rings |= 1ull << ring;
        } else if (command == DMESH_RING_CLOSE && status->phase != DMESH_RING_CLOSED) {
            pod->status.open_rings &= ~(1ull << ring);
            pod->status.closing_rings |= 1ull << ring;
        }
    }
}

static void finish_closing_rings(struct dmesh_pod_thread_state *pod)
{
    for (uint64_t closing = pod->status.closing_rings; closing != 0; closing &= closing - 1) {
        const uint32_t ring = (uint32_t)__builtin_ctzll(closing);

        if (pod->status.rings[ring].inflight != 0)
            continue;
        pod->status.rings[ring].phase = DMESH_RING_CLOSED;
        pod->status.closing_rings &= ~(1ull << ring);
        publish_ring(pod, ring);
    }
}

/* Copies up to DMESH_POD_TURN descriptors of a ring, up to `tail`. A ring that
 * cannot go on (staging full, no receive posted by its worker, bad descriptor)
 * leaves the others running. Returns 0 when the FIFO is full, which ends the
 * pass. */
static int serve_ring(struct dmesh_pod_thread_state *pod, uint32_t ring, uint64_t tail,
                      uint64_t now)
{
    const struct dmesh_forward_source *source = &pod->rings[ring].source;
    const uint32_t consumer = (uint32_t)pod->rings[ring].consumer;
    struct dmesh_pod_ring_status *status = &pod->status.rings[ring];

    if (tail - status->completed > DMESH_FORWARD_RING_SIZE) {
        fail_ring(pod, ring, DMESH_FORWARD_ERROR_TAIL);
        return 1;
    }
    for (uint32_t turn = 0; turn < DMESH_POD_TURN && status->submitted != tail; ++turn) {
        const volatile struct dmesh_forward_descriptor *descriptor;
        const uint64_t last = pod->status.fifo_tail;
        uint64_t address, bytes;
        uint32_t offset;

        if (last - pod->status.fifo_head >= DMESH_DPA_MAX_INFLIGHT) {
            pod->status.fifo_full++;
            return 0;
        }
        descriptor = ring_descriptor(source, status->submitted);
        address = descriptor->address;
        bytes = descriptor->bytes;
        if (!descriptor_valid(source, address, bytes)) {
            fail_ring(pod, ring, DMESH_FORWARD_ERROR_DESCRIPTOR);
            return 1;
        }
        offset = staging_place(source, (uint32_t)status->staging_offset,
                               (uint32_t)pod->staging_released[ring], (uint32_t)bytes);
        if (offset == NO_ROOM) {
            pod->staging_released[ring] = read_staging_released(pod, ring);
            offset = staging_place(source, (uint32_t)status->staging_offset,
                                   (uint32_t)pod->staging_released[ring], (uint32_t)bytes);
            if (offset == NO_ROOM)
                return 1;
        }
        if (doca_dpa_dev_comch_producer_is_consumer_empty(
                (doca_dpa_dev_comch_producer_t)pod->producer, consumer)) {
            pod->status.credit_waits++;
            return 1;
        }
        submit_copy(pod->producer, consumer, source, (uint16_t)ring, address, offset,
                    (uint32_t)bytes);
        pod->fifo[last % DMESH_DPA_MAX_INFLIGHT].ring = ring;
        pod->fifo[last % DMESH_DPA_MAX_INFLIGHT].bytes = (uint32_t)bytes;
        pod->fifo[last % DMESH_DPA_MAX_INFLIGHT].submitted_us = now;
        pod->status.fifo_tail++;
        pod->status.copies++;
        status->inflight++;
        status->submitted++;
        status->staging_offset = next_offset(source, offset, (uint32_t)bytes);
    }
    return 1;
}

/* Reads the tail table once and visits the open rings whose tail moved. */
static void serve_rings(struct dmesh_pod_thread_state *pod, uint64_t now)
{
    const uint64_t line_mask = (1ull << DMESH_TAILS_PER_LINE) - 1;
    uint32_t tails[DMESH_POD_RINGS];
    const uint32_t first = (uint32_t)pod->status.next_ring;

    __dpa_thread_window_read_inv();
    for (uint32_t line = 0; line < DMESH_TAIL_LINES; ++line) {
        const volatile uint32_t *table;

        if (((pod->status.open_rings >> (line * DMESH_TAILS_PER_LINE)) & line_mask) == 0)
            continue;
        table = (void *)doca_dpa_dev_buf_get_external_ptr(
            doca_dpa_dev_buf_array_get_buf((doca_dpa_dev_buf_arr_t)pod->tails, line));
        for (uint32_t i = 0; i < DMESH_TAILS_PER_LINE; ++i)
            tails[line * DMESH_TAILS_PER_LINE + i] = table[i];
        pod->status.tail_reads++;
    }

    /* The next pass starts after the last ring served, or at the ring the full
     * FIFO stopped, so that every ring with work gets its turn. */
    for (uint32_t i = 0; i < DMESH_POD_RINGS; ++i) {
        const uint32_t ring = (first + i) % DMESH_POD_RINGS;
        const uint64_t submitted = pod->status.rings[ring].submitted;
        uint32_t posted;

        if (!(pod->status.open_rings & (1ull << ring)))
            continue;
        /* The table holds the low 32 bits of the tail. A ring is never more
         * than its size ahead, so the difference is exact. */
        posted = tails[ring] - (uint32_t)submitted;
        if (posted == 0)
            continue;
        if (posted > DMESH_FORWARD_RING_SIZE) {
            fail_ring(pod, ring, DMESH_FORWARD_ERROR_TAIL);
            continue;
        }
        pod->status.visits++;
        if (!serve_ring(pod, ring, submitted + posted, now)) {
            pod->status.next_ring = ring;
            return;
        }
        pod->status.next_ring = (ring + 1) % DMESH_POD_RINGS;
    }
}

__dpa_global__ void run_forward(void)
{
    struct dmesh_pod_thread_state *pod = (void *)doca_dpa_dev_thread_get_local_storage();
    const uint64_t start = __dpa_thread_time();
    uint64_t now;

    doca_dpa_dev_completion_request_notification((doca_dpa_dev_completion_t)pod->completion);
    while ((now = __dpa_thread_time()) - start <= ACTIVATION_US) {
        take_completions(pod);
        if (pod->stop) {
            if (pod->status.fifo_head == pod->status.fifo_tail) {
                pod->status.stopped = 1;
                publish_header(pod);
                doca_dpa_dev_thread_finish();
                return;
            }
            continue;
        }
        if (pod->command_count != pod->status.commands_seen)
            take_commands(pod);
        if (pod->status.closing_rings != 0)
            finish_closing_rings(pod);
        if (pod->status.open_rings != 0)
            serve_rings(pod, now);
        pod->status.passes++;
        pod->status.oldest_copy_us =
            pod->status.fifo_head == pod->status.fifo_tail
                ? 0
                : now - pod->fifo[pod->status.fifo_head % DMESH_DPA_MAX_INFLIGHT].submitted_us;
    }
    publish_header(pod);
    doca_dpa_dev_thread_retrigger();
}
