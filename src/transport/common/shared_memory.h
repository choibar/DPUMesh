#ifndef DMESH_SHARED_MEMORY_H
#define DMESH_SHARED_MEMORY_H

/*
 * The host memory a session shares with the DPU: its layout, and who writes
 * what. The host library, the Arm side and the DPA kernels all include this
 * file, so it uses nothing but fixed-width integers. Both ends are 64-bit
 * little-endian. A change here is a protocol change (DMESH_SESSION_VERSION).
 *
 *   per flow      forward ring   descriptors of the bytes to send
 *                 send memory    the bytes themselves (one region per session)
 *                 window         receive memory: descriptors, cursor, data
 *   per session   session page   every flow's ring tail and wake word
 */
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus /* apps/dmesh-router-cpp */
#define _Static_assert static_assert
#endif

/* Flows a session can have; flow ids are 1..DMESH_MAX_FLOWS. */
#define DMESH_MAX_FLOWS 32u

/*
 * Forward ring (host -> DPU). The host writes descriptors and then the tail; a
 * DPA thread copies what they name and advances the head once a copy landed.
 */
#define DMESH_FORWARD_RING_SIZE 1024u /* descriptors, a power of two */
#define DMESH_FORWARD_MAX_BYTES 8064u /* one descriptor's bytes: a DPA producer copy's limit */
#define DMESH_FORWARD_ALIGNMENT 128u  /* ... and its size granularity above 128 bytes */

struct dmesh_forward_control {
    volatile uint64_t producer_tail;   /* host: descriptors posted */
    volatile uint64_t consumer_head;   /* DPA: descriptors whose copy completed, in order */
    volatile uint64_t completed_bytes; /* DPA: the bytes of those */
    volatile uint32_t error;           /* DPA: set once, the flow is broken */
    uint8_t reserved[36];
} __attribute__((aligned(64)));

struct dmesh_forward_descriptor {
    uint32_t reserved0;
    uint64_t address; /* in the session's send memory */
    uint64_t bytes;
    uint8_t reserved1[44];
} __attribute__((packed, aligned(8)));

struct dmesh_forward_ring {
    struct dmesh_forward_control control;
    struct dmesh_forward_descriptor descriptors[DMESH_FORWARD_RING_SIZE];
};

_Static_assert(sizeof(struct dmesh_forward_control) == 64 &&
                   sizeof(struct dmesh_forward_descriptor) == 64,
               "the DPA maps the ring as an array of 64-byte entries");

/*
 * Window (DPU -> host). The reverse DPA thread copies a batch into the data
 * ring and, once the copy landed, stores the batch's descriptor, the sequence
 * last. The host reads batches in order and publishes how far it got; the
 * thread starts no copy that would overrun what the host has not read.
 */
#define DMESH_WINDOW_BYTES         (4u * 1024u * 1024u)
#define DMESH_WINDOW_BATCHES       128u  /* descriptor slots; batch s uses slot s % 128 */
#define DMESH_WINDOW_CURSOR_OFFSET 2048u /* struct dmesh_window_cursor */
#define DMESH_WINDOW_DATA_OFFSET   4096u /* the data ring, up to the window's end */
#define DMESH_WINDOW_DATA_BYTES    (DMESH_WINDOW_BYTES - DMESH_WINDOW_DATA_OFFSET)

struct dmesh_batch_descriptor {
    volatile uint64_t sequence; /* 1-based; 0 = empty slot */
    volatile uint32_t offset;   /* in the data ring */
    volatile uint32_t bytes;    /* 0 = end of stream */
};

#define DMESH_WINDOW_CURSOR_MAGIC 0xD3E5FC01D3E5FC01ull

struct dmesh_window_cursor {
    volatile uint64_t magic; /* until it is set, nothing counts as read */
    volatile uint64_t consumed_sequence;
    volatile uint64_t consumed_bytes;
    uint64_t reserved;
};

_Static_assert(sizeof(struct dmesh_batch_descriptor) == 16 &&
                   DMESH_WINDOW_BATCHES * 16u <= DMESH_WINDOW_CURSOR_OFFSET &&
                   DMESH_WINDOW_CURSOR_OFFSET + sizeof(struct dmesh_window_cursor) <=
                       DMESH_WINDOW_DATA_OFFSET,
               "descriptors, cursor and data do not overlap");

/*
 * Session page. It starts with the tail table: for each flow the low 32 bits
 * of its ring's producer_tail, so a DPA thread learns with one read of a cache
 * line which of sixteen rings have new descriptors. After it, one cache line
 * per flow holds the flow's wake word: the reverse DPA thread stores a new
 * value there after each batch, which completes the host's sync event wait.
 */
#define DMESH_SESSION_PAGE_BYTES        4096u
#define DMESH_TAILS_PER_LINE            16u
#define DMESH_TAIL_LINES                (DMESH_MAX_FLOWS / DMESH_TAILS_PER_LINE)
#define DMESH_WAKE_WORD_OFFSET(flow_id) (1024u + (uint32_t)(flow_id) * 64u)

_Static_assert(DMESH_MAX_FLOWS % DMESH_TAILS_PER_LINE == 0 &&
                   DMESH_WAKE_WORD_OFFSET(0) >= DMESH_TAIL_LINES * 64u &&
                   DMESH_WAKE_WORD_OFFSET(DMESH_MAX_FLOWS) + 64u <= DMESH_SESSION_PAGE_BYTES,
               "tails and wake words fit the session page");

#endif
