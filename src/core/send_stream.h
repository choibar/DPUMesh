#ifndef DMESH_SEND_STREAM_H
#define DMESH_SEND_STREAM_H

/*
 * The channel's send memory. Connections share it in blocks, and the bytes of
 * one connection are a stream through the blocks it holds.
 *
 * A stream's cursors count its bytes from when it was last empty:
 *
 *   freed <= submitted <= committed <= written
 *
 * A message lies within one block; when the rest of a block is too short for
 * it, the cursors skip that rest. The connection's sender owns the stream. Only
 * `freed` and `units_freed` belong to the thread that takes the DPU's
 * acknowledgements.
 */
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "shared_memory.h"

#define SEND_BLOCK_BYTES   (512u * 1024u) /* the longest message */
#define SEND_BLOCKS        128u
#define SEND_MEMORY_BYTES  (SEND_BLOCKS * (size_t)SEND_BLOCK_BYTES)
#define SEND_STREAM_BLOCKS 8u /* a stream holds at a time */

/* A stream is submitted in units, each of which becomes one or two descriptors
 * of the flow's ring. A reservation is admitted only while all units it needs
 * stay within this limit, so a post never finds the ring full. */
#define SEND_UNIT_BYTES      8192u
#define SEND_UNITS_IN_FLIGHT (DMESH_FORWARD_RING_SIZE / 2 - 1)

struct send_pool {
    uint8_t *memory;
    /* A stack of the free blocks: number of changes << 32 | top block. The
     * count keeps a compare-and-swap from mistaking a block that was taken and
     * returned for one that stayed. SEND_BLOCKS ends the list. */
    _Atomic uint64_t free_blocks;
    uint32_t next_free[SEND_BLOCKS];
    /* Called after each block that comes back. */
    void (*on_block_returned)(void *owner);
    void *owner;
};

struct send_stream {
    uint64_t written;   /* where the next message goes */
    uint64_t committed; /* the end of the complete messages */
    uint64_t submitted;
    uint32_t units_submitted;
    uint32_t reserved_bytes; /* 0 = no open reservation */
    uint8_t *reserved;
    /* The stream's blocks [first_block, end_block) have memory: block b is block
     * blocks[b % SEND_STREAM_BLOCKS] of the pool, filled up to used_bytes[]. */
    uint64_t first_block;
    uint64_t end_block;
    uint32_t blocks[SEND_STREAM_BLOCKS];
    uint32_t used_bytes[SEND_STREAM_BLOCKS];
    /* A block that was freed and is kept, so that a steady stream does not go
     * back to the pool for each block. NO_SPARE_BLOCK = none. */
    uint32_t spare_block;

    /* On a cache line of their own: another thread writes them. */
    _Atomic uint64_t freed __attribute__((aligned(64)));
    _Atomic uint32_t units_freed;
} __attribute__((aligned(64)));

#define NO_SPARE_BLOCK UINT32_MAX

/* What a reservation that found no room waits for: that `freed` reaches a
 * cursor or, when it found the pool empty, that a block comes back. */
struct send_shortage {
    uint64_t freed; /* UINT64_MAX = nothing of its own will be freed */
    bool is_pool_empty;
};

/* The next bytes to submit. */
struct send_unit {
    uint32_t offset; /* in the send memory */
    uint32_t bytes;
    uint64_t end; /* where the stream continues after them */
};

void send_pool_init(struct send_pool *pool, uint8_t *memory,
                    void (*on_block_returned)(void *owner), void *owner);
bool send_pool_is_empty(const struct send_pool *pool);

/* Starts an empty stream without blocks. */
void send_stream_init(struct send_stream *stream);
/* Reserves room for a message of 1..SEND_BLOCK_BYTES bytes. Returns NULL and
 * changes nothing when there is none. */
uint8_t *send_stream_reserve(struct send_pool *pool, struct send_stream *stream, uint32_t bytes,
                             struct send_shortage *shortage);
/* Ends the reservation with a message of `bytes`, at most what it reserved. */
void send_stream_commit(struct send_stream *stream, uint32_t bytes);
/* Forgets the reservation and all committed bytes not yet submitted. */
void send_stream_discard(struct send_stream *stream);
/* Finds the next committed bytes to submit; false when there are none. */
bool send_stream_next_unit(const struct send_stream *stream, struct send_unit *unit);
void send_stream_unit_submitted(struct send_stream *stream, const struct send_unit *unit);
/* The DPU copied the oldest `units` units, the last of which ends at `end`. */
void send_stream_units_freed(struct send_stream *stream, uint32_t units, uint64_t end);
/* Whether the DPU still has submitted bytes to copy. */
bool send_stream_is_in_flight(const struct send_stream *stream);
/* Gives every block back. Nothing may be in flight. */
void send_stream_return_blocks(struct send_pool *pool, struct send_stream *stream);

#endif
