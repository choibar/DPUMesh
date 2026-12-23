#include "send_stream.h"

#define BLOCK_OF(cursor)    ((cursor) / SEND_BLOCK_BYTES)
#define END_OF_BLOCK(block) (((block) + 1) * SEND_BLOCK_BYTES)
#define BLOCK_SLOT(block)   ((block) % SEND_STREAM_BLOCKS)
#define ALIGNMENT_MASK      ((uint64_t)DMESH_FORWARD_ALIGNMENT - 1)
#define SMALLEST_FULL_UNIT  (SEND_UNIT_BYTES - (DMESH_FORWARD_ALIGNMENT - 1))

/* ---- The pool ---- */

void send_pool_init(struct send_pool *pool, uint8_t *memory,
                    void (*on_block_returned)(void *owner), void *owner)
{
    pool->memory = memory;
    pool->on_block_returned = on_block_returned;
    pool->owner = owner;
    for (uint32_t block = 0; block < SEND_BLOCKS; ++block)
        pool->next_free[block] = block + 1;
    atomic_store(&pool->free_blocks, 0);
}

bool send_pool_is_empty(const struct send_pool *pool)
{
    return (uint32_t)atomic_load(&pool->free_blocks) == SEND_BLOCKS;
}

/* Returns SEND_BLOCKS when no block is free. */
static uint32_t take_block(struct send_pool *pool)
{
    uint64_t old = atomic_load_explicit(&pool->free_blocks, memory_order_acquire);
    uint32_t block;

    do {
        block = (uint32_t)old;
        if (block == SEND_BLOCKS)
            break;
    } while (!atomic_compare_exchange_weak_explicit(
        &pool->free_blocks, &old, ((old >> 32) + 1) << 32 | pool->next_free[block],
        memory_order_acquire, memory_order_acquire));
    return block;
}

/* Sequentially consistent, as is the flag of a sender that waits for a block:
 * either on_block_returned sees the flag, or the sender, which looks again after
 * setting it, sees the block. */
static void return_block(struct send_pool *pool, uint32_t block)
{
    uint64_t old = atomic_load_explicit(&pool->free_blocks, memory_order_relaxed);

    do
        pool->next_free[block] = (uint32_t)old;
    while (!atomic_compare_exchange_weak_explicit(&pool->free_blocks, &old,
                                                  ((old >> 32) + 1) << 32 | block,
                                                  memory_order_seq_cst, memory_order_relaxed));
    pool->on_block_returned(pool->owner);
}

/* ---- Blocks of a stream ---- */

void send_stream_init(struct send_stream *stream)
{
    *stream = (struct send_stream){.spare_block = NO_SPARE_BLOCK};
}

static void recycle_first_block(struct send_pool *pool, struct send_stream *stream)
{
    uint32_t block = stream->blocks[BLOCK_SLOT(stream->first_block++)];

    if (stream->spare_block == NO_SPARE_BLOCK)
        stream->spare_block = block;
    else
        return_block(pool, block);
}

static void recycle_freed_blocks(struct send_pool *pool, struct send_stream *stream)
{
    uint64_t freed = atomic_load_explicit(&stream->freed, memory_order_acquire);

    while (stream->first_block < BLOCK_OF(freed))
        recycle_first_block(pool, stream);
    /* An empty stream starts over in one block. Nothing is in flight, so no
     * other thread writes `freed`. */
    if (freed == stream->written) {
        if (stream->first_block < stream->end_block)
            recycle_first_block(pool, stream);
        stream->written = stream->committed = stream->submitted = 0;
        atomic_store_explicit(&stream->freed, 0, memory_order_relaxed);
        stream->first_block = stream->end_block = 0;
    }
}

/* Puts memory behind block end_block. */
static bool add_block(struct send_pool *pool, struct send_stream *stream,
                      struct send_shortage *shortage)
{
    uint64_t live_blocks = stream->end_block - stream->first_block;
    uint32_t block = SEND_BLOCKS;

    if (live_blocks < SEND_STREAM_BLOCKS) {
        block = stream->spare_block;
        stream->spare_block = NO_SPARE_BLOCK;
        if (block == NO_SPARE_BLOCK)
            block = take_block(pool);
    }
    if (block == SEND_BLOCKS) {
        /* Its own first block may come free sooner than one of the pool. */
        uint64_t first_end = END_OF_BLOCK(stream->first_block);
        shortage->is_pool_empty = live_blocks < SEND_STREAM_BLOCKS;
        shortage->freed = live_blocks == 0              ? UINT64_MAX
                          : first_end < stream->written ? first_end
                                                        : stream->written;
        return false;
    }
    stream->blocks[BLOCK_SLOT(stream->end_block)] = block;
    stream->used_bytes[BLOCK_SLOT(stream->end_block)] = 0;
    ++stream->end_block;
    return true;
}

void send_stream_return_blocks(struct send_pool *pool, struct send_stream *stream)
{
    while (stream->first_block < stream->end_block)
        return_block(pool, stream->blocks[BLOCK_SLOT(stream->first_block++)]);
    if (stream->spare_block != NO_SPARE_BLOCK)
        return_block(pool, stream->spare_block);
    send_stream_init(stream);
}

/* ---- Writing ---- */

/* Where a message goes: at the write cursor, or if it does not fit the rest of
 * that block, at the start of the next. */
static uint64_t start_of_message(const struct send_stream *stream, uint32_t bytes)
{
    uint64_t block_end = END_OF_BLOCK(BLOCK_OF(stream->written));

    return stream->written + bytes <= block_end ? stream->written : block_end;
}

/* Whether the units for all bytes up to and including a new message stay within
 * the limit. Only the first unit of a message can start unaligned and so be
 * shorter than a full one. A skipped block end can cost one more unit. */
static bool has_room_for_units(const struct send_stream *stream, uint32_t bytes)
{
    uint32_t in_flight = stream->units_submitted -
                         atomic_load_explicit(&stream->units_freed, memory_order_acquire);
    uint64_t to_submit = stream->written - stream->submitted + bytes;
    uint64_t units = (to_submit + SMALLEST_FULL_UNIT - 1) / SMALLEST_FULL_UNIT +
                     (start_of_message(stream, bytes) != stream->written);

    return in_flight + units <= SEND_UNITS_IN_FLIGHT;
}

uint8_t *send_stream_reserve(struct send_pool *pool, struct send_stream *stream, uint32_t bytes,
                             struct send_shortage *shortage)
{
    /* Read before the check: what is freed after it then ends the wait. */
    uint64_t freed = atomic_load_explicit(&stream->freed, memory_order_acquire);
    if (!has_room_for_units(stream, bytes)) {
        *shortage = (struct send_shortage){.freed = freed + 1};
        return NULL;
    }
    uint64_t start = start_of_message(stream, bytes);
    if (BLOCK_OF(start) >= stream->end_block) {
        recycle_freed_blocks(pool, stream); /* may start the stream over */
        start = start_of_message(stream, bytes);
        if (BLOCK_OF(start) >= stream->end_block && !add_block(pool, stream, shortage))
            return NULL;
    }
    stream->written = start;
    stream->reserved_bytes = bytes;
    stream->reserved = pool->memory +
                       (size_t)stream->blocks[BLOCK_SLOT(BLOCK_OF(start))] * SEND_BLOCK_BYTES +
                       start % SEND_BLOCK_BYTES;
    return stream->reserved;
}

/* Ends the messages at `end`, which is in the block of `last_byte`. */
static void set_end(struct send_stream *stream, uint64_t last_byte, uint64_t end)
{
    uint64_t block = BLOCK_OF(last_byte);

    stream->written = stream->committed = end;
    stream->used_bytes[BLOCK_SLOT(block)] = (uint32_t)(end - block * SEND_BLOCK_BYTES);
}

void send_stream_commit(struct send_stream *stream, uint32_t bytes)
{
    set_end(stream, stream->written, stream->written + bytes);
    stream->reserved_bytes = 0;
}

void send_stream_discard(struct send_stream *stream)
{
    set_end(stream, stream->submitted, stream->submitted);
    stream->reserved_bytes = 0;
}

/* ---- Submitting ---- */

bool send_stream_next_unit(const struct send_stream *stream, struct send_unit *unit)
{
    uint64_t start = stream->submitted;

    if (start == stream->committed)
        return false;
    uint64_t block = BLOCK_OF(start);
    uint32_t offset = (uint32_t)(start % SEND_BLOCK_BYTES);
    if (offset == stream->used_bytes[BLOCK_SLOT(block)]) { /* skip the rest of the block */
        start = END_OF_BLOCK(block);
        offset = 0;
        ++block;
    }
    uint64_t end = block * SEND_BLOCK_BYTES + stream->used_bytes[BLOCK_SLOT(block)];
    if (end > stream->committed)
        end = stream->committed;
    /* A unit that starts unaligned ends aligned, so what follows is aligned. */
    uint32_t longest = SEND_UNIT_BYTES - (offset & (uint32_t)ALIGNMENT_MASK);
    if (end - start > longest)
        end = start + longest;
    unit->offset = stream->blocks[BLOCK_SLOT(block)] * SEND_BLOCK_BYTES + offset;
    unit->bytes = (uint32_t)(end - start);
    /* The last unit skips to the next aligned byte, where the next message
     * then starts: a copy of more than one alignment unit has to be aligned. */
    if (end == stream->committed && end == stream->written)
        end = (end + ALIGNMENT_MASK) & ~ALIGNMENT_MASK;
    unit->end = end;
    return true;
}

void send_stream_unit_submitted(struct send_stream *stream, const struct send_unit *unit)
{
    stream->submitted = unit->end;
    ++stream->units_submitted;
    if (unit->end >= stream->committed)
        set_end(stream, unit->end - 1, unit->end);
}

/* units_freed first: a sender that sees `freed` move then also sees its units.
 * `freed` is sequentially consistent, as is the sender's flag that it waits for
 * space: either the caller, which reads the flag next, sees it, or the sender,
 * which looks again after setting it, sees `freed`. */
void send_stream_units_freed(struct send_stream *stream, uint32_t units, uint64_t end)
{
    uint32_t freed = atomic_load_explicit(&stream->units_freed, memory_order_relaxed);

    atomic_store_explicit(&stream->units_freed, freed + units, memory_order_release);
    atomic_store_explicit(&stream->freed, end, memory_order_seq_cst);
}

bool send_stream_is_in_flight(const struct send_stream *stream)
{
    return atomic_load_explicit(&stream->freed, memory_order_acquire) != stream->submitted;
}
