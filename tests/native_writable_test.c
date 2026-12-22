/* The send memory: what a reservation needs, how a stream takes, reuses and
 * returns blocks, and how a sender that found no space learns of new space
 * (DMESH_EVENT_TX_READY). The tests move the state by hand, without flows. */
#include <pthread.h>
#include <stdio.h>

#include "src/core/dmesh_core.c"
#include "src/core/send_stream.c"
#include "support/memory_flows.c"

#define BLOCK_MESSAGE (300u * 1024u) /* one fills a block: a second does not fit */
#define MESSAGE_UNITS 38u            /* BLOCK_MESSAGE / SEND_UNIT_BYTES, rounded up */

static uint8_t *const memory = (uint8_t *)UINT64_C(0x10000000); /* never accessed */

/* A channel of which `count` connections have a QP. */
static struct dmesh_context *open_context(uint32_t count)
{
    struct dmesh_context *context = aligned_alloc(64, sizeof(*context));

    assert(context != NULL);
    memset(context, 0, sizeof(*context));
    context->channel.ctx = context;
    pthread_mutex_init(&context->wake_lock, NULL);
    send_pool_init(&context->pool, memory, wake_block_waiter, context);
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i) {
        struct dmesh_connection *connection = &context->connections[i];
        connection->context = context;
        connection->flow_id = i + 1;
        connection->event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        send_stream_init(&connection->stream);
        if (i < count) {
            connection->qp.eq = connection;
            connection->has_waiter = true;
            connection->state = CONNECTION_OPEN;
        }
    }
    return context;
}

static void close_context_of_test(struct dmesh_context *context)
{
    for (uint32_t i = 0; i < DMESH_MAX_FLOWS; ++i)
        close(context->connections[i].event_fd);
    free(context);
}

static bool is_woken(struct dmesh_connection *connection)
{
    uint64_t count;
    return read(connection->event_fd, &count, sizeof(count)) == sizeof(count);
}

/* The poller gets one event, TX_READY, or none. */
static bool takes_tx_ready(struct dmesh_connection *connection)
{
    dmesh_event_t events[4];
    int count = take_events(connection, events, 4);
    assert(count == 0 || (count == 1 && events[0].type == DMESH_EVENT_TX_READY &&
                          events[0].qp == &connection->qp && events[0]._rx_token == -1));
    return count == 1;
}

static uint32_t offset_of(const void *buffer)
{
    return (uint32_t)((const uint8_t *)buffer - memory);
}

/* Reserves, commits and submits a message; returns its number of units. */
static uint32_t write_message(struct dmesh_connection *connection, uint32_t bytes)
{
    struct send_unit unit;
    uint32_t units = 0;

    assert(dmesh_alloc(&connection->qp, bytes) != NULL);
    send_stream_commit(&connection->stream, bytes);
    while (send_stream_next_unit(&connection->stream, &unit)) {
        send_stream_unit_submitted(&connection->stream, &unit);
        ++units;
    }
    return units;
}

static bool finds_no_space(struct dmesh_connection *connection, uint32_t bytes)
{
    errno = 0;
    return dmesh_alloc(&connection->qp, bytes) == NULL && errno == EAGAIN;
}

/* The DPU copied everything up to `end`. */
static void acknowledge(struct dmesh_connection *connection, uint32_t units, uint64_t end)
{
    handle_event(connection,
                 &(struct dmesh_flow_event){.type = DMESH_FLOW_SENT, .sent = {units, end}});
}

/* ---- Units ---- */

/* A copy of more than 128 bytes has to start aligned and to be a multiple of
 * 128, so a unit ends aligned unless it is the last, and the message after that
 * starts at the next aligned byte. */
static void test_units(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;
    struct send_unit unit;
    uint8_t *buffer = dmesh_alloc(&connection->qp, 20000);

    assert(buffer == memory && !send_stream_next_unit(stream, &unit));
    send_stream_commit(stream, 20000);
    for (uint32_t offset = 0; offset < 16384; offset += SEND_UNIT_BYTES) {
        assert(send_stream_next_unit(stream, &unit));
        assert(unit.offset == offset && unit.bytes == SEND_UNIT_BYTES &&
               unit.end == offset + SEND_UNIT_BYTES);
        send_stream_unit_submitted(stream, &unit);
    }
    assert(send_stream_next_unit(stream, &unit) && unit.bytes == 20000 - 16384);
    assert(unit.end == 20096);

    /* A unit that is not submitted is the next one again. */
    struct send_unit again;
    assert(send_stream_next_unit(stream, &again) && again.offset == unit.offset &&
           again.bytes == unit.bytes);
    send_stream_unit_submitted(stream, &unit);
    assert(!send_stream_next_unit(stream, &unit));
    assert(offset_of(dmesh_alloc(&connection->qp, 100)) == 20096);

    /* The acknowledgement may come before the sender noted the submission. */
    acknowledge(connection, 3, 20096);
    assert(!send_stream_is_in_flight(stream));
    send_stream_commit(stream, 100);
    assert(send_stream_next_unit(stream, &unit) && unit.bytes == 100);
    acknowledge(connection, 1, unit.end);
    send_stream_unit_submitted(stream, &unit);
    assert(!send_stream_is_in_flight(stream) && stream->units_submitted == stream->units_freed);
    close_context_of_test(context);
}

/* Two messages committed before the first is submitted go out together, and the
 * second unit of an unaligned run is aligned. */
static void test_units_after_failed_submission(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;
    struct send_unit unit;

    assert(dmesh_alloc(&connection->qp, 100) == memory);
    send_stream_commit(stream, 100);
    assert(dmesh_alloc(&connection->qp, 9000) == memory + 100);
    send_stream_commit(stream, 9000);
    assert(send_stream_next_unit(stream, &unit) && unit.offset == 0 &&
           unit.bytes == SEND_UNIT_BYTES);
    send_stream_unit_submitted(stream, &unit);
    assert(send_stream_next_unit(stream, &unit) && unit.offset == SEND_UNIT_BYTES &&
           unit.bytes == 9100 - SEND_UNIT_BYTES);

    /* A close drops what was not submitted. */
    send_stream_discard(stream);
    assert(!send_stream_next_unit(stream, &unit) && send_stream_is_in_flight(stream));
    acknowledge(connection, 1, SEND_UNIT_BYTES);
    assert(!send_stream_is_in_flight(stream));
    close_context_of_test(context);
}

/* ---- Space ---- */

/* The stream has all blocks it may have. A new one needs its first one free. */
static void test_own_block(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;

    for (uint32_t i = 0; i < SEND_STREAM_BLOCKS; ++i)
        assert(write_message(connection, BLOCK_MESSAGE) == MESSAGE_UNITS);
    uint64_t written = stream->written;
    assert(finds_no_space(connection, BLOCK_MESSAGE));
    assert(connection->space_wait == SPACE_AWAITED && context->waiting_senders == 1);
    assert(context->block_waiters == 0 && stream->written == written);

    /* Copies within the first block do not free it. */
    acknowledge(connection, 1, SEND_UNIT_BYTES);
    assert(!takes_tx_ready(connection));
    acknowledge(connection, MESSAGE_UNITS, SEND_BLOCK_BYTES + SEND_UNIT_BYTES);
    assert(context->waiting_senders == 0);
    assert(takes_tx_ready(connection) && !takes_tx_ready(connection)); /* once */
    assert(connection->space_wait == SPACE_NOT_AWAITED);
    /* The drain is the poller's own: it needs no wake. */
    assert(!is_woken(connection));

    /* The first block serves again. */
    assert(offset_of(dmesh_alloc(&connection->qp, BLOCK_MESSAGE)) == 0);
    close_context_of_test(context);
}

/* Every unit in flight has room in the flow's ring, or its bytes get none. */
static void test_unit_limit(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;

    for (uint32_t i = 0; i < SEND_UNITS_IN_FLIGHT - 1; ++i)
        assert(write_message(connection, 10) == 1);
    assert(finds_no_space(connection, 2 * SEND_UNIT_BYTES)); /* needs two or three */
    assert(write_message(connection, 10) == 1);
    assert(connection->space_wait == SPACE_NOT_AWAITED); /* that one canceled the wait */
    uint64_t written = stream->written;
    assert(finds_no_space(connection, 1) && stream->written == written);
    assert(connection->space_wait == SPACE_AWAITED && context->block_waiters == 0);
    acknowledge(connection, 1, DMESH_FORWARD_ALIGNMENT);
    assert(takes_tx_ready(connection));
    assert(write_message(connection, 1) == 1);
    close_context_of_test(context);
}

/* What is freed after the reservation failed and before the sender waits ends
 * the wait at once. */
static void test_space_freed_before_the_wait(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_shortage shortage;

    for (uint32_t i = 0; i < SEND_UNITS_IN_FLIGHT; ++i)
        (void)write_message(connection, 1);
    assert(send_stream_reserve(&context->pool, &connection->stream, 1, &shortage) == NULL);
    acknowledge(connection, 1, DMESH_FORWARD_ALIGNMENT);
    wait_for_space(connection, &shortage);
    assert(is_woken(connection) && takes_tx_ready(connection));

    /* The same for a block that came back to the pool. */
    shortage = (struct send_shortage){.freed = UINT64_MAX, .is_pool_empty = true};
    wait_for_space(connection, &shortage);
    assert(is_woken(connection) && takes_tx_ready(connection));
    assert(context->waiting_senders == 0 && context->block_waiters == 0);
    close_context_of_test(context);
}

/* Takes every block that is free. */
static uint32_t empty_pool(struct dmesh_context *context, uint32_t *blocks)
{
    uint32_t count = 0;

    while ((blocks[count] = take_block(&context->pool)) != SEND_BLOCKS)
        ++count;
    assert(send_pool_is_empty(&context->pool));
    return count;
}

static void test_shared_pool(void)
{
    struct dmesh_context *context = open_context(3);
    struct dmesh_connection *first = &context->connections[0];
    struct dmesh_connection *second = &context->connections[1];
    struct dmesh_connection *third = &context->connections[2];
    uint32_t blocks[SEND_BLOCKS + 1];

    assert(empty_pool(context, blocks) == SEND_BLOCKS);
    assert(finds_no_space(first, 8) && finds_no_space(second, 8));
    assert(context->waiting_senders == 2 && context->block_waiters == 3);
    (void)is_woken(first); /* a waiter has every poller look for copied bytes */
    (void)is_woken(second);

    /* A block is for one sender. */
    return_block(&context->pool, blocks[5]);
    assert(first->space_wait == SPACE_FREED && is_woken(first));
    assert(second->space_wait == SPACE_AWAITED && !is_woken(second));
    assert(context->waiting_senders == 1);
    return_block(&context->pool, blocks[6]);
    assert(second->space_wait == SPACE_FREED && is_woken(second));
    assert(context->waiting_senders == 0 && context->block_waiters == 0);

    /* A sender that retries before it polls finds the space, and no event is
     * left over. */
    assert(offset_of(dmesh_alloc(&first->qp, 8)) == blocks[6] * SEND_BLOCK_BYTES);
    assert(!takes_tx_ready(first) && takes_tx_ready(second));

    /* A sender whose wait was canceled does not use up a block's wake. */
    assert(offset_of(dmesh_alloc(&second->qp, 8)) == blocks[5] * SEND_BLOCK_BYTES);
    assert(finds_no_space(third, 8));
    cancel_space_wait(third);
    assert(context->block_waiters == 0);
    atomic_fetch_or(&context->block_waiters, flow_bit(third->flow_id));
    return_block(&context->pool, blocks[7]);
    assert(third->space_wait == SPACE_NOT_AWAITED && context->block_waiters == 0);
    close_context_of_test(context);
}

/* A failed reservation leaves the stream as it was, also when the message did
 * not fit the rest of a block. The pool is empty, but the stream's own first
 * block can come free too, and ends the wait. */
static void test_empty_pool_and_own_block(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;
    uint32_t blocks[SEND_BLOCKS + 1];

    assert(write_message(connection, BLOCK_MESSAGE) == MESSAGE_UNITS);
    (void)empty_pool(context, blocks);
    uint64_t written = stream->written;
    assert(finds_no_space(connection, BLOCK_MESSAGE));
    assert(stream->written == written && stream->committed == written &&
           stream->submitted == written && stream->end_block == 1);
    assert(context->block_waiters == flow_bit(1));
    acknowledge(connection, MESSAGE_UNITS, written);
    assert(takes_tx_ready(connection) && context->block_waiters == 0);
    assert(dmesh_alloc(&connection->qp, BLOCK_MESSAGE) == memory);
    close_context_of_test(context);
}

/* A stream keeps one freed block and returns the others; at its end it returns
 * all. */
static void test_blocks_return(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    struct send_stream *stream = &connection->stream;
    uint32_t blocks[SEND_BLOCKS + 1];

    for (uint32_t i = 0; i < 4; ++i)
        (void)write_message(connection, BLOCK_MESSAGE);
    acknowledge(connection, 4 * MESSAGE_UNITS, stream->submitted);
    (void)write_message(connection, BLOCK_MESSAGE); /* starts over in the kept block */
    assert(stream->end_block - stream->first_block == 1 &&
           stream->spare_block == NO_SPARE_BLOCK);
    acknowledge(connection, MESSAGE_UNITS, stream->submitted);
    send_stream_return_blocks(&context->pool, stream);
    assert(empty_pool(context, blocks) == SEND_BLOCKS);
    close_context_of_test(context);
}

/* ---- Wakes ---- */

static void *return_a_block(void *context)
{
    return_block(&((struct dmesh_context *)context)->pool, 0);
    return NULL;
}

/* The wake that another thread's block is worth is not lost while the poller
 * drains. */
static void test_wake_from_other_thread(void)
{
    struct dmesh_context *context = open_context(1);
    struct dmesh_connection *connection = &context->connections[0];
    uint32_t blocks[SEND_BLOCKS + 1];
    pthread_t thread;

    (void)empty_pool(context, blocks);
    assert(finds_no_space(connection, 8));
    (void)is_woken(connection);
    connection->is_draining = true;
    assert(pthread_create(&thread, NULL, return_a_block, context) == 0);
    assert(pthread_join(thread, NULL) == 0);
    assert(is_woken(connection) && takes_tx_ready(connection));
    close_context_of_test(context);
}

int main(void)
{
    test_units();
    test_units_after_failed_submission();
    test_own_block();
    test_unit_limit();
    test_space_freed_before_the_wait();
    test_shared_pool();
    test_empty_pool_and_own_block();
    test_blocks_return();
    test_wake_from_other_thread();
    puts("native_writable_test: PASS");
    return 0;
}
