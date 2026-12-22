#include "forward.h"

#include <stdlib.h>
#include <string.h>

#include <doca_ctx.h>
#include <doca_mmap.h>

#include "dpa_runtime.h"

DOCA_LOG_REGISTER(FORWARD);

#define STOP_PROGRESS_LIMIT 100000

/* ------------------------------------------------------------------------
 * Flows
 * ------------------------------------------------------------------------ */

doca_error_t dmesh_forward_buf_array_create(struct doca_dpa *dpa, struct doca_mmap *mmap,
                                            size_t offset, size_t element_bytes, size_t count,
                                            struct doca_buf_arr **array, uint64_t *handle)
{
    DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_create(count, array)), "create DPA buffer array");
    DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_set_target_dpa(*array, dpa)),
             "set DPA buffer array target");
    DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_set_params(*array, mmap, element_bytes, offset)),
             "set DPA buffer array range");
    DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_start(*array)), "start DPA buffer array");
    DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_get_dpa_handle(*array, handle)),
             "get DPA buffer array handle");
    return DOCA_SUCCESS;
}

doca_error_t dmesh_forward_conn_init(struct dmesh_conn *conn)
{
    struct dmesh_worker *worker = conn->worker;
    struct dmesh_forward_conn *forward = &conn->forward;

    forward->segments = malloc(DMESH_RECEIVE_SEGMENTS * sizeof(*forward->segments));
    if (forward->segments == NULL)
        return DOCA_ERROR_NO_MEMORY;
    forward->staging = (uint8_t *)worker->forward_staging.base +
                       (size_t)conn->slot * DMESH_FORWARD_STAGING_BYTES;
    forward->generation = ++worker->last_generation;
    forward->is_open = true;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_forward_conn_destroy(struct dmesh_conn *conn)
{
    struct dmesh_forward_conn *forward = &conn->forward;

    if (forward->ring != NULL) {
        /* also stops the array */
        DOCA_TRY(DMESH_DPA_CALL(doca_buf_arr_destroy(forward->ring)),
                 "destroy the ring's DPA buffer array");
        forward->ring = NULL;
    }
    free(forward->segments);
    *forward = (struct dmesh_forward_conn){0};
    return DOCA_SUCCESS;
}

doca_error_t dmesh_forward_fill_source(struct dmesh_conn *conn,
                                       struct dmesh_forward_source *source)
{
    const struct dmesh_open_message *open = &conn->request->open;
    struct dmesh_worker *worker = conn->worker;
    uint32_t host_mmap, staging_mmap;
    uint64_t ring;

    DOCA_TRY(dmesh_forward_buf_array_create(
                 worker->dpa, conn->ring.mmap, open->ring_address - conn->ring.base,
                 sizeof(struct dmesh_forward_descriptor), DMESH_FORWARD_RING_SIZE + 1,
                 &conn->forward.ring, &ring),
             "map the forward ring for the DPA");
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(conn->send_memory.mmap, worker->device,
                                                         &host_mmap)),
             "get the send memory's DPA handle");
    DOCA_TRY(DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(worker->forward_staging.mmap,
                                                         worker->device, &staging_mmap)),
             "get the forward staging's DPA handle");
    *source = (struct dmesh_forward_source){
        .ring = ring,
        .host_mmap = host_mmap,
        .send_address = open->send_address,
        .send_bytes = open->send_bytes,
        .staging_mmap = staging_mmap,
        .staging_address = (uint64_t)(uintptr_t)conn->forward.staging,
        .staging_bytes = DMESH_FORWARD_STAGING_BYTES,
        .slot = conn->slot,
        .generation = conn->forward.generation,
    };
    return DOCA_SUCCESS;
}

/* A copy's message: the range it filled is the flow's next bytes. False when it
 * belongs to a flow that has left the slot. */
static bool take_copy(struct dmesh_worker *worker, const struct dmesh_copy_done *done)
{
    struct dmesh_conn *conn = &worker->conns[done->slot % DMESH_MAX_CONNECTIONS];
    struct dmesh_forward_conn *forward = &conn->forward;

    if (!forward->is_open || forward->generation != done->generation)
        return false;
    forward->received_copies++;
    worker->counters.received_copies++;
    worker->counters.received_bytes += done->bytes;
    if (forward->segment_count == DMESH_RECEIVE_SEGMENTS) {
        if (!atomic_exchange(&forward->failed, true))
            DOCA_LOG_ERR("Flow %u: %u copies wait for the reader; closing it",
                         conn->key.flow_id, DMESH_RECEIVE_SEGMENTS);
        return true;
    }
    forward
        ->segments[(forward->segment_head + forward->segment_count) % DMESH_RECEIVE_SEGMENTS] =
        (struct dmesh_receive_segment){.offset = done->offset, .bytes = done->bytes};
    forward->segment_count++;
    return true;
}

const uint8_t *dmesh_conn_forward_staging(const struct dmesh_worker *worker, uint32_t slot,
                                          size_t *bytes)
{
    *bytes = DMESH_FORWARD_STAGING_BYTES;
    return worker->conns[slot].forward.staging;
}

doca_error_t dmesh_conn_receive(struct dmesh_worker *worker, uint32_t slot, uint32_t *offset,
                                uint32_t *bytes)
{
    struct dmesh_forward_conn *forward = &worker->conns[slot].forward;

    /* One copy per descriptor, so counting copies finds the stream's end. */
    if (forward->segment_count == 0)
        return forward->host_ended && forward->received_copies >= forward->host_descriptors
                   ? DOCA_ERROR_SHUTDOWN
                   : DOCA_ERROR_EMPTY;
    *offset = forward->segments[forward->segment_head].offset;
    *bytes = forward->segments[forward->segment_head].bytes;
    forward->segment_head = (forward->segment_head + 1) % DMESH_RECEIVE_SEGMENTS;
    forward->segment_count--;
    return DOCA_SUCCESS;
}

void dmesh_conn_release(struct dmesh_worker *worker, uint32_t slot, uint32_t offset)
{
    volatile uint64_t *released = worker->conns[slot].forward.staging_released;

    if (released != NULL)
        __atomic_store_n(released, offset % DMESH_FORWARD_STAGING_BYTES, __ATOMIC_RELEASE);
}

/* ------------------------------------------------------------------------
 * Copy messages
 * ------------------------------------------------------------------------ */

/* A receive that will not be posted again. */
static void drop_receive(struct dmesh_copy_consumer *consumer, struct doca_task *task)
{
    if (!consumer->is_stopping)
        consumer->errors++;
    consumer->receives--;
    doca_task_free(task);
}

static void on_copy_message(struct doca_comch_consumer_task_post_recv *receive,
                            union doca_data task_data, union doca_data context_data)
{
    struct dmesh_copy_consumer *consumer = context_data.ptr;
    struct doca_task *task = doca_comch_consumer_task_post_recv_as_task(receive);
    struct dmesh_copy_done done;

    (void)task_data;
    consumer->received++;
    if (doca_comch_consumer_task_post_recv_get_imm_data_len(receive) != sizeof(done)) {
        consumer->errors++;
    } else {
        memcpy(&done, doca_comch_consumer_task_post_recv_get_imm_data(receive), sizeof(done));
        if (!take_copy(consumer->worker, &done))
            consumer->stale++;
    }
    if (consumer->is_stopping || doca_task_submit(task) != DOCA_SUCCESS)
        drop_receive(consumer, task);
}

static void on_receive_error(struct doca_comch_consumer_task_post_recv *receive,
                             union doca_data task_data, union doca_data context_data)
{
    (void)task_data;
    drop_receive(context_data.ptr, doca_comch_consumer_task_post_recv_as_task(receive));
}

doca_error_t dmesh_copy_channel_create(struct doca_dev *device, struct doca_dpa *dpa,
                                       unsigned consumers, struct dmesh_copy_channel *channel)
{
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_create(device, &channel->msgq)), "create MsgQ");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_set_max_num_consumers(channel->msgq, consumers)),
             "set MsgQ consumers");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_set_max_num_producers(channel->msgq, 1)),
             "set MsgQ producers");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_set_dpa_producer(channel->msgq, dpa)),
             "put the MsgQ producer on the DPA");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_start(channel->msgq)), "start MsgQ");
    channel->is_started = true;
    return DOCA_SUCCESS;
}

doca_error_t dmesh_copy_channel_add_producer(struct dmesh_copy_channel *channel,
                                             struct dmesh_dpa_thread *thread, uint64_t *handle)
{
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_producer_create(channel->msgq, &channel->producer)),
             "create MsgQ producer");

    struct doca_ctx *context = doca_comch_producer_as_ctx(channel->producer);

    DOCA_TRY(DMESH_DPA_CALL(doca_ctx_set_datapath_on_dpa(context, thread->dpa)),
             "put the producer's data path on the DPA");
    DOCA_TRY(
        doca_comch_producer_set_dev_max_num_send(channel->producer, DMESH_DPA_QUEUE_ENTRIES),
        "set producer queue size");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_producer_dpa_completion_attach(channel->producer,
                                                                      thread->completion)),
             "attach the producer's completion queue");
    DOCA_TRY(DMESH_DPA_CALL(doca_ctx_start(context)), "start MsgQ producer");
    DOCA_TRY(DMESH_DPA_CALL(doca_comch_producer_get_dpa_handle(channel->producer, handle)),
             "get MsgQ producer handle");
    return DOCA_SUCCESS;
}

static doca_error_t begin_stop(struct doca_ctx *context)
{
    enum doca_ctx_states state;

    DOCA_TRY(doca_ctx_get_state(context, &state), "get context state");
    if (state == DOCA_CTX_STATE_IDLE || state == DOCA_CTX_STATE_STOPPING)
        return DOCA_SUCCESS;
    const doca_error_t result = DMESH_DPA_CALL(doca_ctx_stop(context));
    return result == DOCA_ERROR_IN_PROGRESS ? DOCA_SUCCESS : result;
}

static doca_error_t stop_producer(struct doca_comch_producer *producer)
{
    struct doca_ctx *context = doca_comch_producer_as_ctx(producer);
    enum doca_ctx_states state;

    DOCA_TRY(begin_stop(context), "stop MsgQ producer");
    for (int i = 0; i < STOP_PROGRESS_LIMIT; ++i) {
        DOCA_TRY(doca_ctx_get_state(context, &state), "get context state");
        if (state == DOCA_CTX_STATE_IDLE)
            return DOCA_SUCCESS;
    }
    return DOCA_ERROR_TIME_OUT;
}

/* Stopping flushes the posted receives; the context is idle once they are freed. */
static doca_error_t stop_consumer(struct dmesh_copy_consumer *consumer)
{
    struct doca_ctx *context = doca_comch_consumer_as_ctx(consumer->consumer);
    enum doca_ctx_states state;

    DOCA_TRY(begin_stop(context), "stop MsgQ consumer");
    for (int i = 0; i < STOP_PROGRESS_LIMIT; ++i) {
        DOCA_TRY(doca_ctx_get_state(context, &state), "get context state");
        if (state == DOCA_CTX_STATE_IDLE)
            return DOCA_SUCCESS;
        (void)doca_pe_progress(consumer->engine);
    }
    return DOCA_ERROR_TIME_OUT;
}

doca_error_t dmesh_copy_channel_destroy(struct dmesh_copy_channel *channel)
{
    if (channel->producer != NULL) {
        DOCA_TRY(stop_producer(channel->producer), "stop MsgQ producer");
        DOCA_TRY(DMESH_DPA_CALL(doca_comch_producer_destroy(channel->producer)),
                 "destroy MsgQ producer");
        channel->producer = NULL;
    }
    if (channel->msgq != NULL) {
        if (channel->is_started)
            DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_stop(channel->msgq)), "stop MsgQ");
        channel->is_started = false;
        DOCA_TRY(DMESH_DPA_CALL(doca_comch_msgq_destroy(channel->msgq)), "destroy MsgQ");
        channel->msgq = NULL;
    }
    return DOCA_SUCCESS;
}

static doca_error_t create_engine(struct dmesh_copy_consumer *consumer)
{
    DOCA_TRY(doca_pe_create(&consumer->engine), "create progress engine");
    /* By default an armed engine progresses only contexts that had an event. */
    DOCA_TRY(doca_pe_set_event_mode(consumer->engine, DOCA_PE_EVENT_MODE_PROGRESS_ALL),
             "set progress engine event mode");
    return DOCA_SUCCESS;
}

doca_error_t dmesh_copy_consumer_create(struct dmesh_copy_consumer *consumer,
                                        struct dmesh_worker *worker,
                                        struct dmesh_copy_channel *channel, unsigned receives)
{
    *consumer = (struct dmesh_copy_consumer){.worker = worker};
    DOCA_TRY(create_engine(consumer), "create the consumer's progress engine");
    DOCA_TRY(
        DMESH_DPA_CALL(doca_comch_msgq_consumer_create(channel->msgq, &consumer->consumer)),
        "create MsgQ consumer");

    struct doca_ctx *context = doca_comch_consumer_as_ctx(consumer->consumer);

    DOCA_TRY(doca_comch_consumer_set_imm_data_len(consumer->consumer,
                                                  sizeof(struct dmesh_copy_done)),
             "set consumer message size");
    DOCA_TRY(doca_ctx_set_user_data(context, (union doca_data){.ptr = consumer}),
             "set consumer user data");
    DOCA_TRY(doca_pe_connect_ctx(consumer->engine, context), "connect consumer to its engine");
    DOCA_TRY(doca_comch_consumer_task_post_recv_set_conf(consumer->consumer, on_copy_message,
                                                         on_receive_error, receives),
             "configure consumer receives");
    DOCA_TRY(DMESH_DPA_CALL(doca_ctx_start(context)), "start MsgQ consumer");
    DOCA_TRY(doca_comch_consumer_get_id(consumer->consumer, &consumer->id), "get consumer id");
    for (unsigned i = 0; i < receives; ++i) {
        struct doca_comch_consumer_task_post_recv *receive;

        DOCA_TRY(
            doca_comch_consumer_task_post_recv_alloc_init(consumer->consumer, NULL, &receive),
            "allocate a receive");
        const doca_error_t result =
            doca_task_submit(doca_comch_consumer_task_post_recv_as_task(receive));
        if (result != DOCA_SUCCESS)
            doca_task_free(doca_comch_consumer_task_post_recv_as_task(receive));
        DOCA_TRY(result, "post a receive");
        consumer->receives++;
    }
    return dmesh_worker_add_engine(worker, consumer->engine);
}

doca_error_t dmesh_copy_consumer_destroy(struct dmesh_copy_consumer *consumer)
{
    /* The worker must neither arm nor progress an engine that goes away. */
    if (consumer->engine != NULL && !consumer->is_stopping)
        dmesh_worker_remove_engine(consumer->worker, consumer->engine);
    consumer->is_stopping = true;
    if (consumer->consumer != NULL) {
        DOCA_TRY(stop_consumer(consumer), "stop MsgQ consumer");
        DOCA_TRY(DMESH_DPA_CALL(doca_comch_consumer_destroy(consumer->consumer)),
                 "destroy MsgQ consumer");
        consumer->consumer = NULL;
    }
    if (consumer->engine != NULL)
        DOCA_TRY(doca_pe_destroy(consumer->engine), "destroy the consumer's progress engine");
    *consumer = (struct dmesh_copy_consumer){0};
    return DOCA_SUCCESS;
}
