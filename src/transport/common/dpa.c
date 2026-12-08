#include "dpa.h"

#include <stddef.h>
#include <doca_error.h>
#include <doca_log.h>
#include <doca_comch_consumer.h>
#include <doca_comch_producer.h>
#include <doca_comch_msgq.h>
#include <doca_buf.h>
#include <doca_buf_array.h>
#include <doca_mmap.h>

#include "object.h"
#include "dpa_common.h"
#include "dpa_bench.h"
#include "ring.h"
#include "dma.h"
#include <arpa/inet.h>
#include <time.h>
#include <stdlib.h>

DOCA_LOG_REGISTER(DPA);

_Static_assert(DMESH_DPA_MAX_INFLIGHT <= CC_DPA_MAX_MSG_NUM,
               "DPA inflight window must fit the producer SQ and CQ");
_Static_assert(sizeof(struct dpa_thread_ctx) == 112, "native DPA TLS layout");
_Static_assert(offsetof(struct dpa_bench_state, dma) == 0, "shared cleanup prefix");

/* Kernel function declaration */
extern doca_dpa_func_t run_dma_manager;
extern doca_dpa_func_t run_dpa_benchmark;
extern doca_dpa_func_t thread_init_rpc;

extern struct doca_dpa_app *DPU_mesh_dpa_app;

#define TEST_DPA_MEMORY

/*
 * Callback invoked once a message is received from DPA successfully
 *
 * @recv_task [in]: The receive task
 * @task_user_data [in]: User data that was previously provided with the task
 * @ctx_user_data [in]: User data that was previously set for the consumer context
 */
static void dmesh_doca_dpa_msgq_recv_cb(struct doca_comch_consumer_task_post_recv *recv_task,
				       union doca_data task_user_data,
				       union doca_data ctx_user_data)
{
	(void)task_user_data;

    struct dmesh_doca_dpa_comch *comch = ctx_user_data.ptr;
    struct doca_task *task = doca_comch_consumer_task_post_recv_as_task(recv_task);
    const struct comch_dma_comp_msg *msg = (const void *)doca_comch_consumer_task_post_recv_get_imm_data(recv_task);
    uint32_t len = doca_comch_consumer_task_post_recv_get_imm_data_len(recv_task);
    if (comch->raw_received != NULL) {
        if (msg != NULL)
            comch->raw_received(comch->owner, msg, len);
    } else if (msg == NULL || len != sizeof(*msg) || msg->type != COMCH_MSG_TYPE_DMA_COMPLETED ||
        comch->dma_completed == UINT64_MAX) {
        comch->completion_error = true;
    } else {
        ++comch->dma_completed;
        if (comch->received) comch->received(comch->owner, msg->pos, msg->length, msg->count);
    }
    if (comch->stopping) {
        doca_task_free(task);
        return;
    }
    doca_error_t result = doca_task_submit(task);
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("DPA MsgQ receive callback failed: Failed to resubmit receive task - %s",
                     doca_error_get_name(result));
        doca_task_free(task);
    }
}

/*
 * Callback invoked once consumer encounters a receive error
 *
 * @recv_task [in]: The receive task
 * @task_user_data [in]: User data that was previously provided with the task
 * @ctx_user_data [in]: User data that was previously set for the consumer context
 */
static void dmesh_doca_dpa_msgq_recv_error_cb(struct doca_comch_consumer_task_post_recv *recv_task,
					     union doca_data task_user_data,
					     union doca_data ctx_user_data)
{
	(void)task_user_data;
    struct dmesh_doca_dpa_comch *comch = ctx_user_data.ptr;
    if (comch != NULL && !comch->stopping) comch->completion_error = true;

	struct doca_task *task = doca_comch_consumer_task_post_recv_as_task(recv_task);

	doca_task_free(task);
}
/*
 * Callback invoked once a message is sent to DPA successfully
 *
 * @send_task [in]: The send task
 * @task_user_data [in]: User data that was previously provided with the task
 * @ctx_user_data [in]: User data that was previously set for the producer context
 */
static void dmesh_doca_dpa_msgq_send_cb(struct doca_comch_producer_task_send *send_task,
				       union doca_data task_user_data,
				       union doca_data ctx_user_data)
{
    struct comch_msg msg;
	(void)task_user_data;
	
    
    struct dmesh_doca_dpa_comch *comch = ctx_user_data.ptr;
    if (comch->sent) comch->sent(comch->owner);
    
    // DOCA_LOG_INFO("Sent msg to DPA successfully, cnt: %d", objs->sent_msg_cnt);
    doca_comch_producer_task_send_set_imm_data(send_task, (uint8_t *)&msg, sizeof(struct comch_msg));
    
	struct doca_task *task = doca_comch_producer_task_send_as_task(send_task);
    doca_task_free(task);

    /* Below code is used to resubmit the send task if needed, 
     * but this leads to deadlock in our current design
    do {
        result = doca_task_submit(task);
    } while (result == DOCA_ERROR_AGAIN);
    
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to resubmit msgQ send task - %s",
            doca_error_get_name(result));
            doca_task_free(task);
    }
    */
}

/*
 * Callback invoked once producer encounters a send error
 *
 * @send_task [in]: The send task
 * @task_user_data [in]: User data that was previously provided with the task
 * @ctx_user_data [in]: User data that was previously set for the producer context
 */
static void dmesh_doca_dpa_msgq_send_error_cb(struct doca_comch_producer_task_send *send_task,
					     union doca_data task_user_data,
					     union doca_data ctx_user_data)
{
	(void)task_user_data;
	(void)ctx_user_data;

	struct doca_task *task = doca_comch_producer_task_send_as_task(send_task);
    DOCA_LOG_ERR("Failed to send msg");
	doca_task_free(task);
}

/*
 * Callback invoked once consumer/producer state changes
 *
 * @user_data [in]: The user data associated with the context
 * @ctx [in]: The consumer/producer context
 * @prev_state [in]: The previous state
 * @next_state [in]: The new state
 */
void dmesh_doca_dpa_comch_msgq_ctx_state_changed_cb(const union doca_data user_data,
							  struct doca_ctx *ctx,
							  enum doca_ctx_states prev_state,
							  enum doca_ctx_states next_state)
{
	(void)user_data;
	(void)ctx;
	(void)prev_state;

	// struct nvmf_doca_io *io = user_data.ptr;

	switch (next_state) {
	case DOCA_CTX_STATE_IDLE:
        DOCA_LOG_DBG("DPA comch msgQ state is idle.");
		// nvmf_doca_dpa_comch_stop_continue(&io->comch);
		break;
    case DOCA_CTX_STATE_STARTING:
    case DOCA_CTX_STATE_RUNNING:
        DOCA_LOG_DBG("DPA comch msgQ state is running.");
	case DOCA_CTX_STATE_STOPPING:
	default:
		break;
	}
}

/* Cleanup only after flow teardown has retired every child. Failed SDK
 * destruction keeps the pool and its runtime lease available for retry. */
static doca_error_t release_dpa_objects(struct objects *objs)
{
    struct dmesh_dpa_thread_pool *pool = objs->dpa_pool;
    doca_error_t result;
    if (!pool) return DOCA_SUCCESS;
    if (dmesh_objects_have_live_flows(objs)) return DOCA_ERROR_IN_USE;
    for (int i = 0; i < DPA_THREAD_POOL_SIZE; ++i)
        if (pool->owner[i]) return DOCA_ERROR_IN_USE;
    if (objs->release_mux != NULL) {
        result = objs->release_mux(objs);
        if (result != DOCA_SUCCESS) return result;
    }
    for (int i = 0; i < DPA_THREAD_POOL_SIZE; ++i) {
        if (pool->threads[i].kept_dma != NULL && pool->release_kept_dma != NULL) {
            result = pool->release_kept_dma(objs, pool->threads[i].kept_dma);
            if (result != DOCA_SUCCESS) return result;
            pool->threads[i].kept_dma = NULL;
        }
        result = dmesh_dpa_comch_destroy_checked(&pool->threads[i], &pool->threads[i].kept_comch,
                                                 objs->consumer_pe);
        if (result != DOCA_SUCCESS) return result;
        result = dmesh_doca_dpa_thread_destroy_checked(&pool->threads[i]);
        if (result != DOCA_SUCCESS) return result;
    }
    result = dmesh_dpa_runtime_release(&pool->runtime);
    pool->dpa = dmesh_dpa_runtime_context(pool->runtime);
    if (result != DOCA_SUCCESS) return result;
    free(pool);
    objs->dpa_pool = NULL;
    objs->dpa_thread = NULL;
    objs->release_dpa = NULL;
    return DOCA_SUCCESS;
}

doca_error_t
init_dpa_objects(struct objects *objs)
{
    doca_error_t result;
    if (objs->dpa_pool && objs->dpa_pool->runtime) return DOCA_SUCCESS;
    if (!objs->dpa_pool) {
        objs->dpa_pool = calloc(1, sizeof(*objs->dpa_pool));
        if (!objs->dpa_pool) return DOCA_ERROR_NO_MEMORY;
    }
    objs->release_dpa = release_dpa_objects;
    result = dmesh_dpa_runtime_acquire(objs->dev, DPU_mesh_dpa_app,
                                     &objs->dpa_pool->runtime);
    if (result != DOCA_SUCCESS) return result;
    objs->dpa_pool->dpa = dmesh_dpa_runtime_context(objs->dpa_pool->runtime);
    return DOCA_SUCCESS;
}

static doca_error_t dpa_pool_thread_create(struct objects *objs, int i)
{
    struct dmesh_doca_dpa_thread *thread = &objs->dpa_pool->threads[i];
    const char *env = getenv("DMESH_DPA_BENCH_MODE");
    const char *pin = getenv("DMESH_DPA_PIN_EU_BASE");
    int mode = env ? atoi(env) : 0;

    thread->dpa = objs->dpa_pool->dpa;
    thread->pin_eu = 0;
    if (pin != NULL && *pin != '\0')
        thread->pin_eu = (uint32_t)(atoi(pin) + objs->worker_idx * DPA_THREAD_POOL_SIZE + i + 1);
    return mode > 0 ? dmesh_doca_dpa_bench_thread_create(thread, (uint32_t)mode)
                    : dmesh_doca_dpa_thread_create(thread);
}

doca_error_t
dmesh_dpa_thread_pool_init(struct objects *objs)
{
    struct dmesh_dpa_thread_pool *pool = objs->dpa_pool;
    doca_error_t result;
    int i;

    if (pool == NULL || pool->dpa == NULL) {
        DOCA_LOG_ERR("DPA thread pool: init_dpa_objects must run first");
        return DOCA_ERROR_BAD_STATE;
    }

    for (i = pool->size; i < DPA_THREAD_POOL_SIZE; i++) {
        result = dpa_pool_thread_create(objs, i);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to create DPA pool thread %d: %s", i, doca_error_get_name(result));
            return result;
        }
        pool->owner[i] = NULL;
        pool->size = i + 1;
    }

    DOCA_LOG_INFO("Created DPA thread pool with %d threads", pool->size);
    return DOCA_SUCCESS;
}

struct dmesh_doca_dpa_thread *
dmesh_dpa_thread_pool_alloc(struct objects *objs, struct dmesh_conn *conn)
{
    struct dmesh_dpa_thread_pool *pool = objs->dpa_pool;
    int i, limit;

    if (pool == NULL || conn == NULL)
        return NULL;

    /* already assigned to this connection? return the same thread */
    for (i = 0; i < pool->size; i++) {
        if (pool->owner[i] == conn)
            return &pool->threads[i];
    }

    /* Mux mode leaves this pool empty. A legacy, non-multiplexed connection
     * can still acquire one thread on demand without pre-creating the rest.
     * Checked cleanup also handles a partially created slot after a failure. */
    limit = pool->size;
    if (pool->dpa != NULL && limit < DPA_THREAD_POOL_SIZE)
        ++limit;
    for (i = 0; i < limit; i++) {
        if (pool->owner[i] == NULL) {
            /* A recycled slot has its thread destroyed by teardown; recreate a
             * fresh one before handing it out. */
            if (!pool->threads[i].started) {
                /* Retry cleanup of a previous partial creation before reuse. */
                if (dmesh_doca_dpa_thread_destroy_checked(&pool->threads[i]) != DOCA_SUCCESS)
                    return NULL;
                if (dpa_pool_thread_create(objs, i) != DOCA_SUCCESS) {
                    DOCA_LOG_ERR("Failed to recreate DPA pool thread %d", i);
                    return NULL;
                }
            }
            pool->owner[i] = conn;
            if (i == pool->size)
                ++pool->size;
            DOCA_LOG_INFO("Assigned DPA pool thread %d to connection %p", i, (void *)conn);
            return &pool->threads[i];
        }
    }

    DOCA_LOG_WARN("DPA thread pool exhausted (%d threads in use)", pool->size);
    return NULL;
}

void
dmesh_dpa_thread_pool_release(struct objects *objs, struct dmesh_conn *conn)
{
    struct dmesh_dpa_thread_pool *pool = objs->dpa_pool;
    int i;

    if (pool == NULL || conn == NULL)
        return;

    for (i = 0; i < pool->size; i++) {
        if (pool->owner[i] == conn) {
            pool->owner[i] = NULL;
            if (objs->dpa_thread == &pool->threads[i])
                objs->dpa_thread = NULL;
            DOCA_LOG_INFO("Released DPA pool thread %d from connection %p", i, (void *)conn);
            return;
        }
    }
}

static doca_error_t
dpa_thread_create(struct dmesh_doca_dpa_thread *dpa_thread, uint32_t bench_mode)
{
    doca_error_t result;

    if (dpa_thread->thread != NULL || dpa_thread->local_storage != 0 || dpa_thread->buf != 0)
        return DOCA_ERROR_BAD_STATE; /* preserve partial creation for cleanup */
    dpa_thread->bench_mode = bench_mode;
    size_t state_size = bench_mode ? sizeof(struct dpa_bench_state) : sizeof(struct dpa_thread_ctx);
    result = DMESH_DPA_CALL(doca_dpa_mem_alloc(dpa_thread->dpa, state_size, &dpa_thread->local_storage));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to alloc dpa mem: %s",
            doca_error_get_descr(result));
        return result;
    }

// #ifdef TEST_DPA_MEMORY
//     result = doca_dpa_mem_alloc(dpa_thread->dpa, 1024, &dpa_thread->buf);
//     if (result != DOCA_SUCCESS) {
//         DOCA_LOG_ERR("Failed to alloc dpa mem for buffer: %s",
//             doca_error_get_descr(result));
//         return result;
//     }

//     char *temp = "Hello from Host to DPA via DPA memory!";
//     result = doca_dpa_h2d_memcpy(dpa_thread->dpa, dpa_thread->buf,
//                                 temp, strlen(temp) + 1);
//     if (result != DOCA_SUCCESS) {
//         DOCA_LOG_ERR("Failed to copy data from host to DPA memory: %s",
//             doca_error_get_descr(result));
//         return result;
//     }

//     DOCA_LOG_INFO("Copied data to DPA memory at device pointer: 0x%lx", dpa_thread->buf);
// #endif

    result = DMESH_DPA_CALL(doca_dpa_thread_create(dpa_thread->dpa, &dpa_thread->thread));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create dpa thread: %s",
            doca_error_get_descr(result));
        return result;
    }
    
    result = DMESH_DPA_CALL(doca_dpa_thread_set_func_arg(dpa_thread->thread,
        bench_mode ? run_dpa_benchmark : run_dma_manager, 0));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set DPA thread func: %s",
            doca_error_get_descr(result));
        return result;
    }
    
    result = DMESH_DPA_CALL(doca_dpa_thread_set_local_storage(
        dpa_thread->thread, dpa_thread->local_storage));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set DPA thread local storage: %s",
                     doca_error_get_descr(result));
        return result; /* Checked cleanup retains ownership on partial setup. */
    }

    if (dpa_thread->pin_eu != 0) {
        /* The affinity object stays allocated for the thread's lifetime. */
        struct doca_dpa_eu_affinity *affinity = NULL;
        result = DMESH_DPA_CALL(doca_dpa_eu_affinity_create(dpa_thread->dpa, &affinity));
        if (result == DOCA_SUCCESS)
            result = DMESH_DPA_CALL(doca_dpa_eu_affinity_set(affinity, dpa_thread->pin_eu - 1));
        if (result == DOCA_SUCCESS)
            result = DMESH_DPA_CALL(doca_dpa_thread_set_affinity(dpa_thread->thread, affinity));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to pin DPA thread to EU %u: %s", dpa_thread->pin_eu - 1,
                doca_error_get_descr(result));
            return result;
        }
    }

    result = DMESH_DPA_CALL(doca_dpa_thread_start(dpa_thread->thread));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start DPA thread: %s",
            doca_error_get_descr(result));
        return result;
    }

    dpa_thread->started = true;
    return DOCA_SUCCESS;
}

doca_error_t
dmesh_doca_dpa_thread_create(struct dmesh_doca_dpa_thread *thread)
{
    return dpa_thread_create(thread, 0);
}

doca_error_t
dmesh_doca_dpa_bench_thread_create(struct dmesh_doca_dpa_thread *thread, uint32_t mode)
{
    if (mode < 1 || mode > 5) return DOCA_ERROR_INVALID_VALUE;
    return dpa_thread_create(thread, mode);
}

doca_error_t
dmesh_doca_dpa_msgq_create(const struct dmesh_doca_dpa_msgq_create_attr *attr,
                            struct dmesh_doca_dpa_msgq *msgq)
{
    doca_error_t result;
    struct doca_ctx *consumer_ctx;
    struct doca_ctx *producer_ctx;

    memset(msgq, 0, sizeof(*msgq));

    msgq->is_send = attr->is_send;

    /* No private PE here. The MsgQ's producer/consumer ctxs are driven by the
     * worker's shared consumer PE (passed to every progress/stop call), and
     * nothing ever progressed a per-MsgQ PE. Creating one anyway cost an
     * epoll + eventfd pair per MsgQ (two per connection) that teardown never
     * released, so every reconnect leaked 4 fds until the proxy hit
     * RLIMIT_NOFILE and new channels died mid-setup at
     * "Failed to create epoll file descriptor (errno 24)". */

    result = DMESH_DPA_CALL(doca_comch_msgq_create(attr->dev, &msgq->msgq));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create comch msgq - %s",
                doca_error_get_name(result));
        return result;
    }
    
    result = DMESH_DPA_CALL(doca_comch_msgq_set_max_num_consumers(msgq->msgq, 1));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set max num consumers - %s",
                doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_comch_msgq_set_max_num_producers(msgq->msgq, 1));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set max num producers - %s",
                doca_error_get_name(result));
        return result;
    }
    
    /* if true, DPA is consumer */
    if (attr->is_send) {
        result = DMESH_DPA_CALL(doca_comch_msgq_set_dpa_consumer(msgq->msgq, attr->dpa));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set dpa consumer - %s",
                    doca_error_get_name(result));
            return result;
        }
    } else {
        /* else, DPA is producer */
        result = DMESH_DPA_CALL(doca_comch_msgq_set_dpa_producer(msgq->msgq, attr->dpa));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set dpa producer - %s",
                    doca_error_get_name(result));
            return result;
        }
    }
    
    result = DMESH_DPA_CALL(doca_comch_msgq_start(msgq->msgq));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start msgq - %s",
                doca_error_get_name(result));
        return result;
    }
    
    msgq->started = true;
    result = DMESH_DPA_CALL(doca_comch_msgq_consumer_create(msgq->msgq, &msgq->consumer));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create msgq consumer - %s",
                doca_error_get_name(result));
        return result;
    }
    
    consumer_ctx = doca_comch_consumer_as_ctx(msgq->consumer);
    result = doca_comch_consumer_set_imm_data_len(msgq->consumer, sizeof(struct comch_msg));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set imm data len to 64 - %s",
                doca_error_get_name(result));
        return result;
    }
    
    if (attr->is_send) {
        /* consumer on DPA */
        result = DMESH_DPA_CALL(doca_ctx_set_datapath_on_dpa(consumer_ctx, attr->dpa));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set consumer datapath on dpa - %s",
                    doca_error_get_name(result));
            return result;
        }
        result = DMESH_DPA_CALL(doca_comch_consumer_set_completion(msgq->consumer, attr->consumer_comp, 0));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set consumer completion - %s",
                    doca_error_get_name(result));
            return result;
        }
        result = doca_comch_consumer_set_dev_max_num_recv(msgq->consumer, attr->max_num_msg);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set consumer max # of recv messages - %s",
                    doca_error_get_name(result));
            return result;
        }
    } else {
        /* consumer on DPU */
        union doca_data ctx_user_data;
        ctx_user_data.ptr = attr->ctx_user_data;
        result = doca_ctx_set_user_data(consumer_ctx, ctx_user_data);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set consumer ctx user data - %s",
                    doca_error_get_name(result));
            return result;
        }
        result = doca_ctx_set_state_changed_cb(consumer_ctx, attr->ctx_state_changed_cb);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set state changed cb - %s",
                    doca_error_get_name(result));
            return result;
        }
        result = doca_pe_connect_ctx(attr->pe, consumer_ctx);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to connect consumer to pe - %s",
                    doca_error_get_name(result));
            return result;
        }
        result = doca_comch_consumer_task_post_recv_set_conf(msgq->consumer,
                                        dmesh_doca_dpa_msgq_recv_cb,
                                        dmesh_doca_dpa_msgq_recv_error_cb,
                                        attr->max_num_msg);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set consumer task config - %s",
                    doca_error_get_name(result));
            return result;
        }
    }

    result = DMESH_DPA_CALL(doca_ctx_start(consumer_ctx));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start consumer ctx - %s", 
                doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_comch_msgq_producer_create(msgq->msgq, &msgq->producer));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create msgq producer - %s", 
                doca_error_get_name(result));
        return result;
    }
    producer_ctx = doca_comch_producer_as_ctx(msgq->producer);
    if (attr->is_send) {
        /* producer on DPU */
        union doca_data ctx_user_data;
        ctx_user_data.ptr = attr->ctx_user_data;
        result = doca_ctx_set_user_data(producer_ctx, ctx_user_data);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set producer ctx user data - %s", 
                    doca_error_get_name(result));
            return result;
        }
        result = doca_ctx_set_state_changed_cb(producer_ctx, attr->ctx_state_changed_cb);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set state changed cb - %s", 
                    doca_error_get_name(result));
            return result;
        }
        result = doca_pe_connect_ctx(attr->pe, producer_ctx);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to connect producer to pe - %s", 
                    doca_error_get_name(result));
            return result;
        }
        result = doca_comch_producer_task_send_set_conf(msgq->producer,
                                dmesh_doca_dpa_msgq_send_cb,
                                dmesh_doca_dpa_msgq_send_error_cb,
                                attr->max_num_msg);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set producer task config - %s", 
                    doca_error_get_name(result));
            return result;
        }
    } else {
        /* producer on DPA */
        result = DMESH_DPA_CALL(doca_ctx_set_datapath_on_dpa(producer_ctx, attr->dpa));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set producer datapath on dpa - %s", 
                    doca_error_get_name(result));
            return result;
        }
        result = doca_comch_producer_set_dev_max_num_send(msgq->producer, attr->max_num_msg);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to set producer max # of send messages - %s", 
                    doca_error_get_name(result));
            return result;
        }
        result = DMESH_DPA_CALL(doca_comch_producer_dpa_completion_attach(msgq->producer, attr->producer_comp));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to attach producer dpa completion - %s", 
                    doca_error_get_name(result));
            return result;
        }
    }
    result = DMESH_DPA_CALL(doca_ctx_start(producer_ctx));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start producer ctx - %s",
                doca_error_get_name(result));
        return result;
    }

    /* Pre-post recv tasks if MsgQ is used for receiving from DPA */
    if (attr->is_send == false) {
        for (uint32_t idx = 0; idx < attr->max_num_msg; idx++) {
            struct doca_comch_consumer_task_post_recv *recv_task;
            result = doca_comch_consumer_task_post_recv_alloc_init(msgq->consumer, NULL, &recv_task);
            if (result != DOCA_SUCCESS) {
                DOCA_LOG_ERR("Failed to allocate consumer post recv task - %s",
                        doca_error_get_name(result));
                return result;
            }
            result = doca_task_submit(doca_comch_consumer_task_post_recv_as_task(recv_task));
            if (result != DOCA_SUCCESS) {
                DOCA_LOG_ERR("Failed to submit consumer post recv task - %s",
                        doca_error_get_name(result));
                return result;
            }
        }
    }

    return DOCA_SUCCESS;
}

doca_error_t
dmesh_dpa_comch_create(struct dmesh_doca_dpa_thread *dpa_thread,
                       struct dmesh_doca_dpa_comch **out)
{
    if (*out != NULL) return DOCA_ERROR_BAD_STATE;
    struct dmesh_doca_dpa_comch *comch = calloc(1, sizeof(*comch));
    if (comch == NULL) return DOCA_ERROR_NO_MEMORY;
    *out = comch; /* Retain partial setup for checked cleanup. */
    doca_error_t result;

    /* The DPA completion goes first: on an extended DPA context (a host PF
     * process extended to an SF) a thread whose first attached completion is
     * the comch consumer completion fails to start it (DOCA_ERROR_DRIVER,
     * reproduced 2026-09-24); with a doca_dpa_completion attached first both
     * start. Order is irrelevant on a base context. */
    result = DMESH_DPA_CALL(doca_dpa_completion_create(dpa_thread->dpa, CC_DPA_MAX_MSG_NUM, &comch->producer_comp));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create producer completion - %s",
                doca_error_get_name(result));
        return result;
    }
    result = DMESH_DPA_CALL(doca_dpa_completion_set_thread(comch->producer_comp, dpa_thread->thread));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set dpa thread to producer completion - %s",
                doca_error_get_name(result));
        return result;
    }
    result = DMESH_DPA_CALL(doca_dpa_completion_start(comch->producer_comp));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start producer completion - %s",
                doca_error_get_name(result));
        return result;
    }

    comch->producer_comp_started = true;
    result = DMESH_DPA_CALL(doca_comch_consumer_completion_create(&(comch->consumer_comp)));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create consumer completion - %s",
                doca_error_get_name(result));
        assert(0);
        return result;
    }
    
    result = DMESH_DPA_CALL(doca_comch_consumer_completion_set_max_num_recv(comch->consumer_comp,
            CC_DPA_MAX_MSG_NUM));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set max num recv - %s",
            doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_comch_consumer_completion_set_imm_data_len(comch->consumer_comp, sizeof(struct comch_msg)));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set imm data len - %s",
            doca_error_get_name(result));
        return result;
        }
        
    result = DMESH_DPA_CALL(doca_comch_consumer_completion_set_dpa_thread(comch->consumer_comp, dpa_thread->thread));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set dpa thread - %s",
            doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_comch_consumer_completion_start(comch->consumer_comp));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to start consumer completion - %s",
			     doca_error_get_name(result));
		return result;
	}

    comch->consumer_comp_started = true;
    return DOCA_SUCCESS;
}

static uint64_t
monotonic_ns(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static uint64_t
quiesce_deadline_ns(void)
{
    return monotonic_ns() + (uint64_t)DMESH_DPA_QUIESCE_TIMEOUT_MS * 1000000ull;
}

/* A new run starts a new stop handshake. */
static void
dpa_thread_run_reset(struct dmesh_doca_dpa_thread *thread)
{
    thread->quiesced = false;
    thread->stop_sent = false;
    thread->submitted_known = false;
    thread->submitted = 0;
    thread->quiesce_deadline_ns = 0;
}

bool
dmesh_doca_dpa_failed(struct doca_dpa *dpa)
{
    static bool reported;

    if (dpa == NULL || DMESH_DPA_CALL(doca_dpa_peek_at_last_error(dpa)) != DOCA_ERROR_BAD_STATE)
        return false;
    if (!__atomic_exchange_n(&reported, true, __ATOMIC_RELAXED))
        DOCA_LOG_ERR("DPA context reported a device-side error; its threads no longer run and new flows fail until the process restarts");
    return true;
}

/* One step of the checked native-flow close. The kernel publishes its copy
 * count before the stopped flag. DMA-copy immediate messages arrive only after
 * the copy (DOCA producer_dma_copy contract), so every submitted copy must be
 * observed here before any local or exported mapping can be released. Keep
 * receive tasks posted until that fence; otherwise a credit-starved kernel
 * cannot stop. */
doca_error_t
dmesh_dpa_quiesce_step(struct dmesh_doca_dpa_thread *thread,
                       struct dmesh_doca_dpa_comch *comch, struct doca_pe *pe)
{
    doca_error_t result;
    uint32_t one = 1, stopped = 0, dma_error = 0;

    if (thread == NULL || !thread->running || thread->quiesced)
        return DOCA_SUCCESS;
    if (thread->local_storage == 0 || thread->thread == NULL || comch == NULL)
        return DOCA_ERROR_BAD_STATE;
    if (dmesh_doca_dpa_failed(thread->dpa))
        return DOCA_ERROR_BAD_STATE;
    if (!thread->stop_sent) {
        result = DMESH_DPA_CALL(doca_dpa_h2d_memcpy(thread->dpa,
            thread->local_storage + offsetof(struct dpa_thread_ctx, stop), &one, sizeof(one)));
        if (result != DOCA_SUCCESS)
            return result;
        thread->stop_sent = true;
        thread->quiesce_deadline_ns = quiesce_deadline_ns();
    }
    if (pe != NULL)
        (void)doca_pe_progress(pe);
    if (!thread->submitted_known) {
        result = DMESH_DPA_CALL(doca_dpa_d2h_memcpy(thread->dpa, &stopped,
            thread->local_storage + offsetof(struct dpa_thread_ctx, stopped), sizeof(stopped)));
        if (result != DOCA_SUCCESS)
            return result;
        if (stopped == 0)
            return monotonic_ns() >= thread->quiesce_deadline_ns ? DOCA_ERROR_TIME_OUT
                                                                 : DOCA_ERROR_AGAIN;
        result = DMESH_DPA_CALL(doca_dpa_d2h_memcpy(thread->dpa, &dma_error,
            thread->local_storage + offsetof(struct dpa_thread_ctx, dma_error), sizeof(dma_error)));
        if (result != DOCA_SUCCESS) return result;
        if (dma_error) return DOCA_ERROR_IO_FAILED;
        result = DMESH_DPA_CALL(doca_dpa_d2h_memcpy(thread->dpa, &thread->submitted,
            thread->local_storage + offsetof(struct dpa_thread_ctx, dma_submitted), sizeof(thread->submitted)));
        if (result != DOCA_SUCCESS)
            return result;
        thread->submitted_known = true;
    }
    if (comch->completion_error || comch->dma_completed > thread->submitted)
        return DOCA_ERROR_IO_FAILED;
    if (comch->dma_completed == thread->submitted) {
        thread->quiesced = true;
        return DOCA_SUCCESS;
    }
    return monotonic_ns() >= thread->quiesce_deadline_ns ? DOCA_ERROR_TIME_OUT : DOCA_ERROR_AGAIN;
}

doca_error_t
dmesh_dpa_quiesce_checked(struct dmesh_doca_dpa_thread *thread,
                          struct dmesh_doca_dpa_comch *comch, struct doca_pe *pe)
{
    doca_error_t result;

    /* Each blocking call waits a full window, including a retried close. */
    if (thread != NULL && thread->stop_sent)
        thread->quiesce_deadline_ns = quiesce_deadline_ns();
    while ((result = dmesh_dpa_quiesce_step(thread, comch, pe)) == DOCA_ERROR_AGAIN)
        ;
    return result;
}

static doca_error_t
stop_ctx_checked(struct doca_ctx *ctx, struct doca_pe *pe)
{
    enum doca_ctx_states state;
    doca_error_t result;
    if (ctx == NULL)
        return DOCA_SUCCESS;
    result = doca_ctx_get_state(ctx, &state);
    if (result != DOCA_SUCCESS || state == DOCA_CTX_STATE_IDLE)
        return result;
    if (state != DOCA_CTX_STATE_STOPPING) {
        result = DMESH_DPA_CALL(doca_ctx_stop(ctx));
        if (result != DOCA_SUCCESS && result != DOCA_ERROR_IN_PROGRESS)
            return result;
    }
    for (unsigned spins = 0; spins < 100000; ++spins) {
        result = doca_ctx_get_state(ctx, &state);
        if (result != DOCA_SUCCESS || state == DOCA_CTX_STATE_IDLE)
            return result;
        if (pe != NULL)
            (void)doca_pe_progress(pe);
    }
    return DOCA_ERROR_TIME_OUT;
}

static doca_error_t
msgq_destroy_checked(struct dmesh_doca_dpa_msgq *msgq, struct doca_pe *pe)
{
    doca_error_t result;
    if (msgq->producer != NULL) {
        result = stop_ctx_checked(doca_comch_producer_as_ctx(msgq->producer), pe);
        if (result != DOCA_SUCCESS)
            return result;
        dmesh_pe_read_events(pe);
        result = DMESH_DPA_CALL(doca_comch_producer_destroy(msgq->producer));
        if (result != DOCA_SUCCESS)
            return result;
        msgq->producer = NULL;
    }
    if (msgq->consumer != NULL) {
        result = stop_ctx_checked(doca_comch_consumer_as_ctx(msgq->consumer), pe);
        if (result != DOCA_SUCCESS)
            return result;
        dmesh_pe_read_events(pe);
        result = DMESH_DPA_CALL(doca_comch_consumer_destroy(msgq->consumer));
        if (result != DOCA_SUCCESS)
            return result;
        msgq->consumer = NULL;
    }
    if (msgq->msgq != NULL) {
        if (msgq->started) {
            result = DMESH_DPA_CALL(doca_comch_msgq_stop(msgq->msgq));
            if (result != DOCA_SUCCESS)
                return result;
            msgq->started = false;
        }
        result = DMESH_DPA_CALL(doca_comch_msgq_destroy(msgq->msgq));
        if (result != DOCA_SUCCESS)
            return result;
        msgq->msgq = NULL;
    }
    return DOCA_SUCCESS;
}

doca_error_t
dmesh_dpa_comch_destroy_checked(struct dmesh_doca_dpa_thread *thread,
                                struct dmesh_doca_dpa_comch **handle, struct doca_pe *pe)
{
    struct dmesh_doca_dpa_comch *comch;
    doca_error_t result;
    if (handle == NULL || (comch = *handle) == NULL)
        return DOCA_SUCCESS;
    if (thread != NULL && thread->running && !thread->quiesced)
        return DOCA_ERROR_BAD_STATE;
    comch->stopping = true;
    result = msgq_destroy_checked(&comch->send, pe);
    if (result != DOCA_SUCCESS)
        return result;
    result = msgq_destroy_checked(&comch->recv, pe);
    if (result != DOCA_SUCCESS)
        return result;
    if (comch->consumer_comp != NULL) {
        if (comch->consumer_comp_started) {
            result = DMESH_DPA_CALL(doca_comch_consumer_completion_stop(comch->consumer_comp));
            if (result != DOCA_SUCCESS)
                return result;
            comch->consumer_comp_started = false;
        }
        result = DMESH_DPA_CALL(doca_comch_consumer_completion_destroy(comch->consumer_comp));
        if (result != DOCA_SUCCESS)
            return result;
        comch->consumer_comp = NULL;
    }
    if (comch->producer_comp != NULL) {
        if (comch->producer_comp_started) {
            result = DMESH_DPA_CALL(doca_dpa_completion_stop(comch->producer_comp));
            if (result != DOCA_SUCCESS)
                return result;
            comch->producer_comp_started = false;
        }
        result = DMESH_DPA_CALL(doca_dpa_completion_destroy(comch->producer_comp));
        if (result != DOCA_SUCCESS)
            return result;
        comch->producer_comp = NULL;
    }
    free(comch);
    *handle = NULL;
    return DOCA_SUCCESS;
}

doca_error_t
dmesh_doca_dpa_thread_destroy_checked(struct dmesh_doca_dpa_thread *thread)
{
    doca_error_t result;
    if (thread == NULL)
        return DOCA_SUCCESS;
    if (thread->running && !thread->quiesced)
        return DOCA_ERROR_BAD_STATE;
    if (thread->thread != NULL) {
        result = DMESH_DPA_CALL(doca_dpa_thread_destroy(thread->thread));
        if (result != DOCA_SUCCESS)
            return result;
        thread->thread = NULL;
        thread->started = false;
        thread->running = false;
    }
    if (thread->local_storage != 0) {
        result = DMESH_DPA_CALL(doca_dpa_mem_free(thread->dpa, thread->local_storage));
        if (result != DOCA_SUCCESS)
            return result;
        thread->local_storage = 0;
    }
    if (thread->buf != 0) {
        result = DMESH_DPA_CALL(doca_dpa_mem_free(thread->dpa, thread->buf));
        if (result != DOCA_SUCCESS) return result;
        thread->buf = 0;
    }
    dpa_thread_run_reset(thread);
    return DOCA_SUCCESS;
}

/* Stop a ctx and progress its PE until idle (bounded, to never hang). DPA-side
 * ctxs are progressed on `pe` too; they idle once the DPA thread is stopped. */
static void
stop_ctx_bounded(struct doca_ctx *ctx, struct doca_pe *pe)
{
    enum doca_ctx_states state;
    int spins = 0;

    if (ctx == NULL)
        return;
    if (doca_ctx_get_state(ctx, &state) != DOCA_SUCCESS || state == DOCA_CTX_STATE_IDLE)
        return;

    (void)DMESH_DPA_CALL(doca_ctx_stop(ctx));
    while (spins++ < 100000) {
        if (doca_ctx_get_state(ctx, &state) != DOCA_SUCCESS || state == DOCA_CTX_STATE_IDLE)
            break;
        if (pe != NULL)
            doca_pe_progress(pe);
    }
}

/* Tear down one DPA MsgQ: stop both endpoint ctxs, then destroy them and the
 * MsgQ. The DPA thread must already be stopped so the DPA-side ctx can idle. */
static void
dmesh_doca_dpa_msgq_destroy(struct dmesh_doca_dpa_msgq *msgq, struct doca_pe *pe)
{
    if (msgq == NULL)
        return;

    if (msgq->producer != NULL)
        stop_ctx_bounded(doca_comch_producer_as_ctx(msgq->producer), pe);
    if (msgq->consumer != NULL)
        stop_ctx_bounded(doca_comch_consumer_as_ctx(msgq->consumer), pe);

    if (msgq->producer != NULL) {
        dmesh_pe_read_events(pe);
        (void)DMESH_DPA_CALL(doca_comch_producer_destroy(msgq->producer));
        msgq->producer = NULL;
    }
    if (msgq->consumer != NULL) {
        dmesh_pe_read_events(pe);
        (void)DMESH_DPA_CALL(doca_comch_consumer_destroy(msgq->consumer));
        msgq->consumer = NULL;
    }
    if (msgq->msgq != NULL) {
        (void)DMESH_DPA_CALL(doca_comch_msgq_stop(msgq->msgq));
        (void)DMESH_DPA_CALL(doca_comch_msgq_destroy(msgq->msgq));
        msgq->msgq = NULL;
    }
    /* The MsgQ owns no PE (see dmesh_doca_dpa_msgq_create). */
}

/* Stop (do not destroy) a connection's DPA comch contexts: both MsgQ
 * producer/consumer ctxs and both completion objects, progressed to IDLE on
 * the shared consumer PE. Used by the park path so the comch connection can
 * be disconnected: doca_comch_server_disconnect() refuses while the
 * connection "still has active consumers or producers", and a refused
 * disconnect leaves the dead connection live with 512 posted recvs failing
 * IO_FAILED forever. Destroy stays out of this path (flexio thread-destroy
 * hazard); teardown does the full sequence. */
void
dmesh_doca_dpa_comch_stop(struct dmesh_conn *conn)
{
    struct dmesh_doca_dpa_comch *comch = conn->dpa_comch;
    struct doca_pe *pe = conn->objs->consumer_pe;

    if (comch == NULL)
        return;
    if (comch->send.producer != NULL)
        stop_ctx_bounded(doca_comch_producer_as_ctx(comch->send.producer), pe);
    if (comch->send.consumer != NULL)
        stop_ctx_bounded(doca_comch_consumer_as_ctx(comch->send.consumer), pe);
    if (comch->recv.producer != NULL)
        stop_ctx_bounded(doca_comch_producer_as_ctx(comch->recv.producer), pe);
    if (comch->recv.consumer != NULL)
        stop_ctx_bounded(doca_comch_consumer_as_ctx(comch->recv.consumer), pe);
    if (comch->consumer_comp != NULL)
        (void)DMESH_DPA_CALL(doca_comch_consumer_completion_stop(comch->consumer_comp));
    if (comch->producer_comp != NULL)
        (void)DMESH_DPA_CALL(doca_dpa_completion_stop(comch->producer_comp));
}

/* Destroy a connection's DPA comch: both MsgQs and both completion objects.
 * Requires conn->dpa_thread to be stopped first. */
void
dmesh_doca_dpa_comch_destroy(struct dmesh_conn *conn)
{
    struct dmesh_doca_dpa_comch *comch = conn->dpa_comch;
    struct doca_pe *pe = conn->objs->consumer_pe;

    if (comch == NULL)
        return;

    dmesh_doca_dpa_msgq_destroy(&comch->send, pe);
    dmesh_doca_dpa_msgq_destroy(&comch->recv, pe);

    if (comch->consumer_comp != NULL) {
        (void)DMESH_DPA_CALL(doca_comch_consumer_completion_stop(comch->consumer_comp));
        (void)DMESH_DPA_CALL(doca_comch_consumer_completion_destroy(comch->consumer_comp));
        comch->consumer_comp = NULL;
    }
    if (comch->producer_comp != NULL) {
        (void)DMESH_DPA_CALL(doca_dpa_completion_stop(comch->producer_comp));
        (void)DMESH_DPA_CALL(doca_dpa_completion_destroy(comch->producer_comp));
        comch->producer_comp = NULL;
    }

    free(comch);
    conn->dpa_comch = NULL;
}

/* Bring a running DPA thread to a quiescent (finished) state so its completion
 * contexts and the thread itself can be destroyed. A thread executing the
 * descriptor-ring poll loop never yields, so we signal the kernel (stop=1) and
 * wait for it to acknowledge (stopped=1) - the kernel then calls
 * doca_dpa_dev_thread_finish() and returns, releasing the EU.
 *
 * Note: we deliberately do NOT call doca_dpa_thread_stop() here. Per the DOCA
 * DPA samples the teardown path is destroy-only (completions first, then the
 * thread); calling thread_stop on this comch-attached thread returns
 * DOCA_ERROR_DRIVER and corrupts the flexio thread/event-handler state, which
 * later crashes the process. Bounded throughout so teardown can never hang. */
void
dmesh_doca_dpa_thread_quiesce(struct dmesh_doca_dpa_thread *dpa_thread)
{
    doca_error_t result;
    uint32_t one = 1;
    uint32_t stopped = 0;
    int spins;

    if (dpa_thread == NULL || dpa_thread->thread == NULL)
        return;

    /* No state was allocated for a partially initialized thread. */
    if (dpa_thread->local_storage == 0)
        return;

    result = DMESH_DPA_CALL(doca_dpa_h2d_memcpy(dpa_thread->dpa,
                                 dpa_thread->local_storage + offsetof(struct dpa_thread_ctx, stop),
                                 &one, sizeof(one)));
    if (result != DOCA_SUCCESS)
        DOCA_LOG_ERR("Failed to signal DPA thread stop: %s", doca_error_get_name(result));

    for (spins = 0; spins < 100000; spins++) {
        result = DMESH_DPA_CALL(doca_dpa_d2h_memcpy(dpa_thread->dpa, &stopped,
                                     dpa_thread->local_storage + offsetof(struct dpa_thread_ctx, stopped),
                                     sizeof(stopped)));
        if (result == DOCA_SUCCESS && stopped != 0)
            break;
    }
    if (stopped == 0)
        DOCA_LOG_WARN("DPA thread did not acknowledge stop within bound; destroying anyway");
}

/* Destroy a pool DPA thread and free its TLS memory, so the slot can be
 * recreated fresh for the next connection (dmesh_dpa_thread_pool_alloc).
 * The thread must already be quiesced (dmesh_doca_dpa_thread_quiesce) and its
 * completion contexts destroyed (dmesh_doca_dpa_comch_destroy) first. */
/* Stop a runnable DPA thread (undo doca_dpa_thread_run) BEFORE its completion
 * contexts are destroyed and BEFORE doca_dpa_thread_destroy. The thread must
 * already be quiesced (kernel called doca_dpa_dev_thread_finish); stopping it
 * then transitions the flexio event handler out of the runnable state so the
 * later destroy does not fail ("Failed to destroy dpa thread event handler").
 * Gated by DMESH_THREAD_STOP for A/B comparison. */
void
dmesh_doca_dpa_thread_stop_only(struct dmesh_doca_dpa_thread *dpa_thread)
{
    doca_error_t result;

    if (dpa_thread == NULL || dpa_thread->thread == NULL)
        return;
    /* Opt-in (DMESH_THREAD_STOP): fixes the flexio thread-destroy wedge in the
     * standalone C-worker sibling-teardown reproducer (errors 2->0), but
     * REGRESSES the proxy's client flows (N=1 DSB 7.6k->17 req/s, flexio
     * still fires) - the proxy client-channel teardown differs. Default off
     * until that path is understood. */
    if (getenv("DMESH_THREAD_STOP") == NULL)
        return;
    result = DMESH_DPA_CALL(doca_dpa_thread_stop(dpa_thread->thread));
    if (result != DOCA_SUCCESS)
        DOCA_LOG_WARN("doca_dpa_thread_stop: %s", doca_error_get_name(result));
}
void
dmesh_doca_dpa_thread_destroy(struct dmesh_doca_dpa_thread *dpa_thread)
{
    if (dpa_thread == NULL || dpa_thread->thread == NULL) return;
    if (DMESH_DPA_CALL(doca_dpa_thread_destroy(dpa_thread->thread)) != DOCA_SUCCESS) return;
    dpa_thread->thread = NULL;
    dpa_thread->started = false;
    if (dpa_thread->local_storage && DMESH_DPA_CALL(doca_dpa_mem_free(dpa_thread->dpa, dpa_thread->local_storage)) == DOCA_SUCCESS)
        dpa_thread->local_storage = 0;
    if (dpa_thread->buf && DMESH_DPA_CALL(doca_dpa_mem_free(dpa_thread->dpa, dpa_thread->buf)) == DOCA_SUCCESS)
        dpa_thread->buf = 0;
}

/*
 * Fills the DPA thread state with the relevant DPA handles to be later copied to the DPA thread
 *
 * @arg [out]: CPU state image to copy into the thread's DPA TLS allocation
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
static doca_error_t 
dmesh_fill_dpa_thread_ctx(struct dmesh_conn *conn, struct dpa_thread_ctx *arg,
                          doca_dpa_dev_comch_consumer_t *consumer)
{
    struct objects *objs = conn->objs;
    (void)objs;
    doca_error_t result;
    struct dmesh_doca_dpa_comch *comch;
	doca_dpa_dev_completion_t dpa_producer_comp;
	doca_dpa_dev_comch_producer_t dpa_producer;
	doca_dpa_dev_comch_consumer_t dpa_consumer;
#ifdef DOCA_ARCH_DPU
    doca_dpa_dev_buf_arr_t dpa_buf_arr;
    doca_dpa_dev_mmap_t dpu_mmap, host_mmap;
#endif

    comch = conn->dpa_comch;

    result = DMESH_DPA_CALL(doca_dpa_completion_get_dpa_handle(comch->producer_comp, &dpa_producer_comp));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get producer completion DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }
    
    result = DMESH_DPA_CALL(doca_comch_consumer_get_dpa_handle(comch->send.consumer, &dpa_consumer));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get consumer DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_comch_producer_get_dpa_handle(comch->recv.producer, &dpa_producer));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get producer DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }

    doca_dpa_dev_comch_consumer_completion_t dpa_consumer_comp;
    result = DMESH_DPA_CALL(doca_comch_consumer_completion_get_dpa_handle(comch->consumer_comp,
                                                                          &dpa_consumer_comp));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get consumer completion DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }

#ifdef DOCA_ARCH_DPU
    result = DMESH_DPA_CALL(doca_buf_arr_get_dpa_handle(conn->buf_arr, &dpa_buf_arr));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get buf array DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(conn->local_mmap, objs->dev, &dpu_mmap));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get mmap DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }

    result = DMESH_DPA_CALL(doca_mmap_dev_get_dpa_handle(conn->sndbuf.mmap, objs->dev, &host_mmap));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to get mmap DPA handle: %s",
                doca_error_get_name(result));
        return result;
    }
#endif

    conn->rx_consumed_pos_published = 0;
    *arg = (struct dpa_thread_ctx) {
        .dpa_producer_comp = dpa_producer_comp,
        .dpa_producer = dpa_producer,
#ifdef DOCA_ARCH_DPU
        .dpa_buf_arr = dpa_buf_arr,
        .buf_arr_size = DMA_RING_SIZE,
        .host_mmap = host_mmap,
        .dpu_mmap = dpu_mmap,
        .src_addr = (uint64_t)(uintptr_t)conn->dma_buffer,
        .buf_size = 1024 * 1024,
        .pos = 0,
        .rx_consumed_pos = 0,
#endif
        .pooled = dmesh_dpa_reuse_enabled(),
        .dpa_consumer_comp = dpa_consumer_comp,
        .dpa_consumer = dpa_consumer,
    };


    *consumer = dpa_consumer;
    DOCA_LOG_INFO("dpa_producer_comp: 0x%lx, dpa_producer: 0x%lx",
                  arg->dpa_producer_comp, arg->dpa_producer);

    return DOCA_SUCCESS;
}

/* Benchmark settings never occupy the native kernel TLS. The mode was
 * fixed when its thread/TLS allocation and entry point were created. */
static doca_error_t fill_dpa_bench_state(struct dmesh_conn *conn, struct dpa_bench_state *arg)
{
    const char *env;
    arg->mode = conn->dpa_thread->bench_mode;
    arg->msg_size = 4096;
    arg->num_ops = 100000;
    if ((env = getenv("DMESH_DPA_BENCH_SIZE")) != NULL && atoi(env) > 0)
        arg->msg_size = (uint32_t)atoi(env);
    if ((env = getenv("DMESH_DPA_BENCH_OPS")) != NULL && atoi(env) > 0)
        arg->num_ops = (uint32_t)atoi(env);
    arg->host_addr = (uint64_t)conn->sndbuf.buf;
    arg->host_size = (uint32_t)conn->sndbuf.size;
    if (arg->mode >= 3 && !conn->dpa_thread->buf) {
        doca_error_t result = DMESH_DPA_CALL(doca_dpa_mem_alloc(conn->dpa_thread->dpa,
            DMESH_DPA_BENCH_SCRATCH_SIZE, &conn->dpa_thread->buf));
        if (result != DOCA_SUCCESS) return result;
    }
    arg->scratch = conn->dpa_thread->buf;
    DOCA_LOG_INFO("DPA bench enabled: mode=%u size=%u ops=%u",
                  arg->mode, arg->msg_size, arg->num_ops);
    return DOCA_SUCCESS;
}

/*  
 *  Initialize and run the DOCA DPA thread
 *
 */
doca_error_t
dmesh_doca_run_dpa_thread(struct dmesh_conn *conn)
{
    struct dmesh_doca_dpa_thread *dpa_thread = conn->dpa_thread;
    doca_error_t result;
    struct dpa_bench_state storage = {0};
    struct dpa_thread_ctx *arg = &storage.dma;
    size_t state_size = sizeof(*arg);
    doca_dpa_dev_comch_consumer_t consumer;

    result = dmesh_fill_dpa_thread_ctx(conn, arg, &consumer);
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to fill DPA thread state - %s",
            doca_error_get_name(result));
        return result;
    }

    if (dpa_thread->bench_mode) {
        result = fill_dpa_bench_state(conn, &storage);
        if (result != DOCA_SUCCESS) return result;
        state_size = sizeof(storage);
    }

    /* An adopted consumer keeps its receive credits: the kernel returns one
     * for every request it reads. */
    bool reused = dpa_thread->reused;
    if (reused) {
        DOCA_LOG_INFO("Reusing DPA thread comch for connection %p", (void *)conn);
        dpa_thread->reused = false;
    } else {
        uint64_t rpc_ret;
        uint32_t num_msg = CC_DPA_MAX_MSG_NUM;
        result = DMESH_DPA_CALL(doca_dpa_rpc(dpa_thread->dpa,
                            thread_init_rpc,
                            &rpc_ret,
                            consumer,
                            num_msg,
                            (uint64_t)0));
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to issue init thread RPC - %s",
                doca_error_get_name(result));
            return result;
        }

        if (rpc_ret != 0) {
            DOCA_LOG_ERR("Failed to init thread RPC");
            return DOCA_ERROR_IO_FAILED;
        }
    }

    result = DMESH_DPA_CALL(doca_dpa_h2d_memcpy(dpa_thread->dpa, dpa_thread->local_storage,
                                arg, state_size));
    if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to update DPA thread state - %s",
			     doca_error_get_name(result));
		return result;
	}

    dpa_thread->running = true;
    dpa_thread_run_reset(dpa_thread);
    /* A pooled kernel rescheduled at its last stop and is still runnable:
     * this flow's first request activates it. */
    if (reused)
        return DOCA_SUCCESS;
    result = DMESH_DPA_CALL(doca_dpa_thread_run(dpa_thread->thread));
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to run DPA thread - %s",
			     doca_error_get_name(result));
		return result;
	}

    return DOCA_SUCCESS;
}

/*
 * Send message to DPA using NVMf DOCA DPA MsgQ
 *
 * @msgq [in]: The MsgQ to be used for the send operation
 * @msg [in]: The message to send
 * @msg_size [in]: The message size
 * @return: DOCA_SUCCESS on success and DOCA_ERROR otherwise
 */
doca_error_t 
dmesh_doca_dpa_msgq_send(struct dmesh_doca_dpa_msgq *msgq, void *msg, uint32_t msg_size)
{
	doca_error_t result;
    union doca_data user_data;

	struct doca_comch_producer_task_send *send_task;
	result = doca_comch_producer_task_send_alloc_init(msgq->producer,
							  NULL,
							  msg,
							  msg_size,
							  /*consumer_id=*/1,
							  &send_task);
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to send msg using NVMf DOCA DPA MsgQ: Failed to allocate send task - %s",
			     doca_error_get_name(result));
		return result;
	}

	struct doca_task *task = doca_comch_producer_task_send_as_task(send_task);

    user_data.ptr = msgq;
    doca_task_set_user_data(task, user_data);

    do {
        result = doca_task_submit(task);
    } while (result == DOCA_ERROR_AGAIN);
    
	if (result != DOCA_SUCCESS) {
		DOCA_LOG_ERR("Failed to send msg using NVMf DOCA DPA MsgQ: Failed to submit send task - %s",
			     doca_error_get_name(result));
		doca_task_free(task);
		return result;
	}

	return DOCA_SUCCESS;
}

doca_error_t 
dmesh_doca_dpa_msgq_send_bulk(struct dmesh_doca_dpa_msgq *msgq, uint32_t num_msg,
                                void *msg, uint32_t msg_size)
{
	struct doca_comch_producer_task_send *send_task;
    struct doca_task *task;
	doca_error_t result;
    uint32_t i;
    for (i = 0; i < num_msg; i++) {
        result = doca_comch_producer_task_send_alloc_init(msgq->producer,
                                  NULL,
                                  msg,
                                  msg_size,
                                  /*consumer_id=*/1,
                                  &send_task);
        if (result != DOCA_SUCCESS) {
            DOCA_LOG_ERR("Failed to send msg using NVMf DOCA DPA MsgQ: Failed to allocate send task - %s",
                     doca_error_get_name(result));
            return result;
        }
        task = doca_comch_producer_task_send_as_task(send_task);
        result = doca_task_submit(task);
        if (result != DOCA_SUCCESS) {
            if (result != DOCA_ERROR_AGAIN)
                DOCA_LOG_ERR("Failed to send msg using NVMf DOCA DPA MsgQ: Failed to submit send task - %s",
                     doca_error_get_name(result));
            doca_task_free(task);
            return result;
        }
    }
    // DOCA_LOG_INFO("Sent mesg done.");
	return DOCA_SUCCESS;
}

doca_error_t
setup_dpa_buf_array(struct dmesh_conn *conn, size_t num_elem, struct doca_mmap *mmap)
{
    doca_error_t result;

    result = DMESH_DPA_CALL(doca_buf_arr_create(num_elem + 1, &conn->buf_arr));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to create buffer array: %s", doca_error_get_descr(result));
        return result;
    }

    /* A mux flow has no thread of its own; every thread shares the pool's context. */
    result = DMESH_DPA_CALL(doca_buf_arr_set_target_dpa(conn->buf_arr,
        conn->dpa_thread != NULL ? conn->dpa_thread->dpa : conn->objs->dpa_pool->dpa));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set buffer array target DPA: %s", doca_error_get_descr(result));
        goto destroy_buf_arr;
    }

    result = DMESH_DPA_CALL(doca_buf_arr_set_params(conn->buf_arr, mmap, sizeof(struct dma_desc), conn->ring_off));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to set buffer array params: %s", doca_error_get_descr(result));
        goto destroy_buf_arr;
    }

    result = DMESH_DPA_CALL(doca_buf_arr_start(conn->buf_arr));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to start buffer array: %s", doca_error_get_descr(result));
        goto destroy_buf_arr;
    }

    return DOCA_SUCCESS;

destroy_buf_arr:
    DMESH_DPA_CALL(doca_buf_arr_destroy(conn->buf_arr));
    conn->buf_arr = NULL;
    return result;
}

/* DPU/legacy adapters: the SDK callbacks themselves only see a Comch endpoint. */
void dmesh_doca_conn_received(struct dmesh_conn *conn, uint32_t pos, uint32_t len, uint32_t count)
{
    conn->objs->recv_bytes += len;
    conn->objs->recv_msg_cnt += count > 1 ? count : 1;
    if (!conn->recv_segs) return;
    if (conn->recv_seg_cnt == DMESH_RECV_SEG_MAX) { ++conn->recv_seg_dropped; return; }
    int tail = (conn->recv_seg_head + conn->recv_seg_cnt) % DMESH_RECV_SEG_MAX;
    conn->recv_segs[tail] = (struct dmesh_recv_seg){pos, len};
    ++conn->recv_seg_cnt;
}
static void conn_received(void *owner, uint32_t pos, uint32_t len, uint32_t count)
{
    dmesh_doca_conn_received(owner, pos, len, count);
}
static void conn_sent(void *owner) { ++((struct dmesh_conn *)owner)->objs->sent_msg_cnt; }

doca_error_t dmesh_doca_dpa_comch_create(struct dmesh_conn *conn)
{
    doca_error_t result = dmesh_dpa_comch_create(conn->dpa_thread, &conn->dpa_comch);
    if (conn->dpa_comch) {
        conn->dpa_comch->owner = conn;
        conn->dpa_comch->received = conn_received;
        conn->dpa_comch->sent = conn_sent;
    }
    return result;
}

bool dmesh_dpa_reuse_enabled(void)
{
    static int on = -1;
    if (on < 0) {
        const char *v = getenv("DMESH_DPA_REUSE");
        on = v != NULL && v[0] == '1';
    }
    return on;
}

int dmesh_dpa_prewarm_count(void)
{
    if (!dmesh_dpa_reuse_enabled()) return 0;
    const char *v = getenv("DMESH_DPA_PREWARM");
    int n = v != NULL ? atoi(v) : 8;
    return n < 0 ? 0 : n > DPA_THREAD_POOL_SIZE ? DPA_THREAD_POOL_SIZE : n;
}

doca_error_t dmesh_dpa_thread_prewarm(struct dmesh_doca_dpa_thread *thread,
                                      struct doca_dev *dev, struct doca_pe *pe)
{
    struct dmesh_doca_dpa_comch *comch = NULL;
    doca_dpa_dev_comch_consumer_t consumer;
    doca_dpa_dev_comch_consumer_completion_t consumer_comp;
    doca_error_t result;
    uint64_t rpc_ret;

    if (thread == NULL || !thread->started || thread->bench_mode || thread->running)
        return DOCA_ERROR_BAD_STATE;
    if (thread->kept_comch != NULL)
        return DOCA_SUCCESS;
    result = dmesh_dpa_comch_create(thread, &comch);
    if (result == DOCA_SUCCESS)
        result = dmesh_dpa_comch_init_msgqs(dev, pe, thread, comch);
    if (result == DOCA_SUCCESS)
        result = DMESH_DPA_CALL(doca_comch_consumer_get_dpa_handle(comch->send.consumer, &consumer));
    if (result == DOCA_SUCCESS)
        result = DMESH_DPA_CALL(doca_comch_consumer_completion_get_dpa_handle(comch->consumer_comp,
                                                                              &consumer_comp));
    if (result == DOCA_SUCCESS) {
        result = DMESH_DPA_CALL(doca_dpa_rpc(thread->dpa, thread_init_rpc, &rpc_ret, consumer,
                                             (uint32_t)CC_DPA_MAX_MSG_NUM, (uint64_t)0));
        if (result == DOCA_SUCCESS && rpc_ret != 0)
            result = DOCA_ERROR_IO_FAILED;
    }
    if (result == DOCA_SUCCESS) {
        /* The TLS allocation is uninitialized: an activation before the
         * first flow finds a stopped, pooled run and only re-arms. */
        struct dpa_thread_ctx idle = {
            .stopped = 1, .pooled = 1,
            .dpa_consumer_comp = consumer_comp, .dpa_consumer = consumer,
        };
        result = DMESH_DPA_CALL(doca_dpa_h2d_memcpy(thread->dpa, thread->local_storage,
                                                    &idle, sizeof(idle)));
    }
    if (result == DOCA_SUCCESS)
        result = DMESH_DPA_CALL(doca_dpa_thread_run(thread->thread));
    if (result != DOCA_SUCCESS) {
        DOCA_LOG_ERR("Failed to prewarm DPA pool thread: %s", doca_error_get_name(result));
        if (comch != NULL)
            (void)dmesh_dpa_comch_destroy_checked(thread, &comch, pe);
        return result;
    }
    /* Runnable and idle: the stop fence of a run that submitted nothing. */
    thread->running = true;
    thread->quiesced = true;
    thread->kept_comch = comch;
    return DOCA_SUCCESS;
}

bool dmesh_doca_dpa_comch_adopt(struct dmesh_conn *conn)
{
    struct dmesh_doca_dpa_thread *thread = conn->dpa_thread;
    struct dmesh_doca_dpa_comch *comch = thread ? thread->kept_comch : NULL;
    if (comch == NULL || conn->dpa_comch != NULL)
        return false;
    thread->kept_comch = NULL;
    thread->reused = true;
    comch->dma_completed = 0;
    comch->completion_error = false;
    comch->owner = conn;
    comch->received = conn_received;
    comch->sent = conn_sent;
    conn->dpa_comch = comch;
    return true;
}

bool dmesh_doca_dpa_comch_keep(struct dmesh_conn *conn)
{
    struct dmesh_doca_dpa_thread *thread = conn->dpa_thread;
    struct dmesh_doca_dpa_comch *comch = conn->dpa_comch;
    if (!dmesh_dpa_reuse_enabled() || thread == NULL || comch == NULL ||
        thread->kept_comch != NULL || !thread->started || !thread->quiesced ||
        thread->bench_mode || comch->completion_error || comch->stopping ||
        dmesh_doca_dpa_failed(thread->dpa))
        return false;
    /* The kernel finished after its stop; until the next run nothing
     * activates it, and the Arm receive tasks stay posted, unowned. */
    comch->owner = NULL;
    comch->received = NULL;
    comch->sent = NULL;
    thread->kept_comch = comch;
    thread->reused = false;
    conn->dpa_comch = NULL;
    return true;
}

doca_error_t dmesh_doca_dpa_quiesce_checked(struct dmesh_conn *conn)
{
    return conn ? dmesh_dpa_quiesce_checked(conn->dpa_thread, conn->dpa_comch,
                                          conn->objs ? conn->objs->consumer_pe : NULL) : DOCA_SUCCESS;
}
doca_error_t dmesh_doca_dpa_comch_destroy_checked(struct dmesh_conn *conn)
{
    return conn ? dmesh_dpa_comch_destroy_checked(conn->dpa_thread, &conn->dpa_comch,
                                               conn->objs ? conn->objs->consumer_pe : NULL) : DOCA_SUCCESS;
}

doca_error_t dmesh_doca_dpa_quiesce_step(struct dmesh_conn *conn)
{
    return conn ? dmesh_dpa_quiesce_step(conn->dpa_thread, conn->dpa_comch,
                                       conn->objs ? conn->objs->consumer_pe : NULL) : DOCA_SUCCESS;
}
