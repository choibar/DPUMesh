#ifndef DMESH_FORWARD_H
#define DMESH_FORWARD_H

/*
 * Host -> DPU, the Arm side of device/forward_kernel.c. A DPA thread copies what
 * a flow's forward ring names into the flow's staging and tells the flow's worker
 * with one message per copy (struct dmesh_copy_done).
 *
 * One DPA thread serves a host session, that is one pod's process: all its flows,
 * on whichever worker they landed. The execution units in use grow with pods,
 * not with flows. forward.c holds a flow's receive state and the copy messages,
 * forward_pod.c the threads.
 */
#include <doca_comch_consumer.h>
#include <doca_comch_msgq.h>
#include <doca_comch_producer.h>

#include "dpa_thread.h"
#include "worker.h"

/* A flow's buffers and generation, around the time a thread serves it. */
doca_error_t dmesh_forward_conn_init(struct dmesh_conn *conn);
doca_error_t dmesh_forward_conn_destroy(struct dmesh_conn *conn);

/* Starts copying the ring of a flow whose memory is imported. */
doca_error_t dmesh_forward_open(struct dmesh_conn *conn);
/* Stops it, a step per call: DOCA_ERROR_AGAIN until the DPA has finished and
 * every finished copy's message has arrived, DOCA_ERROR_TIME_OUT after a second,
 * when the flow keeps its slot and memory. */
doca_error_t dmesh_forward_close(struct dmesh_conn *conn);
/* Checks the process's threads; runs with every advance of a worker. */
void dmesh_forward_watch(struct dmesh_worker *worker);

/* What the kernel needs to copy the flow's ring. */
doca_error_t dmesh_forward_fill_source(struct dmesh_conn *conn,
                                       struct dmesh_forward_source *source);

/* An array of `count` elements over imported memory, for the DPA to read. */
doca_error_t dmesh_forward_buf_array_create(struct doca_dpa *dpa, struct doca_mmap *mmap,
                                            size_t offset, size_t element_bytes, size_t count,
                                            struct doca_buf_arr **array, uint64_t *handle);

/*
 * The copy messages: a MsgQ with one producer on a DPA thread and a consumer on
 * every worker that owns one of the thread's flows.
 */
struct dmesh_copy_consumer {
    struct dmesh_worker *worker;
    /* The consumer's alone. An event names the completion queue it came from,
     * and an armed engine still reads it after that queue is gone. With an engine
     * of its own, what a consumer leaves unread ends with it. */
    struct doca_pe *engine;
    struct doca_comch_consumer *consumer;
    uint32_t id;       /* how the producer names it */
    unsigned receives; /* allocated, posted or not */
    bool is_stopping;
    uint64_t received, stale, errors; /* messages */
};

struct dmesh_copy_channel {
    struct doca_comch_msgq *msgq;
    bool is_started;
    struct doca_comch_producer *producer;
};

doca_error_t dmesh_copy_channel_create(struct doca_dev *device, struct doca_dpa *dpa,
                                       unsigned consumers, struct dmesh_copy_channel *channel);
/* After its first consumer: the producer, whose copies complete on `thread`. */
doca_error_t dmesh_copy_channel_add_producer(struct dmesh_copy_channel *channel,
                                             struct dmesh_dpa_thread *thread, uint64_t *handle);
/* After its consumers are gone. */
doca_error_t dmesh_copy_channel_destroy(struct dmesh_copy_channel *channel);

/* On the worker's thread. After a failure, destroy frees what exists; a failed
 * destroy can be tried again. */
doca_error_t dmesh_copy_consumer_create(struct dmesh_copy_consumer *consumer,
                                        struct dmesh_worker *worker,
                                        struct dmesh_copy_channel *channel, unsigned receives);
doca_error_t dmesh_copy_consumer_destroy(struct dmesh_copy_consumer *consumer);

#endif
