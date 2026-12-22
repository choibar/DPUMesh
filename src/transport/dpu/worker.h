#ifndef DMESH_WORKER_H
#define DMESH_WORKER_H

/*
 * A data worker and the flows in its slots, as the files of this directory see
 * them. worker.c opens and closes flows; forward*.c moves their bytes from the
 * host, reverse.c to the host.
 */
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

#include <doca_buf_array.h>
#include <doca_dpa.h>
#include <doca_pe.h>

#include "doca_util.h"
#include "dpa_abi.h"
#include "mailbox.h"
#include "worker_api.h"

/* A slot's part of the worker's stagings. */
#define DMESH_FORWARD_STAGING_BYTES (1024u * 1024u)
#define DMESH_REVERSE_STAGING_BYTES DMESH_WINDOW_DATA_BYTES

/* Finished forward copies the program has not taken yet. */
#define DMESH_RECEIVE_SEGMENTS 8192u

struct dmesh_worker;
struct dmesh_pod_thread;
struct dmesh_flow_thread;
struct dmesh_reverse_thread;
struct peer_authority;

/* Memory of a host process, registered here from its export descriptor. */
struct dmesh_import {
    struct doca_mmap *mmap;
    uint64_t base, bytes;
};
doca_error_t dmesh_import_create(struct doca_dev *device, const void *export,
                                 size_t export_bytes, struct dmesh_import *import);
doca_error_t dmesh_import_destroy(struct dmesh_import *import);

struct dmesh_receive_segment {
    uint32_t offset, bytes;
};

/* Host -> DPU: written by the flow's forward thread (forward.h). */
struct dmesh_forward_conn {
    bool is_open;
    struct dmesh_pod_thread *pod; /* the session's DPA thread */
    uint64_t close_deadline_ns;   /* 0 until the thread was told to stop */
    struct doca_buf_arr *ring;    /* the host's forward ring, for the DPA */
    uint8_t *staging;
    uint32_t generation; /* what this flow's copies carry */
    /* Where the DPA looks how much staging the reader gave back; NULL while no
     * thread serves the flow. */
    volatile uint64_t *staging_released;
    uint64_t received_copies;
    _Atomic bool failed;                    /* the DPA stopped the ring */
    struct dmesh_receive_segment *segments; /* ring of DMESH_RECEIVE_SEGMENTS */
    uint32_t segment_head, segment_count;
    /* SHUTDOWN: the host's stream ends after this many descriptors. */
    bool host_ended;
    uint64_t host_descriptors;
};

/* DPU -> host: read by the worker's reverse thread (reverse.h). */
struct dmesh_reverse_conn {
    uint8_t *staging;
    uint32_t generation;
    uint32_t ring_offset; /* where the next batch goes in the host's data ring */
    struct dmesh_import session_page;
    uint64_t issued, issued_bytes;       /* batches given to the thread */
    uint64_t published, published_bytes; /* ... that reached the host */
    bool end_requested, end_sent;
    uint64_t close_deadline_ns; /* 0 until the close had to wait */
};

struct dmesh_conn {
    struct dmesh_worker *worker;
    uint32_t slot;
    enum dmesh_conn_state state;
    struct dmesh_flow_key key;          /* session_id 0: the dispatcher may use the slot */
    struct dmesh_flow_request *request; /* until the flow is set up */
    struct dmesh_flow_identity identity;

    /* The last thing to tell the dispatcher, until its queue took it. */
    bool reply_pending;
    enum dmesh_mailbox_message_type reply;
    int32_t reply_status; /* errno */

    bool session_lost; /* there is no host to reply to */
    bool readers_detached, migrate_requested;
    struct dmesh_flow_counters counters; /* atomic: the dispatcher samples them */

    struct dmesh_import ring, send_memory, window; /* the host's */
    struct dmesh_forward_conn forward;
    struct dmesh_reverse_conn reverse;
};

struct dmesh_worker {
    uint32_t index, count; /* this worker, of how many */
    struct dmesh_mailbox *mailbox;
    struct peer_authority *authority; /* verified identities; NULL: none are */
    struct peer_node_worker *peer;
    struct doca_dev *device;
    struct dmesh_dpa_runtime *dpa_runtime;
    struct doca_dpa *dpa;

    /* What the worker waits on: an epoll set of its mailbox and its engines. */
    int wait_fd;
    struct doca_pe *engines[DMESH_MAX_CONNECTIONS]; /* each has a flow at least */
    uint32_t engine_count, next_engine;

    struct dmesh_region forward_staging, reverse_staging; /* one part per slot */
    struct dmesh_reverse_thread *reverse_thread;

    uint32_t last_generation;
    bool migrations_pending;
    struct dmesh_worker_counters counters;
    struct dmesh_conn conns[DMESH_MAX_CONNECTIONS];
};

/* The flow cannot go on: the host gets `status` (errno) and closes it. */
void dmesh_conn_fail(struct dmesh_conn *conn, int32_t status);

/* A progress engine, once its contexts run, joins what the worker waits on and
 * progresses, and leaves it before they stop. */
doca_error_t dmesh_worker_add_engine(struct dmesh_worker *worker, struct doca_pe *engine);
void dmesh_worker_remove_engine(struct dmesh_worker *worker, struct doca_pe *engine);

/* Creates a worker that has not started; `mailbox` and `authority` are the
 * dispatcher's to set. */
doca_error_t dmesh_worker_create(const char *device_pci, uint32_t index, uint32_t count,
                                 struct dmesh_worker **worker);

#endif
