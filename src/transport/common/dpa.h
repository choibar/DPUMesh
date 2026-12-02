#ifndef DPA_H_
#define DPA_H_

#include <stdbool.h>
#include "dpa_runtime.h"
#include <doca_dpa.h>
#include <doca_ctx.h>
#include <doca_pe.h>
#include <doca_buf_array.h>
// #include <doca_dpa_dev.h>
// #include <doca_dpa_dev_comch_msgq.h>

#define CC_DPA_MAX_MSG_NUM  512

/* Per-worker per-flow thread limit. Pre-created only with mux disabled;
 * mux mode uses session threads and allocates legacy flow threads on demand.
 * Each worker owns private slots in a process-wide shared DPA context. */
#define DPA_THREAD_POOL_SIZE 64

/* Measurement only (docs/2026-10-13_dpa-mux-probe.md): DMESH_DPA_PIN_EU_BASE=b
 * pins pool thread i of worker w to EU b + w * DPA_THREAD_POOL_SIZE + i, to keep
 * a test run off EUs another DPA process on the same chip holds. Unset, the
 * scheduler places every thread, as in normal operation. */

struct objects;
struct doca_comch_connection;

/* DOCA DPA thread related objects */
struct dmesh_conn;
struct objects;
struct dmesh_dma_engine;

struct dmesh_doca_dpa_thread {
    struct doca_dpa *dpa;           /* DOCA DPA */
    struct doca_dpa_thread *thread; /* DPA thread */
    bool started;                  /* SDK start succeeded; partial creation is not allocatable */
    bool running, quiesced;        /* run attempted; explicit DMA close fence completed */
    /* Stop handshake of the current run, advanced by dmesh_doca_dpa_quiesce_step(). */
    bool stop_sent, submitted_known;
    uint64_t submitted;             /* DMA copies the kernel issued before it stopped */
    uint64_t quiesce_deadline_ns;   /* CLOCK_MONOTONIC; the handshake fails after it */
    doca_dpa_dev_uintptr_t local_storage; /* owned DPA TLS allocation */
    doca_dpa_dev_uintptr_t buf;     /* buffer to be used by DPA thread */
    uint32_t bench_mode;           /* CPU launch selection; 0 = native kernel */
    uint32_t pin_eu;               /* measurement only: exact EU + 1; 0 = the scheduler places it */
	doca_dpa_dev_buf_arr_t dpa_buf_arr; /* DPA buffer array */
    /* DMESH_DPA_REUSE=1: a closed flow leaves its completions and msgqs here,
     * and the thread started, for the next flow on this slot, so flow open
     * and close create and destroy no SDK objects (no firmware commands). */
    struct dmesh_doca_dpa_comch *kept_comch;
    bool reused;                   /* this run adopted kept_comch */
    /* The same for the flow's DMA engine (DPU side, opaque here). */
    struct dmesh_dma_engine *kept_dma;
};

/* Per-flow threads sharing one doca_dpa instance. Non-mux mode pre-creates
 * them; mux mode starts empty and only legacy flows allocate slots here.
 * owner[i] tracks which connection holds slot i. */
struct dmesh_dpa_thread_pool {
    struct doca_dpa *dpa;                          /* borrowed shared context */
    struct dmesh_dpa_runtime *runtime;             /* worker lease */
    int size;                                      /* number of usable slots */
    struct dmesh_doca_dpa_thread threads[DPA_THREAD_POOL_SIZE];
    struct dmesh_conn *owner[DPA_THREAD_POOL_SIZE]; /* NULL = free */
    /* Destroys a kept DMA engine; set by the DPU side that keeps them. */
    doca_error_t (*release_kept_dma)(struct objects *objs, struct dmesh_dma_engine *engine);
};

struct dmesh_doca_dpa_msgq {
	struct doca_pe *pe;
	struct doca_comch_msgq *msgq;	      /**< The DOCA Comch MsgQ */
	struct doca_comch_producer *producer; /**< The DOCA Comch Producer */
	struct doca_comch_consumer *consumer; /**< The DOCA Comch Consumer */
	bool started;                       /* MsgQ start succeeded; retained across cleanup retry */
	bool is_send;			      /**< Indicates if MsgQ is used for sending from DPU to DPA */
	
	/* variables to measure latency of msgq */	
	long unsigned int send_start_time_ns;  /**< Timestamp when the first send message is posted */
	long unsigned int send_end_time_ns;	/**< Timestamp when the last send message is completed */
	int msg_cnt;
	uint64_t total_ns;
	bool completed;
};

struct dmesh_doca_dpa_comch {
    void *owner;
    void (*received)(void *owner, uint32_t pos, uint32_t len, uint32_t count);
    /* Set instead of `received` to take every DPA message as it arrived
     * (the mux threads' messages carry their own format). */
    void (*raw_received)(void *owner, const void *msg, uint32_t len);
    void (*sent)(void *owner);
    uint64_t dma_completed;         /* one immediate message after each DMA copy */
    bool completion_error, stopping;
    bool producer_comp_started, consumer_comp_started;
	struct dmesh_doca_dpa_msgq send;			      /**< MsgQ used to send message from DPU to DPA */
	struct doca_dpa_completion *producer_comp;	      /**< The producer completion context used by DPA */
	struct dmesh_doca_dpa_msgq recv;			      /**< MsgQ used to receive message DPA */
	struct doca_comch_consumer_completion *consumer_comp; /**< The consumer completion context used by DPA */
};

/* Small execution endpoint shared by host reverse DMA and DPU helpers.
 * PE/thread/completions must retire before the owner or its mappings. */
#define DMESH_RECV_SEG_MAX 8192
struct dmesh_recv_seg { uint32_t pos, len; };
struct dmesh_dpa_endpoint {
    struct doca_pe *pe;
    struct dmesh_doca_dpa_thread *dpa_thread;
    struct dmesh_doca_dpa_comch *dpa_comch;
    struct doca_buf_arr *buf_arr;
    struct dmesh_recv_seg *recv_segs;
    int recv_seg_head, recv_seg_cnt;
    long recv_seg_dropped;
};

doca_error_t dmesh_dpa_comch_create(struct dmesh_doca_dpa_thread *thread,
                                   struct dmesh_doca_dpa_comch **out);
/* Both msgqs of a created comch (comch_msgq.c). */
doca_error_t dmesh_dpa_comch_init_msgqs(struct doca_dev *dev, struct doca_pe *pe,
                                       struct dmesh_doca_dpa_thread *thread,
                                       struct dmesh_doca_dpa_comch *comch);
doca_error_t dmesh_dpa_quiesce_step(struct dmesh_doca_dpa_thread *thread,
                                   struct dmesh_doca_dpa_comch *comch, struct doca_pe *pe);
doca_error_t dmesh_dpa_quiesce_checked(struct dmesh_doca_dpa_thread *thread,
                                      struct dmesh_doca_dpa_comch *comch, struct doca_pe *pe);
doca_error_t dmesh_dpa_comch_destroy_checked(struct dmesh_doca_dpa_thread *thread,
                                            struct dmesh_doca_dpa_comch **comch, struct doca_pe *pe);

struct dmesh_doca_dpa_msgq_create_attr {
	struct doca_dev *dev; /**< A doca device representing the emulation manager */
	struct doca_dpa *dpa; /**< DOCA DPA for accessing DPA resources */
	bool is_send;	      /**< If MsgQ is used to send to DPA or receive from DPA */
	uint32_t max_num_msg; /**< The maximal number of messages that can be sent/received */
	struct doca_comch_consumer_completion *consumer_comp; /**< Consumer completion context used by DPA to poll
								 arrival of messages */
	struct doca_dpa_completion *producer_comp; /**< Producer completion context used by DPA to poll completion of
						      send message */
	struct doca_pe *pe;			   /**< Progress engine to be used by DPU consumer and producer */
	doca_ctx_state_changed_callback_t ctx_state_changed_cb; /**< Callback invoked once consumer/producer state
								   changes */
	void *ctx_user_data; /**< The user data to associate with the producer/consumer */
};

void dmesh_doca_dpa_comch_msgq_ctx_state_changed_cb(const union doca_data user_data,
							  struct doca_ctx *ctx,
							  enum doca_ctx_states prev_state,
							  enum doca_ctx_states next_state);

doca_error_t
init_dpa_objects(struct objects *objs);

/* Pre-create all pool threads on the shared DPA instance (call once, after
 * init_dpa_objects and before any host connection is served). */
doca_error_t
dmesh_dpa_thread_pool_init(struct objects *objs);

/* Assign a free pool thread to a connection, creating a slot on demand when
 * only the shared DPA context was initialized. Returns NULL on exhaustion or
 * failure. Recycled slots recreate SDK resources. */
struct dmesh_doca_dpa_thread *
dmesh_dpa_thread_pool_alloc(struct objects *objs, struct dmesh_conn *conn);

/* Return the thread owned by a connection back to the pool (no-op if none). */
void
dmesh_dpa_thread_pool_release(struct objects *objs, struct dmesh_conn *conn);

doca_error_t
launch_dpa_kernel(struct dmesh_doca_dpa_thread *dpa_thread);

doca_error_t
dmesh_doca_dpa_msgq_create(const struct dmesh_doca_dpa_msgq_create_attr *attr,
                            struct dmesh_doca_dpa_msgq *msgq);

doca_error_t
dmesh_doca_dpa_thread_create(struct dmesh_doca_dpa_thread *dpa_thread);

/* Explicit benchmark entry/TLS allocation; native create stays native. */
doca_error_t
dmesh_doca_dpa_bench_thread_create(struct dmesh_doca_dpa_thread *thread, uint32_t mode);

struct objects;
struct dmesh_conn;
doca_error_t
dmesh_doca_dpa_comch_create(struct dmesh_conn *conn);

/* DMESH_DPA_REUSE=1: pooled threads keep their completions and msgqs. */
bool dmesh_dpa_reuse_enabled(void);
/* Adopts the comch the slot's previous flow kept; false if there is none. */
bool dmesh_doca_dpa_comch_adopt(struct dmesh_conn *conn);
/* After a successful quiesce: keeps the comch and the started thread on the
 * slot instead of destroying them; false if they must be destroyed. */
bool dmesh_doca_dpa_comch_keep(struct dmesh_conn *conn);
/* Pool slots to prepare at startup (DMESH_DPA_PREWARM, default 8; reuse only). */
int dmesh_dpa_prewarm_count(void);
/* Prepares an idle pool thread for reuse before any flow: its completions
 * and msgqs, the consumer's receive credits, and a runnable kernel that
 * waits stopped for the first flow's request. */
doca_error_t dmesh_dpa_thread_prewarm(struct dmesh_doca_dpa_thread *thread,
                                      struct doca_dev *dev, struct doca_pe *pe);

/* Upper bound on one stop handshake. A kernel that has not stopped by then is
 * treated as stuck: its flow keeps its objects instead of releasing them. */
#ifndef DMESH_DPA_QUIESCE_TIMEOUT_MS
#define DMESH_DPA_QUIESCE_TIMEOUT_MS 1000
#endif

/* Checked native-flow teardown. Quiesce verifies both kernel exit and receipt
 * of every issued DMA completion before any mapping can be released. Each
 * destroy preserves failed objects for retry; none releases a pool slot.
 * quiesce_step advances the handshake by one read and returns DOCA_ERROR_AGAIN
 * while it is pending, so an event loop never waits in it; quiesce_checked
 * repeats it until it settles. Both return DOCA_ERROR_TIME_OUT once
 * DMESH_DPA_QUIESCE_TIMEOUT_MS has passed and DOCA_ERROR_BAD_STATE when the DPA
 * context has failed. */
doca_error_t dmesh_doca_dpa_quiesce_step(struct dmesh_conn *conn);
doca_error_t dmesh_doca_dpa_quiesce_checked(struct dmesh_conn *conn);
/* True once the DPA context reports a device-side error, after which its
 * threads no longer run; the first detection in a process is logged. */
bool dmesh_doca_dpa_failed(struct doca_dpa *dpa);
doca_error_t dmesh_doca_dpa_comch_destroy_checked(struct dmesh_conn *conn);
doca_error_t dmesh_doca_dpa_thread_destroy_checked(struct dmesh_doca_dpa_thread *thread);

/* Teardown counterparts (per-connection reuse without a proxy restart) */
void
dmesh_doca_dpa_comch_destroy(struct dmesh_conn *conn);
void dmesh_doca_dpa_comch_stop(struct dmesh_conn *conn);
/* Signal the kernel poll loop to exit, wait for the ack, then stop the thread
 * (must precede comch/thread destruction - a hot thread cannot be stopped). */
void
dmesh_doca_dpa_thread_quiesce(struct dmesh_doca_dpa_thread *dpa_thread);

void
dmesh_doca_dpa_thread_stop_only(struct dmesh_doca_dpa_thread *dpa_thread);

void
dmesh_doca_dpa_thread_destroy(struct dmesh_doca_dpa_thread *dpa_thread);

doca_error_t
dmesh_doca_run_dpa_thread(struct dmesh_conn *conn);

doca_error_t 
dmesh_doca_dpa_msgq_send(struct dmesh_doca_dpa_msgq *msgq, void *msg, uint32_t msg_size);

doca_error_t 
dmesh_doca_dpa_msgq_send_bulk(struct dmesh_doca_dpa_msgq *msgq, uint32_t num_msg,
                                void *msg, uint32_t msg_size);

doca_error_t
setup_dpa_buf_array(struct dmesh_conn *conn, size_t num_elem, struct doca_mmap *mmap);

/* One completed forward copy of `conn`: [pos, pos + len) of its staging. */
void dmesh_doca_conn_received(struct dmesh_conn *conn, uint32_t pos, uint32_t len, uint32_t count);					
#endif
