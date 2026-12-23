#ifndef DMESH_DPA_ABI_H
#define DMESH_DPA_ABI_H

/*
 * What the Arm side and the DPA kernels (device/) share: each kernel's local
 * storage, the rings and status lines between them, and the messages a copy
 * carries. Host memory is described in shared_memory.h.
 *
 * Every structure uses fixed-width integers, so both compilers agree on the
 * layout, and every cache line that is written while a kernel runs has one
 * writer. DOCA handles are the 64-bit (mmaps: 32-bit) values of the DPA device
 * API.
 */
#include <stddef.h>
#include <stdint.h>

#include "shared_memory.h"

/* Data flows one worker serves: its connection slots. */
#define DMESH_MAX_CONNECTIONS 64u

/* Entries of a forward thread's producer and completion queues, and the copies
 * it keeps in flight, which must fit both. */
#define DMESH_DPA_QUEUE_ENTRIES 512u
#define DMESH_DPA_MAX_INFLIGHT  128u
_Static_assert(DMESH_DPA_MAX_INFLIGHT <= DMESH_DPA_QUEUE_ENTRIES, "copies fit the queues");

/* The immediate of every forward copy: it reaches the flow's worker after the
 * copy's bytes. The generation tells a slot's successive flows apart. */
struct dmesh_copy_done {
    uint16_t slot; /* connection slot on the worker */
    uint16_t ring; /* the session's */
    uint32_t generation;
    uint32_t offset; /* of the copy in the flow's staging */
    uint32_t bytes;
};
_Static_assert(sizeof(struct dmesh_copy_done) == 16, "fits a copy's immediate");

/* Why a forward ring stopped (struct dmesh_forward_control.error). */
enum dmesh_forward_error {
    DMESH_FORWARD_ERROR_TAIL = 1,       /* the tail moved back or past the ring */
    DMESH_FORWARD_ERROR_DESCRIPTOR = 2, /* size or address outside the send memory */
    DMESH_FORWARD_ERROR_COPY = 3,       /* a copy completed with an error */
};

/* What a forward kernel needs to copy one flow's ring. */
struct dmesh_forward_source {
    uint64_t ring;         /* buf array: [0] = control, [1..] = descriptors */
    uint64_t host_mmap;    /* the send memory, the copies' source */
    uint64_t send_address; /* its range, which every descriptor must stay in */
    uint64_t send_bytes;
    uint64_t staging_mmap; /* the flow's staging, the copies' destination */
    uint64_t staging_address;
    uint64_t staging_bytes;
    uint32_t slot, generation; /* echoed in every struct dmesh_copy_done */
};
_Static_assert(sizeof(struct dmesh_forward_source) == 64, "one line");

/* ------------------------------------------------------------------------
 * Forward, one thread per pod (device/forward_kernel.c, run_forward)
 *
 * A thread serves every forward ring of one host session, the process of one
 * pod, and of no other: ring r is the session's flow r + 1, on whichever worker
 * that flow landed. A pod's rings only ever wait behind the
 * same pod's copies, and a copy that never completes (its host process died)
 * stops only that pod's flows.
 *
 * The thread reads the session page's tail table, one read per sixteen flows,
 * and visits only the rings whose tail moved. It has one producer and a
 * consumer on every worker that owns one of its rings; completions stay in
 * submission order, so one FIFO matches them to their rings.
 *
 * The Arm fills a ring's line while its command is NONE, then stores OPEN, then
 * advances command_count; the kernel looks at the commands only when that
 * moved. CLOSE goes the same way: the kernel stops copying and reports CLOSED
 * once the ring's last copy completed.
 *
 * The kernel publishes its status into Arm memory, and the readers of the
 * rings' staging return it with a store beside it, which the kernel reads only
 * when a ring runs out of staging. Neither goes through local storage: reading
 * a running thread's local storage from the Arm stalls the reader for
 * milliseconds.
 * ------------------------------------------------------------------------ */
#define DMESH_POD_RINGS DMESH_MAX_FLOWS
#define DMESH_POD_TURN  32u /* descriptors a ring gets per visit */

enum dmesh_ring_command { /* Arm */
                          DMESH_RING_NONE = 0,
                          DMESH_RING_OPEN = 1,
                          DMESH_RING_CLOSE = 2,
};

enum dmesh_ring_phase { /* DPA */
                        DMESH_RING_IDLE = 0,
                        DMESH_RING_ACTIVE = 1,
                        DMESH_RING_FAILED = 2, /* no new copies; see `error` */
                        DMESH_RING_CLOSED = 3, /* no copy left in flight */
};

struct dmesh_pod_ring { /* Arm */
    struct dmesh_forward_source source;
    uint64_t consumer; /* id of the ring's worker's consumer */
    volatile uint64_t command;
    uint64_t reserved[6];
};

struct dmesh_pod_ring_status { /* DPA, one line per ring */
    uint64_t staging_offset;   /* of the next copy */
    uint64_t submitted;
    uint64_t completed;
    uint64_t completed_bytes;
    uint64_t inflight;
    uint64_t failed_copies;  /* they sent no message */
    volatile uint64_t phase; /* enum dmesh_ring_phase */
    uint64_t error;          /* enum dmesh_forward_error */
};

/* The kernel publishes the two header lines at the end of every activation and
 * when it stops, a ring's line when the ring failed or closed. */
struct dmesh_pod_status {
    uint64_t passes;
    uint64_t tail_reads; /* tail table lines read from host memory */
    uint64_t visits;     /* rings visited because their tail moved */
    uint64_t copies;
    uint64_t credit_waits; /* visits cut short: the worker posted no receive */
    uint64_t fifo_full;    /* passes cut short: DMESH_DPA_MAX_INFLIGHT copies */
    uint64_t failed_copies;
    uint64_t stray_completions;

    uint64_t fifo_head, fifo_tail;
    uint64_t next_ring;                 /* where the next pass starts */
    uint64_t open_rings, closing_rings; /* bit per ring */
    uint64_t commands_seen;
    uint64_t oldest_copy_us; /* age of the oldest copy in flight */
    volatile uint64_t stopped;

    struct dmesh_pod_ring_status rings[DMESH_POD_RINGS];
};

struct dmesh_pod_shared {                                /* Arm memory of one thread */
    struct dmesh_pod_status status;                      /* DPA */
    volatile uint64_t staging_released[DMESH_POD_RINGS]; /* Arm */
};

struct dmesh_pod_thread_state {
    /* Arm. After the thread runs, only command_count and stop change. */
    uint64_t producer, completion;
    uint64_t tails;                       /* buf array over the tail table, one line per buf */
    uint64_t shared_mmap, shared_address; /* struct dmesh_pod_shared */
    volatile uint64_t command_count;
    volatile uint64_t stop;
    uint64_t reserved;

    struct dmesh_pod_status status; /* DPA: published into the shared memory */
    struct {
        uint32_t ring, bytes;
        uint64_t submitted_us;
    } fifo[DMESH_DPA_MAX_INFLIGHT];             /* DPA: copies in submission order */
    uint64_t staging_released[DMESH_POD_RINGS]; /* DPA: as last read */

    struct dmesh_pod_ring rings[DMESH_POD_RINGS]; /* Arm */
};

_Static_assert(sizeof(struct dmesh_pod_ring) == 128 &&
                   sizeof(struct dmesh_pod_ring_status) == 64 &&
                   offsetof(struct dmesh_pod_status, fifo_head) == 64 &&
                   offsetof(struct dmesh_pod_status, rings) == 128 &&
                   offsetof(struct dmesh_pod_shared, staging_released) % 64 == 0 &&
                   offsetof(struct dmesh_pod_thread_state, status) == 64 &&
                   offsetof(struct dmesh_pod_thread_state, rings) % 64 == 0,
               "one writer per cache line");
_Static_assert(DMESH_POD_RINGS <= 64, "the ring masks are 64-bit");

/* ------------------------------------------------------------------------
 * Reverse, one thread per worker (device/reverse_kernel.c, run_reverse)
 *
 * The worker appends one entry per batch to the thread's ring in Arm memory.
 * The thread copies the batch from the flow's staging into the host's window on
 * the flow's own queue; once the copy completed and the flow's earlier batches
 * were published, it stores the batch's descriptor in the window (the sequence
 * last), a new value in the flow's wake word, and the flow's progress in the
 * worker's memory. An entry without bytes is the end of stream. No processor
 * takes part in the copy or the wake.
 *
 * Room: a batch starts when its descriptor slot is free (one slot stays for the
 * end of stream) and the data ring holds it, counting what the host has not
 * read, the batch, and the ring's end that a wrap left unused while the host
 * has not read past it. The host's cursor is read again only when the value
 * read last leaves too little room, at doubling intervals while it still does.
 * A cursor beyond what the thread published counts as what it published. The
 * worker does not look at the host: staging it cannot reuse yet holds a flow
 * back.
 *
 * Queues: a copy into the memory of a host process that died never completes,
 * and neither does any copy behind it on its queue, so each flow has a queue of
 * its own; the queues share the thread's completion queue, and a completion
 * names its queue. The worker keeps a flow below DMESH_REVERSE_DEPTH batches,
 * so the thread can always take the next entry. After a failed copy the flow's
 * generation appears in `failed` and nothing more is published. Generations
 * keep a slot's next flow from reading its last one's lines. An entry with
 * sequence 0 retires the slot's queue: once the thread took it, no completion
 * of that queue matches a flow, and the worker may destroy it.
 * ------------------------------------------------------------------------ */
#define DMESH_REVERSE_RING_SIZE 1024u
#define DMESH_REVERSE_DEPTH     DMESH_WINDOW_BATCHES /* a flow's batches in flight */
/* Every queue full, and the flush of queues replaced meanwhile. */
#define DMESH_REVERSE_COMPLETIONS (2u * DMESH_MAX_CONNECTIONS * DMESH_REVERSE_DEPTH)

/* struct dmesh_reverse_progress.published: generation << 40 | sequence */
#define DMESH_GENERATION_SHIFT 40
#define DMESH_GENERATION_MASK  0xffffffu

struct dmesh_reverse_entry { /* Arm -> DPA, one line per batch */
    uint32_t slot;
    uint32_t generation;
    uint64_t sequence; /* the flow's batch number, from 1; 0 retires the slot's queue */
    uint32_t bytes;    /* 0 = end of stream */
    uint32_t offset;   /* in the window's data ring */
    uint64_t staging_address;
    uint64_t total_bytes; /* the flow's bytes up to and including this batch */
    uint64_t reserved[3];
};

struct dmesh_reverse_flow { /* Arm -> DPA, one line per slot, before its first entry */
    uint64_t queue;
    uint32_t generation;
    uint32_t queue_id; /* what the queue's completions carry */
    uint32_t staging_mmap, window_mmap, session_page_mmap;
    uint32_t ring_bytes; /* of the data ring, as the worker places batches in it */
    uint64_t window_address;
    uint64_t wake_word_address;
    uint64_t reserved[2];
};

struct dmesh_reverse_progress { /* DPA -> Arm, one line per slot */
    volatile uint64_t published;
    volatile uint64_t published_bytes;
    volatile uint64_t failed; /* generation of a flow whose copy failed */
    uint64_t reserved[5];
};

struct dmesh_reverse_shared { /* Arm memory of one worker's thread */
    volatile uint64_t tail;   /* Arm: entries appended */
    uint64_t reserved[7];
    volatile uint64_t head; /* DPA: entries taken */
    volatile uint64_t copies, batches, passes, activations, stale_completions, failed_copies,
        cursor_reads; /* DPA: totals, once per activation */
    struct dmesh_reverse_progress progress[DMESH_MAX_CONNECTIONS];
    struct dmesh_reverse_flow flows[DMESH_MAX_CONNECTIONS];
    struct dmesh_reverse_entry ring[DMESH_REVERSE_RING_SIZE];
};

struct dmesh_reverse_batch {
    uint32_t bytes, offset;
    uint64_t total_bytes;
};

struct dmesh_reverse_flow_state { /* DPA: what the thread knows of a slot's flow */
    struct dmesh_reverse_flow line;
    uint32_t failed;
    uint32_t ring_end;     /* end of the last batch started */
    uint32_t gap;          /* the ring's end that the last wrap left unused */
    uint64_t gap_sequence; /* the batch that wrapped: until the host read the one
                            * before it, the gap is taken */
    /* published <= started <= taken, all batch numbers. */
    uint64_t published, started, taken;
    uint64_t completed_copies; /* of started batches not published yet */
    uint64_t published_bytes;
    uint64_t consumed, consumed_bytes; /* the host's cursor as last read */
    uint64_t cursor_read_us, cursor_wait_us;
    struct dmesh_reverse_batch batches[DMESH_REVERSE_DEPTH] __attribute__((aligned(64)));
    uint64_t staging_address[DMESH_REVERSE_DEPTH]; /* of batches that wait for room */
} __attribute__((aligned(64)));

struct dmesh_reverse_thread_state {
    /* Arm, before the thread runs. */
    uint64_t completion;
    uint64_t shared_mmap, shared_address; /* struct dmesh_reverse_shared */
    uint64_t wake_tag; /* worker index + 1: the high bits of its wake values */
    /* DPA */
    uint64_t head, copies, batches, passes, activations, stale_completions, failed_copies,
        cursor_reads;
    uint64_t waiting; /* bit per slot with batches taken but not started */
    struct dmesh_reverse_flow_state flows[DMESH_MAX_CONNECTIONS] __attribute__((aligned(64)));
};

_Static_assert(sizeof(struct dmesh_reverse_entry) == 64 &&
                   sizeof(struct dmesh_reverse_flow) == 64 &&
                   sizeof(struct dmesh_reverse_progress) == 64 &&
                   offsetof(struct dmesh_reverse_shared, head) == 64 &&
                   offsetof(struct dmesh_reverse_shared, progress) == 128,
               "one writer per cache line");
_Static_assert(DMESH_MAX_CONNECTIONS <= 64, "the waiting mask is 64-bit");

#endif
