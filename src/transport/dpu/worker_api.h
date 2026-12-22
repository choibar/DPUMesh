#ifndef DMESH_WORKER_API_H
#define DMESH_WORKER_API_H

/*
 * The DPU library as its programs use it: the proxy (linkerd/doca binds these
 * functions), apps/dma_bench and apps/dmesh-router-cpp.
 *
 * dmesh_workers_create() opens the Comch endpoints that host processes connect
 * to, starts the dispatcher thread that places their flows, and returns the data
 * workers. Each worker then belongs to one thread, which alone calls the
 * functions below that take it:
 *
 *   dmesh_worker_start(worker);
 *   for (;;) {
 *       dmesh_worker_arm(worker);                  // unless it polls
 *       dmesh_worker_drain(worker, budget);
 *       (stop using the slots that are DMESH_CONN_CLOSING, and say so)
 *       dmesh_worker_advance(worker);
 *       (serve the slots that are DMESH_CONN_RUNNING)
 *       (wait for dmesh_worker_fd(worker) to become readable)
 *   }
 *
 * A flow occupies one slot of its worker from OPEN to CLOSED. Its bytes stay in
 * two stagings the program reads and writes in place: host bytes arrive in the
 * forward staging, and what the program puts into the reverse staging is copied
 * to the host.
 */
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <doca_error.h>

#include "session_protocol.h"

#ifdef __cplusplus
extern "C" {
#endif

struct dmesh_worker;

/* Names one flow for as long as the process lives. */
struct dmesh_flow_key {
    uint64_t session_id, session_epoch; /* the host process's session */
    uint32_t flow_id, generation;
};
static inline bool dmesh_flow_same_key(const struct dmesh_flow_key *a,
                                       const struct dmesh_flow_key *b)
{
    return a->session_id == b->session_id && a->session_epoch == b->session_epoch &&
           a->flow_id == b->flow_id && a->generation == b->generation;
}

/* The numbers are part of the interface (linkerd/doca/src/driver.rs). */
enum dmesh_conn_state {
    DMESH_CONN_FREE = 0,
    DMESH_CONN_OPENING = 1, /* its OPEN arrived; the next advance sets it up */
    DMESH_CONN_RUNNING = 2,
    DMESH_CONN_ERROR = 3,   /* the host was told, and closes it */
    DMESH_CONN_CLOSING = 4, /* waits for dmesh_conn_readers_detached, then for its copies */
};

/* Creates `count` workers; without them the program cannot go on, so a failure
 * leaves what was created. `device_pci` is the DPU's function and
 * `representor_pci` the host function whose processes connect, under the names
 * DPUMesh0..DPUMesh<count - 1>, or `server_name` when there is one worker.
 * DMESH_FUNCTIONS adds one endpoint per host function given to a Pod: a comma
 * list of vhca ids, or "host-sf" for every host SF. */
doca_error_t dmesh_workers_create(const char *device_pci, const char *representor_pci,
                                  const char *server_name, uint32_t count,
                                  struct dmesh_worker **workers);
/* The worker takes no more flows. Its DPA threads run, and its memory stays, until
 * the process ends. */
void dmesh_worker_stop(struct dmesh_worker *worker);

/* On the worker's own thread, once, before the functions below: its DPA
 * threads, stagings and wait descriptor. */
doca_error_t dmesh_worker_start(struct dmesh_worker *worker);
uint32_t dmesh_worker_index(const struct dmesh_worker *worker);
/* Readable when there is something to drain, after an arm. */
int dmesh_worker_fd(const struct dmesh_worker *worker);
doca_error_t dmesh_worker_arm(struct dmesh_worker *worker);
/* Takes the dispatcher's commands and up to `budget` finished copies, and
 * returns how many copies. With the full budget there may be more. */
int dmesh_worker_drain(struct dmesh_worker *worker, int budget);
/* Moves every slot's set-up, replies and tear-down one step on. */
void dmesh_worker_advance(struct dmesh_worker *worker);

struct dmesh_worker_counters {
    uint64_t received_copies, received_bytes;
};
struct dmesh_worker_counters dmesh_worker_get_counters(const struct dmesh_worker *worker);

/* Asks for a connection to the host server at ip:port on this worker (network
 * and host byte order). DOCA_ERROR_AGAIN when the request did not fit. */
doca_error_t dmesh_worker_request_backend(struct dmesh_worker *worker, uint32_t ip,
                                          uint16_t port);
/* Whether a host process listens, or did until recently, on ip:port. Any
 * thread. */
bool dmesh_listener_known(uint32_t ip, uint16_t port);

/* ------------------------------------------------------------------------
 * Slots: 0 .. dmesh_worker_slots() - 1
 * ------------------------------------------------------------------------ */
uint32_t dmesh_worker_slots(void);
enum dmesh_conn_state dmesh_conn_get_state(const struct dmesh_worker *worker, uint32_t slot);
struct dmesh_flow_key dmesh_conn_get_key(const struct dmesh_worker *worker, uint32_t slot);
/* Valid from RUNNING until the slot is FREE. */
const struct dmesh_flow_identity *dmesh_conn_get_identity(const struct dmesh_worker *worker,
                                                          uint32_t slot);
/* Of a CLOSING slot: the program holds no pointer into its stagings any more. */
void dmesh_conn_readers_detached(struct dmesh_worker *worker, uint32_t slot);

/* Host -> DPU. A finished copy is a range of the forward staging: receive
 * returns the ranges in stream order, DOCA_ERROR_EMPTY when there is none yet
 * and DOCA_ERROR_SHUTDOWN after the host's last byte. The staging is a ring; the
 * program returns everything before `offset` with release. */
const uint8_t *dmesh_conn_forward_staging(const struct dmesh_worker *worker, uint32_t slot,
                                          size_t *bytes);
doca_error_t dmesh_conn_receive(struct dmesh_worker *worker, uint32_t slot, uint32_t *offset,
                                uint32_t *bytes);
void dmesh_conn_release(struct dmesh_worker *worker, uint32_t slot, uint32_t offset);

/* DPU -> host. NULL while the slot is not RUNNING. */
uint8_t *dmesh_conn_reverse_staging(const struct dmesh_worker *worker, uint32_t slot,
                                    size_t *bytes);
/* Sends bytes that lie at `offset` of the reverse staging, without crossing its
 * end. Returns how many were accepted, less than `bytes` while the flow or the
 * DPA thread has too much in flight, or -1 when the flow cannot send. */
int64_t dmesh_conn_send(struct dmesh_worker *worker, uint32_t slot, uint32_t offset,
                        uint32_t bytes);
/* The flow's bytes the host has received: their staging can be reused. */
doca_error_t dmesh_conn_sent_bytes(struct dmesh_worker *worker, uint32_t slot, uint64_t *bytes);
/* The program sends nothing more; the host reads end of stream after the last
 * byte. */
doca_error_t dmesh_conn_end_stream(struct dmesh_worker *worker, uint32_t slot);

/* ------------------------------------------------------------------------
 * What the dispatcher's placement learns from the proxy, and asks of it
 * ------------------------------------------------------------------------ */

/* Cumulative counters of a client connection, sampled every DMESH_FLOWSTAT_MS. */
struct dmesh_flow_counters {
    uint64_t requests, cpu_ns, residence_ns, backend_ns;
    uint64_t instructions; /* 0 unless the proxy counts them */
};
void dmesh_conn_report_counters(struct dmesh_worker *worker, uint32_t slot,
                                const struct dmesh_flow_counters *counters);
/* With DMESH_AUTOSCALE: how often to report the instructions per second that the
 * worker's client flows retired, else 0. */
uint64_t dmesh_worker_load_period_ms(const struct dmesh_worker *worker);
void dmesh_worker_report_load(struct dmesh_worker *worker, uint64_t instructions_per_second);
/* The next slot whose client should reconnect, on another worker: the proxy
 * drains it (GOAWAY). Each is returned once; -1 when there is none. */
int32_t dmesh_worker_take_migration(struct dmesh_worker *worker);

/* ------------------------------------------------------------------------
 * Inter-node and identity
 * ------------------------------------------------------------------------ */
struct peer_node_worker;
struct peer_flow_origin;
/* The worker's part of the RDMA runtime, NULL without one. */
struct peer_node_worker *dmesh_worker_peer(struct dmesh_worker *worker);
/* The verified identity of a RUNNING slot's Pod: 1 with *origin filled, 0 when
 * the DPU verifies none, -ESTALE when it was revoked. */
int dmesh_conn_get_origin(struct dmesh_worker *worker, uint32_t slot,
                          struct peer_flow_origin *origin);

#ifdef __cplusplus
}
#endif

#endif
