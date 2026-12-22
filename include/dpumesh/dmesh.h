/* DPUmesh native C API.
 *
 * Sockets over the DPU: a channel per process, which is also its listening
 * socket, and full-duplex QPs, each with its own readiness fd, registered TX
 * reservations, zero-copy RX events and one-shot TX-ready notifications. See
 * design/API.md for the complete contract. */
#ifndef DMESH_H
#define DMESH_H

#include <stdint.h>
#include <stddef.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ===== Constants ===== */

/* dmesh_qp_t.role: CLIENT connected, SERVER was accepted. A QP the application
 * holds has no other. */
#define DMESH_ROLE_FREE           0
#define DMESH_ROLE_CLIENT         1
#define DMESH_ROLE_SERVER         2
#define DMESH_ROLE_SERVER_PENDING 3

/* dmesh_qp_t.remote_pod of a client QP: the DPU selects the backend. The
 * library sets no other of these. */
#define DMESH_POD_BLANK  (-1)
#define DMESH_POD_REMOTE (-2)
#define DMESH_POD_ABORT  (-3)

#define DMESH_PORT_BLANK 0
#define DMESH_SVC_NONE   (-1)
/* Accepted QPs have local ports from here up, connected ones below it. */
#define DMESH_UPORT_BASE 32768

/* ===== Handles ===== */

/* The library's own state of a channel and of a QP. */
struct dmesh_context;
struct dmesh_connection;

/* The process's channel. */
typedef struct dmesh_channel {
    struct dmesh_context *ctx;
    int block_size; /* dmesh_post_max */
} dmesh_channel_t;

/* One full-duplex byte stream. Only user_data may be written. */
typedef struct dmesh_qp {
    dmesh_channel_t *ep;
    struct dmesh_connection *eq;
    void *user_data; /* the application's */
    int role;

    uint16_t local_port;
    int16_t dst_service;  /* the library's id of the service: the one connected to, or
                           * the one this process serves */
    int16_t remote_pod;   /* client: DMESH_POD_BLANK, server: 0 */
    uint16_t remote_port; /* client: DMESH_PORT_BLANK, server: a number for the
                           * connection, which later ones use again */

    /* Each direction ends on its own, for good. */
    uint8_t peer_closed; /* the end of the peer's stream was polled */
    uint8_t fin_sent;    /* this side's stream has ended */
    uint16_t seq;        /* sends so far; 0 = nothing was ever sent */

    /* Unused, and part of the ABI: rx_slot is -1, the others are 0. Received
     * bytes come with DMESH_EVENT_RECV alone. */
    int rx_slot;
    const uint8_t *rx_buf;
    uint32_t rx_len;
    uint32_t rx_pos;
} dmesh_qp_t;

/* ===== Events ===== */

typedef enum {
    /* Bytes arrived, as a fragment cut anywhere. The buffer is the caller's until
     * dmesh_release_rx_buffer. */
    DMESH_EVENT_RECV = 1,
    /* The peer ended its stream. */
    DMESH_EVENT_RECV_FIN = 2,
    /* dmesh_alloc, which gave EAGAIN, should be tried again. */
    DMESH_EVENT_TX_READY = 3,
    /* The stream broke: later sends fail. Comes once. */
    DMESH_EVENT_TX_ERROR = 4,
    /* Migration: the DPU moves this client QP's stream. Open a spare stream to its
     * target, the "ip:port" in buf/len, then call dmesh_spare_ready on the spare. */
    DMESH_EVENT_PREPARE = 5,
    /* Flow scaling: buf points to a dmesh_scale_t for this client QP's target.
     * Answer with dmesh_scale_ack on this QP. */
    DMESH_EVENT_SCALE = 6,
} dmesh_event_type_t;

/* A SCALE request: each client of target should keep count streams to it. The
 * DPU places one svc-to-svc pair's streams on distinct workers, so count
 * streams spread the pair's traffic over count DPU cores. */
typedef struct dmesh_scale {
    uint32_t token;  /* for dmesh_scale_ack */
    uint32_t count;  /* >= 1 */
    char target[24]; /* "ip:port", NUL-terminated */
} dmesh_scale_t;

typedef struct dmesh_event {
    dmesh_qp_t *qp; /* the QP polled */
    dmesh_event_type_t type;
    /* RECV: the bytes, in registered memory, until dmesh_release_rx_buffer.
     * PREPARE and SCALE: the request, until the QP's next poll. Else NULL and 0. */
    const uint8_t *buf;
    uint32_t len;
    int32_t _rx_token; /* the library's; -1 = no buffer to release */
} dmesh_event_t;

/* ===== Channel: the process's listening socket ===== */

/* Create a channel serving $DPUMESH_SERVICE, or "<pod ip>:$DPUMESH_PORT" when
 * only the port is set (a client with neither). NULL indicates failure. */
dmesh_channel_t *dmesh_create_channel(void);

/* Destroy an idle channel. Returns EBUSY while a QP remains, changing nothing,
 * or while a receive buffer is still held, having stopped the channel: release
 * it and destroy again. Safe on NULL. */
int dmesh_destroy_channel(dmesh_channel_t *ch);

/* The longest message of one dmesh_alloc, in bytes. */
int dmesh_post_max(dmesh_channel_t *ch);

/* Readiness fd (an epoll set, level-triggered) of the channel's own work: the
 * session's control messages, keepalive and loss, and the streams the DPU
 * routes to $DPUMESH_SERVICE. Every process polls it and calls dmesh_accept()
 * whenever it is readable, a client too. It is readable from creation until
 * the first dmesh_accept(). */
int dmesh_channel_fd(dmesh_channel_t *ch);

/* Do the channel's work, then return the next inbound stream: a QP whose
 * first bytes its own poll returns as RECV. NULL with EAGAIN when none waits
 * (the fd is then armed for the next), or the session's errno after a
 * transport loss (see dmesh_poll_qp). On a client it does the work alone. One
 * thread at a time. */
dmesh_qp_t *dmesh_accept(dmesh_channel_t *ch);

/* ===== QP: a connected socket ===== */

/* Connect a QP to a "<host>:<port>" service target: host is a Service DNS name
 * ("name" in this Pod's namespace, "name.namespace", or a full name) or an
 * IPv4 literal, port the Service port. Waits until the DPU has the stream open.
 * Returns NULL with:
 *   EINVAL     malformed target.
 *   ENOENT     no such name.
 *   EAGAIN     DNS is temporarily unavailable: retry.
 *   ENOSPC     every stream, or every address the library can keep, is in use.
 *   ENOMEM     no memory.
 *   ETIMEDOUT  the DPU did not answer.
 * or the error the DPU gave, or the session's errno after a transport loss. */
dmesh_qp_t *dmesh_create_qp(dmesh_channel_t *ch, const char *target);

/* Readiness fd (an epoll set, level-triggered): poll it, then call
 * dmesh_poll_qp() until it returns 0, which settles the fd and arms it for
 * the next sleep. -1 when the process had no fds left for it. */
int dmesh_qp_fd(dmesh_qp_t *qp);

/* Wait until the DPU has everything that was sent, end the stream, and destroy
 * the QP and its fd. The pointer is invalid on return: first finish with the
 * events of the last poll. Receive buffers still held have to be released as
 * before. Safe on NULL. */
int dmesh_destroy_qp(dmesh_qp_t *qp);

/* The same without the wait: bytes the DPU does not have yet are lost. */
int dmesh_abort_qp(dmesh_qp_t *qp);

/* ===== Send ===== */

/* Reserve `len` contiguous bytes in registered TX memory. A successful
 * reservation opens a transmit call that dmesh_post_send closes; the QP admits
 * no other transmit until then. Returns NULL with:
 *   EAGAIN   no room now; DMESH_EVENT_TX_READY tells when to retry.
 *   EINVAL   invalid length.
 *   EDEADLK  a transmit call is already open on this QP.
 * or the errno of a broken stream. */
void *dmesh_alloc(dmesh_qp_t *qp, uint32_t len);

/* Commit bytes from the current dmesh_alloc() reservation, close the transmit
 * call and submit them at once, a partial transport batch included. `buf` must
 * match the reservation and `len` must fit it. Returns EINVAL for invalid input
 * or no open transmit call, or EBADMSG for a submission fault, which leaves the
 * bytes committed for the next post or dmesh_flush. Ownership transfers to the
 * transport on success. A flow fault the transport reports later arrives once
 * as DMESH_EVENT_TX_ERROR and is sticky on the QP. */
int dmesh_post_send(dmesh_qp_t *qp, const void *buf, uint32_t len);

/* Submit committed bytes a failed post left behind; a post submits its own,
 * so otherwise a no-op. A descriptor fault returns EBADMSG, an open transmit
 * call EDEADLK. */
int dmesh_flush(dmesh_qp_t *qp);

/* ===== Event polling ===== */

/* Nonblocking single-consumer poll of one QP. Returns up to max_events events,
 * 0 when empty, or -1 with EINVAL. Order is preserved across partial batches. A
 * TX_ERROR event has no RX buffer and makes later TX calls fail with the
 * latched transport error. A lost transport session ends the process (exit
 * status 75); with DPUMESH_EXIT_ON_LOSS=0 this returns -1 with the session's
 * errno instead, once the events that landed before the loss are drained. */
int dmesh_poll_qp(dmesh_qp_t *qp, dmesh_event_t *events, int max_events);

/* Tell the DPU that this client QP, opened for a PREPARE, is a ready spare
 * (native OPEN/READY completed and it is available to the reconnecting
 * client); the DPU then drains the stream the spare replaces. A binding may
 * additionally warm the application handshake before answering. */
int dmesh_spare_ready(dmesh_qp_t *qp);

/* Answer a SCALE event on the QP it came on: applied is how many of the
 * application's clients of the target now keep the requested count (0: none
 * can, e.g. no client uses a scaling-aware resolver). */
int dmesh_scale_ack(dmesh_qp_t *qp, uint32_t token, uint32_t applied);

/* Release the zero-copy RX buffer held by a RECV event and invalidate event->buf.
 * Idempotent, valid after QP closure, and a no-op for other event types. */
void dmesh_release_rx_buffer(dmesh_channel_t *ch, dmesh_event_t *event);

#ifdef __cplusplus
}
#endif

#endif /* DMESH_H */
