package dmeshgo

/*
#cgo CFLAGS: -D_GNU_SOURCE -I${SRCDIR}/../../../include
#cgo LDFLAGS: -L${SRCDIR}/../../../build/lib -ldpumesh -Wl,-rpath,${SRCDIR}/../../../build/lib
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "dpumesh/dmesh.h"

static int dmesh_go_errno(void) { return errno ? errno : EIO; }

// Release by token so no Go pointer crosses into C on the receive path.
static void dmesh_go_release(dmesh_channel_t *channel, int32_t token) {
    dmesh_event_t event = { ._rx_token = token };
    dmesh_release_rx_buffer(channel, &event);
}

// One non-blocking QP poll. Returns the event count, or -errno. An empty
// poll arms the QP's fd, which the Go netpoller then waits on (fd_waiter_linux.go).
static int dmesh_go_poll(dmesh_qp_t *qp, dmesh_event_t *events, int max_events) {
    errno = 0;
    int count = dmesh_poll_qp(qp, events, max_events);
    return count < 0 ? -dmesh_go_errno() : count;
}

// One transmit call: reserve, copy and commit length bytes. Returns length or -errno.
static int dmesh_go_send(dmesh_qp_t *qp, const void *source, uint32_t length) {
    errno = 0;
    void *reserved = dmesh_alloc(qp, length);
    if (!reserved) return -dmesh_go_errno();
    memcpy(reserved, source, length);
    errno = 0;
    if (dmesh_post_send(qp, reserved, length) != 0) return -dmesh_go_errno();
    return (int)length;
}
*/
import "C"

import (
	"fmt"
	"syscall"
	"time"
	"unsafe"
)

const (
	eventRecv    eventKind = C.DMESH_EVENT_RECV
	eventRecvFin eventKind = C.DMESH_EVENT_RECV_FIN
	eventTxReady eventKind = C.DMESH_EVENT_TX_READY
	eventTxError eventKind = C.DMESH_EVENT_TX_ERROR
	eventPrepare eventKind = C.DMESH_EVENT_PREPARE
	eventScale   eventKind = C.DMESH_EVENT_SCALE
)

// cgoNative drives libdpumesh: one channel for the process, its listening
// socket, and its QPs.
type cgoNative struct {
	channel *C.dmesh_channel_t
	waiter  *fdWaiter // the channel's fd on Go's netpoller
}

// cgoQP is one native QP with its fd on Go's netpoller and a C-allocated poll
// buffer (no Go pointer crosses into C). Its address is the qpID.
type cgoQP struct {
	qp         *C.dmesh_qp_t
	waiter     *fdWaiter
	events     *C.dmesh_event_t // eventBatch of them
	pollResult C.int            // the last poll's: an event count, or -errno
}

// poll is the waiter's try: one native poll, which arms the QP's fd when it
// comes back empty.
func (q *cgoQP) poll() bool {
	q.pollResult = C.dmesh_go_poll(q.qp, q.events, eventBatch)
	return q.pollResult != 0
}

// openCgoNative opens the process channel and puts its fd on the netpoller.
// On failure a non-nil native holds resources whose cleanup failed; close
// retries it.
func openCgoNative() (*cgoNative, error) {
	channel, err := C.dmesh_create_channel()
	if channel == nil {
		return nil, fmt.Errorf("dmesh: create channel: %w", err)
	}
	n := &cgoNative{channel: channel}
	n.waiter, err = newNativeWaiter(C.dmesh_channel_fd(channel), nil)
	if err != nil {
		err = fmt.Errorf("dmesh: channel fd: %w", err)
		if closeErr := n.close(); closeErr != nil {
			return n, err
		}
		return nil, err
	}
	return n, nil
}

// newNativeWaiter waits on a readiness fd of the library, -1 when it has none.
func newNativeWaiter(fd C.int, try func() bool) (*fdWaiter, error) {
	if fd < 0 {
		return nil, syscall.EIO
	}
	return newFDWaiter(int(fd), try)
}

func (n *cgoNative) postMax() int { return int(C.dmesh_post_max(n.channel)) }

// wrap gives a new native QP its waiter and poll buffer, or aborts it.
func wrap(qp *C.dmesh_qp_t) (qpID, error) {
	q := &cgoQP{qp: qp, events: (*C.dmesh_event_t)(C.calloc(eventBatch, C.sizeof_dmesh_event_t))}
	var err error = syscall.ENOMEM
	if q.events != nil {
		q.waiter, err = newNativeWaiter(C.dmesh_qp_fd(qp), q.poll)
	}
	if err != nil {
		C.dmesh_abort_qp(qp)
		C.free(unsafe.Pointer(q.events))
		return nil, fmt.Errorf("dmesh: QP readiness fd: %w", err)
	}
	return unsafe.Pointer(q), nil
}

// pollWait drains the QP; while it is empty the goroutine parks on the Go
// netpoller until the QP's fd is readable, wake is called or the deadline
// passes. The waiter runs the polls (cgoQP.poll), each after the netpoller's
// readiness is reset.
func (n *cgoNative) pollWait(id qpID, events []nativeEvent, deadline time.Time) (int, error) {
	q := (*cgoQP)(id)
	if err := q.waiter.waitUntil(deadline); err != nil {
		return 0, err
	}
	if q.pollResult < 0 {
		return 0, syscall.Errno(-q.pollResult)
	}
	polled := unsafe.Slice(q.events, int(q.pollResult))
	for i := range polled {
		events[i] = convertEvent(&polled[i])
	}
	return len(polled), nil
}

func convertEvent(polled *C.dmesh_event_t) nativeEvent {
	event := nativeEvent{kind: eventKind(polled._type), token: int32(polled._rx_token)}
	switch event.kind {
	case eventRecv:
		event.data = unsafe.Slice((*byte)(unsafe.Pointer(polled.buf)), int(polled.len))
	case eventPrepare:
		event.target = C.GoStringN((*C.char)(unsafe.Pointer(polled.buf)), C.int(polled.len))
	case eventScale:
		scale := (*C.dmesh_scale_t)(unsafe.Pointer(polled.buf))
		event.target = C.GoString(&scale.target[0])
		event.count = int(scale.count)
		event.scaleToken = uint32(scale.token)
	}
	return event
}

func (n *cgoNative) wake(id qpID) { (*cgoQP)(id).waiter.interrupt() }

func (n *cgoNative) dial(target string) (qpID, int, error) {
	name := C.CString(target)
	defer C.free(unsafe.Pointer(name))
	qp, err := C.dmesh_create_qp(n.channel, name)
	if qp == nil {
		return nil, 0, err
	}
	localPort := int(qp.local_port)
	id, err := wrap(qp)
	return id, localPort, err
}

func (n *cgoNative) accept() (qpID, int, error) {
	qp, err := C.dmesh_accept(n.channel)
	if qp == nil {
		return nil, 0, err
	}
	remotePort := int(qp.remote_port)
	id, err := wrap(qp)
	return id, remotePort, err
}

func (n *cgoNative) waitChannel() error { return n.waiter.waitUntil(time.Time{}) }

func (n *cgoNative) wakeChannel() { n.waiter.interrupt() }

func (n *cgoNative) send(id qpID, p []byte) (int, error) {
	sent := C.dmesh_go_send((*cgoQP)(id).qp, unsafe.Pointer(&p[0]), C.uint32_t(len(p)))
	if sent < 0 {
		if err := syscall.Errno(-sent); err != syscall.EAGAIN {
			return 0, err
		}
		return 0, errWouldBlock
	}
	return int(sent), nil
}

func (n *cgoNative) release(token int32) { C.dmesh_go_release(n.channel, C.int32_t(token)) }

func (n *cgoNative) spareReady(id qpID) error {
	if rc, err := C.dmesh_spare_ready((*cgoQP)(id).qp); rc != 0 {
		return err
	}
	return nil
}

func (n *cgoNative) scaleAck(id qpID, token uint32, applied int) error {
	if rc, err := C.dmesh_scale_ack((*cgoQP)(id).qp, C.uint32_t(token), C.uint32_t(applied)); rc != 0 {
		return err
	}
	return nil
}

// destroy closes the netpoller's duplicate of the QP's fd first: the native
// close takes the fd with the QP, even when it fails.
func (n *cgoNative) destroy(id qpID, abort bool) error {
	q := (*cgoQP)(id)
	q.waiter.close()
	var rc C.int
	var err error
	if abort {
		rc, err = C.dmesh_abort_qp(q.qp)
	} else {
		rc, err = C.dmesh_destroy_qp(q.qp)
	}
	C.free(unsafe.Pointer(q.events))
	if rc != 0 {
		return err
	}
	return nil
}

// close destroys the channel, after its QPs. A failure keeps the channel for a
// retry, without its waiter.
func (n *cgoNative) close() error {
	if n.waiter != nil {
		n.waiter.close()
		n.waiter = nil
	}
	if rc, err := C.dmesh_destroy_channel(n.channel); rc != 0 {
		return err
	}
	return nil
}
