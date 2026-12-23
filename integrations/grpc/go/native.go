package dmeshgo

import (
	"errors"
	"time"
	"unsafe"
)

// errWouldBlock reports a QP without transmit capacity; a TX_READY event
// follows once capacity returns.
var errWouldBlock = errors.New("dmesh: transmit would block")

// eventBatch is how many events one poll of a QP returns at most.
const eventBatch = 16

// eventKind is a DMESH_EVENT_* value; native_cgo.go names them.
type eventKind uint8

type nativeEvent struct {
	kind  eventKind
	data  []byte // eventRecv: native memory, valid until release(token)
	token int32  // eventRecv: the receive lease; else -1

	target     string // eventPrepare, eventScale: "ip:port"
	count      int    // eventScale: streams each client keeps to target
	scaleToken uint32 // eventScale: answered by scaleAck
}

// qpID is a native QP handle, used as an opaque key.
type qpID = unsafe.Pointer

// native is the libdpumesh surface. A QP has one poller at a time: pollWait
// and destroy run on whichever goroutine currently owns it. The channel
// goroutine alone calls accept and waitChannel. send is serialized per QP;
// the others may run on any goroutine.
type native interface {
	postMax() int
	// pollWait stores qp's events in events, which holds eventBatch of them,
	// and returns their count: 0 after wake(qp) or the deadline (zero: none).
	pollWait(qp qpID, events []nativeEvent, deadline time.Time) (int, error)
	wake(qp qpID)
	// dial connects a QP; what the peer sends before it returns waits in it.
	dial(target string) (qp qpID, localPort int, err error)
	// accept does the channel's control work and returns the next inbound
	// stream, whose first bytes its own poll returns. syscall.EAGAIN when
	// none waits.
	accept() (qp qpID, remotePort int, err error)
	// waitChannel returns once the channel has work for accept, or after
	// wakeChannel.
	waitChannel() error
	wakeChannel()
	send(qp qpID, p []byte) (int, error) // all of p, or errWouldBlock
	release(token int32)
	destroy(qp qpID, abort bool) error // consumes qp and its fd even on error
	close() error                      // retryable
	spareReady(qp qpID) error          // migration: qp is a ready spare
	scaleAck(qp qpID, token uint32, applied int) error
}
