package dmeshgo

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "dmesh: i/o deadline exceeded" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }
func (timeoutError) Unwrap() error   { return os.ErrDeadlineExceeded }

// receiveLease is one native receive fragment, released once fully read.
type receiveLease struct {
	data  []byte
	token int32
}

// Conn is a DPUMesh byte stream. Read and Write may run concurrently with each
// other and with Close, as net.Conn requires.
type Conn struct {
	transport     *transport
	qp            qpID
	local, remote net.Addr

	readMu, writeMu sync.Mutex // serialize readers; serialize writers
	consumed        []int32    // under readMu: tokens of the leases one Read finished

	// The QP's single poller: a waiting Read or Write that takes pollMu
	// polls the QP and parks on its fd; the other waits for its signal.
	pollMu sync.Mutex
	events []nativeEvent // under pollMu

	mu            sync.Mutex
	received      []receiveLease
	readOffset    int   // bytes of received[0] already read
	peerClosed    bool  // no data follows received
	err           error // sticky transport error
	closed        bool
	readDeadline  time.Time
	writeDeadline time.Time

	// Capacity 1: something changed for the reader / the writer.
	readerSignal, writerSignal chan struct{}
	closedSignal               chan struct{}
	closeOnce                  sync.Once
}

func newConn(t *transport, qp qpID, local, remote net.Addr) *Conn {
	return &Conn{transport: t, qp: qp, local: local, remote: remote, events: make([]nativeEvent, eventBatch),
		readerSignal: make(chan struct{}, 1), writerSignal: make(chan struct{}, 1), closedSignal: make(chan struct{})}
}

// signal wakes the one waiter of a channel of capacity 1, or its next wait.
func signal(changed chan struct{}) {
	select {
	case changed <- struct{}{}:
	default:
	}
}

func isExpired(deadline time.Time) bool {
	return !deadline.IsZero() && !time.Now().Before(deadline)
}

func (c *Conn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		n, deadline, err := c.takeReceived(p)
		if n != 0 || err != nil || len(p) == 0 {
			return n, err
		}
		if err := c.waitForChange(c.readerSignal, c.writerSignal, deadline); err != nil {
			return 0, err
		}
	}
}

// takeReceived copies received bytes into p and returns the leases it
// finished. With nothing received it reports why nothing will be, or 0 and the
// deadline to wait until. Requires readMu.
func (c *Conn) takeReceived(p []byte) (n int, deadline time.Time, err error) {
	c.mu.Lock()
	deadline = c.readDeadline
	switch {
	case c.closed:
		err = net.ErrClosed
	case len(p) == 0:
	case isExpired(deadline):
		err = timeoutError{}
	case len(c.received) != 0:
		n = c.takeLocked(p)
	case c.err != nil:
		err = c.err
	case c.peerClosed:
		err = io.EOF
	}
	c.mu.Unlock()
	for _, token := range c.consumed {
		c.transport.native.release(token)
	}
	c.consumed = c.consumed[:0]
	return n, deadline, err
}

// takeLocked copies queued leases into p and moves the fully read ones to
// c.consumed for release after c.mu is dropped. The rest move to the front of
// the queue's array, which receive keeps appending to. Requires c.mu and
// readMu.
func (c *Conn) takeLocked(p []byte) int {
	copied, finished := 0, 0
	for copied < len(p) && finished < len(c.received) {
		lease := &c.received[finished]
		n := copy(p[copied:], lease.data[c.readOffset:])
		copied += n
		c.readOffset += n
		if c.readOffset == len(lease.data) {
			c.consumed = append(c.consumed, lease.token)
			finished++
			c.readOffset = 0
		}
	}
	if finished != 0 {
		left := copy(c.received, c.received[finished:])
		clear(c.received[left:])
		c.received = c.received[:left]
	}
	return copied
}

func (c *Conn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	written := 0
	for written < len(p) {
		c.mu.Lock()
		err, deadline, peerClosed := c.err, c.writeDeadline, c.peerClosed
		switch {
		case c.closed:
			err = net.ErrClosed
		case isExpired(deadline):
			err = timeoutError{}
		}
		c.mu.Unlock()
		if err != nil {
			return written, err
		}
		n, err := c.transport.native.send(c.qp, p[written:min(len(p), written+c.transport.postMax)])
		if err == nil {
			written += n
			continue
		}
		if !errors.Is(err, errWouldBlock) {
			c.fail(err)
			return written, err
		}
		if peerClosed { // a departed peer returns no more credit
			return written, syscall.EPIPE
		}
		// The space comes back with custody ACKs, which only a poll of
		// the QP retires: wait as its poller when nobody else is.
		if err := c.waitForChange(c.writerSignal, c.readerSignal, deadline); err != nil {
			return written, err
		}
	}
	return written, nil
}

// waitForChange waits until something may have changed for its caller. A
// caller that finds the QP free polls it, parking on its fd until events, the
// deadline, Close or a wake; then it signals the other side, which may have
// waited for this poll and must now poll for itself. A caller that finds it
// taken waits for that poller's signal on own.
func (c *Conn) waitForChange(own, other chan struct{}, deadline time.Time) error {
	if !c.pollMu.TryLock() {
		return c.waitForSignal(own, deadline)
	}
	err := c.poll(deadline)
	c.pollMu.Unlock()
	signal(other)
	return err
}

// poll takes one batch of the QP, parking while it is empty. Requires pollMu.
// A Close that ran before pollMu was taken is seen here; one that runs after
// wakes the parked poll.
func (c *Conn) poll(deadline time.Time) error {
	if isExpired(deadline) {
		return timeoutError{}
	}
	if c.isClosed() {
		return nil
	}
	count, err := c.transport.native.pollWait(c.qp, c.events, deadline)
	if err != nil {
		c.transport.fail(fmt.Errorf("dmesh: poll QP: %w", err))
		return nil
	}
	for i := range c.events[:count] {
		c.handleEvent(&c.events[i])
		c.events[i] = nativeEvent{}
	}
	if count == 0 && isExpired(deadline) {
		return timeoutError{}
	}
	return nil
}

// waitForSignal sleeps until changed, Close, a transport failure or the
// deadline.
func (c *Conn) waitForSignal(changed <-chan struct{}, deadline time.Time) error {
	var expiry <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expiry = timer.C
	}
	select {
	case <-changed:
	case <-c.closedSignal:
	case <-c.transport.failed:
	case <-expiry:
		return timeoutError{}
	}
	return nil
}

func (c *Conn) handleEvent(event *nativeEvent) {
	switch event.kind {
	case eventRecv:
		if !c.receive(event.data, event.token) {
			c.transport.native.release(event.token)
		}
	case eventRecvFin:
		c.receiveFin()
	case eventTxReady:
		signal(c.writerSignal)
	case eventTxError:
		c.fail(syscall.EIO)
	case eventPrepare:
		// The DPU moves this stream: a spare to its target takes over. Each
		// request runs on its own goroutine, since it opens streams.
		go c.transport.prepareSpare(event.target)
	case eventScale:
		go c.handleScale(event.target, event.count, event.scaleToken)
	}
}

// receive queues one receive lease. It reports false when the connection takes
// no data from it; the caller then returns the lease.
func (c *Conn) receive(data []byte, token int32) bool {
	if len(data) == 0 {
		return false
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	c.received = append(c.received, receiveLease{data: data, token: token})
	c.mu.Unlock()
	signal(c.readerSignal)
	return true
}

// receiveFin records the peer's FIN. Queued data stays readable. A writer
// waiting for capacity is woken: a departed peer returns no more credit.
func (c *Conn) receiveFin() {
	c.mu.Lock()
	c.peerClosed = true
	c.mu.Unlock()
	signal(c.readerSignal)
	signal(c.writerSignal)
}

func (c *Conn) fail(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.mu.Unlock()
	signal(c.readerSignal)
	signal(c.writerSignal)
}

// Close ends the stream: it wakes blocked Read and Write calls, returns queued
// leases and destroys the QP, reporting the native close result once. The
// native close consumes the QP even when that fails; later calls return nil.
func (c *Conn) Close() error { return c.shutdown(false) }

func (c *Conn) shutdown(abort bool) (err error) {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		leases := c.received
		c.received, c.readOffset = nil, 0
		c.mu.Unlock()
		close(c.closedSignal)
		c.transport.native.wake(c.qp)
		// A Read copying out of a lease, a Write inside a native send and
		// a poll of the QP finish before the QP goes away; all return
		// promptly once closed.
		c.readMu.Lock()
		c.writeMu.Lock()
		c.pollMu.Lock()
		for _, lease := range leases {
			c.transport.native.release(lease.token)
		}
		err = c.transport.native.destroy(c.qp, abort)
		c.pollMu.Unlock()
		c.writeMu.Unlock()
		c.readMu.Unlock()
		c.transport.forget(c)
	})
	return err
}

func (c *Conn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// answer sends one answer to the DPU (a ready spare, a SCALE_ACK) on the
// QP's flow. It is a transmit of the QP: Close waits for it, and a closed
// connection answers nothing.
func (c *Conn) answer(send func(qpID) error) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.isClosed() {
		return net.ErrClosed
	}
	return send(c.qp)
}

func (c *Conn) LocalAddr() net.Addr  { return c.local }
func (c *Conn) RemoteAddr() net.Addr { return c.remote }

func (c *Conn) SetDeadline(deadline time.Time) error {
	return c.setDeadlines(true, true, deadline)
}

func (c *Conn) SetReadDeadline(deadline time.Time) error {
	return c.setDeadlines(true, false, deadline)
}

func (c *Conn) SetWriteDeadline(deadline time.Time) error {
	return c.setDeadlines(false, true, deadline)
}

func (c *Conn) setDeadlines(read, write bool, deadline time.Time) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return net.ErrClosed
	}
	if read {
		c.readDeadline = deadline
	}
	if write {
		c.writeDeadline = deadline
	}
	c.mu.Unlock()
	// A waiter recomputes its timer; a poller parks again with the new one.
	if read {
		signal(c.readerSignal)
	}
	if write {
		signal(c.writerSignal)
	}
	c.transport.native.wake(c.qp)
	return nil
}
