package dmeshgo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"sync"
	"syscall"
)

// maxHeldInbound bounds the inbound streams held for a listener that has not
// been created yet.
const maxHeldInbound = 64

// transport is the process's channel with its connections and its listener.
type transport struct {
	native  native
	postMax int
	// stopChannelLoop ends the channel goroutine and waits for it. QPs never do
	// the channel's work, so that goroutine polls the channel for the
	// transport's whole life: control messages, the session's liveness and,
	// serving, inbound streams.
	stopChannelLoop func()

	mu          sync.Mutex
	connections map[qpID]*Conn
	listener    *Listener
	// Inbound streams that arrived before the first listener; handed to it.
	// Once a listener has existed, a stream with none is refused.
	heldInbound []*Conn
	hasListened bool
	dialing     int               // native dials in flight
	spares      map[string]*spare // migration spares by "ip:port"
	err         error             // sticky: transport failure or closed
	failed      chan struct{}     // closed when err is first set
}

func newTransport(n native) *transport {
	postMax := n.postMax()
	if postMax <= 0 {
		return failedTransport(n, fmt.Errorf("dmesh: native post size %d", postMax))
	}
	t := &transport{native: n, postMax: postMax, connections: make(map[qpID]*Conn),
		spares: make(map[string]*spare), failed: make(chan struct{})}
	stop, stopped := make(chan struct{}), make(chan struct{})
	t.stopChannelLoop = sync.OnceFunc(func() {
		close(stop)
		n.wakeChannel()
		<-stopped
	})
	go func() {
		defer close(stopped)
		t.channelLoop(stop)
	}()
	return t
}

// failedTransport keeps a native whose setup failed for CloseTransport to
// clean up; it opens nothing new.
func failedTransport(n native, err error) *transport {
	t := &transport{native: n, stopChannelLoop: func() {}, err: err, failed: make(chan struct{})}
	close(t.failed)
	return t
}

// failLocked latches the first transport error. Requires t.mu.
func (t *transport) failLocked(err error) {
	if t.err == nil {
		t.err = err
		close(t.failed)
	}
}

func (t *transport) fail(err error) {
	t.mu.Lock()
	t.failLocked(err)
	t.mu.Unlock()
	for _, c := range t.liveConnections() {
		c.fail(err)
	}
}

func (t *transport) liveConnections() []*Conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Collect(maps.Values(t.connections))
}

// channelLoop is the channel's only poller: each inbound stream is accepted
// or promptly refused. After a transport failure it waits for stop.
func (t *transport) channelLoop(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		qp, port, err := t.native.accept()
		if err == nil {
			t.admit(qp, port)
			continue
		}
		if errors.Is(err, syscall.EAGAIN) {
			err = t.native.waitChannel()
		}
		if err != nil {
			t.fail(fmt.Errorf("dmesh: accept: %w", err))
			<-stop
			return
		}
	}
}

// admit hands an accepted stream to the listener, holds it for the first one,
// or aborts it when no listener can take it.
func (t *transport) admit(qp qpID, remotePort int) {
	c := newConn(t, qp, nil, &net.TCPAddr{Port: remotePort})
	t.mu.Lock()
	l := t.listener
	switch {
	case t.err == nil && l != nil:
		c.local = l.address
		l.pending = append(l.pending, c)
	case t.err == nil && !t.hasListened && len(t.heldInbound) < maxHeldInbound:
		t.heldInbound = append(t.heldInbound, c)
	default:
		t.mu.Unlock()
		_ = t.native.destroy(qp, true)
		return
	}
	t.connections[qp] = c
	t.mu.Unlock()
	if l != nil {
		signal(l.changed)
	}
}

// forget drops a closed connection.
func (t *transport) forget(c *Conn) {
	t.mu.Lock()
	delete(t.connections, c.qp)
	t.mu.Unlock()
}

type dialResult struct {
	qp        qpID
	localPort int
	err       error
}

// dial opens a stream to "<host>:<port>". The native dial waits for the DPU's
// answer and runs outside every lock; a cancelable ctx returns at once and the
// late QP, if any, is aborted. Events of a dialed QP wait in it until its
// connection first polls, so the peer may speak before the dial returns.
func (t *transport) dial(ctx context.Context, target string) (*Conn, error) {
	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		return nil, err
	}
	port, err := parsePort(portText)
	if err != nil {
		return nil, err
	}
	remote := &net.TCPAddr{IP: net.ParseIP(host), Port: port}

	t.mu.Lock()
	if t.err != nil {
		t.mu.Unlock()
		return nil, t.err
	}
	t.dialing++
	t.mu.Unlock()
	dialNative := func() (result dialResult) {
		result.qp, result.localPort, result.err = t.native.dial(target)
		return result
	}
	if ctx.Done() == nil {
		return t.adopt(ctx, dialNative(), remote)
	}
	dialed := make(chan dialResult, 1)
	go func() { dialed <- dialNative() }()
	select {
	case result := <-dialed:
		return t.adopt(ctx, result, remote)
	case <-ctx.Done():
		go func() { _, _ = t.adopt(ctx, <-dialed, remote) }()
		return nil, ctx.Err()
	}
}

// adopt opens the connection of a dialed QP, or aborts the QP when the
// transport failed or ctx ended while the dial ran.
func (t *transport) adopt(ctx context.Context, dialed dialResult, remote *net.TCPAddr) (*Conn, error) {
	t.mu.Lock()
	t.dialing--
	if dialed.err != nil {
		t.mu.Unlock()
		return nil, dialed.err
	}
	err := t.err
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		t.mu.Unlock()
		_ = t.native.destroy(dialed.qp, true)
		return nil, err
	}
	local := &net.TCPAddr{IP: net.ParseIP(os.Getenv("DPUMESH_POD_IP")), Port: dialed.localPort}
	c := newConn(t, dialed.qp, local, remote)
	t.connections[dialed.qp] = c
	t.mu.Unlock()
	return c, nil
}

func (t *transport) listen(address *net.TCPAddr) (*Listener, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return nil, t.err
	}
	if t.listener != nil {
		return nil, syscall.EADDRINUSE
	}
	l := &Listener{transport: t, address: address, pending: t.heldInbound,
		changed: make(chan struct{}, 1), closedSignal: make(chan struct{})}
	for _, c := range t.heldInbound {
		c.local = address
	}
	t.heldInbound = nil
	t.listener, t.hasListened = l, true
	return l, nil
}

// close stops the channel goroutine of an idle transport, then closes the
// native. A failed native close keeps the transport closed to new work and
// retryable. Inbound streams no listener ever took, and migration spares no
// dial took, belong to the transport and are closed here.
func (t *transport) close() error {
	t.mu.Lock()
	unclaimed := t.heldInbound
	t.heldInbound = nil
	spares := t.spares
	t.spares = make(map[string]*spare)
	t.mu.Unlock()
	for _, c := range unclaimed {
		_ = c.shutdown(true)
	}
	for _, s := range spares {
		s.expiry.Stop()
		_ = s.conn.Close()
	}
	t.mu.Lock()
	if len(t.connections) != 0 || t.listener != nil || t.dialing != 0 {
		t.mu.Unlock()
		return syscall.EBUSY
	}
	t.failLocked(net.ErrClosed)
	t.mu.Unlock()
	t.stopChannelLoop()
	return t.native.close()
}
