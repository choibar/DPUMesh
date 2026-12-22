package dmeshgo

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"syscall"
	"testing"
	"time"
)

func TestListenerCloseAbortsPendingAndWakesAccept(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the inbound stream to queue", func() bool {
		r.server.mu.Lock()
		defer r.server.mu.Unlock()
		return len(r.listener.pending) == 1
	})
	aborts := r.serverNative.aborts.Load()
	if err := r.listener.Close(); err != nil {
		t.Fatal(err)
	}
	if r.serverNative.aborts.Load() != aborts+1 {
		t.Fatal("pending stream was not aborted")
	}
	if _, err := r.listener.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("accept after close: %v", err)
	}
	if n, err := c.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("client of aborted stream: %d, %v", n, err)
	}
	_ = c.Close()

	// Accept blocked before Close returns net.ErrClosed.
	l, err := r.server.listen(&net.TCPAddr{Port: 9095})
	if err != nil {
		t.Fatal(err)
	}
	r.listener = l
	done := make(chan error, 1)
	go func() { _, err := l.Accept(); done <- err }()
	time.Sleep(10 * time.Millisecond)
	_ = l.Close()
	awaitError(t, done, net.ErrClosed)
}

// With no listener, an inbound stream is aborted and its client sees EOF.
func TestInboundWithoutListenerIsAborted(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, false)
	// A stream accepted while a listener existed stays live after it closes.
	l, err := r.server.listen(&net.TCPAddr{Port: 9095})
	if err != nil {
		t.Fatal(err)
	}
	c0, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	s0, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n, err := c.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("client of a stream nobody accepts: %d, %v", n, err)
	}
	if r.serverNative.aborts.Load() != 1 {
		t.Fatalf("%d server aborts, want 1", r.serverNative.aborts.Load())
	}
	// The refused stream leaves no QP behind: s0's alone.
	if n := r.serverNative.liveQPs(); n != 1 {
		t.Fatalf("%d server QPs after a refusal, want 1", n)
	}
	for _, conn := range []net.Conn{c, c0, s0} {
		_ = conn.Close()
	}
}

// A serving channel holds streams that arrive before its first listener and
// hands them over; streams nobody ever accepts are aborted at close.
func TestInboundBeforeListenIsHandedToListener(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, false)
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("early")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the early stream to be held", func() bool {
		r.server.mu.Lock()
		defer r.server.mu.Unlock()
		return len(r.server.heldInbound) == 1
	})
	l, err := r.server.listen(&net.TCPAddr{Port: 9095})
	if err != nil {
		t.Fatal(err)
	}
	r.listener = l
	s, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if s.LocalAddr() != l.Addr() {
		t.Fatalf("held stream local address %v, want %v", s.LocalAddr(), l.Addr())
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(s, buf); err != nil || string(buf) != "early" {
		t.Fatalf("held stream data: %q, %v", buf, err)
	}
	_ = s.Close()
	_ = c.Close()

	// Nobody listens on a second rig: close aborts the held stream.
	r2 := newRig(t, 1<<20, 8064, 64<<10, false)
	c2, err := r2.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the stream to be held", func() bool {
		r2.server.mu.Lock()
		defer r2.server.mu.Unlock()
		return len(r2.server.heldInbound) == 1
	})
	if err := r2.server.close(); err != nil {
		t.Fatalf("close with an unclaimed inbound stream: %v", err)
	}
	if r2.serverNative.aborts.Load() != 1 {
		t.Fatal("unclaimed inbound stream was not aborted")
	}
	if n, err := c2.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("client of the unclaimed stream: %d, %v", n, err)
	}
	_ = c2.Close()
}

// The peer can speak and even close before the dial returns (an HTTP/2
// server sends SETTINGS at once). Those events wait in the dialed QP
// instead of being dropped, and those of an abandoned dial are returned.
func TestPeerSpeaksBeforeDialReturns(t *testing.T) {
	r := newRig(t, 1<<20, 3, 64<<10, true)
	// Another live stream on the client, as in a process that already has
	// connections.
	keep, keepPeer := r.pair(t)
	defer keep.Close()
	defer keepPeer.Close()
	r.clientNative.dialReturnDelay = 50 * time.Millisecond
	go func() {
		s, err := r.listener.Accept()
		if err != nil {
			return
		}
		_, _ = s.Write([]byte("settings"))
		_ = s.Close()
	}()
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// A dropped event would otherwise leave this read waiting forever.
	if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "settings" {
		t.Fatalf("early data: %q, %v", got, err)
	}
	_ = c.Close()

	// Abandoned while its events are held: they are returned, not leaked.
	r.clientNative.dialReturnDelay = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	go func() {
		s, err := r.listener.Accept()
		if err != nil {
			return
		}
		_, _ = s.Write([]byte("unwanted"))
	}()
	if _, err := r.dial(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("abandoned dial: %v", err)
	}
	eventually(t, "the abandoned stream's leases to return", func() bool {
		return r.clientNative.aborts.Load() == 1 && r.net.outstanding() == 0
	})
}

// A context that ends while the native dial waits returns at once; the late
// stream is aborted rather than leaked.
func TestDialContextReturnsAtDeadlineAndAbortsLateQP(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	r.clientNative.dialDelay = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	conn, err := r.dial(ctx)
	if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v, %v", conn, err)
	}
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("dial returned after %v, not at the context deadline", took)
	}
	eventually(t, "the late QP to be aborted", func() bool { return r.clientNative.aborts.Load() == 1 })
	s, err := r.listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Read(make([]byte, 1)); n != 0 || err != io.EOF {
		t.Fatalf("server end of an abandoned dial: %d, %v", n, err)
	}
	_ = s.Close()
	r.client.mu.Lock()
	live, dials := len(r.client.connections), r.client.dialing
	r.client.mu.Unlock()
	if live != 0 || dials != 0 {
		t.Fatalf("abandoned dial left %d conns, %d dials", live, dials)
	}
}

// A poll failure fails blocked reads, writes and accepts with that error, and
// Close still completes.
func TestTransportFailureWakesWaitersAndCloseCompletes(t *testing.T) {
	r := newRig(t, 8<<10, 4096, 8<<10, true)
	c, s := r.pair(t)
	injected := syscall.EIO
	reads, writes, accepts := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	go func() { _, err := c.Read(make([]byte, 1)); reads <- err }()
	go func() { _, err := c.Write(make([]byte, 64<<10)); writes <- err }()
	time.Sleep(20 * time.Millisecond)
	r.clientNative.setPollErr(injected)
	awaitError(t, reads, injected)
	awaitError(t, writes, injected)
	if _, err := r.client.dial(context.Background(), "svc:9095"); !errors.Is(err, injected) {
		t.Fatalf("dial on failed transport: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("close after failure: %v", err)
	}
	r.serverNative.setPollErr(injected)
	go func() { _, err := r.listener.Accept(); accepts <- err }()
	awaitError(t, accepts, injected)
	_ = s.Close()
}

// A client polls a connection's QP only for a caller that waits: an idle
// connection nobody reads never polls, and the channel goroutine sleeps after
// a single accept.
func TestIdleTransportDoesNotPoll(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, s := r.pair(t)
	time.Sleep(20 * time.Millisecond)
	if polls := r.clientNative.polls.Load(); polls != 0 {
		t.Fatalf("idle connection polled %d times", polls)
	}
	if accepts := r.clientNative.accepts.Load(); accepts > 1 {
		t.Fatalf("idle channel accepted %d times", accepts)
	}
	if err := c.SetReadDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read of an idle stream: %v", err)
	}
	if r.clientNative.polls.Load() == 0 {
		t.Fatal("a waiting read did not poll its QP")
	}
	_ = c.Close()
	_ = s.Close()
}

func TestCloseTransportBusyAndRetry(t *testing.T) {
	fn := newFakeNet(1<<20, 8064, 64<<10)
	srvN := fn.native(true)
	srv := newTransport(srvN)
	l, err := srv.listen(&net.TCPAddr{Port: 1})
	if err != nil {
		t.Fatal(err)
	}
	n := fn.native(false)
	injected := errors.New("native teardown failed")
	n.closeErrs = []error{injected}
	tr := newTransport(n)
	process.Lock()
	if process.transport != nil {
		process.Unlock()
		t.Fatal("another test left a process transport")
	}
	process.transport = tr
	process.Unlock()
	defer func() { process.Lock(); process.transport = nil; process.Unlock() }()

	c, err := tr.dial(context.Background(), "svc:1")
	if err != nil {
		t.Fatal(err)
	}
	if err := CloseTransport(); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("CloseTransport() = %v, want EBUSY", err)
	}
	if err := c.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("connection after busy close: %v", err)
	}
	_ = c.Close()
	if err := CloseTransport(); !errors.Is(err, injected) {
		t.Fatalf("CloseTransport() = %v, want the native failure", err)
	}
	if _, err := tr.dial(context.Background(), "svc:1"); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("dial after failed close: %v", err)
	}
	if err := CloseTransport(); err != nil {
		t.Fatalf("retried CloseTransport: %v", err)
	}
	process.Lock()
	cleared := process.transport == nil
	process.Unlock()
	if !cleared {
		t.Fatal("successful close kept the process transport")
	}
	s, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	_ = l.Close()
	if err := srv.close(); err != nil {
		t.Fatal(err)
	}
	if err := fn.check(); err != nil {
		t.Fatal(err)
	}
}

// A Close racing transport shutdown is never stranded: the transport closes
// only once the connection is gone.
func TestCloseRacingTransportShutdown(t *testing.T) {
	for i := 0; i < 200; i++ {
		fn := newFakeNet(1<<20, 8064, 64<<10)
		srv := newTransport(fn.native(true))
		cli := newTransport(fn.native(false))
		l, err := srv.listen(&net.TCPAddr{Port: 1})
		if err != nil {
			t.Fatal(err)
		}
		c, err := cli.dial(context.Background(), "svc:1")
		if err != nil {
			t.Fatal(err)
		}
		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		for {
			err := cli.close()
			if err == nil {
				break
			}
			if !errors.Is(err, syscall.EBUSY) {
				t.Fatal(err)
			}
			runtime.Gosched()
		}
		awaitError(t, closed, nil)
		s, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		_ = l.Close()
		if err := srv.close(); err != nil {
			t.Fatal(err)
		}
		if err := fn.check(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDialContextRejectsDoneContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if conn, err := DialContext(ctx, "invalid", -1); conn != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, %v", conn, err)
	}
}
