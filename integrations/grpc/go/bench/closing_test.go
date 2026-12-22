package bench

import (
	"context"
	"errors"
	"net"
	"testing"
)

type failingConn struct {
	net.Conn
	err    error
	closes int
}

func (c *failingConn) Close() error {
	c.closes++
	return c.err
}

func TestCloseErrorIsRetainedAndNotRetried(t *testing.T) {
	native := &failingConn{err: errors.New("native close failure")}
	tracker := NewCloseTracker()
	conn := tracker.Observe(native)
	for i := 0; i < 2; i++ {
		if err := conn.Close(); !errors.Is(err, native.err) {
			t.Fatalf("close = %v, want injected failure", err)
		}
	}
	if native.closes != 1 {
		t.Fatal("native close was retried despite the consumed QP")
	}
	if err := tracker.Wait(context.Background()); !errors.Is(err, native.err) {
		t.Fatalf("tracker wait = %v, want injected failure", err)
	}
}

func TestCloseWaitIsBounded(t *testing.T) {
	tracker := NewCloseTracker()
	tracker.Observe(&failingConn{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tracker.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pending native close = %v, want context cancellation", err)
	}
}
