package bench

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"
	"time"
)

// CloseTracker observes the closes of net.Conns, whose errors neither
// grpc.ClientConn.Close nor grpc.Server.Stop surfaces, so that a teardown
// failure fails the run.
type CloseTracker struct {
	mu      sync.Mutex
	open    int
	err     error
	changed chan struct{} // closed and replaced at each close
}

func NewCloseTracker() *CloseTracker { return &CloseTracker{changed: make(chan struct{})} }

// Observe returns conn, tracked until it is closed.
func (t *CloseTracker) Observe(conn net.Conn) net.Conn {
	t.mu.Lock()
	t.open++
	t.mu.Unlock()
	return &trackedConn{Conn: conn, tracker: t}
}

// Wait returns the errors of the closes once every tracked connection closed.
func (t *CloseTracker) Wait(ctx context.Context) error {
	for {
		t.mu.Lock()
		open, err, changed := t.open, t.err, t.changed
		t.mu.Unlock()
		if open == 0 {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return errors.Join(err, fmt.Errorf("%d native closes pending: %w", open, ctx.Err()))
		}
	}
}

type trackedConn struct {
	net.Conn
	tracker *CloseTracker
	once    sync.Once
	err     error
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.err = c.Conn.Close()
		t := c.tracker
		t.mu.Lock()
		t.open--
		t.err = errors.Join(t.err, c.err)
		close(t.changed)
		t.changed = make(chan struct{})
		t.mu.Unlock()
	})
	return c.err
}

// CloseWhenIdle calls closeTransport (dmeshgo.CloseTransport) until its last
// connection has gone.
func CloseWhenIdle(ctx context.Context, closeTransport func() error) error {
	for {
		err := closeTransport()
		if !errors.Is(err, syscall.EBUSY) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("channel still busy: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
