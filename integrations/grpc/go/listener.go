package dmeshgo

import (
	"errors"
	"net"
)

// Listener accepts the DPUMesh streams the DPU routes to this process.
type Listener struct {
	transport *transport
	address   *net.TCPAddr
	pending   []*Conn // under transport.mu
	closed    bool    // under transport.mu

	changed      chan struct{} // capacity 1: a stream was added to pending
	closedSignal chan struct{}
}

func (l *Listener) Accept() (net.Conn, error) {
	for {
		c, err := l.takePending()
		if err != nil {
			return nil, err
		}
		if c != nil {
			return c, nil
		}
		select {
		case <-l.changed:
		case <-l.closedSignal:
		case <-l.transport.failed:
		}
	}
}

// takePending returns the oldest pending stream, or neither a stream nor an
// error when none waits.
func (l *Listener) takePending() (*Conn, error) {
	l.transport.mu.Lock()
	defer l.transport.mu.Unlock()
	if l.closed {
		return nil, net.ErrClosed
	}
	if len(l.pending) == 0 {
		return nil, l.transport.err
	}
	c := l.pending[0]
	l.pending[0] = nil
	l.pending = l.pending[1:]
	return c, nil
}

// Close stops accepting and aborts streams accepted natively but not yet
// returned by Accept.
func (l *Listener) Close() error {
	l.transport.mu.Lock()
	if l.closed {
		l.transport.mu.Unlock()
		return nil
	}
	l.closed = true
	l.transport.listener = nil
	pending := l.pending
	l.pending = nil
	l.transport.mu.Unlock()
	close(l.closedSignal)
	var err error
	for _, c := range pending {
		err = errors.Join(err, c.shutdown(true))
	}
	return err
}

func (l *Listener) Addr() net.Addr { return l.address }
