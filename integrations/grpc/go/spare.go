package dmeshgo

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"sync"
	"time"
)

// Migration spares. The DPU asks (PREPARE) for a stream to a destination
// before it drains the stream it replaces. The spare is opened, sends the
// HTTP/2 client preface so the proxy finishes protocol detection and answers
// with its SETTINGS, and is then reported ready (SPARE_READY); the DPU sends
// GOAWAY on the old stream, and the gRPC client's redial takes the spare with
// the server's first bytes already here.

const (
	spareSetupTimeout = 2 * time.Second  // each of the dial and the server's first bytes
	spareLifetime     = 10 * time.Second // an untaken spare is closed after this
)

var http2Preface = []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")

type spare struct {
	conn   *spareConn
	expiry *time.Timer
}

// spareConn replays the server bytes read while the spare was prepared and
// swallows the preface the application writes again, which the spare sent.
type spareConn struct {
	net.Conn
	mu            sync.Mutex
	unreadPrefix  []byte
	unsentPreface []byte // what the application has still to repeat
}

func (s *spareConn) Read(p []byte) (int, error) {
	s.mu.Lock()
	if len(s.unreadPrefix) != 0 {
		n := copy(p, s.unreadPrefix)
		s.unreadPrefix = s.unreadPrefix[n:]
		s.mu.Unlock()
		return n, nil
	}
	s.mu.Unlock()
	return s.Conn.Read(p)
}

func (s *spareConn) Write(p []byte) (int, error) {
	s.mu.Lock()
	if len(s.unsentPreface) == 0 {
		s.mu.Unlock()
		return s.Conn.Write(p)
	}
	swallowed := min(len(s.unsentPreface), len(p))
	if !bytes.Equal(p[:swallowed], s.unsentPreface[:swallowed]) {
		s.mu.Unlock()
		return 0, errors.New("dmesh: spare stream used without the HTTP/2 client preface")
	}
	s.unsentPreface = s.unsentPreface[swallowed:]
	s.mu.Unlock()
	if swallowed == len(p) {
		return swallowed, nil
	}
	n, err := s.Conn.Write(p[swallowed:])
	return swallowed + n, err
}

// prepareSpare runs on its own goroutine for one PREPARE.
func (t *transport) prepareSpare(target string) {
	start := time.Now()
	c, prefix, err := t.openSpare(target)
	if err != nil {
		log.Printf("DMESH_SPARE prepare %s: %v", target, err)
		return
	}
	t.addSpare(target, &spareConn{Conn: c, unreadPrefix: prefix, unsentPreface: http2Preface})
	// Registered first: the GOAWAY this triggers makes gRPC redial at once.
	if err := c.answer(t.native.spareReady); err != nil {
		log.Printf("DMESH_SPARE ready %s: %v", target, err)
	}
	log.Printf("DMESH_SPARE ready target=%s setup_us=%d unix_ns=%d", target,
		time.Since(start).Microseconds(), time.Now().UnixNano())
}

// openSpare dials target, sends the HTTP/2 client preface and returns the
// stream with the server's first bytes.
func (t *transport) openSpare(target string) (c *Conn, prefix []byte, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), spareSetupTimeout)
	defer cancel()
	c, err = t.dial(ctx, target)
	if err != nil {
		return nil, nil, err
	}
	n := 0
	prefix = make([]byte, 4096)
	if _, err = c.Write(http2Preface); err == nil {
		_ = c.SetReadDeadline(time.Now().Add(spareSetupTimeout))
		n, err = c.Read(prefix)
		_ = c.SetReadDeadline(time.Time{})
	}
	if err != nil {
		_ = c.Close()
		return nil, nil, err
	}
	return c, prefix[:n], nil
}

func (t *transport) addSpare(target string, conn *spareConn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if replaced := t.spares[target]; replaced != nil {
		replaced.expiry.Stop()
		go replaced.conn.Close()
	}
	added := &spare{conn: conn}
	added.expiry = time.AfterFunc(spareLifetime, func() { t.expireSpare(target, added) })
	t.spares[target] = added
}

func (t *transport) expireSpare(target string, expired *spare) {
	t.mu.Lock()
	untaken := t.spares[target] == expired
	if untaken {
		delete(t.spares, target)
	}
	t.mu.Unlock()
	if untaken {
		log.Printf("DMESH_SPARE expired target=%s", target)
		_ = expired.conn.Close()
	}
}

// takeSpare returns the prepared stream to target, or nil.
func (t *transport) takeSpare(target string) net.Conn {
	t.mu.Lock()
	taken := t.spares[target]
	delete(t.spares, target)
	t.mu.Unlock()
	if taken == nil {
		return nil
	}
	taken.expiry.Stop()
	log.Printf("DMESH_SPARE taken target=%s unix_ns=%d", target, time.Now().UnixNano())
	return taken.conn
}
