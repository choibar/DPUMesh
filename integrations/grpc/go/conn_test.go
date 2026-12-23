package dmeshgo

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestReadDeadlineAndCloseWakeWaiters(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	for _, closeIt := range []bool{false, true} {
		c, s := r.pair(t)
		done := make(chan error, 1)
		go func() { _, err := c.Read(make([]byte, 1)); done <- err }()
		if closeIt {
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			awaitError(t, done, net.ErrClosed)
			if err := c.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("write after close: %v", err)
			}
		} else {
			if err := c.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			awaitError(t, done, os.ErrDeadlineExceeded)
			// A deadline set while a Read waits wakes it; clearing it lets a
			// later Read wait for data.
			go func() { _, err := c.Read(make([]byte, 1)); done <- err }()
			time.Sleep(10 * time.Millisecond)
			if err := c.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			awaitError(t, done, os.ErrDeadlineExceeded)
			if err := c.SetReadDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			go func() {
				buf := make([]byte, 1)
				_, err := c.Read(buf)
				if err == nil && buf[0] != 'z' {
					err = errors.New("wrong byte")
				}
				done <- err
			}()
			if _, err := s.Write([]byte("z")); err != nil {
				t.Fatal(err)
			}
			awaitError(t, done, nil)
			_ = c.Close()
		}
		_ = s.Close()
	}
}

func TestPeerCloseDrainsThenEOF(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, s := r.pair(t)
	payload := bytes.Repeat([]byte("abc"), 10000)
	if _, err := s.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, want %d intact", len(got), len(payload))
	}
	if n, err := c.Read(make([]byte, 8)); n != 0 || err != io.EOF {
		t.Fatalf("after EOF: %d, %v", n, err)
	}
}

// A writer past its window waits for the reader to release receive leases,
// resumes on TX_READY, and the stream arrives intact.
func TestWriteBackpressureResumesOnRelease(t *testing.T) {
	r := newRig(t, 16<<10, 4096, 8<<10, true)
	c, s := r.pair(t)
	payload := make([]byte, 1<<20)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	errc := make(chan error, 1)
	go func() {
		_, err := c.Write(payload)
		errc <- err
	}()
	got := make([]byte, 0, len(payload))
	buf := make([]byte, 3000)
	for len(got) < len(payload) {
		n, err := s.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, buf[:n]...)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("stream corrupted under backpressure")
	}
}

func TestBlockedWriterWokenByCloseAndDeadline(t *testing.T) {
	r := newRig(t, 8<<10, 4096, 8<<10, true)
	for _, viaClose := range []bool{false, true} {
		c, s := r.pair(t)
		done := make(chan error, 1)
		go func() {
			_, err := c.Write(make([]byte, 64<<10)) // far past the window; nobody reads
			done <- err
		}()
		time.Sleep(20 * time.Millisecond)
		if viaClose {
			go c.Close()
			awaitError(t, done, net.ErrClosed)
		} else {
			if err := c.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			awaitError(t, done, os.ErrDeadlineExceeded)
			_ = c.Close()
		}
		_ = s.Close()
	}
}

// A departed peer returns no credit, so a writer blocked on it fails instead
// of waiting forever.
func TestBlockedWriteFailsAfterPeerClose(t *testing.T) {
	r := newRig(t, 8<<10, 4096, 8<<10, true)
	c, s := r.pair(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(make([]byte, 64<<10)); !errors.Is(err, syscall.EPIPE) {
		t.Fatalf("write to departed peer: %v, want EPIPE", err)
	}
}

// Unread leases return with Close, the QP is destroyed exactly once and later
// Close calls report nothing.
func TestCloseReturnsLeasesAndDestroysOnce(t *testing.T) {
	r := newRig(t, 1<<20, 1000, 64<<10, true)
	c, s := r.pair(t)
	if _, err := s.Write(make([]byte, 50000)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "leases to reach the client", func() bool { return r.net.outstanding() == 50 })
	before := r.clientNative.destroys.Load()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if got := r.clientNative.destroys.Load() - before; got != 1 {
		t.Fatalf("%d native destroys, want 1", got)
	}
	eventually(t, "leases to be released", func() bool { return r.net.outstanding() == 0 })
	_ = s.Close()
}

// Both directions stream concurrently with small fragments, a tight window
// and writes and reads of odd sizes; every byte must arrive in order (run
// with -race).
func TestConcurrentBidirectionalStream(t *testing.T) {
	r := newRig(t, 32<<10, 1500, 8<<10, true)
	c, s := r.pair(t)
	const size = 4 << 20
	pattern := func(seed byte) []byte {
		b := make([]byte, size)
		for i := range b {
			b[i] = seed + byte(i*13)
		}
		return b
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	pump := func(w *Conn, data []byte) {
		defer wg.Done()
		for off := 0; off < len(data); {
			end := min(off+7777, len(data))
			if _, err := w.Write(data[off:end]); err != nil {
				errs <- err
				return
			}
			off = end
		}
	}
	drain := func(rd *Conn, want []byte) {
		defer wg.Done()
		got := make([]byte, len(want))
		if _, err := io.ReadFull(rd, got); err != nil {
			errs <- err
			return
		}
		if !bytes.Equal(got, want) {
			errs <- errors.New("stream corrupted")
		}
	}
	up, down := pattern(1), pattern(2)
	wg.Add(4)
	go pump(c, up)
	go pump(s, down)
	go drain(s, up)
	go drain(c, down)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// Reading moves the unread leases to the front of the queue's array, so a
// connection that delivers and reads in turn stops allocating.
func TestReceiveQueueReusesItsArray(t *testing.T) {
	c := &Conn{}
	lease := []byte("abcd")
	p := make([]byte, 8)
	cycle := func() {
		c.receive(lease, 1)
		c.receive(lease, 2)
		c.mu.Lock()
		n := c.takeLocked(p[:6])
		n += c.takeLocked(p[6:])
		c.mu.Unlock()
		if n != 8 || string(p) != "abcdabcd" || len(c.consumed) != 2 || c.consumed[0] != 1 || c.consumed[1] != 2 || len(c.received) != 0 {
			t.Fatalf("read %d bytes %q, leases consumed %v, %d queued", n, p, c.consumed, len(c.received))
		}
		c.consumed = c.consumed[:0]
	}
	cycle()
	if raceEnabled {
		return
	}
	if allocs := testing.AllocsPerRun(100, cycle); allocs != 0 {
		t.Fatalf("%v allocations per delivery and read", allocs)
	}
}
