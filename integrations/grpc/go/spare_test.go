package dmeshgo

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
)

// The spare already sent the preface and read the server's first bytes: the
// application's own preface is swallowed and those bytes are read first.
func TestSpareConnReplaysAndSwallowsPreface(t *testing.T) {
	app, peer := net.Pipe()
	defer app.Close()
	defer peer.Close()
	settings := []byte{0, 0, 0, 4, 0, 0, 0, 0, 0}
	sc := &spareConn{Conn: app, unreadPrefix: append([]byte(nil), settings...), unsentPreface: http2Preface}

	got := make([]byte, 64)
	n, err := sc.Read(got)
	if err != nil || !bytes.Equal(got[:n], settings) {
		t.Fatalf("first read = %x, %v; want the held server bytes", got[:n], err)
	}

	frame := []byte("client settings")
	done := make(chan []byte, 1)
	go func() {
		b := make([]byte, len(frame))
		_, _ = io.ReadFull(peer, b)
		done <- b
	}()
	// Split across writes, as a writer may: part of the preface, then the
	// rest together with the next frame.
	if n, err := sc.Write(http2Preface[:10]); err != nil || n != 10 {
		t.Fatalf("preface head: %d, %v", n, err)
	}
	tail := append(append([]byte(nil), http2Preface[10:]...), frame...)
	if n, err := sc.Write(tail); err != nil || n != len(tail) {
		t.Fatalf("preface tail + frame: %d, %v", n, err)
	}
	if b := <-done; !bytes.Equal(b, frame) {
		t.Fatalf("peer got %q, want only %q", b, frame)
	}
}

func TestSpareConnRejectsMissingPreface(t *testing.T) {
	app, peer := net.Pipe()
	defer app.Close()
	defer peer.Close()
	sc := &spareConn{Conn: app, unsentPreface: http2Preface}
	if _, err := sc.Write([]byte("GET / HTTP/1.1\r\n")); err == nil {
		t.Fatal("a non-HTTP/2 first write must fail")
	}
}

// A spare no dial took belongs to the transport: closing the transport closes
// it instead of reporting the transport busy.
func TestTransportCloseClosesUntakenSpare(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r.client.addSpare("svc:9095", &spareConn{Conn: c, unsentPreface: http2Preface})
	if err := r.client.close(); err != nil {
		t.Fatalf("close with an untaken spare: %v", err)
	}
}

// A PREPARE on a client stream opens a spare to its target: the spare sends
// the HTTP/2 preface, takes the server's first bytes, reports itself ready,
// and the next dial to the target returns it with those bytes.
func TestPrepareEventOpensSpare(t *testing.T) {
	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, s := r.pair(t)
	defer c.Close()
	defer s.Close()

	const target = "10.0.0.7:8080"
	r.clientNative.request(c.qp, nativeEvent{kind: eventPrepare, target: target, token: -1})
	go func() { _, _ = c.Read(make([]byte, 1)) }() // a reader polls the stream, as gRPC's always does
	spareServer, err := r.listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer spareServer.Close()
	preface := make([]byte, len(http2Preface))
	if _, err := io.ReadFull(spareServer, preface); err != nil || !bytes.Equal(preface, http2Preface) {
		t.Fatalf("spare's first bytes %q, %v; want the HTTP/2 preface", preface, err)
	}
	settings := []byte{0, 0, 0, 4, 0, 0, 0, 0, 0}
	if _, err := spareServer.Write(settings); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the spare reported ready", func() bool {
		r.net.mu.Lock()
		defer r.net.mu.Unlock()
		ready := r.clientNative.spareReadies
		return len(ready) == 1 && ready[0] != c.qp
	})
	taken := r.client.takeSpare(target)
	if taken == nil {
		t.Fatal("no spare for the target")
	}
	defer taken.Close()
	got := make([]byte, len(settings))
	if _, err := io.ReadFull(taken, got); err != nil || !bytes.Equal(got, settings) {
		t.Fatalf("spare read %x, %v; want the held server bytes", got, err)
	}
}
