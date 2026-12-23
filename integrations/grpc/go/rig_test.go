package dmeshgo

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

// rig is a server and a client transport over one fake network.
type rig struct {
	net                        *fakeNet
	serverNative, clientNative *fakeNative
	server, client             *transport
	listener                   *Listener
}

func newRig(t *testing.T, window, fragment, postMax int, listen bool) *rig {
	t.Helper()
	fn := newFakeNet(window, fragment, postMax)
	r := &rig{net: fn, serverNative: fn.native(true), clientNative: fn.native(false)}
	r.server, r.client = newTransport(r.serverNative), newTransport(r.clientNative)
	if listen {
		l, err := r.server.listen(&net.TCPAddr{Port: 9095})
		if err != nil {
			t.Fatal(err)
		}
		r.listener = l
	}
	t.Cleanup(func() { r.shutdown(t) })
	return r
}

func (r *rig) dial(ctx context.Context) (*Conn, error) {
	return r.client.dial(ctx, "svc:9095")
}

// pair opens one stream and returns both of its ends.
func (r *rig) pair(t *testing.T) (client, server *Conn) {
	t.Helper()
	c, err := r.dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	s, err := r.listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	return c, s.(*Conn)
}

// shutdown closes whatever the test left, stops both transports and verifies
// the fake saw no contract violation and no leaked lease.
func (r *rig) shutdown(t *testing.T) {
	t.Helper()
	if r.listener != nil {
		_ = r.listener.Close()
	}
	for _, tr := range []*transport{r.client, r.server} {
		for _, c := range tr.liveConnections() {
			_ = c.Close()
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			err := tr.close()
			if err == nil {
				break
			}
			if !errors.Is(err, syscall.EBUSY) || time.Now().After(deadline) {
				t.Errorf("transport close: %v", err)
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	if err := r.net.check(); err != nil {
		t.Error(err)
	}
}

func awaitError(t *testing.T, done <-chan error, expected error) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, expected) {
			t.Fatalf("got %v, want %v", err, expected)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked operation was not woken")
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
