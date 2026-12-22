package dmeshgo

import (
	"testing"
	"time"
)

// A SCALE event on a client stream reaches the installed handler and is
// answered, on that stream, with the count of clients the handler applied it
// to.
func TestScaleEventReachesHandlerAndIsAcked(t *testing.T) {
	type call struct {
		target string
		count  int
		seq    uint32
	}
	calls := make(chan call, 1)
	SetScaleHandler(func(target string, count int, seq uint32) int {
		calls <- call{target, count, seq}
		return 3
	})
	defer SetScaleHandler(nil)

	r := newRig(t, 1<<20, 8064, 64<<10, true)
	c, s := r.pair(t)
	defer c.Close()
	defer s.Close()

	r.clientNative.request(c.qp, nativeEvent{kind: eventScale, target: "10.0.0.7:8080", count: 2, scaleToken: 41, token: -1})
	go func() { _, _ = c.Read(make([]byte, 1)) }() // a reader polls the stream, as gRPC's always does
	select {
	case got := <-calls:
		if got != (call{"10.0.0.7:8080", 2, 41}) {
			t.Fatalf("handler got %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SCALE never reached the handler")
	}
	eventually(t, "the SCALE ack", func() bool {
		r.net.mu.Lock()
		defer r.net.mu.Unlock()
		acks := r.clientNative.scaleAcks
		return len(acks) == 1 && acks[0] == scaleAck{c.qp, 41, 3}
	})
}
