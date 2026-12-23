package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"dmeshgo/bench"
)

// peer is one gRPC connection with a count of the streams it dialed.
type peer struct {
	conn            *grpc.ClientConn
	dials           atomic.Int64
	allowReconnects bool
}

func openPeer(index int, dial dialer, tracker *bench.CloseTracker, allowReconnects bool) (*peer, error) {
	p := &peer{allowReconnects: allowReconnects}
	var err error
	p.conn, err = bench.NewEchoClient(fmt.Sprintf("channel-bench-%d", index), func(ctx context.Context) (net.Conn, error) {
		p.dials.Add(1)
		conn, err := dial(ctx)
		if err != nil {
			return nil, err
		}
		return observe(tracker, conn), nil
	}, grpc.WithDisableRetry())
	return p, err
}

// call echoes request and verifies the reply.
func (p *peer) call(ctx context.Context, request []byte, reply *[]byte, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := p.conn.Invoke(ctx, fullMethod, request, reply); err != nil {
		return err
	}
	if !bytes.Equal(request, *reply) {
		return fmt.Errorf("payload mismatch: %d bytes sent, %d received", len(request), len(*reply))
	}
	if dials := p.dials.Load(); dials != 1 && !p.allowReconnects {
		return fmt.Errorf("unexpected reconnect: %d dial attempts", dials)
	}
	return nil
}

// closePeers closes the connections and the channel under them. It has a
// deadline of its own: it runs after the load's context ended too.
func closePeers(peers []*peer, tracker *bench.CloseTracker, c config) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	for _, p := range peers {
		err = errors.Join(err, p.conn.Close())
	}
	return errors.Join(err, tracker.Wait(ctx), c.closeTransport(ctx))
}

func runClient(ctx context.Context, dial dialer, c config) (r result, err error) {
	r = newResult(c)
	tracker := bench.NewCloseTracker()
	var peers []*peer
	defer func() {
		err = errors.Join(err, closePeers(peers, tracker, c))
		for _, p := range peers {
			err = errors.Join(err, r.countDials(p))
		}
		r.finish(err)
	}()
	for i := 0; i < c.connections; i++ {
		p, err := openPeer(i, dial, tracker, c.allowReconnects)
		if err != nil {
			return r, err
		}
		peers = append(peers, p)
		payload := bytes.Repeat([]byte{byte(i + 1)}, payloadBytes)
		var reply []byte
		if err := p.call(ctx, payload, &reply, c.rpcTimeout); err != nil {
			r.RPCErrors++
			return r, fmt.Errorf("connection %d preflight: %w", i+1, err)
		}
	}
	log.Printf("PREFLIGHT_OK connections=%d concurrency=%v payload=%dB", c.connections, r.ConcurrencyPerConn, payloadBytes)

	load := startLoad(ctx, peers, r.ConcurrencyPerConn, c.rpcTimeout)
	defer load.cancel()
	start, err := loadStart(load.ctx, c.startFile)
	if err != nil {
		load.cancel()
		load.join()
		return r, err
	}
	measured := window{start: start.Add(c.warmup), end: start.Add(c.warmup + c.duration)}
	load.begin(measured)
	r.setWindow(measured)
	err = r.sampleCPU(load.ctx, measured)
	total := load.join()
	r.count(total)
	if r.Completed == 0 {
		total.err = errors.Join(total.err, errors.New("no successful RPC completions in measurement window"))
	}
	return r, errors.Join(err, total.err)
}

// load runs the client's RPC loops: they start at begin and stop at the
// window's end, or together at the first failure.
type load struct {
	ctx      context.Context
	cancel   context.CancelFunc
	started  chan struct{} // closed by begin, which sets measured first
	measured window
	loops    int
	finished chan loopResult
}

type loopResult struct {
	latencies []time.Duration // of the calls that completed in the window
	completed uint64
	errors    uint64
	err       error
}

// startLoad starts loopsPerPeer[i] loops on peers[i] and returns once each is
// ready to call.
func startLoad(ctx context.Context, peers []*peer, loopsPerPeer []int, rpcTimeout time.Duration) *load {
	l := &load{started: make(chan struct{}), finished: make(chan loopResult)}
	l.ctx, l.cancel = context.WithCancel(ctx)
	var ready sync.WaitGroup
	for i, p := range peers {
		for range loopsPerPeer[i] {
			id := l.loops
			l.loops++
			ready.Add(1)
			go func() { l.finished <- l.loop(p, id, rpcTimeout, ready.Done) }()
		}
	}
	ready.Wait()
	return l
}

// begin starts the calls. Closing started publishes the window to every loop.
func (l *load) begin(measured window) {
	l.measured = measured
	close(l.started)
}

func (l *load) loop(p *peer, id int, rpcTimeout time.Duration, ready func()) (r loopResult) {
	r.latencies = make([]time.Duration, 0, 16384)
	payload := bytes.Repeat([]byte{byte(id + 1)}, payloadBytes)
	binary.LittleEndian.PutUint64(payload[8:16], uint64(id))
	var reply []byte
	ready()
	select {
	case <-l.started:
	case <-l.ctx.Done():
		return r
	}
	for sequence := uint64(1); l.ctx.Err() == nil && time.Now().Before(l.measured.end); sequence++ {
		binary.LittleEndian.PutUint64(payload[:8], sequence)
		started := time.Now()
		err := p.call(l.ctx, payload, &reply, rpcTimeout)
		completed := time.Now()
		if err != nil {
			r.errors++
			r.err = fmt.Errorf("worker %d request %d: %w", id, sequence, err)
			l.cancel()
			return r
		}
		r.completed++
		if l.measured.contains(completed) {
			r.latencies = append(r.latencies, completed.Sub(started))
		}
	}
	return r
}

// join waits for every loop and adds up their results.
func (l *load) join() (total loopResult) {
	for range l.loops {
		r := <-l.finished
		total.latencies = append(total.latencies, r.latencies...)
		total.completed += r.completed
		total.errors += r.errors
		total.err = errors.Join(total.err, r.err)
	}
	return total
}

// distribute splits a fixed offered concurrency across connections, e.g. 64
// into 22/21/21.
func distribute(total, connections int) []int {
	shares := make([]int, connections)
	for i := range shares {
		shares[i] = total / connections
		if i < total%connections {
			shares[i]++
		}
	}
	return shares
}
