// channel-smoke verifies shared-channel isolation and native channel reuse over
// real gRPC. Run server and client on separately configured DPUMesh processes.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

const (
	service = "dmesh.ChannelSmoke"
	method  = "Echo"

	// siblingBytes wraps the receive ring, even on a fast test run.
	siblingBytes = 2 << 20
)

// messageSizes surround the fragment and post limits and include a message
// larger than the 1 MiB transport staging window, to exercise credit return
// while the event-driven proxy is otherwise allowed to sleep.
var messageSizes = []int{1, 8064, 8065, 8192, 8193, 65537, 1048577}

func main() {
	mode := flag.String("mode", "client", "client or server")
	rounds := flag.Int("rounds", 4, "transient connection open/close cycles")
	timeout := flag.Duration("timeout", 90*time.Second, "overall client deadline")
	rpcTimeout := flag.Duration("rpc-timeout", 5*time.Second, "deadline for each verified RPC")
	flag.Parse()
	if *rounds < 1 || *timeout <= 0 || *rpcTimeout <= 0 {
		log.Fatal("set positive rounds and timeouts")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var err error
	switch *mode {
	case "server":
		err = runServer(ctx)
	case "client":
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
		err = runClient(ctx, *rounds, *rpcTimeout)
	default:
		err = fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func runServer(ctx context.Context) error {
	listener, err := dmeshgo.ListenService()
	if err != nil {
		return err
	}
	server := grpc.NewServer(grpc.ForceServerCodec(bench.RawCodec{}))
	server.RegisterService(bench.EchoService(service, method), nil)
	log.Printf("CHANNEL_SMOKE_SERVER_READY service=%s", os.Getenv("DPUMESH_SERVICE"))
	err = bench.Serve(ctx, server, listener, server.Stop)
	return errors.Join(err, listener.Close(), dmeshgo.CloseTransport())
}

// smoke is one client run against a service address.
type smoke struct {
	ip         string
	port       int
	rpcTimeout time.Duration
}

func runClient(ctx context.Context, rounds int, rpcTimeout time.Duration) error {
	ip, port, err := bench.ServiceAddress()
	if err != nil {
		return err
	}
	s := smoke{ip, port, rpcTimeout}
	defer func() {
		if err := dmeshgo.CloseTransport(); err != nil {
			log.Printf("final channel cleanup: %v", err)
		}
	}()
	if err := s.checkIsolation(ctx, rounds); err != nil {
		return err
	}
	if err := bench.CloseWhenIdle(ctx, dmeshgo.CloseTransport); err != nil {
		return fmt.Errorf("close shared channel: %w", err)
	}
	log.Printf("CHANNEL_CLOSED")

	if err := s.checkConnection(ctx, "reopened-channel"); err != nil {
		return err
	}
	if err := bench.CloseWhenIdle(ctx, dmeshgo.CloseTransport); err != nil {
		return fmt.Errorf("close reopened channel: %w", err)
	}
	log.Printf("CHANNEL_SMOKE_OK rounds=%d reopened=true", rounds)
	return nil
}

// checkIsolation opens and closes transient connections while a sibling on the
// same channel keeps traffic flowing.
func (s smoke) checkIsolation(ctx context.Context, rounds int) error {
	sibling, err := s.openPeer(ctx, "sibling-B")
	if err != nil {
		return err
	}
	defer sibling.close(ctx)
	trafficCtx, cancelTraffic := context.WithCancel(ctx)
	defer cancelTraffic()
	stop := make(chan struct{})
	traffic := make(chan trafficResult, 1)
	go func() { traffic <- sibling.streamUntil(trafficCtx, stop) }()
	for round := range rounds {
		select {
		case result := <-traffic:
			return fmt.Errorf("sibling traffic stopped: %w", result.err)
		default:
		}
		if err := s.checkConnection(ctx, fmt.Sprintf("transient-A-%d", round)); err != nil {
			return err
		}
		log.Printf("FLOW_CLOSED round=%d sibling_dials=%d", round+1, sibling.dials.Load())
	}
	close(stop)
	select {
	case result := <-traffic:
		if result.err != nil {
			return result.err
		}
		log.Printf("SIBLING_OK bytes=%d native_dials=%d", result.bytes, sibling.dials.Load())
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := sibling.check(ctx, 65537); err != nil {
		return err
	}
	return sibling.close(ctx)
}

// checkConnection opens a connection, echoes every message size and closes it.
func (s smoke) checkConnection(ctx context.Context, label string) error {
	p, err := s.openPeer(ctx, label)
	if err != nil {
		return err
	}
	for _, size := range messageSizes {
		if err = p.check(ctx, size); err != nil {
			break
		}
	}
	return errors.Join(err, p.close(ctx))
}

// peer is one connection. One goroutine at a time checks it.
type peer struct {
	label      string
	conn       *grpc.ClientConn
	dials      atomic.Int64
	closes     *bench.CloseTracker
	rpcTimeout time.Duration
	sequence   uint64
}

func (s smoke) openPeer(ctx context.Context, label string) (*peer, error) {
	p := &peer{label: label, rpcTimeout: s.rpcTimeout, closes: bench.NewCloseTracker()}
	var err error
	p.conn, err = bench.NewEchoClient(label, func(ctx context.Context) (net.Conn, error) {
		p.dials.Add(1)
		conn, err := dmeshgo.DialContext(ctx, s.ip, s.port)
		if err != nil {
			return nil, err
		}
		return p.closes.Observe(conn), nil
	}, grpc.WithDisableRetry())
	if err != nil {
		return nil, err
	}
	if err := p.check(ctx, 1); err != nil {
		return nil, errors.Join(err, p.close(ctx))
	}
	return p, nil
}

func (p *peer) close(ctx context.Context) error {
	if err := errors.Join(p.conn.Close(), p.closes.Wait(ctx)); err != nil {
		return fmt.Errorf("%s close: %w", p.label, err)
	}
	return nil
}

// check echoes one message whose bytes are unique to this peer and call.
func (p *peer) check(ctx context.Context, size int) error {
	p.sequence++
	seed := p.sequence
	for _, b := range []byte(p.label) {
		seed = seed*31 + uint64(b)
	}
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(seed + uint64(i)*17)
	}
	callCtx, cancel := context.WithTimeout(ctx, p.rpcTimeout)
	defer cancel()
	var reply []byte
	if err := p.conn.Invoke(callCtx, "/"+service+"/"+method, payload, &reply); err != nil {
		return fmt.Errorf("%s request %d (%d bytes): %w", p.label, p.sequence, size, err)
	}
	if !bytes.Equal(payload, reply) {
		return fmt.Errorf("%s request %d: payload mismatch (%d sent, %d received)", p.label, p.sequence, size, len(reply))
	}
	if dials := p.dials.Load(); dials != 1 {
		return fmt.Errorf("%s reconnected unexpectedly: %d native dials", p.label, dials)
	}
	return nil
}

type trafficResult struct {
	bytes int
	err   error
}

// streamUntil echoes every message size in turn until stop closes and at least
// siblingBytes have passed.
func (p *peer) streamUntil(ctx context.Context, stop <-chan struct{}) (result trafficResult) {
	for call := 0; ; call++ {
		select {
		case <-stop:
			if result.bytes >= siblingBytes {
				return result
			}
		default:
		}
		size := messageSizes[call%len(messageSizes)]
		if result.err = p.check(ctx, size); result.err != nil {
			return result
		}
		result.bytes += size
	}
}
