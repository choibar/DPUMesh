package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// muxConfig is a deterministic overlap probe, separate from throughput mode.
// A server gate holds the application response after the full request arrives.
type muxConfig struct{ tag, server, releaseFile string }

func (m muxConfig) intercept(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	in, ok := request.([]byte)
	md, _ := metadata.FromIncomingContext(ctx)
	expected := md.Get("x-mux-server")
	if !ok || len(in) != payloadBytes || len(expected) != 1 || expected[0] != m.server {
		return nil, fmt.Errorf("MUX destination/payload mismatch at %s", m.server)
	}
	tag := strings.TrimRight(string(in), "\x00")
	log.Printf("MUX_REQUEST_RECEIVED server=%s tag=%s", m.server, tag)
	if m.releaseFile != "" {
		// Bound both a forgotten gate and a cancelled client by the RPC context.
		log.Printf("MUX_GATE_WAIT server=%s tag=%s", m.server, tag)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			_, err := os.Stat(m.releaseFile)
			if err == nil {
				break
			}
			if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
			}
		}
	}
	if err := grpc.SetHeader(ctx, metadata.Pairs("x-mux-server", m.server)); err != nil {
		return nil, err
	}
	log.Printf("MUX_RESPONSE_RELEASED server=%s tag=%s", m.server, tag)
	return handler(ctx, request)
}

func runMuxClient(ctx context.Context, dial dialer, c config, m muxConfig) (r result, runErr error) {
	r = result{Event: "mux_result", Connections: 1, Concurrency: 1, PayloadBytes: payloadBytes}
	tracker := newCloseTracker()
	p, err := openPeer(0, dial, tracker)
	if err != nil {
		return r, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		runErr = errors.Join(runErr, p.conn.Close(), tracker.wait(cleanup))
		if c.tcp == "" {
			runErr = errors.Join(runErr, closeTransport(cleanup))
		}
		r.NativeDials = []int64{p.dials.Load()}
		if r.NativeDials[0] != 1 {
			runErr = errors.Join(runErr, fmt.Errorf("MUX expected one native dial, got %d", r.NativeDials[0]))
		}
		r.OK = runErr == nil
		if runErr != nil {
			r.Error = runErr.Error()
			r.RPCErrors++
		}
	}()
	payload := make([]byte, payloadBytes)
	copy(payload, m.tag)
	call, cancel := context.WithTimeout(ctx, c.rpcTimeout)
	defer cancel()
	call = metadata.AppendToOutgoingContext(call, "x-mux-server", m.server)
	var reply []byte
	var headers metadata.MD
	log.Printf("MUX_CALL_BEGIN tag=%s expected_server=%s", m.tag, m.server)
	if err := p.conn.Invoke(call, method, payload, &reply, grpc.Header(&headers)); err != nil {
		return r, err
	}
	identity := headers.Get("x-mux-server")
	if !bytes.Equal(payload, reply) || len(identity) != 1 || identity[0] != m.server {
		return r, fmt.Errorf("MUX response tag/server mismatch: tag=%s expected=%s received=%v", m.tag, m.server, identity)
	}
	r.Completed = 1
	r.TotalCompleted = 1
	log.Printf("MUX_CALL_VERIFIED tag=%s server=%s bytes=%d", m.tag, m.server, len(reply))
	return r, nil
}
