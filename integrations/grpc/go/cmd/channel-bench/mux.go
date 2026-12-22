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

	"dmeshgo/bench"
)

// muxConfig is a deterministic overlap probe, separate from throughput mode.
// A server gate holds the application response after the full request arrives.
type muxConfig struct{ tag, server, releaseFile string }

// muxServerHeader carries the destination the client expects, and the one that
// answered.
const muxServerHeader = "x-mux-server"

func (m muxConfig) validateServer() error {
	if m.server == "" {
		return errors.New("MUX modes require -mux-server")
	}
	return nil
}

func (m muxConfig) validateClient() error {
	if len(m.tag) == 0 || len(m.tag) > payloadBytes {
		return errors.New("mux-client requires a unique 1..64 byte -mux-tag")
	}
	return m.validateServer()
}

// matches reports whether the header names this destination alone.
func (m muxConfig) matches(header []string) bool { return len(header) == 1 && header[0] == m.server }

func (m muxConfig) intercept(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	payload, isRaw := request.([]byte)
	incoming, _ := metadata.FromIncomingContext(ctx)
	if !isRaw || len(payload) != payloadBytes || !m.matches(incoming.Get(muxServerHeader)) {
		return nil, fmt.Errorf("MUX destination/payload mismatch at %s", m.server)
	}
	tag := strings.TrimRight(string(payload), "\x00")
	log.Printf("MUX_REQUEST_RECEIVED server=%s tag=%s", m.server, tag)
	if m.releaseFile != "" {
		log.Printf("MUX_GATE_WAIT server=%s tag=%s", m.server, tag)
		if err := waitForFile(ctx, m.releaseFile); err != nil {
			return nil, err
		}
	}
	if err := grpc.SetHeader(ctx, metadata.Pairs(muxServerHeader, m.server)); err != nil {
		return nil, err
	}
	log.Printf("MUX_RESPONSE_RELEASED server=%s tag=%s", m.server, tag)
	return handler(ctx, request)
}

// waitForFile waits until path exists. The RPC's ctx bounds both a forgotten
// gate and a cancelled client.
func waitForFile(ctx context.Context, path string) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func runMuxClient(ctx context.Context, dial dialer, c config, m muxConfig) (r result, err error) {
	r = result{Event: "mux_result", Connections: 1, Concurrency: 1, PayloadBytes: payloadBytes}
	tracker := bench.NewCloseTracker()
	p, err := openPeer(0, dial, tracker, false)
	if err != nil {
		return r, err
	}
	defer func() {
		err = errors.Join(err, closePeers([]*peer{p}, tracker, c), r.countDials(p))
		if err != nil {
			r.RPCErrors++
		}
		r.finish(err)
	}()
	payload := make([]byte, payloadBytes)
	copy(payload, m.tag)
	callCtx, cancel := context.WithTimeout(ctx, c.rpcTimeout)
	defer cancel()
	callCtx = metadata.AppendToOutgoingContext(callCtx, muxServerHeader, m.server)
	var reply []byte
	var headers metadata.MD
	log.Printf("MUX_CALL_BEGIN tag=%s expected_server=%s", m.tag, m.server)
	if err := p.conn.Invoke(callCtx, fullMethod, payload, &reply, grpc.Header(&headers)); err != nil {
		return r, err
	}
	answeredBy := headers.Get(muxServerHeader)
	if !bytes.Equal(payload, reply) || !m.matches(answeredBy) {
		return r, fmt.Errorf("MUX response tag/server mismatch: tag=%s expected=%s received=%v", m.tag, m.server, answeredBy)
	}
	r.Completed = 1
	r.TotalCompleted = 1
	log.Printf("MUX_CALL_VERIFIED tag=%s server=%s bytes=%d", m.tag, m.server, len(reply))
	return r, nil
}
