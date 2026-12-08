package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

func TestMuxProbeHoldsOneRPCAndVerifiesIndependentDestination(t *testing.T) {
	entered := make(chan struct{})
	gate := filepath.Join(t.TempDir(), "release")
	serve := func(m muxConfig, signal chan struct{}) dialer {
		listener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer(grpc.ForceServerCodec(rawCodec{}), grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if signal != nil {
				close(signal)
			}
			return m.intercept(ctx, req, info, next)
		}))
		server.RegisterService(&service, echoServer{})
		go server.Serve(listener)
		t.Cleanup(func() { server.Stop(); listener.Close() })
		return func(ctx context.Context) (net.Conn, error) { return listener.DialContext(ctx) }
	}
	a := serve(muxConfig{server: "a", releaseFile: gate}, entered)
	b := serve(muxConfig{server: "b"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := config{tcp: "bufconn", rpcTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() { _, err := runMuxClient(ctx, a, c, muxConfig{tag: "caller-one-to-a", server: "a"}); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first RPC never arrived")
	}
	r, err := runMuxClient(ctx, b, c, muxConfig{tag: "caller-two-to-b", server: "b"})
	if err != nil || !r.OK {
		t.Fatalf("second RPC failed: %v %+v", err, r)
	}
	select {
	case err := <-done:
		t.Fatalf("first RPC escaped its gate: %v", err)
	default:
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("first RPC did not resume")
	}
	if _, err := runMuxClient(ctx, b, c, muxConfig{tag: "wrong-destination", server: "a"}); err == nil {
		t.Fatal("wrong destination was accepted")
	}
}
