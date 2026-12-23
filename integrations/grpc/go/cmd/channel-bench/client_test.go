package main

import (
	"context"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

func TestFixedTotalConcurrency(t *testing.T) {
	for connections, want := range map[int][]int{1: {64}, 2: {32, 32}, 3: {22, 21, 21}, 4: {16, 16, 16, 16}} {
		if got := distribute(64, connections); !reflect.DeepEqual(got, want) {
			t.Fatalf("connections=%d distribution=%v, want %v", connections, got, want)
		}
	}
}

func TestLatencyIncludesTailOfEveryWorker(t *testing.T) {
	// Late high-latency completions must remain represented, without a first-N cap.
	latencies := make([]time.Duration, 100)
	for i := range latencies {
		latencies[i] = time.Microsecond
	}
	latencies[98], latencies[99] = 100*time.Microsecond, 1000*time.Microsecond
	mean, p50, p99 := summarize(latencies)
	if mean != 11.98 || p50 != 1 || p99 != 100 {
		t.Fatalf("summary = %v/%v/%v us, want 11.98/1/100", mean, p50, p99)
	}
}

// Migration sends GOAWAY and opens a new native stream. Exercise the actual
// gRPC drain/reconnect path: opt-in tolerates the new dial, strict mode fails.
func TestMigrationReconnectPolicy(t *testing.T) {
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprint(allow), func(t *testing.T) {
			var dialCount atomic.Int64
			dial := func(ctx context.Context) (net.Conn, error) {
				first := dialCount.Add(1) == 1
				listener := bufconn.Listen(1024 * 1024)
				var calls atomic.Int64
				var server *grpc.Server
				server = newServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					if first && calls.Add(1) == 5 {
						go server.GracefulStop()
					}
					return next(ctx, req)
				}))
				go server.Serve(listener)
				t.Cleanup(func() { server.Stop(); listener.Close() })
				return listener.DialContext(ctx)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r, err := runClient(ctx, dial, config{connections: 1, concurrency: 1,
				duration: 200 * time.Millisecond, rpcTimeout: time.Second,
				tcp: "bufconn", allowReconnects: allow})
			if r.Reconnects < 1 || r.AllowReconnects != allow {
				t.Fatalf("reconnect not exercised/reported: %+v", r)
			}
			if allow {
				if err != nil || !r.OK || r.RPCErrors != 0 || r.Completed == 0 {
					t.Fatalf("allowed reconnect failed: %+v, %v", r, err)
				}
			} else if err == nil || r.OK || !strings.Contains(err.Error(), "reconnect") {
				t.Fatalf("strict mode accepted reconnect: %+v, %v", r, err)
			}
		})
	}
}
