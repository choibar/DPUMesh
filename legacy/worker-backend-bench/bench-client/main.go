// bench-client measures closed-loop Ping RPCs over DPUMesh: BENCH_P gRPC
// connections, each on its own stream to
// DPUMESH_SERVICE_IP:DPUMESH_SERVICE_PORT through the DPU proxy, with BENCH_M
// concurrent call loops per connection. Prints RESULT req/s and RESULT_JSON.
//
// Env: BENCH_P (connections, 1), BENCH_M (in flight per connection, 64),
// BENCH_PAYLOAD (bytes, 64), BENCH_WARM/BENCH_DUR (seconds, 3/10).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

// maxLatencies bounds the samples one call loop keeps.
const maxLatencies = 200000

func main() {
	connections := bench.EnvInt("BENCH_P", 1)
	inflight := bench.EnvInt("BENCH_M", 64)
	payload := bench.EnvInt("BENCH_PAYLOAD", 64)
	warmup := time.Duration(bench.EnvInt("BENCH_WARM", 3)) * time.Second
	duration := time.Duration(bench.EnvInt("BENCH_DUR", 10)) * time.Second
	request := bytes.Repeat([]byte{0xAB}, payload)
	conns := connect(connections, request)
	log.Printf("preflight OK: %d conns, %dB echo verified", connections, payload)

	l := &load{request: request, timeout: warmup + duration + 15*time.Second}
	var loops sync.WaitGroup
	for _, conn := range conns {
		for range inflight {
			loops.Go(func() { l.run(conn) })
		}
	}
	time.Sleep(warmup)
	start := time.Now()
	log.Printf("MEASURE_START unix_ns=%d", start.UnixNano())
	l.measuring.Store(true)
	time.Sleep(duration)
	l.measuring.Store(false)
	end := time.Now()
	log.Printf("MEASURE_END unix_ns=%d", end.UnixNano())
	l.stopping.Store(true)
	loops.Wait()

	elapsed := end.Sub(start)
	slices.Sort(l.latencies)
	p50, p99 := bench.Percentile(l.latencies, 0.5), bench.Percentile(l.latencies, 0.99)
	log.Printf("RESULT: %.0f req/s (P=%d M=%d payload=%dB dur=%v total=%d) lat_p50=%v p99=%v",
		float64(l.completed)/elapsed.Seconds(), connections, inflight, payload, elapsed.Round(time.Millisecond), l.completed, p50, p99)
	encoded, _ := json.Marshal(map[string]any{
		"rps": float64(l.completed) / elapsed.Seconds(), "total": l.completed, "errors": l.failures.Load(),
		"flows": connections, "inflight_per_flow": inflight, "payload": payload,
		"start_ns": start.UnixNano(), "end_ns": end.UnixNano(),
		"p50_us": float64(p50) / float64(time.Microsecond), "p99_us": float64(p99) / float64(time.Microsecond)})
	fmt.Printf("RESULT_JSON %s\n", encoded)

	for _, conn := range conns {
		conn.Close()
	}
	if err := dmeshgo.CloseTransport(); err != nil {
		log.Fatalf("close transport: %v", err)
	}
	if l.failures.Load() != 0 {
		os.Exit(1)
	}
}

// connect opens the connections and verifies one echo of request on each.
func connect(count int, request []byte) []*grpc.ClientConn {
	ip, port, err := bench.ServiceAddress()
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conns := make([]*grpc.ClientConn, count)
	for i := range conns {
		conns[i], err = bench.NewEchoClient(fmt.Sprintf("bench-%d", i), func(ctx context.Context) (net.Conn, error) {
			return dmeshgo.DialContext(ctx, ip, port)
		})
		if err != nil {
			log.Fatalf("client %d: %v", i, err)
		}
	}
	for i, conn := range conns {
		var reply []byte
		if err := conn.Invoke(ctx, bench.MethodPing, request, &reply); err != nil {
			log.Fatalf("preflight conn %d failed: %v", i, err)
		}
		if !bytes.Equal(reply, request) {
			log.Fatalf("preflight conn %d: echo mismatch (%d bytes back)", i, len(reply))
		}
	}
	return conns
}

// load is the state its call loops share.
type load struct {
	request             []byte
	timeout             time.Duration
	measuring, stopping atomic.Bool
	failures            atomic.Int64

	mu        sync.Mutex
	completed int64 // calls in the measured window
	latencies []time.Duration
}

// run repeats the call on conn until stopping or its first failure.
func (l *load) run(conn *grpc.ClientConn) {
	ctx, cancel := context.WithTimeout(context.Background(), l.timeout)
	defer cancel()
	var reply []byte
	var completed int64
	var latencies []time.Duration
	for !l.stopping.Load() {
		start := time.Now()
		if err := conn.Invoke(ctx, bench.MethodPing, l.request, &reply); err != nil {
			if !l.stopping.Load() {
				l.failures.Add(1)
				log.Printf("rpc error: %v", err)
			}
			return
		}
		if l.measuring.Load() {
			completed++
			if len(latencies) < maxLatencies {
				latencies = append(latencies, time.Since(start))
			}
		}
	}
	l.mu.Lock()
	l.completed += completed
	l.latencies = append(l.latencies, latencies...)
	l.mu.Unlock()
}
