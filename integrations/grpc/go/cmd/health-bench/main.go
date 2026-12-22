// health-bench loads any gRPC server's standard health Check: -conns gRPC
// connections to each "<ip>:<port>" service address, then -m concurrent Check
// loops per connection on one target at a time. With DPUMESH_ENABLE=1 each
// connection is its own DPUMesh stream; otherwise it is a TCP connection, for
// a baseline. Every connection opens before the first load and closes after
// the last, so no stream closes between measurements. It prints
// MEASURE_START/MEASURE_END around each window and a RESULT line per target,
// and closes its DPUMesh transport before exiting.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"dmeshgo"
	"dmeshgo/bench"
	"dmeshgo/dmeshgrpc"
)

func main() {
	targetList := flag.String("targets", "", "comma-separated service addresses, <ip>:<port>")
	connections := flag.Int("conns", 1, "gRPC connections per target")
	inflight := flag.Int("m", 64, "concurrent calls per connection")
	warmup := flag.Duration("warm", 3*time.Second, "unmeasured warm-up per target")
	duration := flag.Duration("dur", 20*time.Second, "measured duration per target")
	flag.Parse()
	if *targetList == "" {
		log.Fatal("-targets <ip>:<port>[,...] selects the service addresses")
	}
	targets := strings.Split(*targetList, ",")
	conns := make([][]*grpc.ClientConn, len(targets))
	for i, target := range targets {
		conns[i] = connect(target, *connections)
	}
	for i, target := range targets {
		measure(target, conns[i], *inflight, *warmup, *duration)
	}
	for _, conn := range slices.Concat(conns...) {
		conn.Close()
	}
	if dmeshgrpc.Enabled() {
		if err := dmeshgo.CloseTransport(); err != nil {
			log.Fatalf("close transport: %v", err)
		}
	}
}

// connect opens count connections to target and checks each once.
func connect(target string, count int) []*grpc.ClientConn {
	conns := make([]*grpc.ClientConn, count)
	for i := range conns {
		conn, err := grpc.NewClient("passthrough:///"+target, append(dmeshgrpc.DialOptions(),
			grpc.WithTransportCredentials(insecure.NewCredentials()))...)
		if err != nil {
			log.Fatalf("%s connection %d: %v", target, i, err)
		}
		if err := check(conn, 30*time.Second); err != nil {
			log.Fatalf("%s preflight %d: %v", target, i, err)
		}
		conns[i] = conn
	}
	return conns
}

func check(conn *grpc.ClientConn, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

func measure(target string, conns []*grpc.ClientConn, inflight int, warmup, duration time.Duration) {
	var stopping, measuring atomic.Bool
	var failures atomic.Int64
	latenciesByLoop := make([][]time.Duration, len(conns)*inflight)
	var loops sync.WaitGroup
	for i := range latenciesByLoop {
		loops.Go(func() {
			for !stopping.Load() {
				start := time.Now()
				err := check(conns[i%len(conns)], 5*time.Second)
				if !measuring.Load() {
					continue
				}
				if err != nil {
					failures.Add(1)
					continue
				}
				latenciesByLoop[i] = append(latenciesByLoop[i], time.Since(start))
			}
		})
	}
	time.Sleep(warmup)
	measuring.Store(true)
	fmt.Printf("MEASURE_START %s\n", target)
	time.Sleep(duration)
	measuring.Store(false)
	fmt.Printf("MEASURE_END %s\n", target)
	stopping.Store(true)
	loops.Wait()

	latencies := slices.Concat(latenciesByLoop...)
	slices.Sort(latencies)
	calls := len(latencies)
	fmt.Printf("RESULT target=%s conns=%d m=%d calls=%d calls_per_s=%.0f p50_us=%.0f p99_us=%.0f errors=%d\n",
		target, len(conns), inflight, calls, float64(calls)/duration.Seconds(),
		float64(bench.Percentile(latencies, 0.5).Microseconds()), float64(bench.Percentile(latencies, 0.99).Microseconds()), failures.Load())
}
