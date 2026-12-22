// bench-echo measures the transport alone, without gRPC: BENCH_P dmeshgo
// connections to the service at DPUMESH_SERVICE_IP:DPUMESH_SERVICE_PORT, each
// streaming fixed-size messages with a bounded number in flight while a reader
// consumes the echoes. The peer is bench/dma_bench/dpu/dpumesh_dpu in
// DMESH_MODE=echo, so the numbers compare with the C benchmark
// (bench/dma_bench/host/dpumesh_host).
//
// Env: BENCH_P (connections, 1), BENCH_SIZE (bytes, 8192), BENCH_WINDOW
// (bytes in flight per connection, 262144), BENCH_DURATION (seconds, 5),
// BENCH_CPUPROFILE (file for a CPU profile).
// Prints one line per second and a BENCH_DONE summary with RTT percentiles.
package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"runtime/pprof"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"dmeshgo"
	"dmeshgo/bench"
)

// maxRTTs bounds the round trips kept for the percentiles.
const maxRTTs = 1 << 20

func main() {
	connections := bench.EnvInt("BENCH_P", 1)
	size := bench.EnvInt("BENCH_SIZE", 8192)
	window := max(bench.EnvInt("BENCH_WINDOW", 262144), size)
	duration := time.Duration(bench.EnvInt("BENCH_DURATION", 5)) * time.Second
	ip, port, err := bench.ServiceAddress()
	if err != nil {
		log.Fatal(err)
	}
	if path := os.Getenv("BENCH_CPUPROFILE"); path != "" {
		profile, err := os.Create(path)
		if err != nil {
			log.Fatal(err)
		}
		if err := pprof.StartCPUProfile(profile); err != nil {
			log.Fatal(err)
		}
		defer pprof.StopCPUProfile()
	}
	conns := make([]net.Conn, connections)
	for i := range conns {
		if conns[i], err = dmeshgo.DialAddress(ip, port); err != nil {
			log.Fatalf("dial %d: %v", i, err)
		}
	}
	log.Printf("bench-echo: %d conns, %d B messages, %d B window, %v", connections, size, window, duration)

	var e echo
	var streams sync.WaitGroup
	start := time.Now()
	for _, conn := range conns {
		streams.Go(func() { e.stream(conn, size, window) })
	}
	e.printRates(duration)
	elapsed := time.Since(start)
	e.stopping.Store(true)
	streams.Wait()

	slices.Sort(e.rtts)
	var average, sum time.Duration
	for _, rtt := range e.rtts {
		sum += rtt
	}
	if len(e.rtts) > 0 {
		average = sum / time.Duration(len(e.rtts))
	}
	messages, bytes := e.messages.Load(), e.bytes.Load()
	fmt.Printf("BENCH_DONE conns=%d size=%d window=%d wall_sec=%.2f msgs=%d msg_per_sec=%.0f gbps=%.2f rtt_avg_us=%.1f rtt_p50_us=%.0f rtt_p99_us=%.0f\n",
		connections, size, window, elapsed.Seconds(), messages, float64(messages)/elapsed.Seconds(), float64(bytes)*8/elapsed.Seconds()/1e9,
		float64(average.Microseconds()), float64(bench.Percentile(e.rtts, 0.5).Microseconds()), float64(bench.Percentile(e.rtts, 0.99).Microseconds()))
	if err := dmeshgo.CloseTransport(); err != nil {
		log.Printf("close transport: %v", err)
	}
}

// echo is what the connections' streams count together.
type echo struct {
	messages, bytes atomic.Int64
	stopping        atomic.Bool
	mu              sync.Mutex
	rtts            []time.Duration
}

func (e *echo) printRates(duration time.Duration) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	deadline := time.After(duration)
	var lastMessages, lastBytes int64
	for {
		select {
		case <-ticker.C:
			messages, bytes := e.messages.Load(), e.bytes.Load()
			fmt.Printf("BENCH_RATE msg_per_sec=%d gbps=%.2f\n", messages-lastMessages, float64(bytes-lastBytes)*8/1e9)
			lastMessages, lastBytes = messages, bytes
		case <-deadline:
			return
		}
	}
}

// stream drives one connection until stopping: the writer keeps up to window
// bytes outstanding while the reader consumes the echoes.
func (e *echo) stream(conn net.Conn, size, window int) {
	sentTimes := make(chan time.Time, window/size+1)
	message := make([]byte, size)
	for i := range message {
		message[i] = byte(i)
	}
	readerDone := make(chan error, 1)
	go func() { readerDone <- e.readEchoes(conn, size, sentTimes) }()
	var err error
	for !e.stopping.Load() && err == nil {
		select {
		case err = <-readerDone:
			readerDone <- err
		case sentTimes <- time.Now(): // blocks while the window is full
			_, err = conn.Write(message)
		}
	}
	if err != nil && !e.stopping.Load() {
		log.Printf("stream: %v", err)
	}
	conn.Close() // unblocks the reader
	<-readerDone
}

// readEchoes consumes whole messages and records their round trips until the
// connection fails or closes.
func (e *echo) readEchoes(conn net.Conn, size int, sentTimes <-chan time.Time) error {
	message := make([]byte, size)
	for {
		if _, err := io.ReadFull(conn, message); err != nil {
			return err
		}
		rtt := time.Since(<-sentTimes)
		e.mu.Lock()
		if len(e.rtts) < maxRTTs {
			e.rtts = append(e.rtts, rtt)
		}
		e.mu.Unlock()
		e.messages.Add(1)
		e.bytes.Add(int64(size))
	}
}
