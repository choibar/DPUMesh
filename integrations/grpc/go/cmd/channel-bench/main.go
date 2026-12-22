// channel-bench measures verified unary gRPC echo over the native DPUMesh
// transport. Run server and client in separately configured host processes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

const (
	service      = "dmesh.ChannelBench"
	method       = "Echo"
	fullMethod   = "/" + service + "/" + method
	payloadBytes = 64

	cleanupTimeout = 30 * time.Second
)

type config struct {
	allowReconnects bool
	connections     int
	concurrency     int
	warmup          time.Duration
	duration        time.Duration
	rpcTimeout      time.Duration
	startFile       string
	tcp             string // host:port; empty uses the native transport
}

// dialer opens one connection: a native DPUMesh stream, or TCP with -tcp.
type dialer func(ctx context.Context) (net.Conn, error)

func (c config) dialer() (dialer, error) {
	if c.tcp != "" {
		return func(ctx context.Context) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", c.tcp)
		}, nil
	}
	ip, port, err := bench.ServiceAddress()
	return func(ctx context.Context) (net.Conn, error) { return dmeshgo.DialContext(ctx, ip, port) }, err
}

// closeTransport closes the native channel once its last connection has gone.
func (c config) closeTransport(ctx context.Context) error {
	if c.tcp != "" {
		return nil
	}
	return bench.CloseWhenIdle(ctx, dmeshgo.CloseTransport)
}

func emit(v any) error { return json.NewEncoder(os.Stdout).Encode(v) }

func main() {
	mode := flag.String("mode", "client", "client, server, mux-client or mux-server")
	c := config{}
	m := muxConfig{}
	flag.StringVar(&m.tag, "mux-tag", "", "unique 1..64 byte payload tag for mux-client")
	flag.StringVar(&m.server, "mux-server", "", "destination identity required by both MUX roles")
	flag.StringVar(&m.releaseFile, "mux-release-file", "", "mux-server holds replies until this file exists")
	flag.BoolVar(&c.allowReconnects, "allow-reconnects", false, "allow migration reconnects while retaining RPC, payload and teardown checks")
	flag.IntVar(&c.connections, "connections", 1, "number of gRPC/native connections (1..16)")
	flag.IntVar(&c.concurrency, "concurrency", 64, "total concurrent RPC loops, divided across connections")
	flag.DurationVar(&c.warmup, "warmup", 3*time.Second, "warmup before measurement")
	flag.DurationVar(&c.duration, "duration", 10*time.Second, "measurement duration")
	flag.DurationVar(&c.rpcTimeout, "rpc-timeout", 5*time.Second, "deadline for each verified RPC")
	flag.StringVar(&c.startFile, "start-file", "", "optional file containing a common future load-start timestamp (RFC3339Nano)")
	flag.StringVar(&c.tcp, "tcp", "", "use kernel TCP at host:port instead of DPUMesh (server listens, client dials)")
	timeout := flag.Duration("timeout", 90*time.Second, "overall client deadline")
	flag.Parse()
	if c.connections < 1 || c.connections > 16 || c.concurrency < c.connections ||
		c.warmup < 0 || c.duration <= 0 || c.rpcTimeout <= 0 || *timeout <= 0 {
		log.Fatal("set connections 1..16, concurrency >= connections, and valid durations")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	clientCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	var err error
	switch *mode {
	case "server":
		if err = runServer(ctx, c); err == nil {
			log.Printf("CHANNEL_BENCH_SERVER_CLOSED")
		}
	case "mux-server":
		if err = m.validateServer(); err == nil {
			err = runServer(ctx, c, grpc.ChainUnaryInterceptor(m.intercept))
		}
	case "client":
		err = runAndEmit(c, func(dial dialer) (result, error) { return runClient(clientCtx, dial, c) })
	case "mux-client":
		if err = m.validateClient(); err == nil {
			err = runAndEmit(c, func(dial dialer) (result, error) { return runMuxClient(clientCtx, dial, c, m) })
		}
	default:
		err = fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func runAndEmit(c config, run func(dialer) (result, error)) error {
	dial, err := c.dialer()
	if err != nil {
		return err
	}
	r, err := run(dial)
	return errors.Join(err, emit(r))
}
