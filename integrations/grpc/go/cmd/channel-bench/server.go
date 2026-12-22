package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

func runServer(ctx context.Context, c config, options ...grpc.ServerOption) error {
	var listener net.Listener
	var err error
	if c.tcp != "" {
		listener, err = net.Listen("tcp", c.tcp)
	} else {
		listener, err = dmeshgo.ListenService()
	}
	if err != nil {
		return err
	}
	if logsRequests {
		options = append([]grpc.ServerOption{grpc.ChainUnaryInterceptor(logRequest)}, options...)
	}
	server := newServer(options...)
	tracker := bench.NewCloseTracker()
	log.Printf("CHANNEL_BENCH_SERVER_READY service=%s", listener.Addr())
	err = bench.Serve(ctx, server, observedListener{listener, tracker}, func() { stopGracefully(server) })

	cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	// grpc.Server.Stop already closed a TCP listener.
	if closeErr := listener.Close(); !errors.Is(closeErr, net.ErrClosed) {
		err = errors.Join(err, closeErr)
	}
	return errors.Join(err, tracker.Wait(cleanupCtx), c.closeTransport(cleanupCtx))
}

func newServer(options ...grpc.ServerOption) *grpc.Server {
	server := grpc.NewServer(append(options, grpc.ForceServerCodec(bench.RawCodec{}), grpc.ConnectionTimeout(24*time.Hour))...)
	server.RegisterService(bench.EchoService(service, method), nil)
	return server
}

// stopGracefully lets calls in flight finish, for five seconds.
func stopGracefully(server *grpc.Server) {
	timer := time.AfterFunc(5*time.Second, server.Stop)
	defer timer.Stop()
	server.GracefulStop()
}

type observedListener struct {
	net.Listener
	tracker *bench.CloseTracker
}

func (l observedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	conn = observe(l.tracker, conn)
	if logsRequests {
		log.Printf("HOST_ACCEPT conn=%p", conn)
	}
	return conn, nil
}

// logsRequests logs each connection's accept and first read and each request,
// for the node pool test (bench/peer-e2e).
var logsRequests = os.Getenv("CHANNEL_BENCH_LOG_REQUESTS") == "1"

// observe tracks conn's close and, for the node pool test, logs its first read.
func observe(tracker *bench.CloseTracker, conn net.Conn) net.Conn {
	conn = tracker.Observe(conn)
	if logsRequests {
		conn = &firstReadLogger{Conn: conn}
	}
	return conn
}

type firstReadLogger struct {
	net.Conn
	once sync.Once
}

func (c *firstReadLogger) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.once.Do(func() { log.Printf("HOST_READ conn=%p bytes=%d", c, n) })
	}
	return n, err
}

func logRequest(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	log.Printf("HOST_RPC_READ bytes=%d", len(request.([]byte)))
	return handler(ctx, request)
}
