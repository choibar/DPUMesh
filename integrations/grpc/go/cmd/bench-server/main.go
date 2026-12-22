// bench-server serves the raw-codec echo RPC (bench.MethodPing) for
// bench-client and worker-smoke over DPUMesh, on the process's DPUMESH_SERVICE
// target.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

func main() {
	service := os.Getenv("DPUMESH_SERVICE")
	listener, err := dmeshgo.ListenService()
	if err != nil {
		log.Fatalf("listen %s: %v", service, err)
	}
	server := grpc.NewServer(grpc.ForceServerCodec(bench.RawCodec{}), grpc.ConnectionTimeout(24*time.Hour))
	bench.RegisterEcho(server)
	log.Printf("bench-server: serving %s", service)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err = bench.Serve(ctx, server, listener, server.Stop)
	if err := errors.Join(err, listener.Close(), dmeshgo.CloseTransport()); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
