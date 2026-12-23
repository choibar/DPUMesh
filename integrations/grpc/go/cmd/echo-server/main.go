// echo-server serves the standard gRPC health RPC, for service "echo", on the
// DPUMesh streams the DPU routes to this process (DPUMESH_SERVICE, or
// DPUMESH_PORT on the Pod IP).
package main

import (
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"dmeshgo"
)

func main() {
	listener, err := dmeshgo.ListenService()
	if err != nil {
		log.Fatalf("dmesh listen: %v", err)
	}
	log.Printf("echo-server: serving %s", listener.Addr())

	server := grpc.NewServer(grpc.ConnectionTimeout(24 * time.Hour))
	status := health.NewServer()
	status.SetServingStatus("echo", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, status)
	if err := server.Serve(listener); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
