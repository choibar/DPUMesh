// echo-client calls the standard gRPC health RPC of the service at
// DPUMESH_SERVICE_IP:DPUMESH_SERVICE_PORT over DPUMesh: its dialer returns a
// DPUMesh stream instead of a TCP connection.
package main

import (
	"context"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"dmeshgo"
	"dmeshgo/bench"
)

func main() {
	ip, port, err := bench.ServiceAddress()
	if err != nil {
		log.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///dmesh-echo",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			log.Printf("echo-client: dialing %s:%d over DPUMesh", ip, port)
			return dmeshgo.DialContext(ctx, ip, port)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, call := range []string{"cold: includes the channel and stream setup", "warm"} {
		start := time.Now()
		response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: "echo"})
		if err != nil {
			log.Fatalf("echo RPC failed (%s): %v", call, err)
		}
		log.Printf("ECHO OK: status=%s rtt=%v (%s)", response.GetStatus(), time.Since(start), call)
	}
}
