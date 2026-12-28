// echo-load is a gRPC echo server and a closed-loop client without cgo, so that one
// machine builds it for both.
//
//	echo-load server <ip>:<port>
//	echo-load client <ip>:<port> <connections> <calls outstanding on each> <seconds>
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const method = "/bench.Echo/Ping"

func serve(address string) error {
	echo := func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		message := new(wrapperspb.BytesValue)
		return message, decode(message)
	}
	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "bench.Echo", HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "Ping", Handler: echo}},
	}, struct{}{})
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	return server.Serve(listener)
}

func number(text string) int {
	n, err := strconv.Atoi(text)
	if err != nil {
		log.Fatal(err)
	}
	return n
}

func main() {
	if os.Args[1] == "server" {
		log.Fatal(serve(os.Args[2]))
	}
	var calls, failed atomic.Int64
	for range number(os.Args[3]) {
		conn, err := grpc.NewClient("passthrough:///"+os.Args[2], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		for range number(os.Args[4]) {
			go func() {
				message := wrapperspb.Bytes(make([]byte, 62)) // 64 B with its tag and length
				for {
					if err := conn.Invoke(context.Background(), method, message, new(wrapperspb.BytesValue)); err != nil {
						failed.Add(1)
					}
					calls.Add(1)
				}
			}()
		}
	}
	time.Sleep(3 * time.Second)
	seconds, before := number(os.Args[5]), calls.Load()
	time.Sleep(time.Duration(seconds) * time.Second)
	fmt.Printf("l7-proxy %d ops/s, %d errors\n", (calls.Load()-before)/int64(seconds), failed.Load())
}
