package bench

import (
	"context"
	"errors"
	"fmt"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// RawCodec passes []byte through unchanged (no proto marshaling).
type RawCodec struct{}

func (RawCodec) Name() string { return "raw" }

func (RawCodec) Marshal(v any) ([]byte, error) {
	message, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("raw codec: expected []byte, got %T", v)
	}
	return message, nil
}

func (RawCodec) Unmarshal(data []byte, v any) error {
	message, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("raw codec: expected *[]byte, got %T", v)
	}
	*message = append((*message)[:0], data...)
	return nil
}

// MethodPing is the echo RPC RegisterEcho serves.
const MethodPing = "/dmesh.Echo/Ping"

// RegisterEcho registers the service of MethodPing.
func RegisterEcho(server *grpc.Server) {
	server.RegisterService(EchoService("dmesh.Echo", "Ping"), nil)
}

// EchoService describes a service with one unary method that returns its raw
// request. It has no implementation: register it with nil.
func EchoService(service, method string) *grpc.ServiceDesc {
	fullMethod := "/" + service + "/" + method
	echo := func(_ context.Context, request any) (any, error) { return request, nil }
	return &grpc.ServiceDesc{
		ServiceName: service,
		Methods: []grpc.MethodDesc{{
			MethodName: method,
			Handler: func(_ any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				var request []byte
				if err := decode(&request); err != nil {
					return nil, err
				}
				if interceptor != nil {
					return interceptor(ctx, request, &grpc.UnaryServerInfo{FullMethod: fullMethod}, echo)
				}
				return request, nil
			},
		}},
	}
}

// NewEchoClient returns a client of an EchoService whose connections come from
// dial; name labels it.
func NewEchoClient(name string, dial func(context.Context) (net.Conn, error), options ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+name, append(options,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(RawCodec{})),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return dial(ctx) }))...)
}

// Serve serves listener until ctx ends or accepting fails. stop then ends the
// server: Stop, or a graceful end.
func Serve(ctx context.Context, server *grpc.Server, listener net.Listener, stop func()) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	var err error
	select {
	case err = <-served:
	case <-ctx.Done():
		stop()
		err = <-served
	}
	// A failed Accept leaves the established transports open.
	server.Stop()
	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
