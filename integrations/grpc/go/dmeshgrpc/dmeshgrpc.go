// Package dmeshgrpc puts a gRPC-go program on DPUMesh by configuration alone.
// With DPUMESH_ENABLE=1, Listen serves the process's target (DPUMESH_PORT on
// the Pod IP, or DPUMESH_SERVICE) and DialOptions route "<ip>:<port>" targets
// through the DPU. Otherwise both keep their TCP behavior, so one build runs
// with or without the mesh. With the mesh on, a target that names its service
// by "<ip>:<port>" also follows the DPU's flow scaling, whichever scheme it is
// written with (see Scheme). ScaleOption gives the same to a client that
// dials with its own function.
package dmeshgrpc

import (
	"context"
	"net"
	"os"
	"sync"

	"dmeshgo"
	"google.golang.org/grpc"
)

// Enabled reports whether DPUMESH_ENABLE is "1".
func Enabled() bool { return os.Getenv("DPUMESH_ENABLE") == "1" }

// Listen serves the process's target over DPUMesh when Enabled, and otherwise
// listens on tcpAddr over TCP.
func Listen(tcpAddr string) (net.Listener, error) {
	if !Enabled() {
		return net.Listen("tcp", tcpAddr)
	}
	listener, err := dmeshgo.ListenService()
	if err != nil {
		return nil, err // not a nil *Listener in a non-nil net.Listener
	}
	return listener, nil
}

// DialOptions returns the options that route a client's connections over
// DPUMesh when Enabled. Otherwise a "dmesh:///" target still resolves, to its
// one address over TCP.
func DialOptions() []grpc.DialOption {
	if !Enabled() {
		return []grpc.DialOption{grpc.WithResolvers(scaleBuilder{Scheme})}
	}
	return []grpc.DialOption{grpc.WithContextDialer(Dial), ScaleOption()}
}

// ScaleOption makes a ClientConn follow the DPU's flow scaling: its target
// resolves to one address per stream the DPU asks for, and round_robin
// spreads RPCs over them. It covers "dmesh:///<ip>:<port>" and, so that a
// program need not rewrite its targets, "passthrough:///<ip>:<port>" and
// "dns:///<ip>:<port>" (a bare "<ip>:<port>" included). An OB-style
// "static:///<ip>:<port>,<ip>:<port>" target follows each VIP's stream count
// independently. RPCs are distributed over ready VIPs, then over the ready
// streams for the chosen VIP. Other targets keep their scheme's own resolver.
// DialOptions includes it. A client that dials with its own function passes
// it next to that dialer, which then opens one more stream to the same
// service for each address it is given ("conn/<k>/<ip>:<port>").
func ScaleOption() grpc.DialOption {
	installScale.Do(func() { dmeshgo.SetScaleHandler(applyScale) })
	return grpc.WithResolvers(scaleBuilder{Scheme}, scaleBuilder{"passthrough"},
		scaleBuilder{"dns"}, scaleBuilder{staticScheme})
}

var installScale sync.Once

// Dial opens a DPUMesh stream to an "<ip>:<port>" service address, or to a
// scaled target's "conn/<k>/<ip>:<port>". It has the signature
// grpc.WithContextDialer expects.
func Dial(ctx context.Context, addr string) (net.Conn, error) {
	target, err := streamTarget(addr)
	if err != nil {
		return nil, err
	}
	host, port, err := splitTarget(target)
	if err != nil {
		return nil, err
	}
	return dmeshgo.DialContext(ctx, host, port)
}
