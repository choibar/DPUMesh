// Package dmeshgo adapts the native channel/QP socket API to net.Conn and
// net.Listener. One process owns one channel, its listening socket. Each
// connection owns a QP: a Read or Write that has to wait polls that QP itself
// and parks on its fd through Go's netpoller, so the goroutine waiting for
// the bytes is the one the DPU's completion wakes, as with a TCP socket. A
// channel goroutine polls the channel: it does the channel's control work
// and, on a serving channel, accepts each inbound stream and hands it to the
// listener. A connection's state has its own lock; the transport lock guards
// only the connection table, so no connection waits for another's I/O.
//
// Configure DPUMESH_PCI_ADDR, DPUMESH_SERVER and, for a listener
// (ListenService), DPUMESH_PORT, which the native library serves on the Pod IP,
// or a DPUMESH_SERVICE "<host>:<port>" target before starting Go. Outside a Pod
// also set DPUMESH_POD_IP.
package dmeshgo

import (
	"context"
	"net"
	"strconv"
	"sync"
)

const (
	ModeBackend     = 1
	ModeIngressPush = 2
)

// process holds the process's one transport, opened by the first dial or
// listen and closed by CloseTransport.
var process struct {
	sync.Mutex
	transport *transport
}

func openTransport() (*transport, error) {
	process.Lock()
	defer process.Unlock()
	if process.transport != nil {
		return process.transport, nil
	}
	native, err := openCgoNative()
	if err != nil {
		if native != nil {
			process.transport = failedTransport(native, err)
		}
		return nil, err
	}
	process.transport = newTransport(native)
	return process.transport, nil
}

// CloseTransport closes the idle process channel. Call after closing all
// listeners and connections; live objects cause EBUSY without invalidation.
// A failed native cleanup keeps the channel, rejects new connections and can
// be retried.
func CloseTransport() error {
	process.Lock()
	defer process.Unlock()
	if process.transport == nil {
		return nil
	}
	if err := process.transport.close(); err != nil {
		return err
	}
	process.transport = nil
	return nil
}

// DialContext is the gRPC ContextDialer entry point. The native dial waits for
// the DPU's answer; a ctx that ends first returns its error at once and the
// late stream is aborted, so a cancelled caller never receives a live QP.
func DialContext(ctx context.Context, ip string, port int) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dialContext(ctx, "", "", ip, port, "")
}

// DialAddress opens a logical stream using the process registration. The DPU
// chooses a live backend for the service at the configured virtual address.
func DialAddress(ip string, port int) (net.Conn, error) {
	return Dial("", "", 0, ip, port, "")
}

// Dial is DialAddress for a caller that also names the process registration:
// server, srcIP and workload must agree with it. The native library allocates
// the source port, so srcPort is a label only.
func Dial(server, srcIP string, srcPort int, dstIP string, dstPort int, workload string) (net.Conn, error) {
	return dialContext(context.Background(), server, srcIP, dstIP, dstPort, workload)
}

func dialContext(ctx context.Context, server, srcIP, dstIP string, dstPort int, workload string) (net.Conn, error) {
	if err := checkConfig(server, srcIP, workload); err != nil {
		return nil, err
	}
	t, err := openTransport()
	if err != nil {
		return nil, err
	}
	target := net.JoinHostPort(dstIP, strconv.Itoa(dstPort))
	if conn := t.takeSpare(target); conn != nil {
		return conn, nil
	}
	conn, err := t.dial(ctx, target)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// ListenService serves the process's target: DPUMESH_SERVICE, or DPUMESH_PORT
// on the Pod IP. The native library resolves it when it opens the channel, so
// the caller names no address, as a server behind a sidecar binds only its own
// port.
func ListenService() (*Listener, error) {
	address, err := serviceAddress()
	if err != nil {
		return nil, err
	}
	return listen(address)
}

// Listen is ListenService for a caller that names what it expects to serve:
// the DPUMESH_SERVICE target must resolve to svcIP:svcPort, and server and
// workload must agree with the process registration.
func Listen(server, svcIP string, svcPort int, workload string) (*Listener, error) {
	if err := checkConfig(server, "", workload); err != nil {
		return nil, err
	}
	if err := checkServes(svcIP, svcPort); err != nil {
		return nil, err
	}
	return listen(&net.TCPAddr{IP: net.ParseIP(svcIP), Port: svcPort})
}

func listen(address *net.TCPAddr) (*Listener, error) {
	t, err := openTransport()
	if err != nil {
		return nil, err
	}
	return t.listen(address)
}
