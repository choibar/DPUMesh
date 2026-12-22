// worker-smoke checks concurrent first use, connection isolation, and recovery
// after an externally orchestrated backend server restart
// (scripts/worker_backend_lifecycle_host.py). It uses bench-server.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"dmeshgo"
	"dmeshgo/bench"
)

const connections = 4

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
	fmt.Println("WORKER_SMOKE_OK")
}

func run() (err error) {
	ip, port, err := bench.ServiceAddress()
	if err != nil {
		return err
	}
	var conns []*grpc.ClientConn
	defer func() {
		for _, conn := range conns {
			err = errors.Join(err, conn.Close())
		}
		err = errors.Join(err, dmeshgo.CloseTransport())
	}()
	for i := range connections {
		conn, err := bench.NewEchoClient(fmt.Sprintf("worker-smoke-%d", i), func(ctx context.Context) (net.Conn, error) {
			return dmeshgo.DialContext(ctx, ip, port)
		})
		if err != nil {
			return err
		}
		conns = append(conns, conn)
	}

	// Start all connections and first RPCs concurrently to exercise deduplication.
	if err := checkEach(conns, 1)(); err != nil {
		return err
	}
	fmt.Println("CONCURRENT_FIRST_RPC_OK")

	// The other flows continue issuing RPCs while one flow closes.
	closing := conns[0]
	conns = conns[1:]
	wait := checkEach(conns, 100)
	closeErr := closing.Close()
	if err := errors.Join(wait(), closeErr); err != nil {
		return err
	}
	fmt.Println("PARTIAL_CLOSE_OK")

	fmt.Println("RESTART_READY")
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return err
	}
	// The client-side flows stayed alive while the server channel was replaced.
	for _, conn := range conns {
		if err := checkRecovery(conn); err != nil {
			return err
		}
	}
	fmt.Println("SERVER_RESTART_RECOVERY_OK")
	return nil
}

// checkEach starts calls small RPCs in turn on every connection at once. The
// returned function waits for them.
func checkEach(conns []*grpc.ClientConn, calls int) (wait func() error) {
	var pending sync.WaitGroup
	errs := make([]error, len(conns))
	for i, conn := range conns {
		pending.Go(func() {
			for call := 0; call < calls && errs[i] == nil; call++ {
				errs[i] = check(conn, 64)
			}
		})
	}
	return func() error {
		pending.Wait()
		return errors.Join(errs...)
	}
}

func checkRecovery(conn *grpc.ClientConn) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := check(conn, 64)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("restart recovery: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, size := range []int{1, 8064, 8065, 8192, 8193, 65537, 1048577} {
		if err := check(conn, size); err != nil {
			return err
		}
	}
	return nil
}

var sequence atomic.Uint64

func check(conn *grpc.ClientConn, size int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := make([]byte, size)
	// Distinct payloads detect cross-flow replies and stale buffer reuse.
	tag := sequence.Add(1)
	for i := range request {
		request[i] = byte(tag >> uint((i%8)*8))
	}
	var reply []byte
	if err := conn.Invoke(ctx, bench.MethodPing, request, &reply); err != nil {
		return err
	}
	if !bytes.Equal(request, reply) {
		return fmt.Errorf("echo mismatch at %d bytes", size)
	}
	return nil
}
