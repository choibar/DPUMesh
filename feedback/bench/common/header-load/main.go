// header-load calls rpc-size's echo server with request header fields of a given
// number, size and HPACK representation, which gRPC's own client cannot choose.
//
//	header-load -role client -target <ip>:<port> -fields 8 -value 16 -index=false -conns 4 -m 64
//	header-load -role client -target <ip>:<port> -headers x-request-id:36,authorization:694
//
// It keeps -m calls outstanding on each connection (closed loop) and prints the
// line of rpc-size: RESULT_JSON {...}.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"dmeshgo"
	"dmeshgo/bench"
	"dmeshgo/dmeshgrpc"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

type settings struct {
	target      string
	fields      []hpack.HeaderField
	message     []byte // one gRPC message with its length prefix
	outstanding int
}

// load is one connection: the reader starts a new call for each one that ends.
type load struct {
	settings
	framer  *http2.Framer
	out     *bufio.Writer
	block   bytes.Buffer
	encoder *hpack.Encoder
	next    uint32
	started map[uint32]time.Time
	credit  int64 // what the peer lets the connection send
	waiting int   // calls that wait for it
	unacked uint32
	record  func(latency time.Duration, err error)
}

func main() {
	flag.String("role", "client", "client; the server is rpc-size's")
	target := flag.String("target", "", "<ip>:<port> of the server")
	fields := flag.Int("fields", 0, "header fields to add")
	value := flag.Int("value", 16, "bytes of each one's value")
	headers := flag.String("headers", "", "<name>:<bytes>,... instead of -fields and -value")
	index := flag.Bool("index", true, "let the added fields enter the dynamic table")
	size := flag.Int("sizes", 64, "bytes of the message")
	conns := flag.Int("conns", 4, "connections")
	outstanding := flag.Int("m", 64, "calls outstanding per connection")
	warm := flag.Duration("warm", 3*time.Second, "unmeasured warm-up")
	duration := flag.Duration("dur", 10*time.Second, "measured window")
	flag.Parse()

	s := settings{target: *target, outstanding: *outstanding, message: make([]byte, 5+*size)}
	binary.BigEndian.PutUint32(s.message[1:], uint32(*size))
	s.fields = addedFields(*headers, *fields, *value, !*index)

	var mu sync.Mutex
	var latencies []time.Duration
	var failures int64
	start := time.Now().Add(*warm)
	end := start.Add(*duration)
	record := func(latency time.Duration, err error) {
		now := time.Now()
		if now.Before(start) || now.After(end) {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			failures++
			return
		}
		latencies = append(latencies, latency)
	}
	var connections []net.Conn
	for range *conns {
		conn, err := dial(*target)
		if err != nil {
			log.Fatalf("dial: %v", err)
		}
		connections = append(connections, conn)
		go func() {
			if err := (&load{settings: s, record: record}).run(conn); time.Now().Before(end) {
				log.Fatalf("connection: %v", err)
			}
		}()
	}
	time.Sleep(time.Until(end))
	for _, conn := range connections {
		conn.Close()
	}
	if err := dmeshgo.CloseTransport(); err != nil {
		log.Printf("close: %v", err)
	}

	mu.Lock()
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	us := func(fraction float64) float64 {
		return float64(bench.Percentile(latencies, fraction)) / float64(time.Microsecond)
	}
	histogram := map[int]int{} // buckets 1 % apart, to merge clients that run side by side
	for _, latency := range latencies {
		histogram[int(math.Ceil(math.Log(float64(latency)/1e3)/math.Log(1.01)))]++
	}
	line, _ := json.Marshal(map[string]any{
		"phase": "max", "size": *size, "conns": *conns, "inflight": *outstanding,
		"header_fields": len(s.fields), "header_bytes": fieldBytes(s.fields), "indexed": *index,
		"rps": float64(len(latencies)) / duration.Seconds(), "calls": len(latencies), "errors": failures,
		"p50_us": us(0.5), "p90_us": us(0.9), "p99_us": us(0.99),
		"histogram": histogram, "start_ns": start.UnixNano(), "end_ns": end.UnixNano(),
	})
	fmt.Printf("RESULT_JSON %s\n", line)
}

func dial(target string) (net.Conn, error) {
	if dmeshgrpc.Enabled() {
		return dmeshgrpc.Dial(context.Background(), target)
	}
	return net.Dial("tcp", target)
}

func addedFields(headers string, count, size int, sensitive bool) []hpack.HeaderField {
	var fields []hpack.HeaderField
	add := func(name string, bytes int) {
		const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
		value := make([]byte, bytes)
		for i := range value {
			value[i] = letters[rand.Intn(len(letters))]
		}
		fields = append(fields, hpack.HeaderField{Name: name, Value: string(value), Sensitive: sensitive})
	}
	if headers == "" {
		for i := range count {
			add(fmt.Sprintf("x-bench-%02d", i), size)
		}
		return fields
	}
	for _, header := range strings.Split(headers, ",") {
		name, size, _ := strings.Cut(header, ":")
		bytes, err := strconv.Atoi(size)
		if err != nil {
			log.Fatalf("bad header %q", header)
		}
		add(name, bytes)
	}
	return fields
}

func fieldBytes(fields []hpack.HeaderField) int {
	total := 0
	for _, f := range fields {
		total += len(f.Name) + len(f.Value)
	}
	return total
}

func (l *load) run(conn net.Conn) error {
	defer conn.Close()
	l.out = bufio.NewWriterSize(conn, 64<<10)
	l.framer = http2.NewFramer(l.out, bufio.NewReaderSize(conn, 64<<10))
	l.framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	l.encoder = hpack.NewEncoder(&l.block)
	l.next, l.started, l.credit = 1, map[uint32]time.Time{}, 65535

	io.WriteString(l.out, http2.ClientPreface)
	l.framer.WriteSettings(http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1 << 20})
	l.framer.WriteWindowUpdate(0, 1<<30)
	l.waiting = l.outstanding
	for {
		for l.waiting > 0 && l.credit >= int64(len(l.message)) {
			l.waiting--
			l.call()
		}
		if err := l.out.Flush(); err != nil {
			return err
		}
		// Every frame that has arrived, then one flush for the calls it starts.
		if err := l.receive(); err != nil {
			return err
		}
	}
}

func (l *load) call() {
	l.block.Reset()
	for _, f := range [...]hpack.HeaderField{
		{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
		{Name: ":path", Value: bench.MethodPing}, {Name: ":authority", Value: l.target},
		{Name: "content-type", Value: "application/grpc"}, {Name: "user-agent", Value: "header-load"},
		{Name: "te", Value: "trailers"},
	} {
		l.encoder.WriteField(f)
	}
	for _, f := range l.fields {
		l.encoder.WriteField(f)
	}
	id := l.next
	l.next += 2
	l.started[id] = time.Now()
	const frame = 16384
	rest := l.block.Bytes()
	first := rest[:min(len(rest), frame)]
	rest = rest[len(first):]
	l.framer.WriteHeaders(http2.HeadersFrameParam{StreamID: id, BlockFragment: first, EndHeaders: len(rest) == 0})
	for len(rest) > 0 {
		part := rest[:min(len(rest), frame)]
		rest = rest[len(part):]
		l.framer.WriteContinuation(id, len(rest) == 0, part)
	}
	l.framer.WriteData(id, true, l.message)
	l.credit -= int64(len(l.message))
}

func (l *load) receive() error {
	frame, err := l.framer.ReadFrame()
	if err != nil {
		return err
	}
	switch f := frame.(type) {
	case *http2.MetaHeadersFrame:
		if f.StreamEnded() {
			var failed error
			for _, field := range f.Fields {
				if field.Name == "grpc-status" && field.Value != "0" {
					failed = fmt.Errorf("grpc-status %s", field.Value)
				}
			}
			l.finish(f.StreamID, failed)
		}
	case *http2.DataFrame:
		if l.unacked += f.Length; l.unacked >= 1<<20 {
			l.framer.WriteWindowUpdate(0, l.unacked)
			l.unacked = 0
		}
	case *http2.RSTStreamFrame:
		l.finish(f.StreamID, fmt.Errorf("reset: %v", f.ErrCode))
	case *http2.WindowUpdateFrame:
		if f.StreamID == 0 {
			l.credit += int64(f.Increment)
		}
	case *http2.SettingsFrame:
		if f.IsAck() {
			return nil
		}
		if size, ok := f.Value(http2.SettingHeaderTableSize); ok {
			l.encoder.SetMaxDynamicTableSizeLimit(size)
		}
		return l.framer.WriteSettingsAck()
	case *http2.PingFrame:
		if !f.IsAck() {
			return l.framer.WritePing(true, f.Data)
		}
	case *http2.GoAwayFrame:
		return fmt.Errorf("go away: %v", f.ErrCode)
	}
	return nil
}

func (l *load) finish(id uint32, err error) {
	if started, ok := l.started[id]; ok {
		delete(l.started, id)
		l.record(time.Since(started), err)
		l.waiting++
	}
}
