package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"syscall"
	"time"
)

// result is the client's last output line.
type result struct {
	AllowReconnects    bool      `json:"allow_reconnects"`
	Event              string    `json:"event"`
	OK                 bool      `json:"ok"`
	Connections        int       `json:"connections"`
	Concurrency        int       `json:"concurrency"`
	ConcurrencyPerConn []int     `json:"concurrency_per_conn"`
	PayloadBytes       int       `json:"payload_bytes"`
	WarmupSeconds      float64   `json:"warmup_seconds"`
	DurationSeconds    float64   `json:"duration_seconds"`
	ElapsedSeconds     float64   `json:"elapsed_secs"`
	ClientCPUPercent   float64   `json:"client_process_cpu_pct"`
	ClientCPUSeconds   float64   `json:"client_cpu_sample_seconds"`
	MeasurementStart   time.Time `json:"measurement_start"`
	MeasurementEnd     time.Time `json:"measurement_end"`
	Completed          uint64    `json:"completed"`
	TotalCompleted     uint64    `json:"total_completed_including_warmup_and_drain"`
	RPCErrors          uint64    `json:"rpc_errors"`
	NativeDials        []int64   `json:"native_dials"`
	Reconnects         int64     `json:"reconnects"`
	QPS                float64   `json:"qps"`
	MeanLatencyUS      float64   `json:"latency_mean_us"`
	P50LatencyUS       float64   `json:"latency_p50_us"`
	P99LatencyUS       float64   `json:"latency_p99_us"`
	Error              string    `json:"error,omitempty"`
}

func newResult(c config) result {
	return result{Event: "result", AllowReconnects: c.allowReconnects, Connections: c.connections, Concurrency: c.concurrency,
		ConcurrencyPerConn: distribute(c.concurrency, c.connections), PayloadBytes: payloadBytes,
		WarmupSeconds: c.warmup.Seconds(), DurationSeconds: c.duration.Seconds()}
}

func (r *result) setWindow(measured window) {
	r.MeasurementStart, r.MeasurementEnd = measured.start, measured.end
	r.ElapsedSeconds = measured.end.Sub(measured.start).Seconds()
}

// sampleCPU marks the window's start and end on stdout, for a harness to take
// its own samples, and records this process's CPU use between them.
func (r *result) sampleCPU(ctx context.Context, measured window) error {
	if err := waitUntil(ctx, measured.start); err != nil {
		return err
	}
	startCPU, err := processCPUSeconds()
	startedAt := time.Now()
	err = errors.Join(err, emitMarker("measure_start", measured.start))
	if waitErr := waitUntil(ctx, measured.end); waitErr != nil {
		return errors.Join(err, waitErr)
	}
	endCPU, endErr := processCPUSeconds()
	r.ClientCPUSeconds = time.Since(startedAt).Seconds()
	if endErr == nil && r.ClientCPUSeconds > 0 {
		r.ClientCPUPercent = 100 * (endCPU - startCPU) / r.ClientCPUSeconds
	}
	return errors.Join(err, endErr, emitMarker("measure_end", measured.end))
}

func processCPUSeconds() (float64, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, err
	}
	return float64(usage.Utime.Sec+usage.Stime.Sec) + float64(usage.Utime.Usec+usage.Stime.Usec)/1e6, nil
}

func emitMarker(event string, at time.Time) error {
	return emit(struct {
		Event     string    `json:"event"`
		Timestamp time.Time `json:"timestamp"`
		EmittedAt time.Time `json:"emitted_at"`
	}{event, at, time.Now()})
}

func (r *result) count(total loopResult) {
	r.TotalCompleted = total.completed
	r.RPCErrors += total.errors
	r.Completed = uint64(len(total.latencies))
	r.QPS = float64(r.Completed) / r.ElapsedSeconds
	r.MeanLatencyUS, r.P50LatencyUS, r.P99LatencyUS = summarize(total.latencies)
}

// summarize returns microseconds. Every measured completion contributes a
// latency, with no sampling cap; percentiles are nearest rank.
func summarize(latencies []time.Duration) (mean, p50, p99 float64) {
	if len(latencies) == 0 {
		return 0, 0, 0
	}
	slices.Sort(latencies)
	var sum float64
	for _, latency := range latencies {
		sum += float64(latency)
	}
	percentile := func(fraction float64) float64 {
		rank := int(math.Ceil(fraction * float64(len(latencies))))
		return float64(latencies[rank-1]) / float64(time.Microsecond)
	}
	return sum / float64(len(latencies)) / float64(time.Microsecond), percentile(0.5), percentile(0.99)
}

// countDials records how many streams p dialed: one, unless reconnects are
// allowed.
func (r *result) countDials(p *peer) error {
	dials := p.dials.Load()
	r.NativeDials = append(r.NativeDials, dials)
	r.Reconnects += max(dials-1, 0)
	if dials != 1 && !p.allowReconnects {
		return fmt.Errorf("expected one native dial per connection, got %d", dials)
	}
	return nil
}

func (r *result) finish(err error) {
	r.OK = err == nil
	if err != nil {
		r.Error = err.Error()
	}
}
