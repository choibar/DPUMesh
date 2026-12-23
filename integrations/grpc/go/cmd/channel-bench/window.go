package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// window is the fixed measurement interval [start, end).
type window struct{ start, end time.Time }

// contains counts a successful completion, including that of a call crossing
// the warmup boundary. Calls finishing during the final drain are excluded.
func (w window) contains(completed time.Time) bool {
	return !completed.Before(w.start) && completed.Before(w.end)
}

// loadStart returns when the load starts: at once, or at the time a controller
// publishes in startFile after this client reported itself ready.
func loadStart(ctx context.Context, startFile string) (time.Time, error) {
	if startFile == "" {
		return time.Now(), nil
	}
	if err := emitMarker("load_ready", time.Now()); err != nil {
		return time.Time{}, err
	}
	start, err := waitForStartFile(ctx, startFile)
	if err != nil {
		return time.Time{}, err
	}
	return start, waitUntil(ctx, start)
}

// waitForStartFile retries only a missing file. Publish it with rename so a
// partial write cannot be mistaken for an invalid timestamp. The overall
// deadline also bounds controller/barrier failures.
func waitForStartFile(ctx context.Context, path string) (time.Time, error) {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return time.Time{}, err
		}
		text, err := os.ReadFile(path)
		if err == nil {
			start, err := parseLoadStart(text, time.Now())
			if err != nil {
				return time.Time{}, fmt.Errorf("start file %q: %w", path, err)
			}
			return start, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return time.Time{}, fmt.Errorf("read start file %q: %w", path, err)
		}
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// parseLoadStart projects the controller's wall-clock timestamp onto the local
// monotonic clock so later wall-clock adjustments cannot change the
// measurement duration.
func parseLoadStart(text []byte, now time.Time) (time.Time, error) {
	start, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(text)))
	if err != nil {
		return time.Time{}, fmt.Errorf("expected RFC3339Nano load start: %w", err)
	}
	if !start.After(now) {
		return time.Time{}, fmt.Errorf("load start %s is not in the future (now %s)",
			start.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
	}
	return now.Add(start.Sub(now)), nil
}

func waitUntil(ctx context.Context, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
