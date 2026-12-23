package dmeshgo

import (
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// testDoorbell is an epoll set nesting an eventfd, as a native QP's fd nests
// its doorbells.
type testDoorbell struct{ epollFD, eventFD int }

func newTestDoorbell(t *testing.T) testDoorbell {
	t.Helper()
	epollFD, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(epollFD) })
	eventFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(eventFD) })
	event := unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(eventFD)}
	if err = unix.EpollCtl(epollFD, unix.EPOLL_CTL_ADD, eventFD, &event); err != nil {
		t.Fatal(err)
	}
	return testDoorbell{epollFD, eventFD}
}

func (d testDoorbell) ring() error {
	_, err := unix.Write(d.eventFD, []byte{1, 0, 0, 0, 0, 0, 0, 0})
	return err
}

func (d testDoorbell) clear() error {
	_, err := unix.Read(d.eventFD, make([]byte, 8))
	return err
}

func (d testDoorbell) waiter(t *testing.T, try func() bool) *fdWaiter {
	t.Helper()
	w, err := newFDWaiter(d.epollFD, try)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.close)
	return w
}

func TestFDWaiterNestedReadinessAndOwnership(t *testing.T) {
	doorbell := newTestDoorbell(t)
	w := doorbell.waiter(t, nil)
	start := time.Now()
	if err := w.waitUntil(start.Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 10*time.Millisecond {
		t.Fatal("empty fd did not wait for deadline")
	}
	for pass := 0; pass < 2; pass++ {
		done := make(chan error, 1)
		go func() { done <- w.waitUntil(time.Now().Add(time.Second)) }()
		select {
		case err := <-done:
			t.Fatalf("empty fd woke early: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
		if err := doorbell.ring(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("missed fd wake")
		}
		// Readiness remains level-triggered until the native consumer clears it.
		start = time.Now()
		if err := w.waitUntil(start.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatal("lost existing readiness")
		}
		if err := doorbell.clear(); err != nil {
			t.Fatal(err)
		}
	}
	w.close()
	// Closing the Go waiter must not close the native-owned fd.
	if _, err := unix.EpollWait(doorbell.epollFD, make([]unix.EpollEvent, 1), 0); err != nil {
		t.Fatal(err)
	}
}

// An interrupt ends a parked wait at once, and one that lands before the wait
// is not lost to the deadline the wait sets.
func TestFDWaiterInterrupt(t *testing.T) {
	w := newTestDoorbell(t).waiter(t, nil)
	done := make(chan error, 1)
	go func() { done <- w.waitUntil(time.Time{}) }() // no deadline
	select {
	case <-done:
		t.Fatal("empty fd returned without an interrupt")
	case <-time.After(20 * time.Millisecond):
	}
	w.interrupt()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("interrupt did not end the wait")
	}

	w.interrupt()
	start := time.Now()
	if err := w.waitUntil(start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("early interrupt waited for the deadline")
	}
	// Consumed: the next wait runs to its deadline.
	start = time.Now()
	if err := w.waitUntil(start.Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 10*time.Millisecond {
		t.Fatal("wait ended before its deadline")
	}
}

// Readiness still wins over a long deadline, and interrupts racing many waits
// each end one: the wait returns long before its deadline.
func TestFDWaiterReadinessAndRacingInterrupts(t *testing.T) {
	doorbell := newTestDoorbell(t)
	w := doorbell.waiter(t, nil)
	go func() {
		time.Sleep(10 * time.Millisecond)
		_ = doorbell.ring()
	}()
	start := time.Now()
	if err := w.waitUntil(start.Add(5 * time.Second)); err != nil || time.Since(start) > time.Second {
		t.Fatalf("readiness ended the wait after %v: %v", time.Since(start), err)
	}
	if err := doorbell.clear(); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 200; i++ {
		go w.interrupt()
		start := time.Now()
		if err := w.waitUntil(start.Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) > time.Second {
			t.Fatalf("round %d: interrupt lost", i)
		}
	}
}

// A try that consumes the fd's raises, as a native poll does, needs no
// readiness check: a raise that lands after a try found nothing, before the
// wait parks, still ends the wait.
func TestFDWaiterRaiseAfterEmptyTry(t *testing.T) {
	doorbell := newTestDoorbell(t)
	tries := 0
	w := doorbell.waiter(t, func() bool {
		tries++
		if doorbell.clear() == nil {
			return true
		}
		if tries == 1 {
			_ = doorbell.ring()
		}
		return false
	})
	start := time.Now()
	if err := w.waitUntil(start.Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("a raise after an empty try was slept through")
	}
	if tries != 2 {
		t.Fatalf("%d tries, want 2", tries)
	}
}

// A deadline that has already passed still gets one try.
func TestFDWaiterPastDeadlineTriesOnce(t *testing.T) {
	tries := 0
	w := newTestDoorbell(t).waiter(t, func() bool { tries++; return false })
	if err := w.waitUntil(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if tries != 1 {
		t.Fatalf("%d tries, want 1", tries)
	}
}

// A wait that ends at once allocates nothing, whether its try succeeds or the
// fd is readable.
func TestFDWaiterWaitAllocatesNothing(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	doorbell := newTestDoorbell(t)
	if err := doorbell.ring(); err != nil {
		t.Fatal(err)
	}
	for name, try := range map[string]func() bool{"succeeding try": func() bool { return true }, "readable fd": nil} {
		w := doorbell.waiter(t, try)
		if allocs := testing.AllocsPerRun(100, func() { _ = w.waitUntil(time.Time{}) }); allocs != 0 {
			t.Fatalf("%s: %v allocations per wait", name, allocs)
		}
	}
}
