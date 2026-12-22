package dmeshgo

import (
	"errors"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// fdWaiter parks a goroutine on a native readiness fd, a QP's or the
// channel's: a level-triggered epoll set, of which it registers a duplicate
// with Go's netpoller, so no OS thread waits in cgo. The waiter itself
// consumes no native doorbell: the library's own timer (re-polls, the
// backstop) and doorbells raise the fd, and polling the QP, or accepting on
// the channel, settles it.
//
// A wait runs its try as Go's own reads run their syscall: after the
// netpoller's readiness for the fd is reset. The netpoller registers the fd
// edge-triggered, so a raise that lands after a try found nothing still wakes
// the wait, and a try that arms the fd needs no readiness check besides.
type fdWaiter struct {
	file *os.File
	raw  syscall.RawConn

	// The waiting goroutine's own. try attempts what the wait is for and
	// reports success; tryOnce is runTry, bound once so a wait allocates
	// nothing.
	try       func() bool
	tryOnce   func(uintptr) bool
	hasTried  bool  // try ran in this wait
	pollErr   error // the readiness check's error
	pollFD    [1]unix.PollFd
	noTimeout unix.Timespec

	mu          sync.Mutex
	deadline    time.Time // the fd's read deadline as last set
	waiting     bool      // a waitUntil is parked with its deadline set
	interrupted bool      // the current or next waitUntil returns at once
}

// newFDWaiter puts a duplicate of fd on the netpoller. try attempts what a
// wait is for and settles the fd when it finds nothing; nil checks only that
// the fd is readable, for an owner that settles it after the wait.
func newFDWaiter(fd int, try func() bool) (*fdWaiter, error) {
	duplicate, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if err = unix.SetNonblock(duplicate, true); err != nil {
		unix.Close(duplicate)
		return nil, err
	}
	file := os.NewFile(uintptr(duplicate), "dmesh-fd")
	// SetReadDeadline also verifies that NewFile registered the fd as pollable.
	if err = file.SetReadDeadline(time.Time{}); err != nil {
		file.Close()
		return nil, err
	}
	raw, err := file.SyscallConn()
	if err != nil {
		file.Close()
		return nil, err
	}
	w := &fdWaiter{file: file, raw: raw, try: try}
	w.tryOnce = w.runTry
	if w.try == nil {
		w.pollFD[0] = unix.PollFd{Fd: int32(duplicate), Events: unix.POLLIN}
		w.try = w.isReadable
	}
	return w, nil
}

func (w *fdWaiter) close() { w.file.Close() }

func (w *fdWaiter) runTry(uintptr) bool {
	w.hasTried = true
	return w.try()
}

// isReadable is the try of a waiter whose owner settles the fd itself.
func (w *fdWaiter) isReadable() bool {
	for {
		ready, err := unix.Ppoll(w.pollFD[:], &w.noTimeout, nil)
		if err == unix.EINTR {
			continue
		}
		if w.pollFD[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			err = syscall.EIO
		}
		w.pollErr = err
		return ready != 0 || err != nil
	}
}

// waitUntil runs try, at least once, until it succeeds, parking on the fd
// between tries, or until the deadline passes (zero: none) or interrupt is
// called. The deadline is set under the lock interrupt takes, so an interrupt
// is never overwritten by a later deadline.
func (w *fdWaiter) waitUntil(deadline time.Time) error {
	w.pollErr = nil
	w.mu.Lock()
	if w.interrupted {
		w.interrupted = false
		w.mu.Unlock()
		w.try()
		return w.pollErr
	}
	if !deadline.Equal(w.deadline) {
		if err := w.file.SetReadDeadline(deadline); err != nil {
			w.mu.Unlock()
			return err
		}
		w.deadline = deadline
	}
	w.waiting = true
	w.mu.Unlock()

	w.hasTried = false
	err := w.raw.Read(w.tryOnce)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = nil
		if !w.hasTried { // the deadline had passed already
			w.try()
		}
	}

	w.mu.Lock()
	w.waiting = false
	w.interrupted = false
	w.mu.Unlock()
	return errors.Join(err, w.pollErr)
}

// interrupt ends the current or the next waitUntil.
func (w *fdWaiter) interrupt() {
	w.mu.Lock()
	w.interrupted = true
	if w.waiting {
		w.deadline = time.Unix(1, 0)
		_ = w.file.SetReadDeadline(w.deadline)
	}
	w.mu.Unlock()
}
