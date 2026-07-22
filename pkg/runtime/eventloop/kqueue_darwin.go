//go:build darwin

package eventloop

import (
	"syscall"
	"unsafe"
)

// kqueueDriver implements EventDriver using macOS kqueue (syscall).
type kqueueDriver struct {
	kq int // kqueue file descriptor
}

// newKqueueDriver creates a kqueue-based event driver.
func newKqueueDriver() (*kqueueDriver, error) {
	kq, err := syscall.Kqueue()
	if err != nil {
		return nil, err
	}
	return &kqueueDriver{kq: kq}, nil
}

func (d *kqueueDriver) Register(fd int, events EventType) error {
	changes := kqueueChanges(fd, events, syscall.EV_ADD|syscall.EV_CLEAR)
	_, err := syscall.Kevent(d.kq, changes, nil, nil)
	return err
}

func (d *kqueueDriver) Unregister(fd int) error {
	// To unregister, we add EV_DELETE. The events flags are still needed.
	changes := kqueueChanges(fd, EventRead|EventWrite, syscall.EV_DELETE)
	_, err := syscall.Kevent(d.kq, changes, nil, nil)
	return err
}

func (d *kqueueDriver) Modify(fd int, events EventType) error {
	// kqueue: delete old flags, add new ones.
	// First delete, then add.
	delChanges := kqueueChanges(fd, EventRead|EventWrite, syscall.EV_DELETE)
	syscall.Kevent(d.kq, delChanges, nil, nil)

	addChanges := kqueueChanges(fd, events, syscall.EV_ADD|syscall.EV_CLEAR)
	_, err := syscall.Kevent(d.kq, addChanges, nil, nil)
	return err
}

func (d *kqueueDriver) Poll(timeout int) ([]Event, error) {
	const maxEvents = 64
	events := make([]syscall.Kevent_t, maxEvents)

	// kqueue waits with a timeout in milliseconds.
	// A nil timeout means block indefinitely.
	var ts *syscall.Timespec
	var tsp syscall.Timespec
	if timeout >= 0 {
		sec := timeout / 1000
		nsec := (timeout % 1000) * 1_000_000
		tsp = syscall.NsecToTimespec(int64(sec)*1e9 + int64(nsec))
		ts = &tsp
	}

	n, err := syscall.Kevent(d.kq, nil, events, ts)
	if err != nil {
		// EINTR is normal and should be retried
		if err == syscall.EINTR {
			return nil, nil
		}
		return nil, err
	}

	if n == 0 {
		return nil, nil
	}

	result := make([]Event, 0, n)
	for i := 0; i < n; i++ {
		ev := events[i]
		e := Event{
			FD:   int(ev.Ident),
			Type: fromKqueueEvents(ev.Filter, ev.Flags),
		}
		result = append(result, e)
	}
	return result, nil
}

func (d *kqueueDriver) Close() error {
	return syscall.Close(d.kq)
}

// kqueueChanges builds a Kevent_t slice for the given fd.
func kqueueChanges(fd int, et EventType, flags uint16) []syscall.Kevent_t {
	var changes []syscall.Kevent_t

	if et&EventRead != 0 {
		changes = append(changes, syscall.Kevent_t{
			Ident:  uint64(fd),
			Filter: syscall.EVFILT_READ,
			Flags:  flags,
		})
	}
	if et&EventWrite != 0 {
		changes = append(changes, syscall.Kevent_t{
			Ident:  uint64(fd),
			Filter: syscall.EVFILT_WRITE,
			Flags:  flags,
		})
	}
	return changes
}

// fromKqueueEvents converts kqueue filter/flags to EventType.
func fromKqueueEvents(filter int16, flags uint16) EventType {
	var et EventType
	switch filter {
	case syscall.EVFILT_READ:
		et |= EventRead
	case syscall.EVFILT_WRITE:
		et |= EventWrite
	}
	if flags&syscall.EV_ERROR != 0 {
		et |= EventError
	}
	if flags&syscall.EV_EOF != 0 {
		et |= EventHangup
	}
	return et
}

// Prevent unused import on non-Darwin platforms.
var _ = unsafe.Sizeof(0)

// init registers the kqueue driver constructor.
func init() {
	NewKqueueDriver = func() (EventDriver, error) {
		return newKqueueDriver()
	}
}
