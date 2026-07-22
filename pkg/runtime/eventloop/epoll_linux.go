//go:build linux

package eventloop

import (
	"syscall"
	"unsafe"
)

// epollDriver implements EventDriver using Linux epoll (syscall).
type epollDriver struct {
	epfd int // epoll file descriptor
}

// newEpollDriver creates an epoll-based event driver.
func newEpollDriver() (*epollDriver, error) {
	epfd, err := syscall.EpollCreate1(0)
	if err != nil {
		return nil, err
	}
	return &epollDriver{epfd: epfd}, nil
}

func (d *epollDriver) Register(fd int, events EventType) error {
	var op uint32
	var ee syscall.EpollEvent
	ee.Fd = int32(fd)
	ee.Events = epollEvents(events)
	op = syscall.EPOLL_CTL_ADD
	return syscall.EpollCtl(d.epfd, op, fd, &ee)
}

func (d *epollDriver) Unregister(fd int) error {
	// EPOLL_CTL_DEL: the event pointer can be nil (or a dummy pointer on old kernels).
	// We pass a nil pointer by providing an empty EpollEvent. Some kernels require
	// a non-nil pointer; we use a local var to be safe.
	var ee syscall.EpollEvent
	return syscall.EpollCtl(d.epfd, syscall.EPOLL_CTL_DEL, fd, &ee)
}

func (d *epollDriver) Modify(fd int, events EventType) error {
	var ee syscall.EpollEvent
	ee.Fd = int32(fd)
	ee.Events = epollEvents(events)
	return syscall.EpollCtl(d.epfd, syscall.EPOLL_CTL_MOD, fd, &ee)
}

func (d *epollDriver) Poll(timeout int) ([]Event, error) {
	// epoll_wait with a small batch size. Larger batches reduce syscall count
	// per event but add stack pressure. 64 is a good default.
	const maxEvents = 64
	events := make([]syscall.EpollEvent, maxEvents)

	// Convert timeout from milliseconds to timespec for epoll_wait.
	// epoll_wait nfds is int on most platforms.
	n, err := syscall.EpollWait(d.epfd, events, timeout)
	if err != nil {
		return nil, err
	}

	if n == 0 {
		return nil, nil
	}

	result := make([]Event, 0, n)
	for i := 0; i < n; i++ {
		ev := events[i]
		e := Event{
			FD:   int(ev.Fd),
			Type: fromEpollEvents(ev.Events),
		}
		result = append(result, e)
	}
	return result, nil
}

func (d *epollDriver) Close() error {
	return syscall.Close(d.epfd)
}

// epollEvents converts EventType flags to epoll event flags.
func epollEvents(et EventType) uint32 {
	var e uint32
	if et&EventRead != 0 {
		e |= syscall.EPOLLIN
	}
	if et&EventWrite != 0 {
		e |= syscall.EPOLLOUT
	}
	if et&EventError != 0 {
		e |= syscall.EPOLLERR
	}
	if et&EventHangup != 0 {
		e |= syscall.EPOLLHUP
	}
	if et&EventPriority != 0 {
		e |= syscall.EPOLLPRI
	}
	return e
}

// fromEpollEvents converts epoll event flags to EventType.
func fromEpollEvents(ev uint32) EventType {
	var et EventType
	if ev&syscall.EPOLLIN != 0 {
		et |= EventRead
	}
	if ev&syscall.EPOLLOUT != 0 {
		et |= EventWrite
	}
	if ev&syscall.EPOLLERR != 0 {
		et |= EventError
	}
	if ev&syscall.EPOLLHUP != 0 {
		et |= EventHangup
	}
	if ev&syscall.EPOLLPRI != 0 {
		et |= EventPriority
	}
	return et
}

// Prevent unused import on non-Linux platforms.
var _ = unsafe.Sizeof(0)

// init registers the epoll driver constructor.
func init() {
	NewEpollDriver = func() (EventDriver, error) {
		return newEpollDriver()
	}
}
