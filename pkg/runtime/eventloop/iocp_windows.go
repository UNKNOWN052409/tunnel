//go:build windows

package eventloop

import (
	"syscall"
	"unsafe"
)

// iocpDriver implements EventDriver on Windows using I/O Completion Ports.
//
// NOTE: Go's runtime manages its own IOCP for sockets created with net.Conn.
// This driver is intended for custom file handles (named pipes, event objects,
// etc.) that are not managed by Go's netpoller. For socket I/O, use Go's
// standard net.Conn with SetReadDeadline/SetWriteDeadline.
//
// IOCP uses overlapped I/O: each monitored handle must be opened with
// FILE_FLAG_OVERLAPPED. The completion key carries the handle and event mask.
type iocpDriver struct {
	iocp   syscall.Handle  // completion port handle
}

type completionKey struct {
	fd     int
	events EventType
}

// newIocpDriver creates an IOCP-based event driver.
func newIocpDriver() (*iocpDriver, error) {
	iocp, err := syscall.CreateIoCompletionPort(syscall.InvalidHandle, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	return &iocpDriver{iocp: iocp}, nil
}

func (d *iocpDriver) Register(fd int, events EventType) error {
	// Associate the handle with the completion port.
	// Note: This requires the handle to support IOCP association (sockets,
	// named pipes opened with FILE_FLAG_OVERLAPPED).
	// Pack fd and events into a 32-bit completion key. This limits fd to 24 bits
	// (16M handles) and events to 8 bits, which is sufficient for any real system.
	key := uint32(fd&0xFFFFFF)<<8 | uint32(events&0xFF)
	h := syscall.Handle(fd)
	_, err := syscall.CreateIoCompletionPort(h, d.iocp, key, 0)
	return err
}

func (d *iocpDriver) Unregister(fd int) error {
	// IOCP does not have a direct "unregister handle" API. To remove
	// a handle from the completion port, you must close the handle.
	// This means the caller is responsible for closing the handle.
	// We simply remove it from our internal tracking (handled by the Poller).
	return nil
}

func (d *iocpDriver) Modify(fd int, events EventType) error {
	// IOCP doesn't support modifying event flags on an associated handle.
	// You must close and re-associate, or ignore unwanted events.
	// For simplicity, we re-associate with the new key.
	key := uint32(fd&0xFFFFFF)<<8 | uint32(events&0xFF)
	h := syscall.Handle(fd)
	_, err := syscall.CreateIoCompletionPort(h, d.iocp, key, 0)
	return err
}

func (d *iocpDriver) Poll(timeout int) ([]Event, error) {
	var bytesTransferred uint32
	var completionKey uint32
	var overlapped *syscall.Overlapped

	// Convert timeout to milliseconds for GetQueuedCompletionStatus.
	// -1 means INFINITE (block indefinitely). GQCS expects DWORD milliseconds.
	msec := uint32(syscall.INFINITE)
	if timeout >= 0 {
		msec = uint32(timeout)
	}

	err := syscall.GetQueuedCompletionStatus(d.iocp, &bytesTransferred, &completionKey, &overlapped, msec)
	if err != nil {
		// WAIT_TIMEOUT is not an error — it means no events within the timeout.
		if err == syscall.Errno(syscall.WAIT_TIMEOUT) {
			return nil, nil
		}
		return nil, err
	}

	if overlapped == nil {
		// No overlapped structure means no event (shouldn't happen with valid handles).
		return nil, nil
	}

	// Decode fd and events from the completion key.
	fd := int(completionKey >> 8)
	evt := EventType(completionKey & 0xFF)

	// Determine which event type(s) triggered.
	// With IOCP, we can't distinguish read vs write from GQCS alone.
	// We return the registered event types as "ready", which is conservative.
	// Callers should use non-blocking I/O to determine which operation succeeded.
	ev := Event{
		FD:   fd,
		Type: evt,
	}
	return []Event{ev}, nil
}

func (d *iocpDriver) Close() error {
	return syscall.CloseHandle(d.iocp)
}

// Prevent unused import on non-Windows platforms.
var _ = unsafe.Sizeof(0)

// init registers the IOCP driver constructor.
func init() {
	NewIOCPDriver = func() (EventDriver, error) {
		return newIocpDriver()
	}
}
