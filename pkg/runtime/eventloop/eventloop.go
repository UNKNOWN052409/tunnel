// Package eventloop provides the Fabric Event Loop — an abstraction
// over platform-specific IO event notification mechanisms (epoll, kqueue, IOCP).
// For TCP/UDP sockets, it delegates to Go's netpoller. For custom file
// descriptors, it provides a raw EventDriver interface.
package eventloop

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/errors"
)

// EventType classifies IO events.
type EventType uint32

const (
	EventRead     EventType = 1 << 0
	EventWrite    EventType = 1 << 1
	EventError    EventType = 1 << 2
	EventHangup   EventType = 1 << 3
	EventPriority EventType = 1 << 4
)

// Event represents a single IO event.
type Event struct {
	FD      int
	Type    EventType
	Payload interface{}
}

// EventCallback is invoked when an event is received.
type EventCallback func(event Event)

// EventDriver is the interface for platform-specific IO multiplexing.
// Implementations: epoll (Linux), kqueue (macOS), IOCP (Windows).
type EventDriver interface {
	// Register adds a file descriptor for event monitoring.
	Register(fd int, events EventType) error
	// Unregister removes a file descriptor from monitoring.
	Unregister(fd int) error
	// Modify changes the monitored events for a file descriptor.
	Modify(fd int, events EventType) error
	// Poll blocks waiting for events. Returns when events occur or timeout.
	// timeout < 0 means block indefinitely.
	Poll(timeout int) ([]Event, error)
	// Close releases driver resources.
	Close() error
}

// noopDriver is a fallback driver that returns nothing.
// Used on platforms without epoll/kqueue/IOCP support.
type noopDriver struct{}

func (d *noopDriver) Register(fd int, events EventType) error {
	return nil
}
func (d *noopDriver) Unregister(fd int) error {
	return nil
}
func (d *noopDriver) Modify(fd int, events EventType) error {
	return nil
}
func (d *noopDriver) Poll(timeout int) ([]Event, error) {
	// Block to avoid busy-loop if timeout < 0 (block indefinitely).
	// With timeout >= 0, sleep for that many ms.
	if timeout < 0 {
		timeout = 100 // default 100ms max wait to allow eventual event delivery
	}
	if timeout > 0 {
		time.Sleep(time.Duration(timeout) * time.Millisecond)
	}
	// Return empty — no platform events. Callers must use deadline-based
	// I/O (SetReadDeadline/SetWriteDeadline) which Go's netpoller handles
	// automatically. This driver only exists for compatibility.
	return nil, nil
}
func (d *noopDriver) Close() error { return nil }

// Poller manages a single event driver instance and dispatches events
// to registered callbacks.
type Poller struct {
	driver   EventDriver
	mu       sync.RWMutex
	handlers map[int]EventCallback
	events   map[int]EventType // currently registered event types
	running  atomic.Bool
}

// NewPoller creates a poller using the given driver.
func NewPoller(driver EventDriver) *Poller {
	if driver == nil {
		driver = &noopDriver{}
	}
	return &Poller{
		driver:   driver,
		handlers: make(map[int]EventCallback),
		events:   make(map[int]EventType),
	}
}

// RegisterFD adds a file descriptor and its callback to the poller.
func (p *Poller) RegisterFD(fd int, events EventType, cb EventCallback) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, exists := p.handlers[fd]; exists {
		return errors.Wrap(errors.ErrFdRegistration, errors.SeverityError,
			"file descriptor already registered", nil)
	}

	if err := p.driver.Register(fd, events); err != nil {
		return errors.Wrap(errors.ErrFdRegistration, errors.SeverityError,
			"driver registration failed", err)
	}

	p.handlers[fd] = cb
	p.events[fd] = events
	return nil
}

// UnregisterFD removes a file descriptor from the poller.
func (p *Poller) UnregisterFD(fd int) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.driver.Unregister(fd); err != nil {
		return errors.Wrap(errors.ErrFdRegistration, errors.SeverityError,
			"driver unregister failed", err)
	}

	delete(p.handlers, fd)
	delete(p.events, fd)
	return nil
}

// ModifyFD changes the monitored events for a file descriptor.
func (p *Poller) ModifyFD(fd int, events EventType) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.driver.Modify(fd, events); err != nil {
		return errors.Wrap(errors.ErrFdRegistration, errors.SeverityError,
			"driver modify failed", err)
	}

	p.events[fd] = events
	return nil
}

// Dispatch runs the event loop, blocking on Poll and dispatching events.
// Returns when ctx is cancelled or a fatal driver error occurs.
func (p *Poller) Dispatch(ctx context.Context) {
	p.running.Store(true)
	defer p.running.Store(false)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		events, err := p.driver.Poll(-1)
		if err != nil {
			// Non-fatal poll error; retry
			continue
		}

		for _, ev := range events {
			p.mu.RLock()
			cb, exists := p.handlers[ev.FD]
			p.mu.RUnlock()

			if exists {
				cb(ev)
			}
		}
	}
}

// Running returns true if the poller is currently dispatching.
func (p *Poller) Running() bool { return p.running.Load() }

// Close shuts down the poller and its driver.
func (p *Poller) Close() error {
	p.running.Store(false)
	return p.driver.Close()
}

// EventLoopConfig configures the Fabric Event Loop.
type EventLoopConfig struct {
	PollerCount int // number of poller goroutines
}

// EventLoop manages multiple pollers for a runtime instance.
// It provides high-level registration and dispatch.
type EventLoop struct {
	cfg     EventLoopConfig
	pollers []*Poller
	wg      sync.WaitGroup
	mu      sync.Mutex
}

// NewEventLoop creates an event loop with the given configuration.
func NewEventLoop(cfg EventLoopConfig) *EventLoop {
	if cfg.PollerCount <= 0 {
		cfg.PollerCount = 1
	}
	return &EventLoop{cfg: cfg}
}

// Init creates and starts the poller goroutines.
// It selects the best available platform driver automatically:
// - Linux: epoll
// - macOS: kqueue
// - Windows: IOCP
// - Other: noop (fallback)
func (el *EventLoop) Init(ctx context.Context) error {
	el.mu.Lock()
	defer el.mu.Unlock()

	for i := 0; i < el.cfg.PollerCount; i++ {
		driver := el.createPlatformDriver()
		poller := NewPoller(driver)
		el.pollers = append(el.pollers, poller)

		el.wg.Add(1)
		go func(p *Poller) {
			defer el.wg.Done()
			p.Dispatch(ctx)
		}(poller)
	}
	return nil
}

// createPlatformDriver attempts to create a real platform driver.
// Falls back to noopDriver if no platform-specific driver is registered.
func (el *EventLoop) createPlatformDriver() EventDriver {
	// Try platform-specific drivers in order of preference.
	// Each platform file (epoll_linux.go, kqueue_darwin.go, iocp_windows.go)
	// registers its constructor via init().
	if NewEpollDriver != nil {
		if d, err := NewEpollDriver(); err == nil {
			return d
		}
	}
	if NewKqueueDriver != nil {
		if d, err := NewKqueueDriver(); err == nil {
			return d
		}
	}
	if NewIOCPDriver != nil {
		if d, err := NewIOCPDriver(); err == nil {
			return d
		}
	}
	return &noopDriver{}
}

// RegisterFD adds a file descriptor to the next available poller (round-robin).
func (el *EventLoop) RegisterFD(fd int, events EventType, cb EventCallback) error {
	el.mu.Lock()
	if len(el.pollers) == 0 {
		el.mu.Unlock()
		return errors.Wrap(errors.ErrNotInitialized, errors.SeverityError,
			"event loop not initialized", nil)
	}
	poller := el.pollers[atomic.LoadUint64(&nextPoller)%uint64(len(el.pollers))]
	el.mu.Unlock()
	atomic.AddUint64(&nextPoller, 1)

	return poller.RegisterFD(fd, events, cb)
}

// UnregisterFD removes a file descriptor from all pollers.
func (el *EventLoop) UnregisterFD(fd int) error {
	el.mu.Lock()
	defer el.mu.Unlock()

	var lastErr error
	for _, p := range el.pollers {
		if err := p.UnregisterFD(fd); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

// Shutdown stops all pollers and waits for them to finish.
func (el *EventLoop) Shutdown() {
	el.mu.Lock()
	pollers := el.pollers
	el.pollers = nil
	el.mu.Unlock()

	for _, p := range pollers {
		p.Close()
	}
	el.wg.Wait()
}

var nextPoller uint64

// Standard driver constructors (platform-specific files will be added later).
var NewEpollDriver func() (EventDriver, error)
var NewKqueueDriver func() (EventDriver, error)
var NewIOCPDriver func() (EventDriver, error)
