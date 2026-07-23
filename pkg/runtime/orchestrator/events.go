package orchestrator

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// RuntimeEventType categorizes orchestrator events.
type RuntimeEventType int32

const (
	EventRuntimeStarting      RuntimeEventType = 1 + iota
	EventRuntimeReady
	EventRuntimeStopping
	EventRuntimeStopped

	EventComponentRegistered
	EventComponentUnregistered
	EventComponentInitializing
	EventComponentInitialized
	EventComponentStarting
	EventComponentStarted
	EventComponentStopping
	EventComponentStopped
	EventComponentFailed
	EventComponentRecovering
	EventComponentRecovered

	EventHealthChanged
	EventConfigurationChanged
	EventRecoveryStarted
	EventRecoveryCompleted
	EventRecoveryFailed

	EventDependencyResolved
	EventDependencyFailed
	EventIsolationApplied
	EventIsolationReleased
	EventModeChanged
)

func (t RuntimeEventType) String() string {
	switch t {
	case EventRuntimeStarting:
		return "RUNTIME_STARTING"
	case EventRuntimeReady:
		return "RUNTIME_READY"
	case EventRuntimeStopping:
		return "RUNTIME_STOPPING"
	case EventRuntimeStopped:
		return "RUNTIME_STOPPED"
	case EventComponentRegistered:
		return "COMPONENT_REGISTERED"
	case EventComponentUnregistered:
		return "COMPONENT_UNREGISTERED"
	case EventComponentInitializing:
		return "COMPONENT_INITIALIZING"
	case EventComponentInitialized:
		return "COMPONENT_INITIALIZED"
	case EventComponentStarting:
		return "COMPONENT_STARTING"
	case EventComponentStarted:
		return "COMPONENT_STARTED"
	case EventComponentStopping:
		return "COMPONENT_STOPPING"
	case EventComponentStopped:
		return "COMPONENT_STOPPED"
	case EventComponentFailed:
		return "COMPONENT_FAILED"
	case EventComponentRecovering:
		return "COMPONENT_RECOVERING"
	case EventComponentRecovered:
		return "COMPONENT_RECOVERED"
	case EventHealthChanged:
		return "HEALTH_CHANGED"
	case EventConfigurationChanged:
		return "CONFIGURATION_CHANGED"
	case EventRecoveryStarted:
		return "RECOVERY_STARTED"
	case EventRecoveryCompleted:
		return "RECOVERY_COMPLETED"
	case EventRecoveryFailed:
		return "RECOVERY_FAILED"
	case EventDependencyResolved:
		return "DEPENDENCY_RESOLVED"
	case EventDependencyFailed:
		return "DEPENDENCY_FAILED"
	case EventIsolationApplied:
		return "ISOLATION_APPLIED"
	case EventIsolationReleased:
		return "ISOLATION_RELEASED"
	case EventModeChanged:
		return "MODE_CHANGED"
	default:
		return "UNKNOWN"
	}
}

// Event is an asynchronous event dispatched by the Orchestrator.
type Event struct {
	Type      RuntimeEventType
	Component ComponentID
	Payload   interface{}
	Timestamp time.Time
	Error     error
}

// EventHandler receives events from the event bus.
type EventHandler func(Event)

// EventBus delivers asynchronous runtime events.
type EventBus struct {
	subscribers map[RuntimeEventType][]EventHandler
	mu          sync.RWMutex
	closed      atomic.Bool
	buffer      chan Event
	done        chan struct{}
}

// NewEventBus creates an event bus with the given buffer size.
func NewEventBus(bufferSize int) *EventBus {
	bus := &EventBus{
		subscribers: make(map[RuntimeEventType][]EventHandler),
		buffer:      make(chan Event, bufferSize),
		done:        make(chan struct{}),
	}
	go bus.dispatchLoop()
	return bus
}

// Emit queues an event for asynchronous delivery.
func (bus *EventBus) Emit(event Event) {
	if bus.closed.Load() {
		return
	}
	select {
	case bus.buffer <- event:
	default:
		// Buffer full — drop event.
	}
}

// Subscribe registers a handler for a specific event type.
func (bus *EventBus) Subscribe(typ RuntimeEventType, handler EventHandler) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.subscribers[typ] = append(bus.subscribers[typ], handler)
}

// Unsubscribe removes all handlers of a given type for the given handler function pointer.
// Note: uses function pointer identity; closure-based handlers will not match.
func (bus *EventBus) Unsubscribe(typ RuntimeEventType, handler EventHandler) {
	bus.mu.Lock()
	defer bus.mu.Unlock()

	handlers := bus.subscribers[typ]
	if handlers == nil {
		return
	}
	filtered := make([]EventHandler, 0, len(handlers))
	for _, h := range handlers {
		// Compare function pointers.
		if fmt.Sprintf("%p", h) == fmt.Sprintf("%p", handler) {
			continue
		}
		filtered = append(filtered, h)
	}
	bus.subscribers[typ] = filtered
}

// Close shuts down the event bus and stops the dispatch loop.
func (bus *EventBus) Close() {
	if bus.closed.Swap(true) {
		return
	}
	close(bus.buffer)
	<-bus.done
}

func (bus *EventBus) dispatchLoop() {
	defer close(bus.done)
	for event := range bus.buffer {
		bus.mu.RLock()
		handlers := bus.subscribers[event.Type]
		// Also dispatch to wildcard subscribers (type 0 or all).
		allHandlers := bus.subscribers[0]
		bus.mu.RUnlock()

		for _, h := range allHandlers {
			h(event)
		}
		for _, h := range handlers {
			h(event)
		}
	}
}
