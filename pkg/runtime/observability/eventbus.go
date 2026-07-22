package observability

import (
	"sync"
	"sync/atomic"
	"time"
)

// EventType categorizes runtime events for the event bus.
type EventType int32

const (
	// DCFE events
	EventNodeJoined     EventType = 100 + iota
	EventNodeLeft
	EventNodeFailed
	EventNodeRecovered
	EventNodeStateChanged
	EventNodeHealthChanged
	EventFederationCreated
	EventFederationTerminated
	EventFederationStateChanged
	EventLeaderElected
	EventLeaderDeposed
	EventSyncStarted
	EventSyncCompleted
	EventSyncFailed

	// Resilience events
	EventFailureDetected      EventType = 200 + iota
	EventCircuitOpened
	EventCircuitClosed
	EventCircuitHalfOpen
	EventRecoveryStarted
	EventRecoverySucceeded
	EventRecoveryFailed
	EventIsolationApplied
	EventIsolationReleased
	EventModeChanged

	// Orchestration events
	EventWorkflowStarted   EventType = 300 + iota
	EventWorkflowCompleted
	EventWorkflowFailed
	EventWorkflowCancelled
	EventNodeExecuted
	EventRollbackStarted
	EventRollbackCompleted
)

func (t EventType) String() string {
	switch {
	case t >= 100 && t < 200:
		return dcfeEventString(t)
	case t >= 200 && t < 300:
		return resilienceEventString(t)
	case t >= 300 && t < 400:
		return orchestrationEventString(t)
	default:
		return "UNKNOWN"
	}
}

func dcfeEventString(t EventType) string {
	switch t {
	case EventNodeJoined:
		return "NODE_JOINED"
	case EventNodeLeft:
		return "NODE_LEFT"
	case EventNodeFailed:
		return "NODE_FAILED"
	case EventNodeRecovered:
		return "NODE_RECOVERED"
	case EventNodeStateChanged:
		return "NODE_STATE_CHANGED"
	case EventNodeHealthChanged:
		return "NODE_HEALTH_CHANGED"
	case EventFederationCreated:
		return "FEDERATION_CREATED"
	case EventFederationTerminated:
		return "FEDERATION_TERMINATED"
	case EventFederationStateChanged:
		return "FEDERATION_STATE_CHANGED"
	case EventLeaderElected:
		return "LEADER_ELECTED"
	case EventLeaderDeposed:
		return "LEADER_DEPOSED"
	case EventSyncStarted:
		return "SYNC_STARTED"
	case EventSyncCompleted:
		return "SYNC_COMPLETED"
	case EventSyncFailed:
		return "SYNC_FAILED"
	default:
		return "DCFE_UNKNOWN"
	}
}

func resilienceEventString(t EventType) string {
	switch t {
	case EventFailureDetected:
		return "FAILURE_DETECTED"
	case EventCircuitOpened:
		return "CIRCUIT_OPENED"
	case EventCircuitClosed:
		return "CIRCUIT_CLOSED"
	case EventCircuitHalfOpen:
		return "CIRCUIT_HALF_OPEN"
	case EventRecoveryStarted:
		return "RECOVERY_STARTED"
	case EventRecoverySucceeded:
		return "RECOVERY_SUCCEEDED"
	case EventRecoveryFailed:
		return "RECOVERY_FAILED"
	case EventIsolationApplied:
		return "ISOLATION_APPLIED"
	case EventIsolationReleased:
		return "ISOLATION_RELEASED"
	case EventModeChanged:
		return "MODE_CHANGED"
	default:
		return "RESILIENCE_UNKNOWN"
	}
}

func orchestrationEventString(t EventType) string {
	switch t {
	case EventWorkflowStarted:
		return "WORKFLOW_STARTED"
	case EventWorkflowCompleted:
		return "WORKFLOW_COMPLETED"
	case EventWorkflowFailed:
		return "WORKFLOW_FAILED"
	case EventWorkflowCancelled:
		return "WORKFLOW_CANCELLED"
	case EventNodeExecuted:
		return "NODE_EXECUTED"
	case EventRollbackStarted:
		return "ROLLBACK_STARTED"
	case EventRollbackCompleted:
		return "ROLLBACK_COMPLETED"
	default:
		return "ORCHESTRATION_UNKNOWN"
	}
}

// Event is a typed runtime event with optional payload.
type Event struct {
	Type      EventType   `json:"type"`
	Source    string      `json:"source"`
	Timestamp time.Time   `json:"timestamp"`
	Payload   interface{} `json:"payload,omitempty"`
}

// EventHandler is a function that processes events.
type EventHandler func(Event)

// EventSubscription represents a subscription to the event bus.
type EventSubscription struct {
	id       uint64
	types    []EventType // nil means all types
	handler  EventHandler
	ch       chan Event // if non-nil, events are sent here
	bufSize  int
	dropped  atomic.Int64
}

// EventBus is a non-blocking typed event bus with per-subscriber ring buffers.
// It delivers events to all matching subscribers without blocking the emitter.
// Slow consumers have their events dropped (with a counter) rather than
// blocking the event pipeline.
type EventBus struct {
	mu           sync.RWMutex
	subs         map[uint64]*EventSubscription
	nextID       atomic.Uint64
	emittedTotal atomic.Int64
	droppedTotal atomic.Int64
}

// NewEventBus creates a new event bus.
func NewEventBus() *EventBus {
	return &EventBus{
		subs: make(map[uint64]*EventSubscription),
	}
}

// Subscribe registers a handler for events of the given types.
// If types is empty/nil, the handler receives all event types.
// bufSize controls the channel buffer for channel-based subscriptions
// (0 = use handler callback directly; the handler must not block).
func (eb *EventBus) Subscribe(bufSize int, handler EventHandler, types ...EventType) *EventSubscription {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	sub := &EventSubscription{
		id:      eb.nextID.Add(1),
		types:   types,
		handler: handler,
		bufSize: bufSize,
	}

	if bufSize > 0 {
		sub.ch = make(chan Event, bufSize)
		go eb.drainSub(sub)
	}

	eb.subs[sub.id] = sub
	return sub
}

// Unsubscribe removes a subscription.
func (eb *EventBus) Unsubscribe(sub *EventSubscription) {
	if sub == nil {
		return
	}
	eb.mu.Lock()
	delete(eb.subs, sub.id)
	eb.mu.Unlock()
}

// Emit sends an event to all matching subscribers. Never blocks the caller.
// Events are delivered via handler callback (synchronous) or dropped on
// full channel buffers. Returns the number of successful deliveries.
func (eb *EventBus) Emit(evt Event) int {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	eb.emittedTotal.Add(1)
	delivered := 0

	for _, sub := range eb.subs {
		if !sub.matches(evt.Type) {
			continue
		}
		if sub.ch != nil {
			// Channel-based delivery (non-blocking)
			select {
			case sub.ch <- evt:
				delivered++
			default:
				sub.dropped.Add(1)
				eb.droppedTotal.Add(1)
			}
		} else {
			// Direct callback delivery
			sub.handler(evt)
			delivered++
		}
	}
	return delivered
}

// drainSub reads events from the subscription's channel and calls the handler.
func (eb *EventBus) drainSub(sub *EventSubscription) {
	for evt := range sub.ch {
		sub.handler(evt)
	}
}

// Stats returns delivery statistics.
func (eb *EventBus) Stats() (emitted, dropped int64) {
	return eb.emittedTotal.Load(), eb.droppedTotal.Load()
}

// SubscriberCount returns the number of active subscriptions.
func (eb *EventBus) SubscriberCount() int {
	eb.mu.RLock()
	defer eb.mu.RUnlock()
	return len(eb.subs)
}

func (s *EventSubscription) matches(t EventType) bool {
	if len(s.types) == 0 {
		return true // all types
	}
	for _, et := range s.types {
		if et == t {
			return true
		}
	}
	return false
}

// Dropped returns the number of events dropped for this subscriber.
func (s *EventSubscription) Dropped() int64 {
	return s.dropped.Load()
}
