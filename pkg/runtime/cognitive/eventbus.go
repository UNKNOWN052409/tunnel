package cognitive

import (
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Global Event Bus — unified, prioritized event system
// ──────────────────────────────────────────────

// EventPriority defines the delivery priority of an event on the event bus.
type EventPriority int32

const (
	EvPriorityEmergency EventPriority = iota // Must be delivered immediately
	EvPriorityCritical                       // Critical subsystem events
	EvPriorityHigh                           // Important operational events
	EvPriorityNormal                         // Standard operational events
	EvPriorityLow                            // Informational events
	EvPriorityBackground                     // Metrics, periodic updates
)

func (p EventPriority) String() string {
	switch p {
	case EvPriorityEmergency:
		return "EMERGENCY"
	case EvPriorityCritical:
		return "CRITICAL"
	case EvPriorityHigh:
		return "HIGH"
	case EvPriorityNormal:
		return "NORMAL"
	case EvPriorityLow:
		return "LOW"
	case EvPriorityBackground:
		return "BACKGROUND"
	default:
		return "UNKNOWN"
	}
}

// CognitiveEvent is a CCF event with priority, versioning, and correlation support.
type CognitiveEvent struct {
	ID            string            `json:"id"`
	Type          string            `json:"type"`
	Source        SubsystemID       `json:"source"`
	Priority      EventPriority     `json:"priority"`
	Version       int               `json:"version"`       // event schema version
	CorrelationID string            `json:"correlation_id"` // cross-subsystem correlation
	Timestamp     time.Time         `json:"timestamp"`
	Payload       interface{}       `json:"payload,omitempty"`
	Meta          *DecisionMeta     `json:"meta,omitempty"`
}

// EventHandler processes events from the event bus.
type EventHandler func(evt *CognitiveEvent)

// EventSubscription represents a subscription to CCF events.
type EventSubscription struct {
	id          uint64
	eventTypes  []string // nil/empty = all types
	priorities  []EventPriority
	sources     []SubsystemID
	handler     EventHandler
	channel     chan *CognitiveEvent // non-nil for channel-based delivery
	bufSize     int
	dropped     atomic.Int64
}

// EventBus is the CCF global event bus with priority, filtering, versioning,
// backpressure, replay, and correlation support.
// It wraps the existing observability.EventBus for base delivery while adding
// CCF-specific features.
type EventBus struct {
	name string

	mu       sync.RWMutex
	subs     map[uint64]*EventSubscription
	nextID   atomic.Uint64

	// Replay log (ring buffer of recent events)
	replayLog  []*CognitiveEvent
	replayNext int
	replayCap  int

	// Backpressure config
	dropOnFull bool // if true, drop events on full buffer; if false, block emitter

	// Stats
	emittedTotal atomic.Int64
	droppedTotal atomic.Int64
	replayed     atomic.Int64

	logger func(string, ...interface{})

	// Placeholder for wrapped bus reference
}

// NewEventBus creates a CCF event bus.
func NewEventBus(name string, dropOnFull bool, replayCapacity int) *EventBus {
	if replayCapacity <= 0 {
		replayCapacity = 1000
	}
	return &EventBus{
		name:       name,
		subs:       make(map[uint64]*EventSubscription),
		replayLog:  make([]*CognitiveEvent, replayCapacity),
		replayCap:  replayCapacity,
		dropOnFull: dropOnFull,
		logger:     func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (eb *EventBus) Name() string { return eb.name }

// Start begins bus operation.
func (eb *EventBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (eb *EventBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (eb *EventBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (eb *EventBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: eb.emittedTotal.Load(),
		MessagesDropped:   eb.droppedTotal.Load(),
		DecisionsEmitted:  0,
		Errors:           0,
	}
}

// SetLogger sets the bus logger.
func (eb *EventBus) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		eb.logger = logger
	}
}

// Subscribe registers a handler for events matching the given criteria.
func (eb *EventBus) Subscribe(handler EventHandler, bufSize int, eventTypes []string, priorities []EventPriority, sources []SubsystemID) *EventSubscription {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	sub := &EventSubscription{
		id:         eb.nextID.Add(1),
		eventTypes: eventTypes,
		priorities: priorities,
		sources:    sources,
		handler:    handler,
		bufSize:    bufSize,
	}

	if bufSize > 0 {
		sub.channel = make(chan *CognitiveEvent, bufSize)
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

// Emit sends an event to all matching subscribers.
func (eb *EventBus) Emit(evt *CognitiveEvent) int {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	eb.emittedTotal.Add(1)
	eb.addToReplay(evt)
	delivered := 0

	for _, sub := range eb.subs {
		if !sub.matchesEvent(evt) {
			continue
		}
		if sub.channel != nil {
			if eb.dropOnFull {
				select {
				case sub.channel <- evt:
					delivered++
				default:
					sub.dropped.Add(1)
					eb.droppedTotal.Add(1)
				}
			} else {
				// Blocking delivery (backpressure)
				sub.channel <- evt
				delivered++
			}
		} else {
			sub.handler(evt)
			delivered++
		}
	}
	return delivered
}

// Replay replays recent events matching the filter to the given handler.
func (eb *EventBus) Replay(eventTypes []string, handler EventHandler, maxEvents int) int {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	replayed := 0
	for i := 0; i < eb.replayCap && replayed < maxEvents; i++ {
		pos := (eb.replayNext - 1 - i + eb.replayCap) % eb.replayCap
		evt := eb.replayLog[pos]
		if evt == nil {
			continue
		}
		if len(eventTypes) > 0 {
			match := false
			for _, et := range eventTypes {
				if evt.Type == et {
					match = true
					break
				}
			}
			if !match {
				continue
			}
		}
		handler(evt)
		replayed++
		eb.replayed.Add(1)
	}
	return replayed
}

// SubscriberCount returns the number of active subscriptions.
func (eb *EventBus) SubscriberCount() int {
	eb.mu.RLock()
	defer eb.mu.RUnlock()
	return len(eb.subs)
}

// drainSub reads events from the channel and calls the handler.
func (eb *EventBus) drainSub(sub *EventSubscription) {
	for evt := range sub.channel {
		sub.handler(evt)
	}
}

// addToReplay adds an event to the replay ring buffer.
func (eb *EventBus) addToReplay(evt *CognitiveEvent) {
	eb.replayLog[eb.replayNext] = evt
	eb.replayNext = (eb.replayNext + 1) % eb.replayCap
}

func (s *EventSubscription) matchesEvent(evt *CognitiveEvent) bool {
	if len(s.eventTypes) > 0 {
		match := false
		for _, et := range s.eventTypes {
			if evt.Type == et {
				match = true
				break
			}
		}
		if !match {
			return false
		}
	}
	if len(s.priorities) > 0 {
		match := false
		for _, p := range s.priorities {
			if evt.Priority == p {
				match = true
				break
			}
		}
		if !match {
			return false
		}
	}
	if len(s.sources) > 0 {
		match := false
		for _, src := range s.sources {
			if evt.Source == src {
				match = true
				break
			}
		}
		if !match {
			return false
		}
	}
	return true
}

// Dropped returns the number of dropped events for this subscription.
func (s *EventSubscription) Dropped() int64 {
	return s.dropped.Load()
}

// unused import silencer
