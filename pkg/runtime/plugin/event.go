package plugin

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Plugin Communication & Event Bus
// ──────────────────────────────────────────────

// PluginEventType categorizes plugin events.
type PluginEventType string

const (
	// System events
	EventPluginLoaded   PluginEventType = "PLUGIN_LOADED"
	EventPluginStarted  PluginEventType = "PLUGIN_STARTED"
	EventPluginStopped  PluginEventType = "PLUGIN_STOPPED"
	EventPluginFailed   PluginEventType = "PLUGIN_FAILED"
	EventPluginReloaded PluginEventType = "PLUGIN_RELOADED"

	// Application events
	EventDataReceived        PluginEventType = "DATA_RECEIVED"
	EventDataSent            PluginEventType = "DATA_SENT"
	EventConfigChanged       PluginEventType = "CONFIG_CHANGED"
	EventHealthChanged       PluginEventType = "HEALTH_CHANGED"
	EventCapabilityRequested PluginEventType = "CAPABILITY_REQUESTED"
	EventCapabilityRevoked   PluginEventType = "CAPABILITY_REVOKED"

	// Security events
	EventPermissionDenied PluginEventType = "PERMISSION_DENIED"
	EventSandboxViolation PluginEventType = "SANDBOX_VIOLATION"
)

// PluginEvent represents an event in the plugin event bus.
type PluginEvent struct {
	ID            uint64          `json:"id"`
	Type          PluginEventType `json:"type"`
	Source        string          `json:"source"`           // plugin name or "runtime"
	Target        string          `json:"target,omitempty"` // specific plugin or ""
	Data          interface{}     `json:"data,omitempty"`
	Timestamp     time.Time       `json:"timestamp"`
	CorrelationID string          `json:"correlation_id,omitempty"`
}

// PluginEventBus provides publish/subscribe for plugin events.
type PluginEventBus struct {
	mu         sync.RWMutex
	nextID     atomic.Uint64
	subs       map[uint64]*subscription
	history    []PluginEvent
	historyMax int
}

type subscription struct {
	id     uint64
	source string                   // "" means all sources
	types  map[PluginEventType]bool // nil means all types
	ch     chan PluginEvent
}

// NewPluginEventBus creates a plugin event bus.
func NewPluginEventBus(historySize int) *PluginEventBus {
	if historySize < 0 {
		historySize = 0
	}
	return &PluginEventBus{
		subs:       make(map[uint64]*subscription),
		history:    make([]PluginEvent, 0, historySize),
		historyMax: historySize,
	}
}

// Subscribe registers a channel for events matching source and types.
// Source "" matches all sources. types nil matches all types.
// Returns the subscription ID and an unsubscribe function.
func (eb *PluginEventBus) Subscribe(source string, types []PluginEventType) (uint64, <-chan PluginEvent, func()) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	id := eb.nextID.Add(1)

	var typeSet map[PluginEventType]bool
	if types != nil {
		typeSet = make(map[PluginEventType]bool)
		for _, t := range types {
			typeSet[t] = true
		}
	}

	sub := &subscription{
		id:     id,
		source: source,
		types:  typeSet,
		ch:     make(chan PluginEvent, 64),
	}

	eb.subs[id] = sub

	unsub := func() {
		eb.mu.Lock()
		defer eb.mu.Unlock()
		if s, ok := eb.subs[id]; ok {
			close(s.ch)
			delete(eb.subs, id)
		}
	}

	return id, sub.ch, unsub
}

// Publish sends an event to all matching subscribers.
// Non-blocking: if a subscriber's channel is full, the event is dropped.
func (eb *PluginEventBus) Publish(event PluginEvent) {
	event.ID = eb.nextID.Add(1)
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	eb.mu.RLock()
	subs := make([]*subscription, 0, len(eb.subs))
	for _, sub := range eb.subs {
		if sub.source != "" && sub.source != event.Source {
			continue
		}
		if sub.types != nil && !sub.types[event.Type] {
			continue
		}
		subs = append(subs, sub)
	}
	eb.mu.RUnlock()

	for _, sub := range subs {
		select {
		case sub.ch <- event:
		default:
			// Drop if buffer full
		}
	}

	// Append to history ring buffer
	eb.mu.Lock()
	if eb.historyMax > 0 {
		if len(eb.history) >= eb.historyMax {
			eb.history = eb.history[1:]
		}
		eb.history = append(eb.history, event)
	}
	eb.mu.Unlock()
}

// Query returns events matching an optional filter function.
func (eb *PluginEventBus) Query(filter func(PluginEvent) bool) []PluginEvent {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	if filter == nil {
		result := make([]PluginEvent, len(eb.history))
		copy(result, eb.history)
		return result
	}

	var result []PluginEvent
	for _, ev := range eb.history {
		if filter(ev) {
			result = append(result, ev)
		}
	}
	return result
}

// ──────────────────────────────────────────────
// Plugin-to-Plugin RPC
// ──────────────────────────────────────────────

// RPCInvocation represents a remote procedure call between plugins.
type RPCInvocation struct {
	ID      string      `json:"id"`
	Method  string      `json:"method"`
	Args    interface{} `json:"args"`
	ReplyTo string      `json:"reply_to,omitempty"` // plugin name for response
}

// RPCResponse represents the response to an RPC invocation.
type RPCResponse struct {
	InvocationID string      `json:"invocation_id"`
	Result       interface{} `json:"result,omitempty"`
	Error        string      `json:"error,omitempty"`
}

// RPCHandler handles a single RPC method invocation.
type RPCHandler func(ctx RPCInvocation) (interface{}, error)

// RPCRegistry manages plugin-to-plugin RPC handlers.
type RPCRegistry struct {
	mu       sync.RWMutex
	handlers map[string]RPCHandler // method name -> handler
}

// NewRPCRegistry creates an RPC registry.
func NewRPCRegistry() *RPCRegistry {
	return &RPCRegistry{
		handlers: make(map[string]RPCHandler),
	}
}

// Register registers an RPC handler.
func (rpc *RPCRegistry) Register(method string, handler RPCHandler) error {
	rpc.mu.Lock()
	defer rpc.mu.Unlock()

	if method == "" {
		return fmt.Errorf("RPC method name is required")
	}
	if _, exists := rpc.handlers[method]; exists {
		return fmt.Errorf("RPC method %s already registered", method)
	}
	rpc.handlers[method] = handler
	return nil
}

// Invoke calls an RPC method registered by a plugin.
func (rpc *RPCRegistry) Invoke(ctx RPCInvocation) (interface{}, error) {
	rpc.mu.RLock()
	handler, exists := rpc.handlers[ctx.Method]
	rpc.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("RPC method %s not registered", ctx.Method)
	}

	return handler(ctx)
}

// ListMethods returns all registered RPC methods.
func (rpc *RPCRegistry) ListMethods() []string {
	rpc.mu.RLock()
	defer rpc.mu.RUnlock()

	methods := make([]string, 0, len(rpc.handlers))
	for m := range rpc.handlers {
		methods = append(methods, m)
	}
	return methods
}
