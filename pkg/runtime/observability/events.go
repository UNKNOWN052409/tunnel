package observability

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Event Priority
// ──────────────────────────────────────────────

// EventPriority defines the urgency of an event.
type EventPriority int8

const (
	EventPriorityCritical EventPriority = 0 // Must not be dropped; immediate attention
	EventPriorityHigh     EventPriority = 1 // Important; should be processed quickly
	EventPriorityNormal   EventPriority = 2 // Default priority
	EventPriorityLow      EventPriority = 3 // Informational; can be sampled
	EventPriorityBackground EventPriority = 4 // Best-effort; may be dropped under load
)

func (p EventPriority) String() string {
	switch p {
	case EventPriorityCritical:
		return "CRITICAL"
	case EventPriorityHigh:
		return "HIGH"
	case EventPriorityNormal:
		return "NORMAL"
	case EventPriorityLow:
		return "LOW"
	case EventPriorityBackground:
		return "BACKGROUND"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Event Registry
// ──────────────────────────────────────────────

// EventTypeInfo describes a registered event type.
type EventTypeInfo struct {
	Type        EventType      `json:"type"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Source      string         `json:"source"`   // subsystem that emits this type
	Priority    EventPriority  `json:"priority"`
	Retention   time.Duration  `json:"retention"` // how long to keep in retention buffer
}

// EventRegistry maintains metadata about all event types.
type EventRegistry struct {
	mu     sync.RWMutex
	types  map[EventType]EventTypeInfo
	byName map[string]EventType
}

// NewEventRegistry creates an empty event registry.
func NewEventRegistry() *EventRegistry {
	return &EventRegistry{
		types:  make(map[EventType]EventTypeInfo),
		byName: make(map[string]EventType),
	}
}

// Register adds an event type to the registry.
func (er *EventRegistry) Register(info EventTypeInfo) error {
	er.mu.Lock()
	defer er.mu.Unlock()

	if _, exists := er.types[info.Type]; exists {
		return fmt.Errorf("event type %d already registered", info.Type)
	}
	if _, exists := er.byName[info.Name]; exists {
		return fmt.Errorf("event name %s already registered", info.Name)
	}
	er.types[info.Type] = info
	er.byName[info.Name] = info.Type
	return nil
}

// Lookup returns info for the given event type.
func (er *EventRegistry) Lookup(typ EventType) (EventTypeInfo, bool) {
	er.mu.RLock()
	defer er.mu.RUnlock()
	info, ok := er.types[typ]
	return info, ok
}

// LookupByName returns the event type for the given name.
func (er *EventRegistry) LookupByName(name string) (EventType, bool) {
	er.mu.RLock()
	defer er.mu.RUnlock()
	typ, ok := er.byName[name]
	return typ, ok
}

// List returns all registered event types.
func (er *EventRegistry) List() []EventTypeInfo {
	er.mu.RLock()
	defer er.mu.RUnlock()
	result := make([]EventTypeInfo, 0, len(er.types))
	for _, info := range er.types {
		result = append(result, info)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Type < result[j].Type
	})
	return result
}

// ──────────────────────────────────────────────
// Extended Event (with new fields)
// ──────────────────────────────────────────────

// ExtendedEvent extends the base Event with priority, correlation, and
// component identity fields. It is backward-compatible — the original
// Event struct remains unchanged, and new code uses ExtendedEvent.
type ExtendedEvent struct {
	Type          EventType      `json:"type"`
	Source        string         `json:"source"`
	Timestamp     time.Time      `json:"timestamp"`
	Payload       interface{}    `json:"payload,omitempty"`

	// New fields (Phase 14)
	Priority      EventPriority  `json:"priority,omitempty"`
	CorrelationID string         `json:"correlation_id,omitempty"`
	ComponentID   string         `json:"component_id,omitempty"`
	NodeID        string         `json:"node_id,omitempty"`
	PluginID      string         `json:"plugin_id,omitempty"`
	SessionID     string         `json:"session_id,omitempty"`
	RequestID     string         `json:"request_id,omitempty"`
	TraceID       string         `json:"trace_id,omitempty"`
	SpanID        string         `json:"span_id,omitempty"`
}

// ToEvent converts an ExtendedEvent to a basic Event for backward compatibility.
func (ee *ExtendedEvent) ToEvent() Event {
	return Event{
		Type:      ee.Type,
		Source:    ee.Source,
		Timestamp: ee.Timestamp,
		Payload:   ee.Payload,
	}
}

// ──────────────────────────────────────────────
// Event Filter
// ──────────────────────────────────────────────

// EventFilter defines criteria for filtering events.
type EventFilter struct {
	Types         []EventType      `json:"types,omitempty"`
	MinPriority   EventPriority    `json:"min_priority,omitempty"`
	MaxPriority   EventPriority    `json:"max_priority,omitempty"`
	Sources       []string         `json:"sources,omitempty"`
	ComponentIDs  []string         `json:"component_ids,omitempty"`
	NodeIDs       []string         `json:"node_ids,omitempty"`
	PluginIDs     []string         `json:"plugin_ids,omitempty"`
	CorrelationID string           `json:"correlation_id,omitempty"`
	Since         time.Time        `json:"since,omitempty"`
	Until         time.Time        `json:"until,omitempty"`
	Search        string           `json:"search,omitempty"`
}

// Matches returns true if the extended event matches all filter criteria.
func (ef *EventFilter) Matches(ee ExtendedEvent) bool {
	if len(ef.Types) > 0 {
		found := false
		for _, t := range ef.Types {
			if ee.Type == t {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if len(ef.Sources) > 0 {
		found := false
		for _, s := range ef.Sources {
			if ee.Source == s {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if ef.CorrelationID != "" && ee.CorrelationID != ef.CorrelationID {
		return false
	}
	if !ef.Since.IsZero() && ee.Timestamp.Before(ef.Since) {
		return false
	}
	if !ef.Until.IsZero() && ee.Timestamp.After(ef.Until) {
		return false
	}
	if ef.Search != "" {
		jsonBytes, err := json.Marshal(ee)
		if err == nil && !strings.Contains(strings.ToLower(string(jsonBytes)), strings.ToLower(ef.Search)) {
			return false
		}
	}
	return true
}

// ──────────────────────────────────────────────
// Event Retention Buffer
// ──────────────────────────────────────────────

// EventRetention maintains a ring buffer with per-type max counts and TTL.
type EventRetention struct {
	mu       sync.RWMutex
	events   []ExtendedEvent
	maxSize  int
	nextIdx  int
	count    int
	perType  map[EventType]int  // per-type count for quota enforcement
	typeMax  map[EventType]int  // per-type max (0 = unlimited)
	ttl      time.Duration
	emitted  atomic.Int64
	dropped  atomic.Int64
}

// NewEventRetention creates an event retention buffer.
func NewEventRetention(maxSize int, ttl time.Duration) *EventRetention {
	if maxSize <= 0 {
		maxSize = 10000
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	return &EventRetention{
		events:  make([]ExtendedEvent, maxSize),
		maxSize: maxSize,
		perType: make(map[EventType]int),
		typeMax: make(map[EventType]int),
		ttl:     ttl,
	}
}

// SetTypeMax sets the maximum number of events of a given type to retain.
func (er *EventRetention) SetTypeMax(typ EventType, max int) {
	er.mu.Lock()
	defer er.mu.Unlock()
	er.typeMax[typ] = max
}

// Record stores an event in the retention buffer.
func (er *EventRetention) Record(ee ExtendedEvent) {
	er.mu.Lock()
	defer er.mu.Unlock()

	// Check per-type max
	if max, ok := er.typeMax[ee.Type]; ok && max > 0 {
		if er.perType[ee.Type] >= max {
			er.dropped.Add(1)
			return
		}
	}

	er.events[er.nextIdx] = ee
	er.nextIdx = (er.nextIdx + 1) % er.maxSize
	if er.count < er.maxSize {
		er.count++
	}
	er.perType[ee.Type]++
	er.emitted.Add(1)
}

// Query returns events matching the given filter.
func (er *EventRetention) Query(filter EventFilter, limit int) []ExtendedEvent {
	er.mu.RLock()
	defer er.mu.RUnlock()

	if limit <= 0 || limit > 1000 {
		limit = 1000
	}

	result := make([]ExtendedEvent, 0, limit)
	now := time.Now()

	for i := 0; i < er.count && len(result) < limit; i++ {
		idx := (er.nextIdx - 1 - i + er.maxSize) % er.maxSize
		ee := er.events[idx]

		// Check TTL
		if er.ttl > 0 && now.Sub(ee.Timestamp) > er.ttl {
			continue
		}

		if filter.Matches(ee) {
			result = append(result, ee)
		}
	}
	return result
}

// Stats returns retention buffer statistics.
func (er *EventRetention) Stats() (stored, emitted, dropped int64) {
	er.mu.RLock()
	stored = int64(er.count)
	er.mu.RUnlock()
	return stored, er.emitted.Load(), er.dropped.Load()
}

// ──────────────────────────────────────────────
// Event Replay
// ──────────────────────────────────────────────

// EventReplay supports replaying events from the retention buffer
// through a handler function.
type EventReplay struct {
	retention *EventRetention
}

// NewEventReplay creates an event replayer.
func NewEventReplay(retention *EventRetention) *EventReplay {
	return &EventReplay{retention: retention}
}

// Replay replays events matching the given filter through the handler.
// The handler is called synchronously for each event.
func (er *EventReplay) Replay(filter EventFilter, handler func(ExtendedEvent)) int {
	events := er.retention.Query(filter, 0)
	count := 0
	for _, ee := range events {
		handler(ee)
		count++
	}
	return count
}

// ReplayByCorrelationID replays all events with the given correlation ID.
func (er *EventReplay) ReplayByCorrelationID(correlationID string, handler func(ExtendedEvent)) int {
	filter := EventFilter{CorrelationID: correlationID}
	return er.Replay(filter, handler)
}

// ──────────────────────────────────────────────
// Phase 14 Event Types
// ──────────────────────────────────────────────

// Phase 14 event type ranges:
// 100-199: DCFE (existing)
// 200-299: Resilience (existing)
// 300-399: Orchestration (existing)
// 400-499: Observability & Telemetry
// 500-599: Profiling
// 600-699: Diagnostics
// 700-799: Alerting
// 800-899: Performance
// 900-999: Security (tracing extensions)

const (
	// Observability & Telemetry events (400-499)
	EventSpanStarted    EventType = 400 + iota
	EventSpanEnded
	EventTraceSampled
	EventLogFlushed
	EventLogDropped
	EventLogLevelChanged

	// Profiling events (500-599)
	EventProfileCaptured   EventType = 500 + iota
	EventProfileTriggered
	EventProfileStoreFull

	// Diagnostics events (600-699)
	EventSnapshotTaken     EventType = 600 + iota
	EventCrashDetected
	EventDiagnosticError
	EventStateDumpCreated

	// Alerting events (700-799)
	EventAlertFired        EventType = 700 + iota
	EventAlertResolved
	EventAlertRuleAdded
	EventAlertRuleRemoved
	EventAlertSinkAdded
	EventAlertStorm

	// Performance events (800-899)
	EventPerformanceSample EventType = 800 + iota
	EventRetentionPurge
	EventThresholdExceeded

	// Tracing extension events (900-999)
	EventSecurityTrace     EventType = 900 + iota
	EventAccessAudit
)

// RegisterPhase14Events registers all Phase 14 event types with the registry.
func RegisterPhase14Events(reg *EventRegistry) error {
	events := []EventTypeInfo{
		{EventSpanStarted, "SPAN_STARTED", "A trace span was started", "tracing", EventPriorityNormal, 5 * time.Minute},
		{EventSpanEnded, "SPAN_ENDED", "A trace span was completed", "tracing", EventPriorityNormal, 5 * time.Minute},
		{EventTraceSampled, "TRACE_SAMPLED", "A trace decision was made by the sampler", "tracing", EventPriorityLow, 1 * time.Minute},
		{EventLogFlushed, "LOG_FLUSHED", "Log buffer was flushed", "logging", EventPriorityLow, 1 * time.Minute},
		{EventLogDropped, "LOG_DROPPED", "Log entries were dropped due to backpressure", "logging", EventPriorityHigh, 10 * time.Minute},
		{EventLogLevelChanged, "LOG_LEVEL_CHANGED", "Log level was changed", "logging", EventPriorityNormal, 30 * time.Minute},
		{EventProfileCaptured, "PROFILE_CAPTURED", "A profile was captured and stored", "profiling", EventPriorityNormal, 10 * time.Minute},
		{EventProfileTriggered, "PROFILE_TRIGGERED", "A profile capture was triggered", "profiling", EventPriorityLow, 5 * time.Minute},
		{EventProfileStoreFull, "PROFILE_STORE_FULL", "Profile store reached capacity", "profiling", EventPriorityHigh, 5 * time.Minute},
		{EventSnapshotTaken, "SNAPSHOT_TAKEN", "A runtime snapshot was taken", "diagnostics", EventPriorityNormal, 30 * time.Minute},
		{EventCrashDetected, "CRASH_DETECTED", "A runtime crash was detected and recorded", "diagnostics", EventPriorityCritical, 24 * time.Hour},
		{EventDiagnosticError, "DIAGNOSTIC_ERROR", "A diagnostic operation failed", "diagnostics", EventPriorityHigh, 10 * time.Minute},
		{EventStateDumpCreated, "STATE_DUMP_CREATED", "A state dump was created", "diagnostics", EventPriorityLow, 10 * time.Minute},
		{EventAlertFired, "ALERT_FIRED", "An alert rule fired", "alerting", EventPriorityHigh, 1 * time.Hour},
		{EventAlertResolved, "ALERT_RESOLVED", "An alert was resolved", "alerting", EventPriorityNormal, 30 * time.Minute},
		{EventAlertRuleAdded, "ALERT_RULE_ADDED", "An alert rule was registered", "alerting", EventPriorityLow, 10 * time.Minute},
		{EventAlertRuleRemoved, "ALERT_RULE_REMOVED", "An alert rule was removed", "alerting", EventPriorityLow, 10 * time.Minute},
		{EventAlertSinkAdded, "ALERT_SINK_ADDED", "An alert sink was added", "alerting", EventPriorityLow, 10 * time.Minute},
		{EventAlertStorm, "ALERT_STORM", "Alert storm detected (high alert rate)", "alerting", EventPriorityCritical, 30 * time.Minute},
		{EventPerformanceSample, "PERFORMANCE_SAMPLE", "A performance sample was recorded", "performance", EventPriorityLow, 5 * time.Minute},
		{EventRetentionPurge, "RETENTION_PURGE", "Data retention purge was executed", "retention", EventPriorityNormal, 10 * time.Minute},
		{EventThresholdExceeded, "THRESHOLD_EXCEEDED", "A configured threshold was exceeded", "monitoring", EventPriorityNormal, 10 * time.Minute},
		{EventSecurityTrace, "SECURITY_TRACE", "Security trace event for auditing", "security", EventPriorityHigh, 1 * time.Hour},
		{EventAccessAudit, "ACCESS_AUDIT", "Access audit event recorded", "security", EventPriorityHigh, 1 * time.Hour},
	}

	for _, e := range events {
		if err := reg.Register(e); err != nil {
			return fmt.Errorf("register event %s: %w", e.Name, err)
		}
	}
	return nil
}

// ──────────────────────────────────────────────
// Event Correlation
// ──────────────────────────────────────────────

// EventCorrelator groups related events by correlation ID and provides
// aggregated views.
type EventCorrelator struct {
	mu          sync.RWMutex
	groups      map[string][]ExtendedEvent // correlation ID -> events
	maxPerGroup int
}

// NewEventCorrelator creates an event correlator.
func NewEventCorrelator(maxPerGroup int) *EventCorrelator {
	if maxPerGroup <= 0 {
		maxPerGroup = 100
	}
	return &EventCorrelator{
		groups:      make(map[string][]ExtendedEvent),
		maxPerGroup: maxPerGroup,
	}
}

// Record associates an event with its correlation ID.
func (ec *EventCorrelator) Record(ee ExtendedEvent) {
	if ee.CorrelationID == "" {
		return
	}
	ec.mu.Lock()
	defer ec.mu.Unlock()

	group := ec.groups[ee.CorrelationID]
	group = append(group, ee)
	if len(group) > ec.maxPerGroup {
		group = group[len(group)-ec.maxPerGroup:]
	}
	ec.groups[ee.CorrelationID] = group
}

// GetCorrelation returns all events for a given correlation ID.
func (ec *EventCorrelator) GetCorrelation(correlationID string) []ExtendedEvent {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	events := ec.groups[correlationID]
	result := make([]ExtendedEvent, len(events))
	copy(result, events)
	return result
}

// ListCorrelations returns all correlation IDs with their event counts.
func (ec *EventCorrelator) ListCorrelations() map[string]int {
	ec.mu.RLock()
	defer ec.mu.RUnlock()
	result := make(map[string]int, len(ec.groups))
	for id, events := range ec.groups {
		result[id] = len(events)
	}
	return result
}

// Prune removes correlation groups older than the given TTL.
func (ec *EventCorrelator) Prune(ttl time.Duration) int {
	ec.mu.Lock()
	defer ec.mu.Unlock()

	now := time.Now()
	removed := 0
	for id, events := range ec.groups {
		if len(events) == 0 {
			delete(ec.groups, id)
			continue
		}
		last := events[len(events)-1]
		if now.Sub(last.Timestamp) > ttl {
			delete(ec.groups, id)
			removed++
		}
	}
	return removed
}

// Ensure imported types are used.
var _ core.LogLevel
var _ = sort.Slice
