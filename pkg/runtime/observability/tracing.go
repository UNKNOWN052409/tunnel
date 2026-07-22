package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Span & Trace Types
// ──────────────────────────────────────────────

// SpanKind classifies the role of a span within a trace.
type SpanKind int8

const (
	SpanKindInternal  SpanKind = 0 // Internal operation within a component
	SpanKindProducer  SpanKind = 1 // Produces a message/event
	SpanKindConsumer  SpanKind = 2 // Consumes a message/event
	SpanKindServer    SpanKind = 3 // Server-side handling of a request
	SpanKindClient    SpanKind = 4 // Client-side outgoing request
	SpanKindLifecycle SpanKind = 5 // Component lifecycle event
)

func (k SpanKind) String() string {
	switch k {
	case SpanKindInternal:
		return "INTERNAL"
	case SpanKindProducer:
		return "PRODUCER"
	case SpanKindConsumer:
		return "CONSUMER"
	case SpanKindServer:
		return "SERVER"
	case SpanKindClient:
		return "CLIENT"
	case SpanKindLifecycle:
		return "LIFECYCLE"
	default:
		return "UNKNOWN"
	}
}

// TraceContext carries trace propagation metadata.
type TraceContext struct {
	TraceID    string `json:"trace_id"`
	SpanID     string `json:"span_id"`
	ParentSpanID string `json:"parent_span_id,omitempty"`
	Sampled    bool   `json:"sampled"`
}

// IsValid returns true if the trace context has both trace and span IDs.
func (t *TraceContext) IsValid() bool {
	return t.TraceID != "" && t.SpanID != ""
}

// TraceSpan represents a single span within a trace.
type TraceSpan struct {
	TraceContext
	StartTime time.Time            `json:"start_time"`
	EndTime   time.Time            `json:"end_time,omitempty"`
	Name      string               `json:"name"`
	Kind      SpanKind             `json:"kind"`
	Component string               `json:"component"`
	Tags      map[string]string    `json:"tags,omitempty"`
	Events    []SpanEvent          `json:"events,omitempty"`
	Status    SpanStatus           `json:"status"`
	Duration  time.Duration        `json:"duration_ns,omitempty"`
}

// SpanStatus represents the completion status of a span.
type SpanStatus int8

const (
	SpanStatusOK    SpanStatus = 0
	SpanStatusError SpanStatus = 1
)

func (s SpanStatus) String() string {
	switch s {
	case SpanStatusOK:
		return "OK"
	case SpanStatusError:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}

// SpanEvent is a timestamped annotation on a span.
type SpanEvent struct {
	Time    time.Time              `json:"time"`
	Name    string                 `json:"name"`
	Tags    map[string]string      `json:"tags,omitempty"`
}

// ──────────────────────────────────────────────
// Context Key
// ──────────────────────────────────────────────

type traceContextKey struct{}

// NewTraceContext creates a new TraceContext with generated IDs.
func NewTraceContext() *TraceContext {
	return &TraceContext{
		TraceID: generateID(16),
		SpanID:  generateID(8),
		Sampled: true,
	}
}

// NewTraceContextWithIDs creates a TraceContext with explicit IDs.
func NewTraceContextWithIDs(traceID, spanID string, sampled bool) *TraceContext {
	return &TraceContext{
		TraceID: traceID,
		SpanID:  spanID,
		Sampled: sampled,
	}
}

// WithTraceContext embeds a TraceContext in a context.
func WithTraceContext(ctx context.Context, tc *TraceContext) context.Context {
	return context.WithValue(ctx, traceContextKey{}, tc)
}

// TraceContextFrom retrieves a TraceContext from context, or nil.
func TraceContextFrom(ctx context.Context) *TraceContext {
	if ctx == nil {
		return nil
	}
	tc, _ := ctx.Value(traceContextKey{}).(*TraceContext)
	return tc
}

// TraceIDFrom returns the trace ID from context, or empty string.
func TraceIDFrom(ctx context.Context) string {
	tc := TraceContextFrom(ctx)
	if tc == nil {
		return ""
	}
	return tc.TraceID
}

// SpanIDFrom returns the span ID from context, or empty string.
func SpanIDFrom(ctx context.Context) string {
	tc := TraceContextFrom(ctx)
	if tc == nil {
		return ""
	}
	return tc.SpanID
}

// generateID produces a hex-encoded random ID of n bytes.
func generateID(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ──────────────────────────────────────────────
// Span Builder & Lifecycle
// ──────────────────────────────────────────────

// StartSpan creates a new child span from a parent context.
// If the context has no trace context, a new trace is started.
// The returned context contains the new span's trace context.
func StartSpan(ctx context.Context, name string, kind SpanKind, component string) (context.Context, *TraceSpan) {
	parent := TraceContextFrom(ctx)
	var tc *TraceContext
	if parent != nil && parent.IsValid() {
		tc = &TraceContext{
			TraceID:      parent.TraceID,
			SpanID:       generateID(8),
			ParentSpanID: parent.SpanID,
			Sampled:      parent.Sampled,
		}
	} else {
		tc = NewTraceContext()
	}

	span := &TraceSpan{
		TraceContext: *tc,
		StartTime:    time.Now(),
		Name:         name,
		Kind:         kind,
		Component:    component,
		Tags:         make(map[string]string),
	}

	newCtx := WithTraceContext(ctx, tc)
	return newCtx, span
}

// EndSpan completes a span, recording its duration and status.
func EndSpan(span *TraceSpan, status SpanStatus) {
	if span == nil {
		return
	}
	span.EndTime = time.Now()
	span.Duration = span.EndTime.Sub(span.StartTime)
	span.Status = status
}

// SpanAddEvent adds an annotation event to a span.
func SpanAddEvent(span *TraceSpan, name string, tags map[string]string) {
	if span == nil {
		return
	}
	span.Events = append(span.Events, SpanEvent{
		Time: time.Now(),
		Name: name,
		Tags: tags,
	})
}

// SpanSetTag sets a tag on a span.
func SpanSetTag(span *TraceSpan, key, value string) {
	if span == nil || span.Tags == nil {
		return
	}
	span.Tags[key] = value
}

// ──────────────────────────────────────────────
// Trace Sampler
// ──────────────────────────────────────────────

// TraceSampler decides whether a trace should be sampled.
type TraceSampler interface {
	// Sample returns true if the trace should be sampled.
	Sample(traceID string) bool
}

// AlwaysSampleSampler samples every trace.
type AlwaysSampleSampler struct{}

func (s *AlwaysSampleSampler) Sample(traceID string) bool { return true }

// NeverSampleSampler samples no traces.
type NeverSampleSampler struct{}

func (s *NeverSampleSampler) Sample(traceID string) bool { return false }

// ProbabilitySampler samples a fraction of traces (0.0-1.0).
type ProbabilitySampler struct {
	probability float64
}

// NewProbabilitySampler creates a sampler with the given probability.
func NewProbabilitySampler(probability float64) *ProbabilitySampler {
	if probability < 0 {
		probability = 0
	}
	if probability > 1 {
		probability = 1
	}
	return &ProbabilitySampler{probability: probability}
}

func (s *ProbabilitySampler) Sample(traceID string) bool {
	// Deterministic sampling based on traceID hash
	h := 0
	for _, c := range traceID {
		h = h*31 + int(c)
	}
	// Map hash to [0, 1)
	ratio := float64(h%10000) / 10000.0
	if ratio < 0 {
		ratio = -ratio
	}
	return ratio < s.probability
}

// RateLimitingSampler samples at most N traces per second.
type RateLimitingSampler struct {
	mu        sync.Mutex
	interval  time.Duration
	lastReset time.Time
	count     int
	maxPerSec int
}

// NewRateLimitingSampler creates a sampler that allows at most maxPerSec traces.
func NewRateLimitingSampler(maxPerSec int) *RateLimitingSampler {
	if maxPerSec <= 0 {
		maxPerSec = 10
	}
	return &RateLimitingSampler{
		interval:  time.Second,
		lastReset: time.Now(),
		maxPerSec: maxPerSec,
	}
}

func (s *RateLimitingSampler) Sample(traceID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	if now.Sub(s.lastReset) >= s.interval {
		s.count = 0
		s.lastReset = now
	}

	if s.count >= s.maxPerSec {
		return false
	}
	s.count++
	return true
}

// ──────────────────────────────────────────────
// Trace Store (in-memory ring buffer)
// ──────────────────────────────────────────────

// TraceStore maintains a ring buffer of completed spans.
type TraceStore struct {
	mu       sync.RWMutex
	spans    []*TraceSpan
	maxSize  int
	nextIdx  int
	count    int
	emitted  atomic.Int64
	dropped  atomic.Int64
}

// NewTraceStore creates a trace store with a max ring buffer size.
func NewTraceStore(maxSize int) *TraceStore {
	if maxSize <= 0 {
		maxSize = 10000
	}
	return &TraceStore{
		spans:   make([]*TraceSpan, maxSize),
		maxSize: maxSize,
	}
}

// RecordSpan stores a completed span in the ring buffer.
func (ts *TraceStore) RecordSpan(span *TraceSpan) {
	if span == nil {
		return
	}
	ts.mu.Lock()
	ts.spans[ts.nextIdx] = span
	ts.nextIdx = (ts.nextIdx + 1) % ts.maxSize
	if ts.count < ts.maxSize {
		ts.count++
	}
	ts.emitted.Add(1)
	ts.mu.Unlock()
}

// QuerySpans returns spans matching the given filter.
func (ts *TraceStore) QuerySpans(traceID, component string, since, until time.Time, limit int) []*TraceSpan {
	ts.mu.RLock()
	defer ts.mu.RUnlock()

	if limit <= 0 || limit > ts.maxSize {
		limit = 100
	}

	result := make([]*TraceSpan, 0, limit)
	for i := 0; i < ts.count && len(result) < limit; i++ {
		idx := (ts.nextIdx - 1 - i + ts.maxSize) % ts.maxSize
		span := ts.spans[idx]
		if span == nil {
			continue
		}
		if traceID != "" && span.TraceID != traceID {
			continue
		}
		if component != "" && span.Component != component {
			continue
		}
		if !since.IsZero() && span.StartTime.Before(since) {
			continue
		}
		if !until.IsZero() && span.StartTime.After(until) {
			continue
		}
		result = append(result, span)
	}
	return result
}

// Stats returns trace store statistics.
func (ts *TraceStore) Stats() (stored, emitted, dropped int64) {
	ts.mu.RLock()
	stored = int64(ts.count)
	ts.mu.RUnlock()
	return stored, ts.emitted.Load(), ts.dropped.Load()
}

// ──────────────────────────────────────────────
// Context helpers for correlation IDs
// ──────────────────────────────────────────────

type correlationIDKey struct{}
type requestIDKey struct{}
type sessionIDKey struct{}
type connectionIDKey struct{}
type componentIDKey struct{}
type nodeIDKey struct{}
type pluginIDKey struct{}

// WithCorrelationID embeds a correlation ID in the context.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationIDKey{}, id)
}

// CorrelationIDFrom returns the correlation ID from context.
func CorrelationIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(correlationIDKey{}).(string)
	return v
}

// WithRequestID embeds a request ID in the context.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestIDFrom returns the request ID from context.
func RequestIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(requestIDKey{}).(string)
	return v
}

// WithSessionID embeds a session ID in the context.
func WithSessionID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, sessionIDKey{}, id)
}

// SessionIDFrom returns the session ID from context.
func SessionIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(sessionIDKey{}).(string)
	return v
}

// WithConnectionID embeds a connection ID in the context.
func WithConnectionID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, connectionIDKey{}, id)
}

// ConnectionIDFrom returns the connection ID from context.
func ConnectionIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(connectionIDKey{}).(string)
	return v
}

// WithComponentID embeds a component ID in the context.
func WithComponentID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, componentIDKey{}, id)
}

// ComponentIDFrom returns the component ID from context.
func ComponentIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(componentIDKey{}).(string)
	return v
}

// WithNodeID embeds a node ID in the context.
func WithNodeID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, nodeIDKey{}, id)
}

// NodeIDFrom returns the node ID from context.
func NodeIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(nodeIDKey{}).(string)
	return v
}

// WithPluginID embeds a plugin ID in the context.
func WithPluginID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, pluginIDKey{}, id)
}

// PluginIDFrom returns the plugin ID from context.
func PluginIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(pluginIDKey{}).(string)
	return v
}

// ──────────────────────────────────────────────
// ContextData bundles all context fields for logging
// ──────────────────────────────────────────────

// ContextData aggregates all trace, correlation, and identity fields
// extracted from a context for use in log entries.
type ContextData struct {
	TraceID       string `json:"trace_id,omitempty"`
	SpanID        string `json:"span_id,omitempty"`
	ParentSpanID  string `json:"parent_span_id,omitempty"`
	CorrelationID string `json:"correlation_id,omitempty"`
	RequestID     string `json:"request_id,omitempty"`
	SessionID     string `json:"session_id,omitempty"`
	ConnectionID  string `json:"connection_id,omitempty"`
	ComponentID   string `json:"component_id,omitempty"`
	NodeID        string `json:"node_id,omitempty"`
	PluginID      string `json:"plugin_id,omitempty"`
}

// ExtractContextData extracts all context fields from a context.
func ExtractContextData(ctx context.Context) ContextData {
	if ctx == nil {
		return ContextData{}
	}
	tc := TraceContextFrom(ctx)
	cd := ContextData{
		CorrelationID: CorrelationIDFrom(ctx),
		RequestID:     RequestIDFrom(ctx),
		SessionID:     SessionIDFrom(ctx),
		ConnectionID:  ConnectionIDFrom(ctx),
		ComponentID:   ComponentIDFrom(ctx),
		NodeID:        NodeIDFrom(ctx),
		PluginID:      PluginIDFrom(ctx),
	}
	if tc != nil {
		cd.TraceID = tc.TraceID
		cd.SpanID = tc.SpanID
		cd.ParentSpanID = tc.ParentSpanID
	}
	return cd
}

// ──────────────────────────────────────────────
// Ring Buffer Log Sink
// ──────────────────────────────────────────────

// RingBufferSink is an in-memory ring buffer of log entries for
// recent-log access (e.g., for diagnostics or API queries).
type RingBufferSink struct {
	mu      sync.RWMutex
	entries []LogEntry
	maxSize int
	nextIdx int
	count   int
}

// NewRingBufferSink creates a ring buffer log sink with the given capacity.
func NewRingBufferSink(maxSize int) *RingBufferSink {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &RingBufferSink{
		entries: make([]LogEntry, maxSize),
		maxSize: maxSize,
	}
}

// Write stores a log entry in the ring buffer (non-blocking).
func (r *RingBufferSink) Write(entry LogEntry) error {
	r.mu.Lock()
	r.entries[r.nextIdx] = entry
	r.nextIdx = (r.nextIdx + 1) % r.maxSize
	if r.count < r.maxSize {
		r.count++
	}
	r.mu.Unlock()
	return nil
}

// Flush is a no-op for ring buffer sinks.
func (r *RingBufferSink) Flush() error { return nil }

// Close is a no-op for ring buffer sinks.
func (r *RingBufferSink) Close() error { return nil }

// Entries returns the most recent n entries (or all if n <= 0).
func (r *RingBufferSink) Entries(n int) []LogEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if n <= 0 || n > r.count {
		n = r.count
	}
	result := make([]LogEntry, 0, n)
	for i := 0; i < n; i++ {
		idx := (r.nextIdx - 1 - i + r.maxSize) % r.maxSize
		if idx < len(r.entries) {
			result = append(result, r.entries[idx])
		}
	}
	return result
}

// Len returns the number of entries currently stored.
func (r *RingBufferSink) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count
}

// FilteredEntries returns entries matching the given level and component.
func (r *RingBufferSink) FilteredEntries(level core.LogLevel, component string, max int) []LogEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if max <= 0 {
		max = 100
	}
	result := make([]LogEntry, 0, max)
	for i := 0; i < r.count && len(result) < max; i++ {
		idx := (r.nextIdx - 1 - i + r.maxSize) % r.maxSize
		entry := r.entries[idx]
		if level != core.LogLevelDebug && entry.Level > level {
			continue
		}
		if component != "" && entry.Component != component {
			continue
		}
		result = append(result, entry)
	}
	return result
}

// ──────────────────────────────────────────────
// Sampled Log Sink
// ──────────────────────────────────────────────

// SampledLogSink wraps another Sink and drops a configurable fraction
// of log entries below a given level threshold. Always passes FATAL
// and ERROR entries through.
type SampledLogSink struct {
	wrapped    Sink
	sampleRate float64   // 0.0 = none, 1.0 = all
	threshold  core.LogLevel // entries below this level are sampled
	count      atomic.Int64
	dropped    atomic.Int64
}

// NewSampledLogSink creates a sampled log sink wrapper.
// sampleRate: 0.0 (none) to 1.0 (all).
// threshold: entries below this level are sampled; at/above always pass.
func NewSampledLogSink(wrapped Sink, sampleRate float64, threshold core.LogLevel) *SampledLogSink {
	if sampleRate < 0 {
		sampleRate = 0
	}
	if sampleRate > 1 {
		sampleRate = 1
	}
	return &SampledLogSink{
		wrapped:    wrapped,
		sampleRate: sampleRate,
		threshold:  threshold,
	}
}

func (s *SampledLogSink) Write(entry LogEntry) error {
	s.count.Add(1)
	// Always pass FATAL, ERROR, and at-threshold entries
	if entry.Level >= s.threshold {
		return s.wrapped.Write(entry)
	}
	// Sample below-threshold entries
	h := 0
	for _, c := range entry.Message {
		h = h*31 + int(c)
	}
	ratio := math.Abs(float64(h%10000) / 10000.0)
	if ratio < s.sampleRate {
		return s.wrapped.Write(entry)
	}
	s.dropped.Add(1)
	return nil
}

func (s *SampledLogSink) Flush() error  { return s.wrapped.Flush() }
func (s *SampledLogSink) Close() error  { return s.wrapped.Close() }

// Stats returns processed and dropped counts.
func (s *SampledLogSink) Stats() (total, dropped int64) {
	return s.count.Load(), s.dropped.Load()
}

// ──────────────────────────────────────────────
// Sensitive Data Filter
// ──────────────────────────────────────────────

// SensitiveDataFilter wraps a Sink and redacts sensitive fields
// from log entries before passing them through.
type SensitiveDataFilter struct {
	wrapped Sink
	patterns []string // field name patterns to redact
}

// DefaultSensitivePatterns lists field names that commonly contain
// sensitive data and should be redacted from log entries.
var DefaultSensitivePatterns = []string{
	"password", "passwd", "secret", "token", "api_key", "apikey",
	"authorization", "auth", "private_key", "privatekey", "key_material",
	"certificate", "credential", "credit_card", "ssn", "jwt",
	"access_token", "refresh_token", "session_token",
}

// NewSensitiveDataFilter creates a filter wrapping the given sink.
func NewSensitiveDataFilter(wrapped Sink, patterns []string) *SensitiveDataFilter {
	if patterns == nil {
		patterns = DefaultSensitivePatterns
	}
	return &SensitiveDataFilter{
		wrapped:  wrapped,
		patterns: patterns,
	}
}

func (f *SensitiveDataFilter) Write(entry LogEntry) error {
	// Redact sensitive fields from the entry
	if len(entry.Fields) > 0 {
		for _, pattern := range f.patterns {
			for key := range entry.Fields {
				if strings.Contains(strings.ToLower(key), strings.ToLower(pattern)) {
					entry.Fields[key] = "[REDACTED]"
				}
			}
		}
	}
	// Also redact error messages that may contain sensitive data
	if entry.Error != nil {
		errStr := entry.Error.Error()
		for _, pattern := range f.patterns {
			if strings.Contains(strings.ToLower(errStr), strings.ToLower(pattern)) {
				entry.Error = fmt.Errorf("[REDACTED]")
				break
			}
		}
	}
	return f.wrapped.Write(entry)
}

func (f *SensitiveDataFilter) Flush() error  { return f.wrapped.Flush() }
func (f *SensitiveDataFilter) Close() error  { return f.wrapped.Close() }

// ──────────────────────────────────────────────
// NoopSink for testing
// ──────────────────────────────────────────────

// NoopSink discards all log entries.
func NewNoopSink() *NoopSink { return &NoopSink{} }
type NoopSink struct{}

func (n *NoopSink) Write(entry LogEntry) error { return nil }
func (n *NoopSink) Flush() error                { return nil }
func (n *NoopSink) Close() error                { return nil }

// Ensure imports used across files in this package.
var _ = ContextData{}
