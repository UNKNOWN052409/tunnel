// Package observability provides structured logging, metrics, health checks,
// and tracing for the Fabric Runtime.
package observability

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Sink is the output destination for log entries.
type Sink interface {
	Write(entry LogEntry) error
	Flush() error
	Close() error
}

// LogEntry is a structured log record.
type LogEntry struct {
	Time      time.Time
	Level     core.LogLevel
	Component string
	Message   string
	Fields    map[string]interface{}
	Error     error
	Goroutine uint64
	TraceID   string
	File      string
	Line      int
}

// StreamSink writes log entries to an io.Writer in JSON format.
type StreamSink struct {
	w  io.Writer
	mu sync.Mutex
}

// NewStreamSink creates a new writer sink.
func NewStreamSink(w io.Writer) *StreamSink {
	if w == nil {
		w = os.Stdout
	}
	return &StreamSink{w: w}
}

// Write serializes a log entry as JSON and writes it.
func (s *StreamSink) Write(entry LogEntry) error {
	line := formatLogEntry(entry)
	s.mu.Lock()
	_, err := fmt.Fprintln(s.w, line)
	s.mu.Unlock()
	return err
}

// Flush is a no-op for stream sinks.
func (s *StreamSink) Flush() error { return nil }

// Close is a no-op for stream sinks.
func (s *StreamSink) Close() error { return nil }

// MultiSink fans out log entries to multiple sinks.
type MultiSink struct {
	sinks []Sink
}

// NewMultiSink creates a multi-sink from the given sinks.
func NewMultiSink(sinks ...Sink) *MultiSink {
	return &MultiSink{sinks: sinks}
}

func (m *MultiSink) Write(entry LogEntry) error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.Write(entry); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (m *MultiSink) Flush() error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.Flush(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (m *MultiSink) Close() error {
	var lastErr error
	for _, s := range m.sinks {
		if err := s.Close(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

// Logger provides leveled, structured logging.
type Logger struct {
	level     core.LogLevel
	component string
	sink      Sink
	debug     bool
	context   ContextData // optional context enrichment, zero-value = disabled
}

// NewLogger creates a new logger.
func NewLogger(component string, level core.LogLevel, sink Sink) *Logger {
	return &Logger{
		level:     level,
		component: component,
		sink:      sink,
	}
}

// WithContext returns a copy of the Logger that enriches every log entry
// with context data (trace ID, span ID, correlation IDs, etc.).
// This is additive — the underlying sink and level are unchanged.
func (l *Logger) WithContext(ctx context.Context) *Logger {
	if ctx == nil {
		return l
	}
	cd := ExtractContextData(ctx)
	return &Logger{
		level:     l.level,
		component: l.component,
		sink:      l.sink,
		debug:     l.debug,
		context:   cd,
	}
}

// SetDebug enables debug mode (adds file:line to entries).
func (l *Logger) SetDebug(enabled bool) { l.debug = enabled }

// Debug logs at DEBUG level.
func (l *Logger) Debug(msg string, kv ...any) {
	if l.level > core.LogLevelDebug {
		return
	}
	l.log(core.LogLevelDebug, msg, nil, kv...)
}

// Info logs at INFO level.
func (l *Logger) Info(msg string, kv ...any) {
	if l.level > core.LogLevelInfo {
		return
	}
	l.log(core.LogLevelInfo, msg, nil, kv...)
}

// Warn logs at WARN level.
func (l *Logger) Warn(msg string, err error, kv ...any) {
	if l.level > core.LogLevelWarn {
		return
	}
	l.log(core.LogLevelWarn, msg, err, kv...)
}

// Error logs at ERROR level.
func (l *Logger) Error(msg string, err error, kv ...any) {
	if l.level > core.LogLevelError {
		return
	}
	l.log(core.LogLevelError, msg, err, kv...)
}

// Fatal logs at FATAL level and then triggers a runtime stack dump.
func (l *Logger) Fatal(msg string, err error, kv ...any) {
	l.log(core.LogLevelFatal, msg, err, kv...)
	l.sink.Flush()
}

func (l *Logger) log(level core.LogLevel, msg string, err error, kv ...any) {
	fields := make(map[string]interface{})
	for i := 0; i < len(kv); i += 2 {
		if i+1 < len(kv) {
			key, ok := kv[i].(string)
			if ok {
				fields[key] = kv[i+1]
			}
		}
	}

	// Merge context fields into log entry fields if present
	if l.context.TraceID != "" {
		fields["trace_id"] = l.context.TraceID
	}
	if l.context.SpanID != "" {
		fields["span_id"] = l.context.SpanID
	}
	if l.context.CorrelationID != "" {
		fields["correlation_id"] = l.context.CorrelationID
	}
	if l.context.RequestID != "" {
		fields["request_id"] = l.context.RequestID
	}
	if l.context.SessionID != "" {
		fields["session_id"] = l.context.SessionID
	}
	if l.context.ConnectionID != "" {
		fields["connection_id"] = l.context.ConnectionID
	}
	if l.context.ComponentID != "" {
		fields["component_id"] = l.context.ComponentID
	}
	if l.context.NodeID != "" {
		fields["node_id"] = l.context.NodeID
	}
	if l.context.PluginID != "" {
		fields["plugin_id"] = l.context.PluginID
	}

	entry := LogEntry{
		Time:      time.Now(),
		Level:     level,
		Component: l.component,
		Message:   msg,
		Fields:    fields,
		Error:     err,
	}

	if l.context.TraceID != "" {
		entry.TraceID = l.context.TraceID
	}

	if l.debug {
		_, file, line, ok := runtime.Caller(2)
		if ok {
			entry.File = file
			entry.Line = line
		}
	}

	l.sink.Write(entry)
}

// formatLogEntry produces a compact JSON log line.
func formatLogEntry(e LogEntry) string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf(`{"t":"%s","l":"%s","c":"%s","m":%s`,
		e.Time.Format(time.RFC3339Nano),
		e.Level.String(),
		e.Component,
		jsonString(e.Message)))

	if e.Error != nil {
		b.WriteString(fmt.Sprintf(`,"err":%s`, jsonString(e.Error.Error())))
	}
	if e.File != "" {
		b.WriteString(fmt.Sprintf(`,"file":"%s:%d"`, e.File, e.Line))
	}
	if len(e.Fields) > 0 {
		b.WriteString(`,"fields":{`)
		first := true
		for k, v := range e.Fields {
			if !first {
				b.WriteByte(',')
			}
			first = false
			b.WriteString(fmt.Sprintf(`%s:%v`, jsonString(k), v))
		}
		b.WriteByte('}')
	}
	b.WriteByte('}')
	return b.String()
}

func jsonString(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
}

// GlobalLogger provides a package-level logger for early bootstrap.
var globalLogger atomic.Value

func init() {
	SetGlobalLogger(NewLogger("bootstrap", core.LogLevelInfo, NewStreamSink(os.Stdout)))
}

// SetGlobalLogger sets the package-level logger.
func SetGlobalLogger(l *Logger) {
	globalLogger.Store(l)
}

// GlobalLogger returns the package-level logger.
func GlobalLogger() *Logger {
	l, _ := globalLogger.Load().(*Logger)
	return l
}
