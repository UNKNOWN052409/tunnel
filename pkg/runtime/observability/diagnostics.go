package observability

import (
	"context"
	"fmt"
	"reflect"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Diagnosable Interface
// ──────────────────────────────────────────────

// Diagnosable is implemented by runtime subsystems to expose diagnostic
// information through the diagnostics engine.
type Diagnosable interface {
	// DiagnosticName returns a short name for this subsystem.
	DiagnosticName() string
	// DiagnosticSnapshot returns a snapshot of the subsystem's current state.
	DiagnosticSnapshot(ctx context.Context) (interface{}, error)
	// DiagnosticHealth returns the current health status.
	DiagnosticHealth(ctx context.Context) DiagnosticHealth
}

// DiagnosticHealth describes a subsystem's health at a point in time.
type DiagnosticHealth struct {
	Name      string        `json:"name"`
	Status    string        `json:"status"` // "ok", "degraded", "critical", "unknown"
	Message   string        `json:"message,omitempty"`
	LastCheck time.Time     `json:"last_check"`
	Latency   time.Duration `json:"latency_ns,omitempty"`
}

// ──────────────────────────────────────────────
// Snapshot Types
// ──────────────────────────────────────────────

// RuntimeSnapshot is a complete snapshot of the runtime state.
type RuntimeSnapshot struct {
	Time         time.Time              `json:"time"`
	Runtime      string                 `json:"runtime"`
	Phase        string                 `json:"phase"`
	Uptime       time.Duration          `json:"uptime_ns"`
	GoVersion    string                 `json:"go_version"`
	NumCPU       int                    `json:"num_cpu"`
	NumGoroutine int                    `json:"num_goroutine"`
	Memory       RuntimeMetricsSnapshot `json:"memory"`
	Subsystems   map[string]interface{} `json:"subsystems,omitempty"`
	Errors       []string               `json:"errors,omitempty"`
}

// StateDump is a serialized representation of runtime state.
type StateDump struct {
	Time        time.Time              `json:"time"`
	Config      interface{}            `json:"config,omitempty"`
	Subsystems  map[string]interface{} `json:"subsystems,omitempty"`
	Connections interface{}            `json:"connections,omitempty"`
	Sessions    interface{}            `json:"sessions,omitempty"`
	Plugins     interface{}            `json:"plugins,omitempty"`
}

// ──────────────────────────────────────────────
// Crash Report Types
// ──────────────────────────────────────────────

// CrashClassification categorizes the type of crash.
type CrashClassification string

const (
	CrashPanic      CrashClassification = "PANIC"
	CrashOOM        CrashClassification = "OUT_OF_MEMORY"
	CrashDeadlock   CrashClassification = "DEADLOCK"
	CrashNilPointer CrashClassification = "NIL_POINTER"
	CrashSignal     CrashClassification = "OS_SIGNAL"
	CrashFatalError CrashClassification = "FATAL_ERROR"
	CrashUnknown    CrashClassification = "UNKNOWN"
)

// CrashReport captures information about a runtime crash.
type CrashReport struct {
	Time           time.Time              `json:"time"`
	Classification CrashClassification    `json:"classification"`
	Message        string                 `json:"message,omitempty"`
	StackTrace     string                 `json:"stack_trace,omitempty"`
	GoVersion      string                 `json:"go_version"`
	NumGoroutine   int                    `json:"num_goroutine"`
	Memory         RuntimeMetricsSnapshot `json:"memory,omitempty"`
	SubsystemState map[string]string      `json:"subsystem_state,omitempty"`
	RecentLogs     []LogEntry             `json:"recent_logs,omitempty"`
	BuildInfo      string                 `json:"build_info,omitempty"`
	PanicValue     interface{}            `json:"panic_value,omitempty"`
}

// classifyCrash attempts to classify a crash from its panic value and message.
func classifyCrash(panicValue interface{}, message string) CrashClassification {
	if panicValue != nil {
		msg := fmt.Sprintf("%v", panicValue)
		if strings.Contains(msg, "nil pointer") || strings.Contains(msg, "nil map") {
			return CrashNilPointer
		}
		if strings.Contains(msg, "out of memory") || strings.Contains(msg, "cannot allocate") {
			return CrashOOM
		}
		if strings.Contains(msg, "deadlock") || strings.Contains(msg, "all goroutines are asleep") {
			return CrashDeadlock
		}
		if strings.Contains(msg, "fatal error") {
			return CrashFatalError
		}
		return CrashPanic
	}
	if strings.Contains(message, "signal:") {
		return CrashSignal
	}
	return CrashUnknown
}

// ──────────────────────────────────────────────
// Diagnostics Engine
// ──────────────────────────────────────────────

// DiagnosticsEngine is the central diagnostics coordinator. It manages
// registrations of Diagnosable subsystems, produces snapshots, state dumps,
// health reports, and crash reports.
type DiagnosticsEngine struct {
	mu           sync.RWMutex
	subsystems   map[string]Diagnosable
	snapshots    []RuntimeSnapshot
	maxSnapshots int
	startTime    time.Time
	crashStore   *CrashStore
}

// NewDiagnosticsEngine creates a diagnostics engine.
func NewDiagnosticsEngine(maxSnapshots int) *DiagnosticsEngine {
	if maxSnapshots <= 0 {
		maxSnapshots = 50
	}
	return &DiagnosticsEngine{
		subsystems:   make(map[string]Diagnosable),
		snapshots:    make([]RuntimeSnapshot, 0, 10),
		maxSnapshots: maxSnapshots,
		startTime:    time.Now(),
		crashStore:   NewCrashStore(20),
	}
}

// RegisterSubsystem registers a subsystem as diagnosable.
func (de *DiagnosticsEngine) RegisterSubsystem(d Diagnosable) {
	de.mu.Lock()
	defer de.mu.Unlock()
	de.subsystems[d.DiagnosticName()] = d
}

// UnregisterSubsystem removes a subsystem registration.
func (de *DiagnosticsEngine) UnregisterSubsystem(name string) {
	de.mu.Lock()
	defer de.mu.Unlock()
	delete(de.subsystems, name)
}

// Snapshot produces a current runtime snapshot, collecting state from
// all registered subsystems. Returns the snapshot and also stores it
// in the rolling buffer. Subsystem payloads, retained history, and returned
// snapshots own separate copies of their exported maps, slices, and pointers.
func (de *DiagnosticsEngine) Snapshot(ctx context.Context) RuntimeSnapshot {
	de.mu.RLock()
	names := make([]string, 0, len(de.subsystems))
	for n := range de.subsystems {
		names = append(names, n)
	}
	subsCopy := make(map[string]Diagnosable, len(de.subsystems))
	for k, v := range de.subsystems {
		subsCopy[k] = v
	}
	de.mu.RUnlock()

	mem := CollectRuntimeMetrics()
	snapshot := RuntimeSnapshot{
		Time:         time.Now(),
		Runtime:      "fabric-runtime",
		Phase:        runtimePhaseFromContext(ctx),
		Uptime:       time.Since(de.startTime),
		GoVersion:    runtime.Version(),
		NumCPU:       runtime.NumCPU(),
		NumGoroutine: runtime.NumGoroutine(),
		Memory:       mem,
		Subsystems:   make(map[string]interface{}),
	}

	// Collect subsystem snapshots with individual timeouts
	subCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	for _, name := range names {
		d, ok := subsCopy[name]
		if !ok {
			continue
		}
		data, err := d.DiagnosticSnapshot(subCtx)
		if err != nil {
			snapshot.Errors = append(snapshot.Errors, fmt.Sprintf("%s: %v", name, err))
			snapshot.Subsystems[name] = fmt.Sprintf("error: %v", err)
		} else {
			snapshot.Subsystems[name] = cloneDiagnosticPayload(data)
		}
	}

	// Store snapshot in ring buffer
	de.mu.Lock()
	de.snapshots = append(de.snapshots, snapshot)
	if len(de.snapshots) > de.maxSnapshots {
		de.snapshots = de.snapshots[1:]
	}
	de.mu.Unlock()

	return cloneRuntimeSnapshot(snapshot)
}

// HealthReport produces a health report for all registered subsystems.
func (de *DiagnosticsEngine) HealthReport(ctx context.Context) []DiagnosticHealth {
	de.mu.RLock()
	subsCopy := make(map[string]Diagnosable, len(de.subsystems))
	for k, v := range de.subsystems {
		subsCopy[k] = v
	}
	de.mu.RUnlock()

	result := make([]DiagnosticHealth, 0, len(subsCopy))
	for _, name := range sortedKeys(subsCopy) {
		d := subsCopy[name]
		start := time.Now()
		h := d.DiagnosticHealth(ctx)
		h.LastCheck = time.Now()
		h.Latency = time.Since(start)
		h.Name = name
		result = append(result, h)
	}
	return result
}

// StateDump produces a full state dump of the runtime.
func (de *DiagnosticsEngine) StateDump(ctx context.Context) StateDump {
	de.mu.RLock()
	subsCopy := make(map[string]Diagnosable, len(de.subsystems))
	for k, v := range de.subsystems {
		subsCopy[k] = v
	}
	de.mu.RUnlock()

	dump := StateDump{
		Time:       time.Now(),
		Subsystems: make(map[string]interface{}),
	}

	subCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	for _, name := range sortedKeys(subsCopy) {
		d := subsCopy[name]
		data, err := d.DiagnosticSnapshot(subCtx)
		if err != nil {
			dump.Subsystems[name] = fmt.Sprintf("error: %v", err)
		} else {
			dump.Subsystems[name] = data
		}
	}

	return dump
}

// RecentSnapshots returns private copies of the most recent n snapshots.
func (de *DiagnosticsEngine) RecentSnapshots(n int) []RuntimeSnapshot {
	de.mu.RLock()
	defer de.mu.RUnlock()

	if n <= 0 || n > len(de.snapshots) {
		n = len(de.snapshots)
	}
	result := make([]RuntimeSnapshot, n)
	for i, snapshot := range de.snapshots[len(de.snapshots)-n:] {
		result[i] = cloneRuntimeSnapshot(snapshot)
	}
	return result
}

func cloneRuntimeSnapshot(snapshot RuntimeSnapshot) RuntimeSnapshot {
	if snapshot.Subsystems != nil {
		snapshot.Subsystems = cloneDiagnosticPayload(snapshot.Subsystems).(map[string]interface{})
	}
	if snapshot.Errors != nil {
		snapshot.Errors = append([]string{}, snapshot.Errors...)
	}
	return snapshot
}

// Diagnostic payloads are data snapshots, not live handles. Preserve concrete
// types and nil values while copying their exported mutable data. Opaque values
// (functions, channels, and unexported struct internals) retain their semantics.
// Remember visited containers so a cyclic payload cannot recurse indefinitely.
func cloneDiagnosticPayload(payload interface{}) interface{} {
	if payload == nil {
		return nil
	}
	return cloneDiagnosticValue(reflect.ValueOf(payload), make(map[diagnosticCloneKey]reflect.Value)).Interface()
}

type diagnosticCloneKey struct {
	typ     reflect.Type
	pointer uintptr
	length  int
}

func cloneDiagnosticValue(value reflect.Value, seen map[diagnosticCloneKey]reflect.Value) reflect.Value {
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.New(value.Type()).Elem()
		result.Set(cloneDiagnosticValue(value.Elem(), seen))
		return result
	case reflect.Map, reflect.Slice, reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		key := diagnosticCloneKey{}
		// Defined container types can be views of the same underlying storage.
		// Canonicalize only the container, retaining its exact element/key types.
		switch value.Kind() {
		case reflect.Map:
			key.typ = reflect.MapOf(value.Type().Key(), value.Type().Elem())
			key.pointer = uintptr(value.UnsafePointer())
		case reflect.Slice:
			key.typ = reflect.SliceOf(value.Type().Elem())
			key.pointer = value.Pointer()
			key.length = value.Len()
		case reflect.Pointer:
			key.typ = reflect.PointerTo(value.Type().Elem())
			key.pointer = value.Pointer()
		}
		if result, ok := seen[key]; ok {
			if result.Type() != value.Type() {
				return result.Convert(value.Type())
			}
			return result
		}
		var result reflect.Value
		switch value.Kind() {
		case reflect.Map:
			result = reflect.MakeMapWithSize(value.Type(), value.Len())
			seen[key] = result
			iter := value.MapRange()
			for iter.Next() {
				result.SetMapIndex(cloneDiagnosticValue(iter.Key(), seen), cloneDiagnosticValue(iter.Value(), seen))
			}
		case reflect.Slice:
			result = reflect.MakeSlice(value.Type(), value.Len(), value.Len())
			seen[key] = result
			for i := 0; i < value.Len(); i++ {
				result.Index(i).Set(cloneDiagnosticValue(value.Index(i), seen))
			}
		case reflect.Pointer:
			result = reflect.New(value.Type().Elem())
			if result.Type() != value.Type() {
				result = result.Convert(value.Type())
			}
			seen[key] = result
			result.Elem().Set(cloneDiagnosticValue(value.Elem(), seen))
		}
		return result
	case reflect.Struct:
		result := reflect.New(value.Type()).Elem()
		result.Set(value)
		for i := 0; i < value.NumField(); i++ {
			if value.Type().Field(i).PkgPath == "" {
				result.Field(i).Set(cloneDiagnosticValue(value.Field(i), seen))
			}
		}
		return result
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneDiagnosticValue(value.Index(i), seen))
		}
		return result
	default:
		return value
	}
}

// Uptime returns the engine's uptime.
func (de *DiagnosticsEngine) Uptime() time.Duration {
	return time.Since(de.startTime)
}

// ---------- Crash Report ----------

// RecordCrash creates and stores a crash report.
func (de *DiagnosticsEngine) RecordCrash(panicValue interface{}, recentLogs []LogEntry) *CrashReport {
	stack := make([]byte, 16384)
	n := runtime.Stack(stack, false)

	crash := &CrashReport{
		Time:           time.Now(),
		Classification: classifyCrash(panicValue, string(stack[:n])),
		Message:        fmt.Sprintf("%v", panicValue),
		StackTrace:     string(stack[:n]),
		GoVersion:      runtime.Version(),
		NumGoroutine:   runtime.NumGoroutine(),
		Memory:         CollectRuntimeMetrics(),
		SubsystemState: make(map[string]string),
		RecentLogs:     recentLogs,
		PanicValue:     panicValue,
	}

	// Try to read build info
	if bi, ok := debug.ReadBuildInfo(); ok {
		crash.BuildInfo = bi.String()
	}

	de.mu.RLock()
	for name, d := range de.subsystems {
		h := d.DiagnosticHealth(context.Background())
		crash.SubsystemState[name] = h.Status
	}
	de.mu.RUnlock()

	de.crashStore.Record(crash)
	return crash
}

// RecentCrashes returns the most recent n crash reports.
func (de *DiagnosticsEngine) RecentCrashes(n int) []*CrashReport {
	return de.crashStore.Recent(n)
}

// ──────────────────────────────────────────────
// Crash Store
// ──────────────────────────────────────────────

// CrashStore maintains a ring buffer of crash reports.
type CrashStore struct {
	mu      sync.RWMutex
	crashes []*CrashReport
	maxSize int
	nextIdx int
	count   int
	emitted atomic.Int64
}

// NewCrashStore creates a crash store.
func NewCrashStore(maxSize int) *CrashStore {
	if maxSize <= 0 {
		maxSize = 20
	}
	return &CrashStore{
		crashes: make([]*CrashReport, maxSize),
		maxSize: maxSize,
	}
}

// Record stores a crash report.
func (cs *CrashStore) Record(crash *CrashReport) {
	cs.mu.Lock()
	cs.crashes[cs.nextIdx] = crash
	cs.nextIdx = (cs.nextIdx + 1) % cs.maxSize
	if cs.count < cs.maxSize {
		cs.count++
	}
	cs.emitted.Add(1)
	cs.mu.Unlock()
}

// Recent returns the most recent n crash reports.
func (cs *CrashStore) Recent(n int) []*CrashReport {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	if n <= 0 || n > cs.count {
		n = cs.count
	}
	result := make([]*CrashReport, 0, n)
	for i := 0; i < n; i++ {
		idx := (cs.nextIdx - 1 - i + cs.maxSize) % cs.maxSize
		if cs.crashes[idx] != nil {
			result = append(result, cs.crashes[idx])
		}
	}
	return result
}

// Count returns the number of stored crash reports.
func (cs *CrashStore) Count() int {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.count
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

// runtimePhaseFromContext extracts the runtime phase from a context
// using the WithRuntimePhase context value set by the runtime initialization.
func runtimePhaseFromContext(ctx context.Context) string {
	if ctx == nil {
		return "unknown"
	}
	// Try to get phase from context value
	if v := ctx.Value(runtimePhaseKey{}); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return "unknown"
}

type runtimePhaseKey struct{}

// WithRuntimePhase embeds a runtime phase string in context.
func WithRuntimePhase(ctx context.Context, phase string) context.Context {
	return context.WithValue(ctx, runtimePhaseKey{}, phase)
}

func sortedKeys(m map[string]Diagnosable) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// Simple insertion sort for small maps
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1] > keys[j]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

// Ensure os import is used.
