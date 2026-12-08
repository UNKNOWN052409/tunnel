package observability

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Tracing Tests
// ──────────────────────────────────────────────

func TestTraceContextBasic(t *testing.T) {
	tc := NewTraceContext()
	if tc.TraceID == "" {
		t.Fatal("expected non-empty trace ID")
	}
	if tc.SpanID == "" {
		t.Fatal("expected non-empty span ID")
	}
	if !tc.Sampled {
		t.Fatal("expected sampled = true by default")
	}
	if !tc.IsValid() {
		t.Fatal("expected valid trace context")
	}
}

func TestTraceContextFromContext(t *testing.T) {
	ctx := context.Background()
	tc := TraceContextFrom(ctx)
	if tc != nil {
		t.Fatal("expected nil from empty context")
	}

	expected := NewTraceContext()
	ctx = WithTraceContext(ctx, expected)
	actual := TraceContextFrom(ctx)
	if actual == nil || actual.TraceID != expected.TraceID {
		t.Fatal("trace context not propagated")
	}
}

func TestStartSpan(t *testing.T) {
	ctx := context.Background()
	ctx, span := StartSpan(ctx, "test-span", SpanKindInternal, "test-component")
	if span == nil {
		t.Fatal("expected non-nil span")
	}
	if span.Name != "test-span" {
		t.Fatalf("expected 'test-span', got %s", span.Name)
	}
	if span.Component != "test-component" {
		t.Fatalf("expected 'test-component', got %s", span.Component)
	}
	if span.Kind != SpanKindInternal {
		t.Fatalf("expected INTERNAL, got %s", span.Kind)
	}

	// Verify trace context is in context
	tc := TraceContextFrom(ctx)
	if tc == nil || tc.TraceID != span.TraceID {
		t.Fatal("span context not in returned context")
	}

	// End span
	time.Sleep(time.Microsecond) // ensure measurable duration
	EndSpan(span, SpanStatusOK)
	if span.Duration <= 0 {
		t.Fatal("expected positive duration after EndSpan")
	}
	if span.Status != SpanStatusOK {
		t.Fatal("expected OK status")
	}
}

func TestChildSpan(t *testing.T) {
	ctx := context.Background()
	ctx, parent := StartSpan(ctx, "parent", SpanKindServer, "test")

	ctx, child := StartSpan(ctx, "child", SpanKindClient, "test")
	if child.TraceID != parent.TraceID {
		t.Fatal("child should share parent trace ID")
	}
	if child.ParentSpanID != parent.SpanID {
		t.Fatal("child should reference parent span ID")
	}

	EndSpan(child, SpanStatusOK)
	EndSpan(parent, SpanStatusOK)
}

func TestSpanEvents(t *testing.T) {
	_, span := StartSpan(context.Background(), "test", SpanKindInternal, "test")
	SpanAddEvent(span, "event1", map[string]string{"key": "val"})
	if len(span.Events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(span.Events))
	}
	if span.Events[0].Name != "event1" {
		t.Fatalf("expected 'event1', got %s", span.Events[0].Name)
	}
}

func TestSpanTags(t *testing.T) {
	_, span := StartSpan(context.Background(), "test", SpanKindInternal, "test")
	SpanSetTag(span, "key1", "val1")
	if span.Tags["key1"] != "val1" {
		t.Fatalf("expected 'val1', got %s", span.Tags["key1"])
	}
}

func TestProbabilitySampler(t *testing.T) {
	sampler := NewProbabilitySampler(0.5)
	sampled := 0
	total := 1000
	for i := 0; i < total; i++ {
		id := generateID(8)
		if sampler.Sample(id) {
			sampled++
		}
	}
	// Should be approximately 50% ± 10%
	if sampled < total/3 || sampled > total*2/3 {
		t.Fatalf("sampling rate off: got %d/%d", sampled, total)
	}
}

func TestAlwaysSampleSampler(t *testing.T) {
	s := &AlwaysSampleSampler{}
	if !s.Sample("any") {
		t.Fatal("AlwaysSampleSampler should return true")
	}
}

func TestNeverSampleSampler(t *testing.T) {
	s := &NeverSampleSampler{}
	if s.Sample("any") {
		t.Fatal("NeverSampleSampler should return false")
	}
}

func TestTraceStore(t *testing.T) {
	store := NewTraceStore(10)
	_, span := StartSpan(context.Background(), "test", SpanKindInternal, "comp1")
	EndSpan(span, SpanStatusOK)
	store.RecordSpan(span)

	spans := store.QuerySpans("", "", time.Time{}, time.Time{}, 10)
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	if spans[0].Name != "test" {
		t.Fatalf("expected 'test', got %s", spans[0].Name)
	}

	// Query by component
	spans = store.QuerySpans("", "comp1", time.Time{}, time.Time{}, 10)
	if len(spans) != 1 {
		t.Fatalf("expected 1 span for comp1, got %d", len(spans))
	}
}

func TestTraceStoreRingBufferEviction(t *testing.T) {
	store := NewTraceStore(3)
	for i := 0; i < 5; i++ {
		_, span := StartSpan(context.Background(), "test", SpanKindInternal, "comp")
		EndSpan(span, SpanStatusOK)
		store.RecordSpan(span)
	}
	stored, _, _ := store.Stats()
	if stored != 3 {
		t.Fatalf("expected 3 stored, got %d", stored)
	}
}

// ──────────────────────────────────────────────
// Context Data Tests
// ──────────────────────────────────────────────

func TestContextDataExtraction(t *testing.T) {
	ctx := context.Background()
	ctx = WithCorrelationID(ctx, "corr-1")
	ctx = WithRequestID(ctx, "req-1")
	ctx = WithSessionID(ctx, "sess-1")
	ctx = WithNodeID(ctx, "node-1")

	cd := ExtractContextData(ctx)
	if cd.CorrelationID != "corr-1" {
		t.Fatalf("expected corr-1, got %s", cd.CorrelationID)
	}
	if cd.RequestID != "req-1" {
		t.Fatalf("expected req-1, got %s", cd.RequestID)
	}
	if cd.SessionID != "sess-1" {
		t.Fatalf("expected sess-1, got %s", cd.SessionID)
	}
	if cd.NodeID != "node-1" {
		t.Fatalf("expected node-1, got %s", cd.NodeID)
	}
}

func TestContextDataEmpty(t *testing.T) {
	cd := ExtractContextData(nil)
	if cd.TraceID != "" || cd.CorrelationID != "" {
		t.Fatal("expected empty context data for nil context")
	}
}

// ──────────────────────────────────────────────
// RingBufferSink Tests
// ──────────────────────────────────────────────

func TestRingBufferSink(t *testing.T) {
	sink := NewRingBufferSink(5)
	for i := 0; i < 3; i++ {
		_ = sink.Write(LogEntry{Message: "test", Level: core.LogLevelInfo, Component: "test"})
	}
	if sink.Len() != 3 {
		t.Fatalf("expected 3 entries, got %d", sink.Len())
	}
	entries := sink.Entries(10)
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries from Entries, got %d", len(entries))
	}
}

func TestRingBufferSinkEviction(t *testing.T) {
	sink := NewRingBufferSink(3)
	for i := 0; i < 5; i++ {
		_ = sink.Write(LogEntry{Message: "test"})
	}
	if sink.Len() != 3 {
		t.Fatalf("expected 3 after eviction, got %d", sink.Len())
	}
}

// ──────────────────────────────────────────────
// SampledLogSink Tests
// ──────────────────────────────────────────────

func TestSampledLogSink(t *testing.T) {
	inner := NewRingBufferSink(100)
	sampled := NewSampledLogSink(inner, 0.5, core.LogLevelWarn)

	// ERROR and WARN should always pass
	_ = sampled.Write(LogEntry{Message: "error", Level: core.LogLevelError})
	_ = sampled.Write(LogEntry{Message: "warn", Level: core.LogLevelWarn})

	if inner.Len() != 2 {
		t.Fatalf("expected 2 entries (error+warn always pass), got %d", inner.Len())
	}

	total, dropped := sampled.Stats()
	if total != 2 {
		t.Fatalf("expected 2 total, got %d", total)
	}
	if dropped != 0 {
		t.Fatalf("expected 0 dropped, got %d", dropped)
	}
}

// ──────────────────────────────────────────────
// SensitiveDataFilter Tests
// ──────────────────────────────────────────────

func TestSensitiveDataFilter(t *testing.T) {
	inner := NewRingBufferSink(10)
	filter := NewSensitiveDataFilter(inner, DefaultSensitivePatterns)

	_ = filter.Write(LogEntry{
		Message: "login",
		Fields: map[string]interface{}{
			"password": "secret123",
			"username": "user1",
			"api_key":  "abc123",
		},
	})

	entries := inner.Entries(10)
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Fields["password"] != "[REDACTED]" {
		t.Fatalf("expected [REDACTED] for password, got %v", entries[0].Fields["password"])
	}
	if entries[0].Fields["api_key"] != "[REDACTED]" {
		t.Fatalf("expected [REDACTED] for api_key, got %v", entries[0].Fields["api_key"])
	}
	if entries[0].Fields["username"] != "user1" {
		t.Fatalf("expected 'user1' for username, got %v", entries[0].Fields["username"])
	}
}

// ──────────────────────────────────────────────
// Profiling Tests
// ──────────────────────────────────────────────

func TestProfileStore(t *testing.T) {
	store := NewProfileStore(5)
	pd := ProfileData{
		Metadata: ProfileMetadata{
			Kind: ProfileCPU,
		},
		Data: []byte("profile-data"),
	}
	store.Record(pd)

	list := store.List()
	if len(list) != 1 {
		t.Fatalf("expected 1 profile, got %d", len(list))
	}
	if list[0].Kind != ProfileCPU {
		t.Fatalf("expected CPU profile, got %v", list[0].Kind)
	}

	retrieved, ok := store.Get(0)
	if !ok {
		t.Fatal("expected to get profile at index 0")
	}
	if string(retrieved.Data) != "profile-data" {
		t.Fatalf("expected 'profile-data', got %s", string(retrieved.Data))
	}
}

func TestProfileStoreEviction(t *testing.T) {
	store := NewProfileStore(3)
	for i := 0; i < 5; i++ {
		store.Record(ProfileData{
			Metadata: ProfileMetadata{Kind: ProfileCPU},
		})
	}
	if stored, _, _ := store.Stats(); stored != 3 {
		t.Fatalf("expected 3 stored after eviction, got %d", stored)
	}
}

func TestCollectRuntimeMetrics(t *testing.T) {
	snapshot := CollectRuntimeMetrics()
	if snapshot.Goroutines == 0 && snapshot.CPUs == 0 {
		t.Fatal("expected non-zero runtime metrics")
	}
}

// ──────────────────────────────────────────────
// Diagnostics Tests
// ──────────────────────────────────────────────

type testDiagnosable struct {
	name string
}

func (d *testDiagnosable) DiagnosticName() string { return d.name }
func (d *testDiagnosable) DiagnosticSnapshot(ctx context.Context) (interface{}, error) {
	return map[string]string{"status": "ok"}, nil
}
func (d *testDiagnosable) DiagnosticHealth(ctx context.Context) DiagnosticHealth {
	return DiagnosticHealth{Name: d.name, Status: "ok"}
}

func TestDiagnosticsEngine(t *testing.T) {
	engine := NewDiagnosticsEngine(10)
	engine.RegisterSubsystem(&testDiagnosable{name: "test-subsystem"})

	snapshot := engine.Snapshot(context.Background())
	if snapshot.Runtime != "fabric-runtime" {
		t.Fatalf("expected 'fabric-runtime', got %s", snapshot.Runtime)
	}
	if _, ok := snapshot.Subsystems["test-subsystem"]; !ok {
		t.Fatal("expected test-subsystem in snapshot")
	}

	health := engine.HealthReport(context.Background())
	if len(health) != 1 {
		t.Fatalf("expected 1 health report, got %d", len(health))
	}
	if health[0].Status != "ok" {
		t.Fatalf("expected 'ok', got %s", health[0].Status)
	}

	stateDump := engine.StateDump(context.Background())
	if stateDump.Subsystems["test-subsystem"] == nil {
		t.Fatal("expected test-subsystem in state dump")
	}
}

func TestCrashStore(t *testing.T) {
	store := NewCrashStore(5)
	store.Record(&CrashReport{
		Message:        "test crash",
		Classification: CrashPanic,
	})
	if store.Count() != 1 {
		t.Fatalf("expected 1 crash, got %d", store.Count())
	}

	recent := store.Recent(10)
	if len(recent) != 1 {
		t.Fatalf("expected 1 recent, got %d", len(recent))
	}
	if string(recent[0].Classification) != string(CrashPanic) {
		t.Fatalf("expected PANIC, got %s", recent[0].Classification)
	}
}

func TestCrashClassification(t *testing.T) {
	tests := []struct {
		value    interface{}
		msg      string
		expected CrashClassification
	}{
		{"nil pointer dereference", "", CrashNilPointer},
		{"out of memory", "", CrashOOM},
		{"all goroutines are asleep", "", CrashDeadlock},
		{"fatal error: concurrent", "", CrashFatalError},
		{"something else", "", CrashPanic},
		{nil, "signal: killed", CrashSignal},
	}
	for _, tt := range tests {
		result := classifyCrash(tt.value, tt.msg)
		if result != tt.expected {
			t.Errorf("classifyCrash(%v, %q) = %s, want %s", tt.value, tt.msg, result, tt.expected)
		}
	}
}

// ──────────────────────────────────────────────
// Alerting Tests
// ──────────────────────────────────────────────

func TestAlertManagerBasic(t *testing.T) {
	am := NewAlertManager(10*time.Second, 100)
	fired := make(chan AlertEvent, 10)

	am.AddSink(AlertSinkFunc(func(evt AlertEvent) {
		fired <- evt
	}))

	am.RegisterRule(&AlertRule{
		Name:     "test-rule",
		Severity: AlertSeverityWarning,
		Enabled:  true,
		EvaluateFn: func() (bool, string, map[string]string) {
			return true, "test alert", nil
		},
	})

	am.EvaluateNow()

	select {
	case evt := <-fired:
		if evt.RuleName != "test-rule" {
			t.Fatalf("expected 'test-rule', got %s", evt.RuleName)
		}
		if evt.Severity != AlertSeverityWarning {
			t.Fatalf("expected WARNING, got %s", evt.Severity)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for alert")
	}
}

func TestAlertCooldown(t *testing.T) {
	am := NewAlertManager(10*time.Second, 100)
	fireCount := 0
	logger := NewLogger("test", core.LogLevelInfo, NewRingBufferSink(100))
	am.AddSink(NewLogAlertSink(logger))

	am.RegisterRule(&AlertRule{
		Name:     "cooldown-test",
		Severity: AlertSeverityError,
		Enabled:  true,
		Cooldown: 10 * time.Second,
		EvaluateFn: func() (bool, string, map[string]string) {
			fireCount++
			return true, "always fires", nil
		},
	})

	am.EvaluateNow()
	am.EvaluateNow() // Should be suppressed by cooldown
	am.EvaluateNow() // Should be suppressed by cooldown

	if fireCount > 1 {
		t.Fatalf("expected at most 1 fire due to cooldown, got %d", fireCount)
	}
}

func TestAlertRuleFactories(t *testing.T) {
	// Resource exhaustion
	rule := NewResourceExhaustionAlertRule("mem", "test", "resource", AlertSeverityWarning, 0,
		func() float64 { return 0.9 }, 0.85)
	fired, msg, _ := rule.EvaluateFn()
	if !fired {
		t.Fatal("expected resource exhaustion rule to fire")
	}
	if !strings.Contains(msg, "exceeded") {
		t.Fatal("expected 'exceeded' in message")
	}

	// Not firing
	rule2 := NewResourceExhaustionAlertRule("mem2", "test", "resource", AlertSeverityInfo, 0,
		func() float64 { return 0.5 }, 0.85)
	fired2, _, _ := rule2.EvaluateFn()
	if fired2 {
		t.Fatal("expected resource rule NOT to fire")
	}
}

func TestAlertStore(t *testing.T) {
	store := NewAlertStore(5)
	store.Record(AlertEvent{RuleName: "test", FiredAt: time.Now(), Sequence: 1})
	store.Record(AlertEvent{RuleName: "test2", FiredAt: time.Now(), Sequence: 2})

	recent := store.Recent(10)
	if len(recent) != 2 {
		t.Fatalf("expected 2 alerts, got %d", len(recent))
	}

	active := store.Active()
	if len(active) != 2 {
		t.Fatalf("expected 2 active alerts, got %d", len(active))
	}
}

func TestErrorRateTracker(t *testing.T) {
	ert := NewErrorRateTracker(time.Minute)
	ert.Record()
	ert.Record()
	ert.Record()

	count := ert.Count()
	if count != 3 {
		t.Fatalf("expected 3 events, got %d", count)
	}

	rate := ert.Rate()
	if rate <= 0 {
		t.Fatal("expected positive rate")
	}
}

// ──────────────────────────────────────────────
// Event System Tests
// ──────────────────────────────────────────────

func TestEventRegistry(t *testing.T) {
	reg := NewEventRegistry()
	err := RegisterPhase14Events(reg)
	if err != nil {
		t.Fatalf("register phase 14 events: %v", err)
	}

	list := reg.List()
	if len(list) == 0 {
		t.Fatal("expected registered events")
	}

	info, ok := reg.Lookup(EventSpanStarted)
	if !ok {
		t.Fatal("expected EventSpanStarted to be registered")
	}
	if info.Name != "SPAN_STARTED" {
		t.Fatalf("expected 'SPAN_STARTED', got %s", info.Name)
	}

	typ, ok := reg.LookupByName("CRASH_DETECTED")
	if !ok {
		t.Fatal("expected CRASH_DETECTED by name")
	}
	if typ != EventCrashDetected {
		t.Fatalf("expected CRASH_DETECTED type")
	}
}

func TestEventRetention(t *testing.T) {
	retention := NewEventRetention(10, time.Minute)
	ee := ExtendedEvent{
		Type:      EventSpanStarted,
		Source:    "test",
		Timestamp: time.Now(),
	}
	retention.Record(ee)

	events := retention.Query(EventFilter{}, 10)
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}

	filtered := retention.Query(EventFilter{Types: []EventType{EventCrashDetected}}, 10)
	if len(filtered) != 0 {
		t.Fatalf("expected 0 events for non-matching type, got %d", len(filtered))
	}
}

func TestEventFilter(t *testing.T) {
	ee := ExtendedEvent{
		Type:          EventSpanStarted,
		Source:        "tracing",
		Timestamp:     time.Now(),
		CorrelationID: "corr-1",
	}

	filter := EventFilter{
		Types:         []EventType{EventSpanStarted},
		CorrelationID: "corr-1",
	}
	if !filter.Matches(ee) {
		t.Fatal("expected filter to match")
	}

	filter2 := EventFilter{
		Types: []EventType{EventCrashDetected},
	}
	if filter2.Matches(ee) {
		t.Fatal("expected filter NOT to match wrong type")
	}
}

func TestEventCorrelator(t *testing.T) {
	ec := NewEventCorrelator(10)
	ec.Record(ExtendedEvent{Type: EventSpanStarted, CorrelationID: "corr-1", Timestamp: time.Now()})
	ec.Record(ExtendedEvent{Type: EventSpanEnded, CorrelationID: "corr-1", Timestamp: time.Now()})

	events := ec.GetCorrelation("corr-1")
	if len(events) != 2 {
		t.Fatalf("expected 2 events for corr-1, got %d", len(events))
	}

	corrs := ec.ListCorrelations()
	if corrs["corr-1"] != 2 {
		t.Fatalf("expected 2 in corr-1, got %d", corrs["corr-1"])
	}
}

func TestExtendedEventConversion(t *testing.T) {
	ee := ExtendedEvent{
		Type:          EventNodeJoined,
		Source:        "test",
		Timestamp:     time.Now(),
		CorrelationID: "corr-1",
		Priority:      EventPriorityHigh,
	}
	base := ee.ToEvent()
	if base.Type != ee.Type {
		t.Fatalf("type mismatch: %v vs %v", base.Type, ee.Type)
	}
	if base.Source != ee.Source {
		t.Fatalf("source mismatch: %s vs %s", base.Source, ee.Source)
	}
}

// ──────────────────────────────────────────────
// Performance Recorder Tests
// ──────────────────────────────────────────────

func TestRollingWindow(t *testing.T) {
	rw := NewRollingWindow(10, time.Minute)
	rw.Record(PerformanceSample{
		Timestamp:    time.Now(),
		AllocBytes:   100,
		NumGoroutine: 5,
	})
	rw.Record(PerformanceSample{
		Timestamp:    time.Now(),
		AllocBytes:   200,
		NumGoroutine: 10,
	})

	latest, ok := rw.Latest()
	if !ok {
		t.Fatal("expected latest sample")
	}
	if latest.NumGoroutine != 10 {
		t.Fatalf("expected 10, got %d", latest.NumGoroutine)
	}

	min, max, _, count := rw.Stats()
	if count != 2 {
		t.Fatalf("expected 2 samples, got %d", count)
	}
	if min.AllocBytes > max.AllocBytes {
		t.Fatal("min should be less than max")
	}
}

func TestNewPerformanceRecorder(t *testing.T) {
	pr := NewPerformanceRecorder(10*time.Second, time.Minute, 100)
	if pr == nil {
		t.Fatal("expected non-nil PerformanceRecorder")
	}
	if pr.SampleCount() != 0 {
		t.Fatalf("expected 0 samples, got %d", pr.SampleCount())
	}
}

// ──────────────────────────────────────────────
// Retention Tests
// ──────────────────────────────────────────────

func TestRetentionPolicyDefaults(t *testing.T) {
	policies := DefaultRetentionPolicies()
	if len(policies) != 8 {
		t.Fatalf("expected 8 default policies, got %d", len(policies))
	}
	// Verify all data types have a policy
	seen := make(map[DataType]bool)
	for _, p := range policies {
		seen[p.DataType] = true
	}
	for _, dt := range []DataType{DataTypeLogs, DataTypeMetrics, DataTypeTraces, DataTypeProfiles, DataTypeEvents, DataTypeSnapshots, DataTypePerformance, DataTypeAlerts} {
		if !seen[dt] {
			t.Fatalf("missing policy for %s", dt)
		}
	}
}

func TestRetentionManagerBasic(t *testing.T) {
	rm := NewRetentionManager(time.Minute, 10)
	if rm == nil {
		t.Fatal("expected non-nil RetentionManager")
	}

	policies := rm.ListPolicies()
	if len(policies) != 8 {
		t.Fatalf("expected 8 policies, got %d", len(policies))
	}

	policy, ok := rm.GetPolicy(DataTypeLogs)
	if !ok {
		t.Fatal("expected to get logs policy")
	}
	if policy.MaxAge != 1*time.Hour {
		t.Fatalf("expected 1h max age, got %v", policy.MaxAge)
	}
}

func TestCompressor(t *testing.T) {
	c := NewCompressor()
	original := []byte("test data for compression")
	compressed, err := c.Compress(original)
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	if len(compressed) == 0 {
		t.Fatal("expected compressed data")
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	if string(decompressed) != string(original) {
		t.Fatalf("decompressed data mismatch: %s vs %s", string(decompressed), string(original))
	}
}

func TestRetentionManagerArchive(t *testing.T) {
	rm := NewRetentionManager(time.Minute, 10)
	err := rm.Archive(DataTypeLogs, []byte("log data"))
	if err != nil {
		t.Fatalf("archive: %v", err)
	}

	archives := rm.ListArchives(DataTypeLogs)
	if len(archives) != 1 {
		t.Fatalf("expected 1 archive, got %d", len(archives))
	}
	if archives[0].OriginalSize != 8 {
		t.Fatalf("expected 8 bytes original, got %d", archives[0].OriginalSize)
	}
}

func TestRetentionManagerExportImport(t *testing.T) {
	rm := NewRetentionManager(time.Minute, 10)
	_ = rm.Archive(DataTypeLogs, []byte("log1"))
	_ = rm.Archive(DataTypeMetrics, []byte("metric1"))

	// Export
	exported, err := rm.ExportJSON(DataTypeLogs)
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if len(exported) == 0 {
		t.Fatal("expected non-empty export")
	}

	// Import into new manager
	rm2 := NewRetentionManager(time.Minute, 10)
	err = rm2.ImportJSON(exported)
	if err != nil {
		t.Fatalf("import: %v", err)
	}
}

// ──────────────────────────────────────────────
// Logger Context Enrichment Test
// ──────────────────────────────────────────────

func TestLoggerWithContext(t *testing.T) {
	sink := NewRingBufferSink(10)
	logger := NewLogger("test", core.LogLevelInfo, sink)

	ctx := context.Background()
	ctx = WithTraceContext(ctx, NewTraceContext())
	ctx = WithCorrelationID(ctx, "corr-1")
	ctx = WithRequestID(ctx, "req-1")

	enriched := logger.WithContext(ctx)
	enriched.Info("test message")

	entries := sink.Entries(10)
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
	if entries[0].Fields["correlation_id"] != "corr-1" {
		t.Fatalf("expected corr-1 in fields, got %v", entries[0].Fields["correlation_id"])
	}
	if entries[0].Fields["request_id"] != "req-1" {
		t.Fatalf("expected req-1 in fields, got %v", entries[0].Fields["request_id"])
	}
	// TraceID should be present
	if entries[0].Fields["trace_id"] == "" {
		t.Fatal("expected trace_id in fields")
	}
}

// ──────────────────────────────────────────────
// Health registry extension test (check existing still works)
// ──────────────────────────────────────────────

func TestHealthRegistryWithDiagnostics(t *testing.T) {
	hr := NewHealthRegistry(time.Second)
	hr.Register(NewHealthCheckFn("test", func(ctx context.Context) core.HealthStatus {
		return core.HealthOK
	}))
	if hr.Status() != core.HealthDegraded {
		t.Fatalf("expected DEGRADED before first observation, got %v", hr.Status())
	}
}
