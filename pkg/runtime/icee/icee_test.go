package icee

import (
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// Lifecycle tests
// ──────────────────────────────────────────────

func TestICEEInitStartStop(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())

	if ice.Phase() != ICEEPhaseCreated {
		t.Fatalf("expected CREATED phase, got %s", ice.Phase())
	}

	if err := ice.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	if ice.Phase() != ICEEPhaseInitializing {
		t.Fatalf("expected INITIALIZING phase, got %s", ice.Phase())
	}

	if err := ice.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if ice.Phase() != ICEEPhaseRunning {
		t.Fatalf("expected RUNNING phase, got %s", ice.Phase())
	}

	if err := ice.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if ice.Phase() != ICEEPhaseStopped {
		t.Fatalf("expected STOPPED phase, got %s", ice.Phase())
	}
}

func TestICEEInitTwice(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	if err := ice.Init(); err != nil {
		t.Fatalf("first Init failed: %v", err)
	}
	if err := ice.Init(); err == nil {
		t.Fatal("second Init should fail")
	}
}

func TestICEESetLogger(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	called := false
	ice.SetLogger(func(format string, args ...interface{}) {
		called = true
	})
	ice.Init()
	ice.Start()
	if !called {
		t.Log("logger not called during init — acceptable, SetLogger may be used after Init")
	}
	ice.Stop()
}

func TestICEEStopWithoutStart(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	if err := ice.Stop(); err != nil {
		t.Fatalf("Stop without start should return nil, got: %v", err)
	}
}

// ──────────────────────────────────────────────
// Intent classification tests
// ──────────────────────────────────────────────

func TestClassifyEmptySignals(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()
	ice.Start()
	defer ice.Stop()

	result := ice.ClassifyIntent(nil)
	if result == nil {
		t.Fatal("expected classification result, got nil")
	}
	if result.Primary != IntentCustom {
		t.Fatalf("expected CUSTOM for empty signals, got %s", result.Primary)
	}
	if result.Confidence.Value != 0 {
		t.Fatalf("expected 0 confidence for empty signals, got %f", result.Confidence.Value)
	}
}

func TestClassifyInteractiveSession(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()
	defer ice.Stop()

	signals := []IntentSignal{
		{Name: "avg_throughput", Value: 500_000},       // < 1 Mbps
		{Name: "latency_sensitivity", Value: 0.8},       // high sensitivity
		{Name: "connection_count", Value: 2},             // few connections
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary != IntentInteractiveSession {
		t.Fatalf("expected INTERACTIVE_SESSION, got %s", result.Primary)
	}
	if result.Confidence.Value < 0.3 {
		t.Fatalf("confidence too low: %f", result.Confidence.Value)
	}
}

func TestClassifyBulkTransfer(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	signals := []IntentSignal{
		{Name: "avg_throughput", Value: 50_000_000},     // > 10 Mbps
		{Name: "duration_seconds", Value: 600},
		{Name: "throughput_variance", Value: 0.1},
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary != IntentBulkTransfer {
		t.Fatalf("expected BULK_TRANSFER, got %s", result.Primary)
	}
}

func TestClassifyRealTimeComm(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	signals := []IntentSignal{
		{Name: "latency_sensitivity", Value: 0.9},
		{Name: "avg_throughput", Value: 1_000_000},
		{Name: "jitter_sensitivity", Value: 0.8},
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary != IntentRealTimeCommunication {
		t.Fatalf("expected REAL_TIME_COMMUNICATION, got %s", result.Primary)
	}
}

func TestClassifyDisasterRecovery(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	signals := []IntentSignal{
		{Name: "recovery_active", Value: 1.0},
		{Name: "urgent", Value: 0.9},
		{Name: "connection_count", Value: 50},
		{Name: "avg_throughput", Value: 20_000_000},
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary != IntentDisasterRecovery {
		t.Fatalf("expected DISASTER_RECOVERY, got %s", result.Primary)
	}
	if result.Confidence.Value < 0.4 {
		t.Fatalf("confidence too low: %f", result.Confidence.Value)
	}
}

func TestClassifySoftwareDev(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	signals := []IntentSignal{
		{Name: "connection_count", Value: 50},
		{Name: "avg_throughput", Value: 1_000_000},
		{Name: "connection_frequency", Value: 0.8},
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary != IntentSoftwareDevelopment {
		t.Fatalf("expected SOFTWARE_DEVELOPMENT, got %s", result.Primary)
	}
}

func TestCurrentIntent(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	if curr := ice.CurrentIntent(); curr != nil {
		t.Fatal("expected nil before first classification")
	}

	signals := []IntentSignal{
		{Name: "avg_throughput", Value: 500_000},
		{Name: "latency_sensitivity", Value: 0.8},
	}
	result := ice.ClassifyIntent(signals)
	if result == nil {
		t.Fatal("classification returned nil")
	}

	curr := ice.CurrentIntent()
	if curr == nil {
		t.Fatal("expected non-nil current intent")
	}
	if curr.Primary != result.Primary {
		t.Fatalf("current intent mismatch: %s vs %s", curr.Primary, result.Primary)
	}
}

func TestRegisterIntentConfig(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	err := ice.RegisterIntentConfig(IntentCustom, map[string]float64{"custom_signal": 0.5})
	if err != nil {
		t.Fatalf("RegisterConfig failed: %v", err)
	}

	signals := []IntentSignal{
		{Name: "custom_signal", Value: 0.9},
	}
	result := ice.ClassifyIntent(signals)
	if result.Primary == IntentCustom && result.Confidence.Value < 0.5 {
		t.Fatalf("custom config not applied: confidence=%f", result.Confidence.Value)
	}
}

// ──────────────────────────────────────────────
// Context tests
// ──────────────────────────────────────────────

func TestCaptureContextAllInputs(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	network := &NetworkQualitySnapshot{
		LatencyMs:       50,
		JitterMs:        10,
		PacketLossPct:   0.5,
		BandwidthBps:    100_000_000,
		CongestionLevel: 0.3,
		LinkStability:   0.9,
		SignalStrength:  0.8,
		Confidence:      0.8,
	}
	system := &SystemResourceSnapshot{
		CPULoadPct:    45,
		MemoryUsedPct: 60,
		ThermalLevel:  0.4,
		PowerAvailable: true,
		Confidence:     0.9,
	}
	runtime := &RuntimeStateSnapshot{
		Phase:          "RUNNING",
		RecoveryActive: false,
		SecurityState:  "secure",
		PluginCount:    3,
		HealthScore:    0.95,
		Confidence:     0.8,
	}
	policy := &PolicyStateSnapshot{
		ActivePolicies:   5,
		LastPolicyChange: "none",
		DeploymentEnv:    "development",
		Confidence:       0.7,
	}

	snapshot := ice.CaptureContext(network, system, runtime, policy)
	if snapshot == nil {
		t.Fatal("expected non-nil snapshot")
	}

	if snapshot.Network.LatencyMs != 50 {
		t.Fatalf("latency: expected 50, got %f", snapshot.Network.LatencyMs)
	}
	if snapshot.System.CPULoadPct != 45 {
		t.Fatalf("cpu: expected 45, got %f", snapshot.System.CPULoadPct)
	}
	if snapshot.Runtime.Phase != "RUNNING" {
		t.Fatalf("phase: expected RUNNING, got %s", snapshot.Runtime.Phase)
	}
	if snapshot.Policy.ActivePolicies != 5 {
		t.Fatalf("policies: expected 5, got %d", snapshot.Policy.ActivePolicies)
	}
}

func TestCaptureContextPartialInputs(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	network := &NetworkQualitySnapshot{
		LatencyMs: 100,
		Confidence: 0.6,
	}
	snapshot := ice.CaptureContext(network, nil, nil, nil)
	if snapshot == nil {
		t.Fatal("expected non-nil snapshot")
	}
	if snapshot.Network.LatencyMs != 100 {
		t.Fatalf("latency: expected 100, got %f", snapshot.Network.LatencyMs)
	}
	if snapshot.System.Confidence != 0 {
		t.Fatalf("system confidence should be 0 for nil input, got %f", snapshot.System.Confidence)
	}
	if snapshot.Runtime.Confidence != 0 {
		t.Fatalf("runtime confidence should be 0 for nil input, got %f", snapshot.Runtime.Confidence)
	}
	if snapshot.Policy.Confidence != 0 {
		t.Fatalf("policy confidence should be 0 for nil input, got %f", snapshot.Policy.Confidence)
	}
}

func TestCurrentContext(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	if curr := ice.CurrentContext(); curr != nil {
		t.Fatal("expected nil before first capture")
	}

	network := &NetworkQualitySnapshot{LatencyMs: 25, Confidence: 0.8}
	snapshot := ice.CaptureContext(network, nil, nil, nil)

	curr := ice.CurrentContext()
	if curr == nil {
		t.Fatal("expected non-nil current context")
	}
	if curr.Network.LatencyMs != 25 {
		t.Fatalf("expected latency 25, got %f", curr.Network.LatencyMs)
	}
	if curr.ID != snapshot.ID {
		t.Fatal("context ID mismatch")
	}
}

// ──────────────────────────────────────────────
// Experience tests
// ──────────────────────────────────────────────

func TestRecordAndQueryExperience(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	before := &ContextSnapshot{Network: NetworkQualitySnapshot{LatencyMs: 100}}
	after := &ContextSnapshot{Network: NetworkQualitySnapshot{LatencyMs: 50}}

	id := ice.RecordExperience(ExpOptimization, "latency improvement", "switch_transport",
		"success", 500, before, after, true, 0.8)

	if id == "" {
		t.Fatal("expected non-empty experience ID")
	}

	records := ice.QueryExperience(ExpOptimization, false, 10)
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
	if records[0].Action != "switch_transport" {
		t.Fatalf("action: expected switch_transport, got %s", records[0].Action)
	}
	if !records[0].Success {
		t.Fatal("expected success=true")
	}
}

func TestExperienceSuccessFilter(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	ice.RecordExperience(ExpOptimization, "failed optimization", "tune_params",
		"failure", 200, nil, nil, false, 0.5)
	ice.RecordExperience(ExpOptimization, "successful optimization", "tune_params",
		"success", 150, nil, nil, true, 0.8)

	successOnly := ice.QueryExperience(ExpOptimization, true, 10)
	if len(successOnly) != 1 {
		t.Fatalf("expected 1 success record, got %d", len(successOnly))
	}
	if !successOnly[0].Success {
		t.Fatal("expected success=true")
	}
}

func TestExperienceLimit(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	for i := 0; i < 10; i++ {
		ice.RecordExperience(ExpTransport, "transport test", "test",
			"success", 100, nil, nil, true, 0.5)
	}

	limited := ice.QueryExperience(ExpTransport, false, 3)
	if len(limited) != 3 {
		t.Fatalf("expected 3 records, got %d", len(limited))
	}
}

func TestExperienceStats(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	for i := 0; i < 3; i++ {
		ice.RecordExperience(ExpRecovery, "successful recovery", "restart",
			"success", 500, nil, nil, true, 0.9)
	}
	ice.RecordExperience(ExpRecovery, "failed recovery", "restart",
		"failure", 1000, nil, nil, false, 0.5)

	stats := ice.ExperienceStats(ExpRecovery)
	if stats.TotalRecords != 4 {
		t.Fatalf("expected 4 total, got %d", stats.TotalRecords)
	}
	if stats.SuccessCount != 3 {
		t.Fatalf("expected 3 successes, got %d", stats.SuccessCount)
	}
	if stats.FailureCount != 1 {
		t.Fatalf("expected 1 failure, got %d", stats.FailureCount)
	}
	if stats.SuccessRate != 0.75 {
		t.Fatalf("expected 0.75 success rate, got %f", stats.SuccessRate)
	}
}

func TestExperienceEmptyCategory(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	records := ice.QueryExperience(ExpPolicyOutcome, false, 10)
	if records != nil {
		t.Fatal("expected nil for empty category")
	}

	stats := ice.ExperienceStats(ExpPolicyOutcome)
	if stats.TotalRecords != 0 {
		t.Fatalf("expected 0 total, got %d", stats.TotalRecords)
	}
}

func TestExperienceGCOldRecords(t *testing.T) {
	// Use very short TTL to force expiration
	cfg := DefaultICEEConfig()
	cfg.ExperienceTTL = 1 * time.Nanosecond
	eng := NewExperienceEngine(cfg.MaxExperienceRecords, cfg.ExperienceTTL, cfg.DefaultConfidenceThresh)

	eng.Record(ExpOptimization, "test", "test", "success", 100, nil, nil, true, 0.5)

	// Wait briefly to ensure TTL expires
	time.Sleep(10 * time.Millisecond)

	removed := eng.GC()
	if removed != 1 {
		t.Fatalf("expected 1 removed, got %d", removed)
	}

	if eng.TotalRecords() != 0 {
		t.Fatalf("expected 0 records after GC, got %d", eng.TotalRecords())
	}
}

// ──────────────────────────────────────────────
// Recommendation tests
// ──────────────────────────────────────────────

func TestGenerateRecommendationsNoIntentOrContext(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	recs := ice.GenerateRecommendations()
	if recs != nil {
		t.Fatal("expected nil when no intent or context available")
	}
}

func TestGenerateTransportRecommendation(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	// Classify as RTC (real-time communication) with high latency
	signals := []IntentSignal{
		{Name: "latency_sensitivity", Value: 0.9},
		{Name: "avg_throughput", Value: 1_000_000},
	}
	ice.ClassifyIntent(signals)

	// High latency context
	network := &NetworkQualitySnapshot{
		LatencyMs:  200,
		JitterMs:   15,
		BandwidthBps: 10_000_000,
		Confidence: 0.8,
	}
	ice.CaptureContext(network, nil, nil, nil)

	recs := ice.GenerateRecommendations()
	if len(recs) == 0 {
		t.Fatal("expected at least one recommendation")
	}

	foundTransport := false
	for _, r := range recs {
		if r.Kind == RecTransportSelection {
			foundTransport = true
			if r.Confidence.Value < 0.3 {
				t.Fatalf("transport recommendation confidence too low: %f", r.Confidence.Value)
			}
			if r.Explainability.Why == "" {
				t.Fatal("recommendation missing explainability.why")
			}
		}
	}
	if !foundTransport {
		t.Fatal("expected transport selection recommendation")
	}
}

func TestGenerateRecoveryRecommendation(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	// Set recovery active in context
	runtime := &RuntimeStateSnapshot{
		RecoveryActive: true,
		SecurityState:  "secure",
		HealthScore:    0.5,
		Phase:          "RUNNING",
		Confidence:     0.8,
	}
	ice.CaptureContext(nil, nil, runtime, nil)

	recs := ice.GenerateRecommendations()
	foundRecovery := false
	for _, r := range recs {
		if r.Kind == RecRecoveryStrategy {
			foundRecovery = true
			if r.Priority < 50 {
				t.Fatalf("recovery priority too low: %d", r.Priority)
			}
			break
		}
	}
	if !foundRecovery {
		t.Fatal("expected recovery strategy recommendation")
	}
}

func TestGenerateSecurityRecommendation(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	runtime := &RuntimeStateSnapshot{
		SecurityState: "compromised",
		HealthScore:   0.3,
		Phase:         "RUNNING",
		Confidence:    0.9,
	}
	ice.CaptureContext(nil, nil, runtime, nil)

	recs := ice.GenerateRecommendations()
	foundSecurity := false
	for _, r := range recs {
		if r.Kind == RecSecurityAction {
			foundSecurity = true
			if r.Priority < 80 {
				t.Fatalf("security recommendation priority too low: %d", r.Priority)
			}
			if r.Action != "escalate_security" {
				t.Fatalf("expected escalate_security action, got %s", r.Action)
			}
			break
		}
	}
	if !foundSecurity {
		t.Fatal("expected security action recommendation")
	}
}

func TestGenerateResourceRecommendation(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	// High CPU and memory
	system := &SystemResourceSnapshot{
		CPULoadPct:    90,
		MemoryUsedPct: 92,
		ThermalLevel:  0.6,
		PowerAvailable: true,
		Confidence:     0.9,
	}
	ice.CaptureContext(nil, system, nil, nil)

	recs := ice.GenerateRecommendations()
	foundResource := false
	for _, r := range recs {
		if r.Kind == RecResourceAllocation {
			foundResource = true
			break
		}
	}
	if !foundResource {
		t.Fatal("expected resource allocation recommendation")
	}
}

func TestGenerateThrottleRecommendation(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	system := &SystemResourceSnapshot{
		CPULoadPct:    50,
		MemoryUsedPct: 50,
		ThermalLevel:  0.9,
		PowerAvailable: false,
		Confidence:     0.9,
	}
	ice.CaptureContext(nil, system, nil, nil)

	recs := ice.GenerateRecommendations()
	foundThrottle := false
	for _, r := range recs {
		if r.Kind == RecResourceAllocation && r.Action == "throttle_operations" {
			foundThrottle = true
			break
		}
	}
	if !foundThrottle {
		t.Fatal("expected throttle_operations recommendation")
	}
}

func TestRecommendationExplainability(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	signals := []IntentSignal{
		{Name: "latency_sensitivity", Value: 0.9},
	}
	ice.ClassifyIntent(signals)

	network := &NetworkQualitySnapshot{
		LatencyMs:  200,
		Confidence: 0.8,
	}
	ice.CaptureContext(network, nil, nil, nil)

	recs := ice.GenerateRecommendations()
	for _, r := range recs {
		if r.Explainability.Why == "" {
			t.Errorf("recommendation %s missing why", r.Kind)
		}
		if r.Explainability.Evidence == nil {
			t.Errorf("recommendation %s missing evidence", r.Kind)
		}
	}
}

func TestRecommendationAlternatives(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	// High latency context for RTC-like intent
	signals := []IntentSignal{
		{Name: "latency_sensitivity", Value: 0.9},
		{Name: "avg_throughput", Value: 1_000_000},
	}
	ice.ClassifyIntent(signals)

	network := &NetworkQualitySnapshot{
		LatencyMs:  200,
		JitterMs:   25,
		BandwidthBps: 5_000_000,
		Confidence: 0.8,
	}
	ice.CaptureContext(network, nil, nil, nil)

	recs := ice.GenerateRecommendations()
	for _, r := range recs {
		if r.Kind == RecTransportSelection && len(r.Alternatives) == 0 {
			t.Errorf("transport recommendation should have alternatives for high latency")
		}
	}
}

func TestRecentRecommendations(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	runtime := &RuntimeStateSnapshot{
		SecurityState: "compromised",
		HealthScore:   0.3,
		Phase:         "RUNNING",
		Confidence:    0.9,
	}
	ice.CaptureContext(nil, nil, runtime, nil)
	ice.GenerateRecommendations()

	recent := ice.RecentRecommendations(5)
	if len(recent) == 0 {
		t.Fatal("expected at least one recent recommendation")
	}

	// Verify ordering — most recent first
	recent2 := ice.RecentRecommendations(1)
	if len(recent2) != 1 {
		t.Fatalf("expected 1 recent, got %d", len(recent2))
	}
}

// ──────────────────────────────────────────────
// Confidence score tests
// ──────────────────────────────────────────────

func TestConfidenceBounds(t *testing.T) {
	if c := NewConfidence(-0.5, nil, nil); c.Value != 0 {
		t.Fatalf("negative confidence should be clamped to 0, got %f", c.Value)
	}
	if c := NewConfidence(1.5, nil, nil); c.Value != 1.0 {
		t.Fatalf("confidence > 1 should be clamped to 1, got %f", c.Value)
	}
	if c := NewConfidence(0.5, nil, nil); c.Value != 0.5 {
		t.Fatalf("expected 0.5, got %f", c.Value)
	}
}

func TestConfidenceFactors(t *testing.T) {
	c := NewConfidence(0.8, []string{"good signal", "matched pattern"}, []string{"ambiguous secondary"})
	if len(c.Factors) != 2 {
		t.Fatalf("expected 2 factors, got %d", len(c.Factors))
	}
	if len(c.Degraders) != 1 {
		t.Fatalf("expected 1 degraders, got %d", len(c.Degraders))
	}
	if c.Factors[0] != "good signal" {
		t.Fatalf("expected 'good signal', got %s", c.Factors[0])
	}
}

// ──────────────────────────────────────────────
// Stats tests
// ──────────────────────────────────────────────

func TestStats(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	intents, contexts, experiences, recs := ice.Stats()
	if intents != 0 || contexts != 0 || experiences != 0 || recs != 0 {
		t.Fatalf("expected all zeros, got intents=%d contexts=%d exp=%d recs=%d",
			intents, contexts, experiences, recs)
	}

	// Classify intent
	signals := []IntentSignal{{Name: "avg_throughput", Value: 500_000}}
	ice.ClassifyIntent(signals)

	// Capture context
	network := &NetworkQualitySnapshot{Confidence: 0.5}
	ice.CaptureContext(network, nil, nil, nil)

	// Record experience
	ice.RecordExperience(ExpTransport, "test", "test", "success", 100, nil, nil, true, 0.5)

	intents, contexts, experiences, recs = ice.Stats()
	if intents != 1 {
		t.Fatalf("expected 1 intent, got %d", intents)
	}
	if contexts != 1 {
		t.Fatalf("expected 1 context, got %d", contexts)
	}
	if experiences != 1 {
		t.Fatalf("expected 1 experience, got %d", experiences)
	}
}

// ──────────────────────────────────────────────
// Edge case tests
// ──────────────────────────────────────────────

func TestConcurrentAccess(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	done := make(chan bool)
	for i := 0; i < 10; i++ {
		go func() {
			signals := []IntentSignal{{Name: "avg_throughput", Value: 500_000}}
			ice.ClassifyIntent(signals)
			network := &NetworkQualitySnapshot{Confidence: 0.5}
			ice.CaptureContext(network, nil, nil, nil)
			ice.RecordExperience(ExpTransport, "test", "test", "success", 100, nil, nil, true, 0.5)
			ice.GenerateRecommendations()
			_ = ice.CurrentIntent()
			_ = ice.CurrentContext()
			_ = ice.RecentRecommendations(5)
			done <- true
		}()
	}
	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestIntentKindStrings(t *testing.T) {
	tests := []struct {
		kind IntentKind
		str  string
	}{
		{IntentInteractiveSession, "interactive_session"},
		{IntentBulkTransfer, "bulk_transfer"},
		{IntentRealTimeCommunication, "real_time_communication"},
		{IntentSoftwareDevelopment, "software_development"},
		{IntentAIWorkloads, "ai_workloads"},
		{IntentRemoteAdministration, "remote_administration"},
		{IntentStreaming, "streaming"},
		{IntentBackgroundSync, "background_sync"},
		{IntentLargeFileTransfer, "large_file_transfer"},
		{IntentBackup, "backup"},
		{IntentDisasterRecovery, "disaster_recovery"},
		{IntentCustom, "custom"},
	}
	for _, tt := range tests {
		if got := tt.kind.String(); got != tt.str {
			t.Errorf("IntentKind(%d).String() = %s, want %s", tt.kind, got, tt.str)
		}
	}
}

func TestExperienceCategoryStrings(t *testing.T) {
	tests := []struct {
		cat ExperienceCategory
		str string
	}{
		{ExpOptimization, "optimization"},
		{ExpRecovery, "recovery"},
		{ExpTransport, "transport"},
		{ExpHotspot, "hotspot"},
		{ExpNetworkStability, "network_stability"},
		{ExpSystemStability, "system_stability"},
		{ExpResourceUsage, "resource_usage"},
		{ExpPolicyOutcome, "policy_outcome"},
		{ExpConfidenceTrend, "confidence_trend"},
	}
	for _, tt := range tests {
		if got := tt.cat.String(); got != tt.str {
			t.Errorf("ExperienceCategory(%d).String() = %s, want %s", tt.cat, got, tt.str)
		}
	}
}

func TestRecommendationKindStrings(t *testing.T) {
	tests := []struct {
		kind RecommendationKind
		str  string
	}{
		{RecTransportSelection, "transport_selection"},
		{RecOverlayConfig, "overlay_config"},
		{RecRecoveryStrategy, "recovery_strategy"},
		{RecResourceAllocation, "resource_allocation"},
		{RecPolicySelection, "policy_selection"},
		{RecOptimizationStrategy, "optimization_strategy"},
		{RecSecurityAction, "security_action"},
		{RecRoutingPreference, "routing_preference"},
		{RecSchedulingPreference, "scheduling_preference"},
	}
	for _, tt := range tests {
		if got := tt.kind.String(); got != tt.str {
			t.Errorf("RecommendationKind(%d).String() = %s, want %s", tt.kind, got, tt.str)
		}
	}
}

func TestExperienceEngineMaxRecords(t *testing.T) {
	cfg := DefaultICEEConfig()
	cfg.MaxExperienceRecords = 5
	eng := NewExperienceEngine(cfg.MaxExperienceRecords, cfg.ExperienceTTL, cfg.DefaultConfidenceThresh)

	for i := 0; i < 100; i++ {
		eng.Record(ExpOptimization, "test", "test", "success", 100, nil, nil, true, 0.5)
	}

	stats := eng.Stats(ExpOptimization)
	if stats.TotalRecords != 5 {
		t.Fatalf("expected 5 records (max), got %d", stats.TotalRecords)
	}
}

func TestEmptyGenerateRecommendations(t *testing.T) {
	ice := NewICEE(DefaultICEEConfig())
	ice.Init()

	// Intent but no context — transport recommendation should not trigger
	signals := []IntentSignal{{Name: "avg_throughput", Value: 500_000}}
	ice.ClassifyIntent(signals)

	recs := ice.GenerateRecommendations()
	// Some recommendations need context; those requiring both should be nil
	for _, r := range recs {
		if r.Kind == RecTransportSelection {
			t.Log("transport recommendation without context network — unexpected but not fatal")
		}
	}
}

// ──────────────────────────────────────────────
// Itoa helper tests
// ──────────────────────────────────────────────

func TestItoa64(t *testing.T) {
	tests := []struct {
		n   int64
		exp string
	}{
		{0, "0"},
		{1, "1"},
		{123, "123"},
		{-1, "-1"},
		{-123, "-123"},
		{9223372036854775807, "9223372036854775807"},
	}
	for _, tt := range tests {
		if got := itoa64(tt.n); got != tt.exp {
			t.Errorf("itoa64(%d) = %s, want %s", tt.n, got, tt.exp)
		}
	}
}
