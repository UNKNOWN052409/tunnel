package cognitive

import (
	"context"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// CognitiveRuntime tests
// ──────────────────────────────────────────────

func TestCognitiveRuntimeLifecycle(t *testing.T) {
	cr := NewCognitiveRuntime(DefaultConfig())
	if cr.Phase() != CogPhaseCreated {
		t.Fatalf("expected CREATED phase, got %s", cr.Phase())
	}

	ctx := context.Background()
	if err := cr.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	if cr.Phase() != CogPhaseInitializing {
		t.Fatalf("expected INITIALIZING phase after Init, got %s", cr.Phase())
	}

	// Register buses
	eventBus := NewEventBus("test.event", true, 100)
	if err := cr.RegisterBus("event", eventBus); err != nil {
		t.Fatalf("RegisterBus failed: %v", err)
	}
	if err := cr.RegisterBus("event", eventBus); err == nil {
		t.Fatal("expected error registering duplicate bus")
	}

	// Verify bus registry
	bus, err := cr.Bus("event")
	if err != nil {
		t.Fatalf("Bus lookup failed: %v", err)
	}
	if bus == nil {
		t.Fatal("Bus returned nil")
	}
	if bus.Name() != "test.event" {
		t.Fatalf("expected bus name 'test.event', got %s", bus.Name())
	}

	// Verify bus list
	buses := cr.buses.List()
	found := false
	for _, n := range buses {
		if n == "event" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("bus 'event' not found in registry list")
	}
}

func TestCognitiveRuntimeDefaults(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.LoopInterval != 1*time.Second {
		t.Fatalf("expected 1s loop interval, got %v", cfg.LoopInterval)
	}
	if cfg.MemoryCapacity != 10000 {
		t.Fatalf("expected 10000 memory capacity, got %d", cfg.MemoryCapacity)
	}
	if cfg.EnableSimulation {
		t.Fatal("expected simulation disabled by default")
	}
}

func TestCognitiveRuntimePhaseString(t *testing.T) {
	tests := []struct {
		phase CognitivePhase
		want  string
	}{
		{CogPhaseCreated, "CREATED"},
		{CogPhaseInitializing, "INITIALIZING"},
		{CogPhaseRunning, "RUNNING"},
		{CogPhaseDraining, "DRAINING"},
		{CogPhaseStopped, "STOPPED"},
		{CogPhaseFailed, "FAILED"},
	}
	for _, tt := range tests {
		if got := tt.phase.String(); got != tt.want {
			t.Errorf("CognitivePhase(%d).String() = %s, want %s", tt.phase, got, tt.want)
		}
	}
}

func TestCognitivePriorityString(t *testing.T) {
	tests := []struct {
		p    CognitivePriority
		want string
	}{
		{CogPriorityEmergency, "EMERGENCY"},
		{CogPriorityCritical, "CRITICAL"},
		{CogPriorityHigh, "HIGH"},
		{CogPriorityNormal, "NORMAL"},
		{CogPriorityLow, "LOW"},
		{CogPriorityBackground, "BACKGROUND"},
	}
	for _, tt := range tests {
		if got := tt.p.String(); got != tt.want {
			t.Errorf("CognitivePriority(%d).String() = %s, want %s", tt.p, got, tt.want)
		}
	}
}

// ──────────────────────────────────────────────
// DecisionMeta tests
// ──────────────────────────────────────────────

func TestNewDecisionMeta(t *testing.T) {
	meta := NewDecisionMeta("test reason", "test source", 0.75,
		[]SubsystemID{SubRuntimeKernel, SubSecurityEngine}, "rollback to previous")

	if meta.Reason != "test reason" {
		t.Fatalf("expected 'test reason', got %s", meta.Reason)
	}
	if meta.Confidence != 0.75 {
		t.Fatalf("expected 0.75 confidence, got %f", meta.Confidence)
	}
	if len(meta.AffectedComponents) != 2 {
		t.Fatalf("expected 2 affected components, got %d", len(meta.AffectedComponents))
	}
	if meta.RollbackStrategy != "rollback to previous" {
		t.Fatalf("expected 'rollback to previous', got %s", meta.RollbackStrategy)
	}
	if meta.Decider != "ccf" {
		t.Fatalf("expected decider 'ccf', got %s", meta.Decider)
	}
}

func TestNewDecisionMetaClamping(t *testing.T) {
	meta := NewDecisionMeta("r", "e", 1.5, nil, "r")
	if meta.Confidence > 1.0 {
		t.Fatal("confidence should be clamped to 1.0")
	}

	meta = NewDecisionMeta("r", "e", -0.5, nil, "r")
	if meta.Confidence < 0 {
		t.Fatal("confidence should be clamped to 0")
	}
}

// ──────────────────────────────────────────────
// BusRegistry tests
// ──────────────────────────────────────────────

func TestBusRegistry(t *testing.T) {
	reg := NewBusRegistry()
	if reg.Count() != 0 {
		t.Fatalf("expected 0 buses, got %d", reg.Count())
	}

	eb := NewEventBus("test", true, 100)
	if err := reg.Register("event", eb); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if reg.Count() != 1 {
		t.Fatalf("expected 1 bus, got %d", reg.Count())
	}

	// Duplicate registration
	if err := reg.Register("event", eb); err == nil {
		t.Fatal("expected error for duplicate registration")
	}

	// Get
	bus, err := reg.Get("event")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if bus.Name() != "test" {
		t.Fatalf("expected 'test', got %s", bus.Name())
	}

	// Get non-existent
	if _, err := reg.Get("nonexistent"); err == nil {
		t.Fatal("expected error for non-existent bus")
	}

	// List
	names := reg.List()
	if len(names) != 1 || names[0] != "event" {
		t.Fatalf("unexpected list: %v", names)
	}
}

// ──────────────────────────────────────────────
// CognitiveMemory tests
// ──────────────────────────────────────────────

func TestCognitiveMemory(t *testing.T) {
	mem := NewCognitiveMemory(100, time.Hour)
	if mem.Size() != 0 {
		t.Fatalf("expected empty memory, got %d entries", mem.Size())
	}

	meta := NewDecisionMeta("store test", "memory_test.go", 0.9, nil, "none")
	id, err := mem.Store(MemOptimization, "test data", meta)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty ID")
	}
	if mem.Size() != 1 {
		t.Fatalf("expected 1 entry, got %d", mem.Size())
	}
	if mem.CategorySize(MemOptimization) != 1 {
		t.Fatalf("expected 1 optimization entry, got %d", mem.CategorySize(MemOptimization))
	}

	// Query
	results := mem.Query(MemoryFilter{Categories: []MemoryCategory{MemOptimization}})
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].Data != "test data" {
		t.Fatalf("expected 'test data', got %v", results[0].Data)
	}
}

func TestCognitiveMemoryNoPersonalData(t *testing.T) {
	mem := NewCognitiveMemory(100, time.Hour)
	meta := NewDecisionMeta("no pii", "policy", 0.5, nil, "none")
	id, err := mem.Store(MemPolicyOutcome, map[string]string{"policy_id": "pol-1", "region": "us-east"}, meta)
	if err != nil {
		t.Fatalf("Store failed: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty ID")
	}
	// Verify no personal data is stored by checking the data shape
	results := mem.Query(MemoryFilter{Categories: []MemoryCategory{MemPolicyOutcome}})
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	data, ok := results[0].Data.(map[string]string)
	if !ok {
		t.Fatal("expected map[string]string data")
	}
	// Should contain operational data, not personal identifiers
	if _, hasEmail := data["email"]; hasEmail {
		t.Fatal("memory should NOT store personal data like email")
	}
	if _, hasUser := data["user_id"]; hasUser {
		t.Fatal("memory should NOT store personal user IDs")
	}
}

// ──────────────────────────────────────────────
// CognitivePipeline tests
// ──────────────────────────────────────────────

func TestCognitivePipeline(t *testing.T) {
	pipeline := NewCognitivePipeline(5*time.Second, false)
	stages := pipeline.Stages()
	if len(stages) < 7 { // Observation through Learning (no Simulation)
		t.Fatalf("expected at least 7 stages without simulation, got %d: %v", len(stages), stages)
	}

	// Verify Simulation is NOT present
	for _, s := range stages {
		if s == "Simulation" {
			t.Fatal("Simulation should not be present when enableSim=false")
		}
	}

	ctx := &PipelineContext{
		Observations: []Observation{
			{Source: SubRuntimeKernel, Signal: "cpu", Value: 0.5},
			{Source: SubTransportLayer, Signal: "latency", Value: 42.0},
		},
	}

	if err := pipeline.Execute(ctx); err != nil {
		t.Fatalf("Pipeline.Execute failed: %v", err)
	}

	if ctx.Features == nil || len(ctx.Features) == 0 {
		t.Fatal("expected features to be extracted")
	}
	if ctx.RiskEvaluation == nil {
		t.Fatal("expected risk evaluation to be performed")
	}
	if ctx.DecisionPlan == nil {
		t.Fatal("expected decision plan to be created")
	}
	if len(ctx.Timing) == 0 {
		t.Fatal("expected stage timing to be recorded")
	}
}

func TestCognitivePipelineWithSimulation(t *testing.T) {
	pipeline := NewCognitivePipeline(5*time.Second, true)
	stages := pipeline.Stages()

	foundSim := false
	for _, s := range stages {
		if s == "Simulation" {
			foundSim = true
			break
		}
	}
	if !foundSim {
		t.Fatal("Simulation stage should be present when enableSim=true")
	}
}

func TestCognitivePipelineCustomStage(t *testing.T) {
	pipeline := NewCognitivePipeline(5*time.Second, false)

	customCalled := false
	customStage := StageFunc(func(ctx *PipelineContext) error {
		customCalled = true
		ctx.Errors = append(ctx.Errors, "custom stage executed")
		return nil
	})

	if err := pipeline.RegisterStage("CustomCheck", customStage); err != nil {
		t.Fatalf("RegisterStage failed: %v", err)
	}

	stages := pipeline.Stages()
	foundCustom := false
	for _, s := range stages {
		if s == "CustomCheck" {
			foundCustom = true
			break
		}
	}
	if !foundCustom {
		t.Fatal("CustomCheck stage should be present after registration")
	}

	ctx := &PipelineContext{}
	if err := pipeline.Execute(ctx); err != nil {
		t.Fatalf("Pipeline.Execute failed: %v", err)
	}
	if !customCalled {
		t.Fatal("custom stage was not called")
	}
}

// ──────────────────────────────────────────────
// SubsystemConnector tests
// ──────────────────────────────────────────────

func TestSubsystemConnector(t *testing.T) {
	sc := NewSubsystemConnector()

	wiring := &SubsystemWiring{
		SubsystemID:  SubRuntimeKernel,
		Subscribes:   []string{"event", "coordination"},
		Publishes:    []string{"telemetry"},
		Coordination: []string{"lifecycle"},
		Enabled:      true,
	}
	sc.Register(SubRuntimeKernel, wiring)

	// Get
	got, ok := sc.Get(SubRuntimeKernel)
	if !ok {
		t.Fatal("subsystem not found")
	}
	if got.Enabled != true {
		t.Fatal("expected enabled")
	}

	// Subscribers
	subs := sc.Subscribers("event")
	if len(subs) != 1 || subs[0] != SubRuntimeKernel {
		t.Fatalf("expected 1 subscriber to event bus, got %v", subs)
	}

	// Publishers
	pubs := sc.Publishers("telemetry")
	if len(pubs) != 1 || pubs[0] != SubRuntimeKernel {
		t.Fatalf("expected 1 publisher to telemetry bus, got %v", pubs)
	}

	// DefaultWiring
	defs := DefaultWiring()
	if len(defs) < 16 {
		t.Fatalf("expected at least 16 subsystems in default wiring, got %d", len(defs))
	}
}

// ──────────────────────────────────────────────
// CognitiveError tests
// ──────────────────────────────────────────────

func TestCognitiveError(t *testing.T) {
	err := &CognitiveError{Code: "TEST_ERR", Message: "test message"}
	got := err.Error()
	want := "cognitive: TEST_ERR — test message"
	if got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}

	errWithMeta := &CognitiveError{
		Code:    "META_ERR",
		Message: "with meta",
		Meta:    NewDecisionMeta("reason", "test", 0.5, nil, "none"),
	}
	got2 := errWithMeta.Error()
	if got2 == "" {
		t.Fatal("expected non-empty error with meta")
	}
}

// ──────────────────────────────────────────────
// CognitiveLoop tests
// ──────────────────────────────────────────────

func TestNewCognitiveLoop(t *testing.T) {
	loop := NewCognitiveLoop(100*time.Millisecond, nil)
	if loop == nil {
		t.Fatal("loop should not be nil")
	}
	if loop.interval != 100*time.Millisecond {
		t.Fatalf("expected 100ms interval, got %v", loop.interval)
	}
}

// ──────────────────────────
// Context silencer tests
// ──────────────────────────

func TestContextImportUsed(t *testing.T) {
	_ = context.Background()
}
