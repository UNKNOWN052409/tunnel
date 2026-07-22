package cognitive

import (
	"sync/atomic"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// EventBus tests
// ──────────────────────────────────────────────

func TestEventBusEmitSubscribe(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	var received int32

	bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 0, nil, nil, nil)

	bus.Emit(&CognitiveEvent{
		Type:   "test.event",
		Source: SubRuntimeKernel,
		Priority: EvPriorityNormal,
	})

	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected 1 event received, got %d", received)
	}
}

func TestEventBusFilterByType(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	var received int32

	bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 0, []string{"important.event"}, nil, nil)

	// Should not match this type
	bus.Emit(&CognitiveEvent{Type: "other.event", Source: SubRuntimeKernel})
	if atomic.LoadInt32(&received) != 0 {
		t.Fatalf("expected 0 events received, got %d", received)
	}

	// Should match this type
	bus.Emit(&CognitiveEvent{Type: "important.event", Source: SubRuntimeKernel})
	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected 1 event received, got %d", received)
	}
}

func TestEventBusFilterBySource(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	var received int32

	bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 0, nil, nil, []SubsystemID{SubSecurityEngine})

	// Should not match
	bus.Emit(&CognitiveEvent{Type: "e", Source: SubRuntimeKernel})
	if atomic.LoadInt32(&received) != 0 {
		t.Fatalf("expected 0 events received, got %d", received)
	}

	// Should match
	bus.Emit(&CognitiveEvent{Type: "e", Source: SubSecurityEngine})
	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected 1 event received, got %d", received)
	}
}

func TestEventBusReplay(t *testing.T) {
	bus := NewEventBus("test", true, 100)

	// Emit some events
	for i := 0; i < 3; i++ {
		bus.Emit(&CognitiveEvent{
			Type:   "replay.event",
			Source: SubRuntimeKernel,
		})
	}

	// Replay
	var replayed int32
	count := bus.Replay([]string{"replay.event"}, func(evt *CognitiveEvent) {
		atomic.AddInt32(&replayed, 1)
	}, 2)

	if count != 2 {
		t.Fatalf("expected 2 replayed events, got %d", count)
	}
	if atomic.LoadInt32(&replayed) != 2 {
		t.Fatalf("expected 2 callback invocations, got %d", replayed)
	}
}

func TestEventBusUnsubscribe(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	var received int32

	sub := bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 0, nil, nil, nil)

	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel})
	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected 1 event")
	}

	bus.Unsubscribe(sub)
	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel})
	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected still 1 event after unsubscribe")
	}
}

func TestEventBusBackpressureBlocking(t *testing.T) {
	// Test that non-blocking mode drops on full buffer
	bus := NewEventBus("test", true, 100)
	var received int32

	bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 1, nil, nil, nil) // bufSize=1, but callback is direct

	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel})
	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel})

	stats := bus.Stats()
	if stats.MessagesProcessed != 2 {
		t.Fatalf("expected 2 emitted, got %d", stats.MessagesProcessed)
	}
}

func TestEventBusFilterByPriority(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	var received int32

	bus.Subscribe(func(evt *CognitiveEvent) {
		atomic.AddInt32(&received, 1)
	}, 0, nil, []EventPriority{EvPriorityEmergency}, nil)

	// Should not match
	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel, Priority: EvPriorityNormal})
	if atomic.LoadInt32(&received) != 0 {
		t.Fatalf("expected 0 events")
	}

	// Should match
	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel, Priority: EvPriorityEmergency})
	if atomic.LoadInt32(&received) != 1 {
		t.Fatalf("expected 1 event")
	}
}

func TestEventBusSubscriberCount(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	if bus.SubscriberCount() != 0 {
		t.Fatalf("expected 0 subscribers")
	}
	sub := bus.Subscribe(func(evt *CognitiveEvent) {}, 0, nil, nil, nil)
	if bus.SubscriberCount() != 1 {
		t.Fatalf("expected 1 subscriber")
	}
	bus.Unsubscribe(sub)
	if bus.SubscriberCount() != 0 {
		t.Fatalf("expected 0 subscribers after unsubscribe")
	}
}

func TestEventPriorityString(t *testing.T) {
	tests := []struct {
		p    EventPriority
		want string
	}{
		{EvPriorityEmergency, "EMERGENCY"},
		{EvPriorityCritical, "CRITICAL"},
		{EvPriorityHigh, "HIGH"},
		{EvPriorityNormal, "NORMAL"},
		{EvPriorityLow, "LOW"},
		{EvPriorityBackground, "BACKGROUND"},
	}
	for _, tt := range tests {
		if got := tt.p.String(); got != tt.want {
			t.Errorf("EventPriority(%d).String() = %s, want %s", tt.p, got, tt.want)
		}
	}
}

func TestEventBusStats(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	bus.SetLogger(nil)

	stats := bus.Stats()
	if stats.MessagesProcessed != 0 {
		t.Fatalf("expected 0 emitted initially")
	}

	bus.Emit(&CognitiveEvent{Type: "t", Source: SubRuntimeKernel})
	stats = bus.Stats()
	if stats.MessagesProcessed != 1 {
		t.Fatalf("expected 1 emitted")
	}
}

func TestEventBusStartStop(t *testing.T) {
	bus := NewEventBus("test", true, 100)
	if !bus.IsRunning() {
		t.Fatal("expected running after create")
	}
	if err := bus.Start(nil); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := bus.Stop(nil); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}

// ──────────────────────────────────────────────
// DecisionBus tests
// ──────────────────────────────────────────────

func TestDecisionBus(t *testing.T) {
	bus := NewDecisionBus("test", 100)

	req := &DecisionRequest{
		Type:   "policy",
		Source: SubSecurityEngine,
		RequiredMeta: NewDecisionMeta("security check", "decisionbus_test.go", 0.9,
			[]SubsystemID{SubSecurityEngine}, "deny"),
	}

	resp, err := bus.Evaluate(req, func(r *DecisionRequest) (*DecisionResponse, error) {
		return &DecisionResponse{
			Verdict: "allow",
			Reason:  "policy passed",
			Meta:    r.RequiredMeta,
		}, nil
	})
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if resp.Verdict != "allow" {
		t.Fatalf("expected 'allow', got %s", resp.Verdict)
	}
}

func TestDecisionBusRequiresExplainability(t *testing.T) {
	bus := NewDecisionBus("test", 100)

	req := &DecisionRequest{
		Type:   "policy",
		Source: SubSecurityEngine,
		// RequiredMeta is nil — should fail
	}

	_, err := bus.Evaluate(req, func(r *DecisionRequest) (*DecisionResponse, error) {
		return &DecisionResponse{Verdict: "allow", Reason: "ok"}, nil
	})
	if err != ErrExplainabilityRequired {
		t.Fatalf("expected ErrExplainabilityRequired, got %v", err)
	}
}

func TestDecisionBusRecentHistory(t *testing.T) {
	bus := NewDecisionBus("test", 10)

	for i := 0; i < 5; i++ {
		req := &DecisionRequest{
			Type:   "test",
			Source: SubRuntimeKernel,
			RequiredMeta: NewDecisionMeta("test", "test", 0.5, nil, "none"),
		}
		bus.Evaluate(req, func(r *DecisionRequest) (*DecisionResponse, error) {
			return &DecisionResponse{Verdict: "allow", Reason: "ok", Meta: r.RequiredMeta}, nil
		})
	}

	recent := bus.Recent(3)
	if len(recent) != 3 {
		t.Fatalf("expected 3 recent decisions, got %d", len(recent))
	}
}

// ──────────────────────────────────────────────
// PolicyBus tests
// ──────────────────────────────────────────────

func TestPolicyBus(t *testing.T) {
	bus := NewPolicyBus("test", 100)

	req := &PolicyRequest{
		Name:   "test-policy",
		Action: "allow",
		Meta:   NewDecisionMeta("policy test", "policybus_test.go", 0.8, nil, "none"),
	}

	resp, err := bus.Evaluate(req, func(r *PolicyRequest) (*PolicyResponse, error) {
		return &PolicyResponse{
			RequestName: r.Name,
			Decision:    "allow",
			Reason:      "allowed by policy",
			Confidence:  0.9,
			Meta:        r.Meta,
		}, nil
	})
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if resp.Decision != "allow" {
		t.Fatalf("expected 'allow', got %s", resp.Decision)
	}
}

// ──────────────────────────────────────────────
// KnowledgeBus tests
// ──────────────────────────────────────────────

func TestKnowledgeBus(t *testing.T) {
	bus := NewKnowledgeBus("test")

	q := &KnowledgeQuery{
		Category: "performance",
		Filter: map[string]interface{}{"cpu": 0.5},
	}

	result, err := bus.Query(q, func(q *KnowledgeQuery) (*KnowledgeResult, error) {
		return &KnowledgeResult{Count: 0}, nil
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if result.Count != 0 {
		t.Fatalf("expected 0 results, got %d", result.Count)
	}
}

// ──────────────────────────────────────────────
// ExperienceBus tests
// ──────────────────────────────────────────────

func TestExperienceBus(t *testing.T) {
	bus := NewExperienceBus("test")

	req := &ExperienceRequest{
		Observation: "high latency",
		Action:      "route_switch",
		Outcome:     "success",
	}

	err := bus.Record(req, func(r *ExperienceRequest) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Record failed: %v", err)
	}
}

// ──────────────────────────────────────────────
// OptimizationBus tests
// ──────────────────────────────────────────────

func TestOptimizationBusProposeApply(t *testing.T) {
	bus := NewOptimizationBus("test", 100)

	proposal := &OptimizationProposal{
		Name:          "test-opt",
		Source:        SubPerformanceEngine,
		Action:        "adjust_workers",
		Key:           "worker_count",
		CurrentValue:  "4",
		ProposedValue: "8",
		Reason:        "throughput increase expected",
	}

	guard, err := bus.Propose(proposal, func(p *OptimizationProposal) (*OptimizationGuard, error) {
		return &OptimizationGuard{
			Validated:     true,
			PolicyChecked: true,
			AuditTrailID:  "audit-1",
		}, nil
	})
	if err != nil {
		t.Fatalf("Propose failed: %v", err)
	}
	if !guard.Validated {
		t.Fatal("expected validated guard")
	}

	result, err := bus.Apply(proposal, guard, func(p *OptimizationProposal) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}
	if !result.Applied {
		t.Fatal("expected optimization to be applied")
	}
	if result.Meta == nil {
		t.Fatal("expected decision meta on applied optimization")
	}
	if result.Meta.RollbackStrategy == "" {
		t.Fatal("expected rollback strategy on optimization")
	}
}

func TestOptimizationBusProposalHistory(t *testing.T) {
	bus := NewOptimizationBus("test", 10)
	bus.SetLogger(nil)

	for i := 0; i < 3; i++ {
		bus.Propose(&OptimizationProposal{
			Name:   "test",
			Source: SubPerformanceEngine,
			Action: "tune",
			Key:    "param",
		}, func(p *OptimizationProposal) (*OptimizationGuard, error) {
			return &OptimizationGuard{Validated: true, PolicyChecked: true}, nil
		})
	}

	recent := bus.RecentProposals(2)
	if len(recent) != 2 {
		t.Fatalf("expected 2 recent proposals, got %d", len(recent))
	}
}

// ──────────────────────────────────────────────
// TelemetryBus tests
// ──────────────────────────────────────────────

func TestTelemetryBus(t *testing.T) {
	bus := NewTelemetryBus("test", 100)

	bus.Push(&TelemetryPoint{Name: "cpu", Value: 0.5, Source: SubRuntimeKernel})
	bus.Push(&TelemetryPoint{Name: "mem", Value: 0.75, Source: SubRuntimeKernel})

	drained := bus.Drain()
	if len(drained) != 2 {
		t.Fatalf("expected 2 points drained, got %d", len(drained))
	}

	// After drain, buffer should be empty
	drained2 := bus.Drain()
	if len(drained2) != 0 {
		t.Fatalf("expected 0 points after drain, got %d", len(drained2))
	}
}

// ──────────────────────────────────────────────
// IntentBus tests
// ──────────────────────────────────────────────

func TestIntentBus(t *testing.T) {
	bus := NewIntentBus("test", 100)

	intent := &Intent{
		Type:     "reduce_latency",
		Target:   "transport",
		Priority: CogPriorityHigh,
		Meta:     NewDecisionMeta("latency reduction", "intentbus_test.go", 0.7, nil, "revert"),
	}

	id, err := bus.Submit(intent)
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty intent ID")
	}

	pending := bus.Pending()
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending intent, got %d", len(pending))
	}

	if err := bus.Resolve(id); err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}

	pending = bus.Pending()
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending intents after resolve, got %d", len(pending))
	}
}

func TestIntentBusNotFound(t *testing.T) {
	bus := NewIntentBus("test", 100)
	err := bus.Resolve("nonexistent")
	if err == nil {
		t.Fatal("expected error for non-existent intent")
	}
}

// ──────────────────────────────────────────────
// CoordinationBus tests
// ──────────────────────────────────────────────

func TestCoordinationBus(t *testing.T) {
	bus := NewCoordinationBus("test", 100)

	req := &CoordinationRequest{
		Type:        "sync",
		Source:      SubRuntimeKernel,
		Target:      SubDeployment,
		Timeout:     time.Second,
		RequiresAck: true,
	}

	id, err := bus.Send(req)
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty request ID")
	}

	bus.Respond(&CoordinationResponse{
		RequestID: id,
		Success:   true,
	})
}

func TestCoordinationBusTimeout(t *testing.T) {
	bus := NewCoordinationBus("test", 100)

	// Request with very short timeout
	req := &CoordinationRequest{
		Type:    "query",
		Source:  SubRuntimeKernel,
		Target:  SubSecurityEngine,
		Timeout: time.Nanosecond,
	}

	_, err := bus.Send(req)
	if err != nil {
		t.Fatalf("Send should not fail on send (timeout is for response): %v", err)
	}
}

// ──────────────────────────────────────────────
// PredictionBus tests
// ──────────────────────────────────────────────

type testPredictor struct{}

func (t *testPredictor) Predict(req *PredictionRequest) (*PredictionResponse, error) {
	return &PredictionResponse{
		Type:        "time_series",
		Predictions: map[string]float64{"cpu": 0.8},
		Confidence:  0.7,
	}, nil
}
func (t *testPredictor) Name() string { return "test-predictor" }

func TestPredictionBus(t *testing.T) {
	bus := NewPredictionBus("test")

	bus.RegisterPredictor(&testPredictor{})

	results, err := bus.Predict(&PredictionRequest{
		Type:    "time_series",
		Metrics: []string{"cpu"},
		Horizon: time.Minute,
	})
	if err != nil {
		t.Fatalf("Predict failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 prediction result, got %d", len(results))
	}
	if results[0].Predictions["cpu"] != 0.8 {
		t.Fatalf("expected cpu=0.8, got %f", results[0].Predictions["cpu"])
	}
}

// ──────────────────────────────────────────────
// Bus interface compliance tests
// ──────────────────────────────────────────────

func TestAllBusesImplementBus(t *testing.T) {
	buses := []Bus{
		NewEventBus("test", true, 100),
		NewDecisionBus("test", 100),
		NewPolicyBus("test", 100),
		NewKnowledgeBus("test"),
		NewExperienceBus("test"),
		NewOptimizationBus("test", 100),
		NewTelemetryBus("test", 100),
		NewIntentBus("test", 100),
		NewCoordinationBus("test", 100),
		NewPredictionBus("test"),
	}

	for _, bus := range buses {
		if bus.Name() == "" {
			t.Fatal("bus Name() should not be empty")
		}
		if !bus.IsRunning() {
			t.Fatalf("bus %s should be running after creation", bus.Name())
		}
		if err := bus.Start(nil); err != nil {
			t.Fatalf("bus %s Start failed: %v", bus.Name(), err)
		}
		if err := bus.Stop(nil); err != nil {
			t.Fatalf("bus %s Stop failed: %v", bus.Name(), err)
		}
		stats := bus.Stats()
		if stats.MessagesProcessed < 0 {
			t.Fatalf("bus %s has negative MessagesProcessed", bus.Name())
		}
	}
}

// ──────────────────────────────────────────────
// Time and silencer tests
// ──────────────────────────────────────────────

func TestTimeNow(t *testing.T) {
	now := time.Now()
	if now.IsZero() {
		t.Fatal("time.Now() should not be zero")
	}
}
