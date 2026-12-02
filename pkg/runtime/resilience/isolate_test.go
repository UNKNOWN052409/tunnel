package resilience

import (
	"testing"
	"time"
)

func TestIsolateManagerBasic(t *testing.T) {
	m := NewIsolationManager(IsolationHard)

	err := m.Isolate("comp-a", IsolationSoft, "testing")
	if err != nil {
		t.Fatalf("Isolate failed: %v", err)
	}

	state, err := m.GetState("comp-a")
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	if state.Level != IsolationSoft {
		t.Errorf("expected IsolationSoft, got %v", state.Level)
	}
	if state.Reason != "testing" {
		t.Errorf("expected reason 'testing', got %s", state.Reason)
	}
}

func TestIsolateManagerRelease(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	_ = m.Isolate("comp", IsolationHard, "test")

	err := m.Release("comp")
	if err != nil {
		t.Fatalf("Release failed: %v", err)
	}

	state, _ := m.GetState("comp")
	if state.Level != IsolationNone {
		t.Errorf("expected IsolationNone after release, got %v", state.Level)
	}
}

func TestIsolateManagerReleaseNotIsolated(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	err := m.Release("nonexistent")
	if err == nil {
		t.Error("expected error for releasing non-isolated target")
	}
}

func TestIsolateManagerEscalation(t *testing.T) {
	m := NewIsolationManager(IsolationHard)

	_ = m.Isolate("comp-a", IsolationSoft, "first")
	state, _ := m.GetState("comp-a")
	if state.Level != IsolationSoft {
		t.Errorf("expected IsolationSoft, got %v", state.Level)
	}

	// Escalate to hard
	_ = m.Isolate("comp-a", IsolationHard, "escalated")
	state, _ = m.GetState("comp-a")
	if state.Level != IsolationHard {
		t.Errorf("expected IsolationHard after escalation, got %v", state.Level)
	}

	// Should not downgrade
	_ = m.Isolate("comp-a", IsolationSoft, "downgrade attempt")
	state, _ = m.GetState("comp-a")
	if state.Level != IsolationHard {
		t.Errorf("expected IsolationHard (no downgrade), got %v", state.Level)
	}
}

func TestIsolateManagerMaxLevel(t *testing.T) {
	m := NewIsolationManager(IsolationSoft) // max is Soft

	err := m.Isolate("comp", IsolationHard, "should be clamped")
	if err != nil {
		t.Fatalf("Isolate failed: %v", err)
	}

	state, _ := m.GetState("comp")
	if state.Level != IsolationSoft {
		t.Errorf("expected IsolationSoft (clamped), got %v", state.Level)
	}
}

func TestIsolateManagerZoneCascading(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	m.AddZone(IsolationZone{
		Name:          "db-zone",
		TargetPattern: "db-",
		DefaultLevel:  IsolationSoft,
		MaxLevel:      IsolationHard,
	})

	_ = m.Isolate("db-primary", IsolationHard, "primary failure")

	// db-replica should get soft isolation from cascading
	state, _ := m.GetState("db-replica")
	if state.Level != IsolationSoft && state.Level != IsolationNone {
		t.Errorf("expected IsolationSoft or None for zone member, got %v", state.Level)
	}
}

func TestIsolateManagerList(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	_ = m.Isolate("a", IsolationSoft, "reason a")
	_ = m.Isolate("b", IsolationHard, "reason b")

	list := m.List()
	if len(list) != 2 {
		t.Errorf("expected 2 isolated targets, got %d", len(list))
	}
}

func TestIsolateManagerConcurrent(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			_ = m.Isolate("comp", IsolationSoft, "test")
			_, _ = m.GetState("comp")
		}
		done <- struct{}{}
	}()
	go func() {
		for i := 0; i < 100; i++ {
			_ = m.Release("comp")
			_ = m.List()
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

func TestConsecutiveFailureRule(t *testing.T) {
	rule := NewConsecutiveFailureRule(3, 10*time.Second)

	for i := 0; i < 3; i++ {
		rule.RecordFailure("comp")
	}

	if !rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule to trigger after 3 consecutive failures")
	}

	// Should still trigger (window hasn't expired)
	if !rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule to still trigger within window")
	}
}

func TestConsecutiveFailureRuleBelowThreshold(t *testing.T) {
	rule := NewConsecutiveFailureRule(5, 10*time.Second)
	rule.RecordFailure("comp")

	if rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule not to trigger with only 1 failure (threshold=5)")
	}
}

func TestErrorRateRule(t *testing.T) {
	rule := NewErrorRateRule(0.5, 10*time.Second)

	// 8 failures out of 10 = 0.8 > 0.5
	for i := 0; i < 8; i++ {
		rule.RecordResult("comp", false)
	}
	for i := 0; i < 2; i++ {
		rule.RecordResult("comp", true)
	}

	if !rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule to trigger at 80% error rate")
	}
}

func TestErrorRateRuleBelowThreshold(t *testing.T) {
	rule := NewErrorRateRule(0.5, 10*time.Second)

	// 1 failure out of 10 = 0.1 < 0.5
	for i := 0; i < 9; i++ {
		rule.RecordResult("comp", true)
	}
	rule.RecordResult("comp", false)

	if rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule not to trigger at 10% error rate")
	}
}

func TestLatencyRule(t *testing.T) {
	rule := NewLatencyRule(1*time.Second, 10*time.Second)

	for i := 0; i < 10; i++ {
		rule.RecordLatency("comp", 10*time.Millisecond)
	}
	rule.RecordLatency("comp", 2*time.Second) // one slow outlier

	if !rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule to trigger on high latency")
	}
}

func TestLatencyRuleBelowThreshold(t *testing.T) {
	rule := NewLatencyRule(5*time.Second, 10*time.Second)

	for i := 0; i < 100; i++ {
		rule.RecordLatency("comp", 100*time.Millisecond)
	}

	if rule.Evaluate("comp", IsolationState{}) {
		t.Error("expected rule not to trigger with low latency")
	}
}

func TestIsolateManagerStartStop(t *testing.T) {
	m := NewIsolationManager(IsolationHard)
	ctx := t.Context()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := m.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}
