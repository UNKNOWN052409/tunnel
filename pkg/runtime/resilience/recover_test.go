package resilience

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestRecoveryPlannerTransient(t *testing.T) {
	p := NewRecoveryPlanner()
	report := &FailureReport{
		ID:        "test-1",
		Component: "comp-a",
		Category:  CategoryTransient,
	}
	plan, err := p.Plan(report)
	if err != nil {
		t.Fatalf("Plan failed: %v", err)
	}
	if plan == nil {
		t.Fatal("expected non-nil plan")
	}
	if plan.FailureID != "test-1" {
		t.Errorf("expected FailureID 'test-1', got %s", plan.FailureID)
	}
	if len(plan.Steps) == 0 {
		t.Fatal("expected at least 1 step")
	}
	if plan.Steps[0].Action != ActionRetry {
		t.Errorf("expected first step to be RETRY, got %v", plan.Steps[0].Action)
	}
}

func TestRecoveryPlannerSecurity(t *testing.T) {
	p := NewRecoveryPlanner()
	report := &FailureReport{
		ID:       "test-2",
		Category: CategorySecurity,
	}
	plan, _ := p.Plan(report)
	if plan.Steps[0].Action != ActionIsolate {
		t.Errorf("expected first step ISOLATE for security, got %v", plan.Steps[0].Action)
	}
}

func TestRecoveryPlannerConfigError(t *testing.T) {
	p := NewRecoveryPlanner()
	report := &FailureReport{
		ID:       "test-3",
		Category: CategoryConfigError,
	}
	plan, _ := p.Plan(report)
	if plan.Steps[0].Action != ActionReloadConfig {
		t.Errorf("expected first step RELOAD_CONFIG for config error, got %v", plan.Steps[0].Action)
	}
}

func TestRecoveryPlannerCustomPlan(t *testing.T) {
	p := NewRecoveryPlanner()
	p.SetPlan(CategoryNetwork, []RecoveryStep{
		{Action: ActionFallback, Target: "backup", Timeout: 1 * time.Second},
	})

	report := &FailureReport{ID: "test-4", Category: CategoryNetwork}
	plan, _ := p.Plan(report)
	if len(plan.Steps) != 1 || plan.Steps[0].Action != ActionFallback {
		t.Errorf("expected custom FALLBACK step, got %v", plan.Steps[0].Action)
	}
}

func TestRecoveryPlannerNilReport(t *testing.T) {
	p := NewRecoveryPlanner()
	_, err := p.Plan(nil)
	if err == nil {
		t.Error("expected error for nil report")
	}
}

func TestRecoveryExecutorSucceeds(t *testing.T) {
	e := NewRecoveryExecutor(4, RecoveryActionHooks{
		Reconnect: func(target string) error {
			return nil // success
		},
	})
	plan := &RecoveryPlan{
		ID: "plan-1",
		Steps: []RecoveryStep{
			{Action: ActionRetry, Target: "op", Timeout: 1 * time.Second},
		},
	}

	ctx := context.Background()
	result := e.Execute(ctx, plan)
	if result.Status != RecoverySucceeded {
		t.Errorf("expected Succeeded, got %v", result.Status)
	}
}

func TestRecoveryExecutorTimeout(t *testing.T) {
	// With a hook that always fails, retry should exhaust and eventually fail
	e := NewRecoveryExecutor(4, RecoveryActionHooks{
		Reconnect: func(target string) error {
			return fmt.Errorf("always fails")
		},
	})
	plan := &RecoveryPlan{
		ID: "plan-2",
		Steps: []RecoveryStep{
			{Action: ActionRetry, Target: "op", Timeout: 100 * time.Millisecond},
		},
	}

	ctx := context.Background()
	result := e.Execute(ctx, plan)
	if result.Status == RecoverySucceeded {
		t.Errorf("expected Failed due to hook failure, got %v", result.Status)
	}
}

func TestRecoveryExecutorConcurrent(t *testing.T) {
	e := NewRecoveryExecutor(2, RecoveryActionHooks{})
	var wg sync.WaitGroup

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			plan := &RecoveryPlan{
				ID:    string(rune('A' + idx)),
				Steps: []RecoveryStep{{Action: ActionRetry, Target: "op", Timeout: 100 * time.Millisecond}},
			}
			ctx := context.Background()
			result := e.Execute(ctx, plan)
			if result.Status == RecoveryPending {
				t.Error("expected terminal status")
			}
		}(i)
	}
	wg.Wait()
}

func TestRecoveryExecutorNilPlan(t *testing.T) {
	e := NewRecoveryExecutor(4, RecoveryActionHooks{})
	result := e.Execute(context.Background(), nil)
	if result.Status != RecoveryFailed {
		t.Errorf("expected Failed for nil plan, got %v", result.Status)
	}
}

func TestRecoveryValidatorHealthOK(t *testing.T) {
	v := NewRecoveryValidator(
		func(component string) core.HealthStatus { return core.HealthOK },
		nil,
	)
	plan := &RecoveryPlan{ID: "plan-v", Steps: []RecoveryStep{{Target: "comp"}}}
	result := &RecoveryResult{PlanID: "plan-v", Status: RecoverySucceeded}

	err := v.Validate(context.Background(), plan, result)
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestRecoveryValidatorHealthCritical(t *testing.T) {
	escalated := make(chan *FailureReport, 10)
	v := NewRecoveryValidator(
		func(component string) core.HealthStatus { return core.HealthCritical },
		nil,
	)
	v.SetEscalationHandler(func(r *FailureReport) { escalated <- r })

	plan := &RecoveryPlan{ID: "plan-v2", Steps: []RecoveryStep{{Target: "comp"}}}
	result := &RecoveryResult{PlanID: "plan-v2", Status: RecoverySucceeded}

	err := v.Validate(context.Background(), plan, result)
	if err == nil {
		t.Error("expected error for health critical after recovery")
	}

	select {
	case report := <-escalated:
		if report.State != StateEscalated {
			t.Errorf("expected Escalated state, got %v", report.State)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("expected escalation handler to be called")
	}
}

func TestRecoveryValidatorCircuitOpen(t *testing.T) {
	v := NewRecoveryValidator(
		nil,
		func(endpoint string) (CircuitState, bool) { return CircuitOpen, true },
	)

	plan := &RecoveryPlan{ID: "plan-v3", Steps: []RecoveryStep{{Target: "comp"}}}
	result := &RecoveryResult{PlanID: "plan-v3", Status: RecoverySucceeded}

	err := v.Validate(context.Background(), plan, result)
	if err == nil {
		t.Error("expected error for circuit open after recovery")
	}
}

func TestRecoveryValidatorNotSucceeded(t *testing.T) {
	v := NewRecoveryValidator(nil, nil)
	plan := &RecoveryPlan{ID: "plan-v4"}
	result := &RecoveryResult{PlanID: "plan-v4", Status: RecoveryFailed}

	err := v.Validate(context.Background(), plan, result)
	if err == nil {
		t.Error("expected error for non-succeeded recovery")
	}
}

func TestResilienceManagerStartStop(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	ctx := context.Background()

	if err := rm.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := rm.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}

func TestResilienceManagerReportFailure(t *testing.T) {
	rm := NewResilienceManager(Config{
		Enabled:              true,
		DetectInterval:       50 * time.Millisecond,
		ClassifyMaxRepeats:   3,
		CircuitThreshold:     5,
		CircuitTimeout:       100 * time.Millisecond,
		IsolateMaxLevel:      IsolationHard,
		HistoryRetention:     24 * time.Hour,
		RecoveryMaxConcurrent: 4,
		ProbeInterval:        50 * time.Millisecond,
	})

	ctx := context.Background()
	_ = rm.Start(ctx)
	defer rm.Stop()

	result, err := rm.ReportFailure(&FailureReport{
		Component: "test-comp",
		Severity:  SeverityHigh,
		Category:  CategoryTransient,
		Symptoms:  []string{"timeout"},
	})
	if err != nil {
		t.Fatalf("ReportFailure failed: %v", err)
	}
	if result.Status != RecoveryPending {
		t.Errorf("expected Pending, got %v", result.Status)
	}

	// Wait for async processing
	time.Sleep(200 * time.Millisecond)

	stats, _ := rm.GetStats()
	if stats.TotalFailures == 0 {
		t.Error("expected at least 1 failure recorded")
	}
}

func TestResilienceManagerGetStats(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	ctx := context.Background()
	_ = rm.Start(ctx)
	defer rm.Stop()

	fStats, rStats := rm.GetStats()
	if fStats == nil {
		t.Error("expected non-nil failure stats")
	}
	if rStats == nil {
		t.Error("expected non-nil recovery stats")
	}
}

func TestResilienceManagerGetHistory(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	failures, recoveries := rm.GetHistory(HistoryFilter{})
	if failures == nil {
		t.Error("expected non-nil failures slice")
	}
	if recoveries == nil {
		t.Error("expected non-nil recoveries slice")
	}
}

func TestResilienceManagerHealth(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	status := rm.Health()
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestResilienceManagerAccessors(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	if rm.CircuitBreaker() == nil {
		t.Error("expected non-nil circuit breaker")
	}
	if rm.Isolation() == nil {
		t.Error("expected non-nil isolation manager")
	}
	if rm.Detector() == nil {
		t.Error("expected non-nil detector")
	}
}

func TestResilienceManagerConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.DetectInterval = 10 * time.Second

	rm := NewResilienceManager(cfg)
	returned := rm.Config()
	if returned.DetectInterval != 10*time.Second {
		t.Errorf("expected 10s detect interval, got %v", returned.DetectInterval)
	}
}

func TestResilienceManagerDoubleStartStop(t *testing.T) {
	rm := NewResilienceManager(DefaultConfig())
	ctx := context.Background()

	if err := rm.Start(ctx); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	if err := rm.Start(ctx); err != nil {
		t.Errorf("second Start should not fail: %v", err)
	}

	if err := rm.Stop(); err != nil {
		t.Fatalf("first Stop failed: %v", err)
	}
	if err := rm.Stop(); err != nil {
		t.Errorf("second Stop should not fail: %v", err)
	}
}

var _ = core.HealthOK
