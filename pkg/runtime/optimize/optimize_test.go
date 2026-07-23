package optimize

import (
	"context"
	"testing"
	"time"
)

func TestErrOptimizerNotFound(t *testing.T) {
	err := &Error{Code: ErrOptimizerNotFound, Message: "test"}
	if err.Error() != "test (optimizer_not_found)" {
		t.Errorf("unexpected error: %s", err.Error())
	}
}

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.SamplingInterval <= 0 {
		t.Error("SamplingInterval must be positive")
	}
	if cfg.EvaluationInterval <= 0 {
		t.Error("EvaluationInterval must be positive")
	}
	if cfg.Cooldown <= 0 {
		t.Error("Cooldown must be positive")
	}
	if cfg.Enabled != true {
		t.Error("DefaultConfig should have Enabled=true")
	}
}

func TestAdaptiveFrameworkNew(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	if af == nil {
		t.Fatal("NewAdaptiveFramework must not return nil")
	}
}

func TestAdaptiveFrameworkRegisterAndGet(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	opt := &mockOptimizer{name: "test_opt"}
	err := af.RegisterOptimizer(opt)
	if err != nil {
		t.Fatalf("RegisterOptimizer failed: %v", err)
	}

	got := af.GetOptimizer("test_opt")
	if got == nil {
		t.Fatal("GetOptimizer returned nil for registered optimizer")
	}
	if got.Name() != "test_opt" {
		t.Errorf("expected test_opt, got %s", got.Name())
	}
}

func TestAdaptiveFrameworkRegisterDuplicate(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	opt := &mockOptimizer{name: "dup"}
	if err := af.RegisterOptimizer(opt); err != nil {
		t.Fatalf("first register failed: %v", err)
	}
	err := af.RegisterOptimizer(opt)
	if err == nil {
		t.Fatal("expected error for duplicate registration")
	}
}

func TestAdaptiveFrameworkUnregister(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	opt := &mockOptimizer{name: "del"}
	_ = af.RegisterOptimizer(opt)
	af.UnregisterOptimizer("del")
	if got := af.GetOptimizer("del"); got != nil {
		t.Error("expected nil after unregister")
	}
}

func TestAdaptiveFrameworkStartStop(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := af.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	af.Stop()

	metrics := af.Metrics()
	if metrics == nil {
		t.Fatal("Metrics must not return nil")
	}
}

func TestAdaptiveFrameworkStartTwiceError(t *testing.T) {
	af := NewAdaptiveFramework(DefaultConfig(), nil, nil)
	ctx := context.Background()
	if err := af.Start(ctx); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	err := af.Start(ctx)
	if err == nil {
		t.Fatal("expected error on second Start")
	}
	af.Stop()
}

// mockOptimizer implements Optimizer for testing
type mockOptimizer struct {
	name  string
	optFn func(context.Context, []MetricSample) *Optimization
}

func (m *mockOptimizer) Name() string                { return m.name }
func (m *mockOptimizer) Reset() error                 { return nil }
func (m *mockOptimizer) Measure(ctx context.Context) []MetricSample {
	return []MetricSample{{Name: "mock", Value: 1.0, Timestamp: time.Now()}}
}
func (m *mockOptimizer) Optimize(ctx context.Context, metrics []MetricSample) *Optimization {
	if m.optFn != nil {
		return m.optFn(ctx, metrics)
	}
	return nil
}

func TestOptimizerAdapter(t *testing.T) {
	opt := &mockOptimizer{name: "adapter_test"}
	oa := &optimizerAdapter{opt: opt}
	if oa.Name() != "adapter_test" {
		t.Errorf("expected adapter_test, got %s", oa.Name())
	}
	samples := oa.Measure(context.Background())
	if len(samples) != 1 {
		t.Errorf("expected 1 sample, got %d", len(samples))
	}
}
