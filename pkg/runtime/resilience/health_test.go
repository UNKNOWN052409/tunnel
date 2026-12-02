package resilience

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestLivenessProbe(t *testing.T) {
	p := NewLivenessProbe("test-liveness", func(ctx context.Context) error {
		return nil
	})

	result := p.Probe(context.Background())
	if result.Status != core.HealthOK {
		t.Errorf("expected OK, got %v", result.Status)
	}
}

func TestLivenessProbeFailure(t *testing.T) {
	p := NewLivenessProbe("test-failure", func(ctx context.Context) error {
		return errors.New("not alive")
	})

	result := p.Probe(context.Background())
	if result.Status != core.HealthCritical {
		t.Errorf("expected Critical, got %v", result.Status)
	}
	if result.Error != "not alive" {
		t.Errorf("expected error 'not alive', got %s", result.Error)
	}
}

func TestCompositeHealthCheckAllOK(t *testing.T) {
	probe1 := NewLivenessProbe("p1", func(ctx context.Context) error { return nil })
	probe2 := NewLivenessProbe("p2", func(ctx context.Context) error { return nil })

	c := NewCompositeHealthCheck("composite", probe1, probe2)
	status := c.Check(context.Background())
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestCompositeHealthCheckOneDegraded(t *testing.T) {
	probe1 := NewLivenessProbe("p1", func(ctx context.Context) error { return nil })
	probe2 := NewLivenessProbe("p2", func(ctx context.Context) error { return errors.New("degraded") })

	c := NewCompositeHealthCheck("composite", probe1, probe2)
	status := c.Check(context.Background())
	if status != core.HealthCritical {
		t.Errorf("expected Critical, got %v", status)
	}
}

func TestDependencyHealthCheck(t *testing.T) {
	healthState := map[string]core.HealthStatus{
		"db":  core.HealthOK,
		"api": core.HealthOK,
	}
	healthFn := func(name string) core.HealthStatus { return healthState[name] }

	c := NewDependencyHealthCheck("service", []string{"db", "api"}, healthFn)
	status := c.Check(context.Background())
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestDependencyHealthCheckFailure(t *testing.T) {
	healthState := map[string]core.HealthStatus{
		"db":  core.HealthCritical,
		"api": core.HealthOK,
	}
	healthFn := func(name string) core.HealthStatus { return healthState[name] }

	c := NewDependencyHealthCheck("service", []string{"db", "api"}, healthFn)
	status := c.Check(context.Background())
	if status != core.HealthCritical {
		t.Errorf("expected Critical, got %v", status)
	}
}

func TestCapabilityHealthCheck(t *testing.T) {
	capFn := func(name string) bool {
		return name == "io_uring" || name == "epoll"
	}

	c := NewCapabilityHealthCheck("transport", map[string]bool{
		"io_uring": true,
		"epoll":    true,
	}, capFn)
	status := c.Check(context.Background())
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestCapabilityHealthCheckMissing(t *testing.T) {
	capFn := func(name string) bool { return false }

	c := NewCapabilityHealthCheck("transport", map[string]bool{
		"missing_cap": true,
	}, capFn)
	status := c.Check(context.Background())
	if status != core.HealthDegraded {
		t.Errorf("expected Degraded, got %v", status)
	}
}

func TestHealthMonitorRegisterProbe(t *testing.T) {
	m := NewHealthMonitor(100 * time.Millisecond)
	err := m.RegisterProbe("comp", NewLivenessProbe("live", func(ctx context.Context) error {
		return nil
	}))
	if err != nil {
		t.Fatalf("RegisterProbe failed: %v", err)
	}

	ctx := t.Context()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer m.Stop()

	// Wait for a probe cycle
	time.Sleep(300 * time.Millisecond)

	scores := m.HealthScores()
	score, ok := scores["comp"]
	if !ok {
		t.Fatal("expected health score for comp")
	}
	if score.Score < 0.9 {
		t.Errorf("expected high score for healthy component, got %f", score.Score)
	}
}

func TestHealthMonitorAggregateHealth(t *testing.T) {
	m := NewHealthMonitor(100 * time.Millisecond)
	_ = m.RegisterProbe("healthy", NewLivenessProbe("live", func(ctx context.Context) error {
		return nil
	}))

	ctx := t.Context()
	_ = m.Start(ctx)
	defer m.Stop()

	time.Sleep(300 * time.Millisecond)

	status := m.Health()
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestHealthMonitorDegradedComponent(t *testing.T) {
	m := NewHealthMonitor(100 * time.Millisecond)
	var callCount int
	var mu sync.Mutex

	_ = m.RegisterProbe("flaky", NewLivenessProbe("flaky-probe", func(ctx context.Context) error {
		mu.Lock()
		callCount++
		count := callCount
		mu.Unlock()
		if count%2 == 0 {
			return errors.New("intermittent failure")
		}
		return nil
	}))

	ctx := t.Context()
	_ = m.Start(ctx)
	defer m.Stop()

	time.Sleep(500 * time.Microsecond) // let probes run

	_ = m.Health() // just ensure no panic
}

func TestHealthMonitorConcurrent(t *testing.T) {
	m := NewHealthMonitor(50 * time.Millisecond)
	ctx := t.Context()
	_ = m.Start(ctx)
	defer m.Stop()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			comp := string(rune('A' + idx))
			_ = m.RegisterProbe(comp, NewLivenessProbe(comp, func(ctx context.Context) error {
				return nil
			}))
			_ = m.Health()
			_ = m.HealthScores()
			m.UnregisterProbe(comp)
		}(i)
	}
	wg.Wait()
}

func TestHealthMonitorStartStop(t *testing.T) {
	m := NewHealthMonitor(100 * time.Millisecond)
	ctx := t.Context()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := m.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}

func TestHealthMonitorToHealthCheck(t *testing.T) {
	m := NewHealthMonitor(100 * time.Millisecond)
	h := m.ToHealthCheck()
	if h.Name() != "resilience-health" {
		t.Errorf("expected 'resilience-health', got %s", h.Name())
	}

	status := h.Check(context.Background())
	if status != core.HealthOK {
		t.Errorf("expected OK, got %v", status)
	}
}

func TestHealthMonitorDeepProbe(t *testing.T) {
	p := NewDeepProbe("deep", func(ctx context.Context) *HealthProbeResult {
		return &HealthProbeResult{
			Component: "deep",
			Status:    core.HealthOK,
			Latency:   10 * time.Microsecond,
			Details:   map[string]string{"version": "1.0"},
		}
	})

	result := p.Probe(context.Background())
	if result.Status != core.HealthOK {
		t.Errorf("expected OK, got %v", result.Status)
	}
	if result.Details["version"] != "1.0" {
		t.Errorf("expected version detail '1.0', got %s", result.Details["version"])
	}
}
