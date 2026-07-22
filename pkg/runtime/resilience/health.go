package resilience

import (
	"context"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Probe definitions
// ──────────────────────────────────────────────

// probeFunc is a function-based probe.
type probeFunc struct {
	name     string
	probeType ProbeType
	fn       func(ctx context.Context) *HealthProbeResult
}

func (p *probeFunc) Name() string { return p.name }

func (p *probeFunc) Probe(ctx context.Context) *HealthProbeResult {
	return p.fn(ctx)
}

// NewLivenessProbe creates a liveness probe from a function.
func NewLivenessProbe(name string, fn func(ctx context.Context) error) Probe {
	return &probeFunc{
		name:      name,
		probeType: ProbeLiveness,
		fn: func(ctx context.Context) *HealthProbeResult {
			start := time.Now()
			err := fn(ctx)
			latency := time.Since(start)
			result := &HealthProbeResult{
				Component: name,
				Latency:   latency,
				Details:   make(map[string]string),
			}
			if err != nil {
				result.Status = core.HealthCritical
				result.Error = err.Error()
			} else {
				result.Status = core.HealthOK
			}
			return result
		},
	}
}

// NewReadinessProbe creates a readiness probe from a function.
func NewReadinessProbe(name string, fn func(ctx context.Context) error) Probe {
	return NewLivenessProbe(name, fn) // same signature, different semantics
}

// NewDeepProbe creates a deep probe from a function with extended context.
func NewDeepProbe(name string, fn func(ctx context.Context) *HealthProbeResult) Probe {
	return &probeFunc{name: name, probeType: ProbeDeep, fn: fn}
}

// ──────────────────────────────────────────────
// CompositeHealthCheck
// ──────────────────────────────────────────────

// CompositeHealthCheck aggregates multiple probes into one composite result.
type CompositeHealthCheck struct {
	name   string
	probes []Probe
}

// NewCompositeHealthCheck creates a composite health check.
func NewCompositeHealthCheck(name string, probes ...Probe) *CompositeHealthCheck {
	return &CompositeHealthCheck{name: name, probes: probes}
}

// Name returns the check name.
func (c *CompositeHealthCheck) Name() string { return c.name }

// Check runs all probes and returns the worst status.
func (c *CompositeHealthCheck) Check(ctx context.Context) core.HealthStatus {
	worst := core.HealthOK
	for _, p := range c.probes {
		result := p.Probe(ctx)
		if result.Status > worst {
			worst = result.Status
		}
	}
	return worst
}

// ──────────────────────────────────────────────
// DependencyHealthCheck
// ──────────────────────────────────────────────

// DependencyHealthCheck verifies that all dependencies are healthy.
type DependencyHealthCheck struct {
	name         string
	dependencies []string
	healthFn     func(name string) core.HealthStatus
}

// NewDependencyHealthCheck creates a dependency health check.
func NewDependencyHealthCheck(name string, deps []string, healthFn func(name string) core.HealthStatus) *DependencyHealthCheck {
	return &DependencyHealthCheck{
		name:         name,
		dependencies: deps,
		healthFn:     healthFn,
	}
}

// Name returns the check name.
func (d *DependencyHealthCheck) Name() string { return d.name }

// Check runs all dependency checks and returns the worst status.
func (d *DependencyHealthCheck) Check(ctx context.Context) core.HealthStatus {
	worst := core.HealthOK
	for _, dep := range d.dependencies {
		status := d.healthFn(dep)
		if status > worst {
			worst = status
		}
	}
	return worst
}

// ──────────────────────────────────────────────
// CapabilityHealthCheck
// ──────────────────────────────────────────────

// CapabilityHealthCheck verifies that expected capabilities are present.
type CapabilityHealthCheck struct {
	name            string
	expectedCaps    map[string]bool
	capabilityFn    func(name string) bool
}

// NewCapabilityHealthCheck creates a capability health check.
func NewCapabilityHealthCheck(name string, expectedCaps map[string]bool, capabilityFn func(name string) bool) *CapabilityHealthCheck {
	return &CapabilityHealthCheck{
		name:            name,
		expectedCaps:    expectedCaps,
		capabilityFn:    capabilityFn,
	}
}

// Name returns the check name.
func (c *CapabilityHealthCheck) Name() string { return c.name }

// Check verifies all expected capabilities exist.
func (c *CapabilityHealthCheck) Check(ctx context.Context) core.HealthStatus {
	for cap, required := range c.expectedCaps {
		if required && !c.capabilityFn(cap) {
			return core.HealthDegraded
		}
	}
	return core.HealthOK
}

// ──────────────────────────────────────────────
// HealthMonitor implementation
// ──────────────────────────────────────────────

// healthMonitor implements HealthMonitor with probe scheduling and scoring.
type healthMonitor struct {
	mu       sync.RWMutex
	probes   map[string][]Probe // component → probes
	scores   map[string]HealthScore
	interval time.Duration
	ticker   *time.Ticker
	done     chan struct{}
	cancel   context.CancelFunc
	started  bool
}

// NewHealthMonitor creates a health monitor.
func NewHealthMonitor(interval time.Duration) *healthMonitor {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &healthMonitor{
		probes:   make(map[string][]Probe),
		scores:   make(map[string]HealthScore),
		interval: interval,
		done:     make(chan struct{}),
	}
}

// RegisterProbe adds a probe for a component.
func (m *healthMonitor) RegisterProbe(component string, probe Probe) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.probes[component] = append(m.probes[component], probe)
	return nil
}

// UnregisterProbe removes a probe from a component.
func (m *healthMonitor) UnregisterProbe(component string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.probes, component)
	delete(m.scores, component)
}

// Health returns the aggregate health status.
func (m *healthMonitor) Health() core.HealthStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()

	worst := core.HealthOK
	for _, score := range m.scores {
		if score.Status > worst {
			worst = score.Status
		}
	}
	return worst
}

// HealthScores returns health scores for all monitored components.
func (m *healthMonitor) HealthScores() map[string]HealthScore {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string]HealthScore, len(m.scores))
	for k, v := range m.scores {
		result[k] = v
	}
	return result
}

// Start begins periodic probing.
func (m *healthMonitor) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return nil
	}
	m.started = true
	ctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.mu.Unlock()

	m.ticker = time.NewTicker(m.interval)
	go func() {
		for {
			select {
			case <-m.ticker.C:
				m.runProbes()
			case <-m.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

// Stop terminates periodic probing.
func (m *healthMonitor) Stop() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.started {
		return nil
	}
	m.started = false
	if m.ticker != nil {
		m.ticker.Stop()
	}
	if m.cancel != nil {
		m.cancel()
	}
	close(m.done)
	return nil
}

func (m *healthMonitor) runProbes() {
	m.mu.RLock()
	probes := make(map[string][]Probe, len(m.probes))
	for comp, compProbes := range m.probes {
		cp := make([]Probe, len(compProbes))
		copy(cp, compProbes)
		probes[comp] = cp
	}
	m.mu.RUnlock()

	now := time.Now()
	for comp, compProbes := range probes {
		var totalScore float64
		worst := core.HealthOK

		for _, p := range compProbes {
			// Each probe gets 250ms max
			probeCtx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			result := p.Probe(probeCtx)
			cancel()

			if result.Status > worst {
				worst = result.Status
			}
			if result.Status == core.HealthOK {
				totalScore += 1.0
			} else if result.Status == core.HealthDegraded {
				totalScore += 0.5
			}
			// Critical adds nothing
		}

		// Compute health score (0.0-1.0) based on probe success ratio
		var score float64
		if len(compProbes) > 0 {
			score = totalScore / float64(len(compProbes))
		} else {
			score = 1.0 // no probes = assumed healthy
		}

		// Map to health status
		var status core.HealthStatus
		if worst == core.HealthCritical {
			status = core.HealthCritical
		} else if score < 0.5 || worst == core.HealthDegraded {
			status = core.HealthDegraded
		} else {
			status = core.HealthOK
		}

		m.mu.Lock()
		m.scores[comp] = HealthScore{
			Component: comp,
			Score:     score,
			Status:    status,
			Timestamp: now,
		}
		m.mu.Unlock()
	}
}

// ToHealthCheck returns a core.HealthCheck that delegates to this monitor.
func (m *healthMonitor) ToHealthCheck() *HealthCheckWrapper {
	return &HealthCheckWrapper{monitor: m}
}

// HealthCheckWrapper wraps a HealthMonitor as a core.HealthCheck.
type HealthCheckWrapper struct {
	monitor *healthMonitor
}

func (w *HealthCheckWrapper) Name() string { return "resilience-health" }

func (w *HealthCheckWrapper) Check(ctx context.Context) core.HealthStatus {
	return w.monitor.Health()
}

// Ensure core import is used.
var _ = core.HealthOK
