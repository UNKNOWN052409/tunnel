package observability

import (
	"context"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// HealthCheck defines a single health check that can be registered.
type HealthCheck interface {
	Name() string
	Check(ctx context.Context) core.HealthStatus
}

// HealthCheckFn is a function-based health check.
type HealthCheckFn struct {
	name string
	fn   func(context.Context) core.HealthStatus
}

func (h HealthCheckFn) Name() string                                  { return h.name }
func (h HealthCheckFn) Check(ctx context.Context) core.HealthStatus { return h.fn(ctx) }

// NewHealthCheckFn creates a named health check from a function.
func NewHealthCheckFn(name string, fn func(context.Context) core.HealthStatus) HealthCheckFn {
	return HealthCheckFn{name: name, fn: fn}
}

// HealthRegistry manages periodic health checks and provides aggregate status.
type HealthRegistry struct {
	mu         sync.RWMutex
	checks     map[string]HealthCheck
	statuses   map[string]core.HealthStatus
	interval   time.Duration
	aggregate  core.HealthStatus
	aggMu      sync.RWMutex
	done       chan struct{}
}

// NewHealthRegistry creates a new health registry.
func NewHealthRegistry(interval time.Duration) *HealthRegistry {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &HealthRegistry{
		checks:   make(map[string]HealthCheck),
		statuses: make(map[string]core.HealthStatus),
		interval: interval,
		done:     make(chan struct{}),
	}
}

// Register adds a health check.
func (hr *HealthRegistry) Register(check HealthCheck) {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	hr.checks[check.Name()] = check
	hr.statuses[check.Name()] = core.HealthOK
}

// Start begins periodic health check execution.
func (hr *HealthRegistry) Start() {
	go hr.run()
}

// Stop terminates health check execution.
func (hr *HealthRegistry) Stop() {
	select {
	case <-hr.done:
		return
	default:
		close(hr.done)
	}
}

func (hr *HealthRegistry) run() {
	ticker := time.NewTicker(hr.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hr.runAllChecks()
		case <-hr.done:
			return
		}
	}
}

func (hr *HealthRegistry) runAllChecks() {
	hr.mu.RLock()
	checks := make([]HealthCheck, 0, len(hr.checks))
	for _, c := range hr.checks {
		checks = append(checks, c)
	}
	hr.mu.RUnlock()

	worst := core.HealthOK
	for _, check := range checks {
		ctx, cancel := context.WithTimeout(context.Background(), hr.interval/2)
		status := check.Check(ctx)
		cancel()

		hr.mu.Lock()
		hr.statuses[check.Name()] = status
		hr.mu.Unlock()

		if status > worst {
			worst = status
		}
	}

	hr.aggMu.Lock()
	hr.aggregate = worst
	hr.aggMu.Unlock()
}

// Status returns the aggregate health status.
func (hr *HealthRegistry) Status() core.HealthStatus {
	hr.aggMu.RLock()
	defer hr.aggMu.RUnlock()
	return hr.aggregate
}

// StatusDetails returns per-check health statuses.
func (hr *HealthRegistry) StatusDetails() map[string]core.HealthStatus {
	hr.mu.RLock()
	defer hr.mu.RUnlock()
	cp := make(map[string]core.HealthStatus, len(hr.statuses))
	for k, v := range hr.statuses {
		cp[k] = v
	}
	return cp
}
