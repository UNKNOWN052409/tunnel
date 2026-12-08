package observability

import (
	"context"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// HealthCheck defines a single health check that can be registered.
// Check must return when ctx is canceled; a context cannot preempt user code.
type HealthCheck interface {
	Name() string
	Check(ctx context.Context) core.HealthStatus
}

// HealthCheckFn is a function-based health check.
type HealthCheckFn struct {
	name string
	fn   func(context.Context) core.HealthStatus
}

func (h HealthCheckFn) Name() string                                { return h.name }
func (h HealthCheckFn) Check(ctx context.Context) core.HealthStatus { return h.fn(ctx) }

// NewHealthCheckFn creates a named health check from a function.
func NewHealthCheckFn(name string, fn func(context.Context) core.HealthStatus) HealthCheckFn {
	return HealthCheckFn{name: name, fn: fn}
}

const healthStopTimeout = time.Second

type healthCheckRegistration struct {
	check    HealthCheck
	status   core.HealthStatus
	inFlight context.Context
}

// HealthRegistry owns one sequential health-check runner. Stop is terminal.
type HealthRegistry struct {
	mu       sync.RWMutex
	checks   map[string]*healthCheckRegistration
	interval time.Duration

	started bool
	stopped bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewHealthRegistry creates a new health registry.
func NewHealthRegistry(interval time.Duration) *HealthRegistry {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &HealthRegistry{
		checks:   make(map[string]*healthCheckRegistration),
		interval: interval,
		done:     make(chan struct{}),
	}
}

// Register adds or replaces a check. Registration is not an OK observation.
func (hr *HealthRegistry) Register(check HealthCheck) {
	name := check.Name()
	hr.mu.Lock()
	defer hr.mu.Unlock()
	hr.checks[name] = &healthCheckRegistration{check: check, status: core.HealthDegraded}
}

// Start starts one runner, including an immediate sweep. Repeated/concurrent
// starts and starts after Stop are no-ops.
func (hr *HealthRegistry) Start() {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	if hr.started || hr.stopped {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	hr.cancel = cancel
	hr.started = true
	go hr.run(ctx)
}

// Stop cancels checks and waits up to one second for the runner to join. A check
// that ignores cancellation can outlive Stop; no replacement runner is started.
// Checks must not call Stop synchronously if they require an immediate join.
func (hr *HealthRegistry) Stop() {
	hr.mu.Lock()
	if !hr.stopped {
		hr.stopped = true
		for _, registration := range hr.checks {
			if registration.status == core.HealthOK {
				registration.status = core.HealthDegraded
			}
		}
		if hr.cancel != nil {
			hr.cancel()
		} else {
			close(hr.done)
		}
	}
	done := hr.done
	hr.mu.Unlock()

	select {
	case <-done:
		return
	default:
	}
	timer := time.NewTimer(healthStopTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (hr *HealthRegistry) run(ctx context.Context) {
	defer close(hr.done)
	ticker := time.NewTicker(hr.interval)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		hr.runAllChecks(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (hr *HealthRegistry) runAllChecks(ctx context.Context) {
	hr.mu.RLock()
	checks := make(map[string]*healthCheckRegistration, len(hr.checks))
	for name, registration := range hr.checks {
		checks[name] = registration
	}
	hr.mu.RUnlock()

	timeout := hr.interval / 2
	if timeout <= 0 {
		timeout = time.Nanosecond
	}
	for name, registration := range checks {
		if ctx.Err() != nil {
			return
		}
		checkCtx, cancel := context.WithTimeout(ctx, timeout)
		hr.mu.Lock()
		if hr.stopped {
			hr.mu.Unlock()
			cancel()
			return
		}
		if hr.checks[name] != registration {
			hr.mu.Unlock()
			cancel()
			continue
		}
		registration.inFlight = checkCtx
		hr.mu.Unlock()

		status := observeHealthCheck(checkCtx, registration.check)
		cancel()
		hr.mu.Lock()
		if hr.checks[name] == registration {
			registration.inFlight = nil
			if !hr.stopped {
				registration.status = status
			}
		}
		hr.mu.Unlock()
	}
}

func observeHealthCheck(ctx context.Context, check HealthCheck) (status core.HealthStatus) {
	status = core.HealthCritical
	defer func() {
		if recover() != nil || status < core.HealthOK || status > core.HealthCritical {
			status = core.HealthCritical
		}
		if ctx.Err() != nil && status == core.HealthOK {
			status = core.HealthDegraded
		}
	}()
	if ctx.Err() != nil {
		return core.HealthDegraded
	}
	return check.Check(ctx)
}

// healthStatusLocked also makes an overdue, noncooperative probe visible to
// readers without spawning a goroutine to abandon it. hr.mu must be held.
func healthStatusLocked(registration *healthCheckRegistration) core.HealthStatus {
	if registration.status == core.HealthOK && registration.inFlight != nil && registration.inFlight.Err() != nil {
		return core.HealthDegraded
	}
	return registration.status
}

// Status returns the worst current check status. An empty or unobserved
// registry is degraded; OK requires a completed, valid, uncanceled check.
func (hr *HealthRegistry) Status() core.HealthStatus {
	hr.mu.RLock()
	defer hr.mu.RUnlock()
	if len(hr.checks) == 0 {
		return core.HealthDegraded
	}
	worst := core.HealthOK
	for _, registration := range hr.checks {
		if status := healthStatusLocked(registration); status > worst {
			worst = status
		}
	}
	return worst
}

// StatusDetails returns a private snapshot of per-check health statuses.
func (hr *HealthRegistry) StatusDetails() map[string]core.HealthStatus {
	hr.mu.RLock()
	defer hr.mu.RUnlock()
	statuses := make(map[string]core.HealthStatus, len(hr.checks))
	for name, registration := range hr.checks {
		statuses[name] = healthStatusLocked(registration)
	}
	return statuses
}
