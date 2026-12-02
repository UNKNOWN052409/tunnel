package core

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Runtime is the central orchestrator for the Fabric Cognitive Transport Runtime.
// It manages lifecycle, subsystem initialization, shutdown ordering, and health.
type Runtime struct {
	phase atomic.Int32

	// Subsystems (set during Init, accessed via methods)
	cfg   interface{ Init(context.Context) error }
	sched interface {
		Start(context.Context) error
		Stop(context.Context) error
		Health(context.Context) HealthStatus
	}
	evLoop interface {
		Init(context.Context) error
		Shutdown()
	}
	plugins interface {
		InitAll(context.Context) error
		StartAll(context.Context) error
		StopAll(context.Context) error
		Health(context.Context) HealthStatus
	}
	logger interface {
		Info(msg string, kv ...any)
		Error(msg string, err error, kv ...any)
		Fatal(msg string, err error, kv ...any)
		SetDebug(bool)
	}
	health interface {
		Start()
		Stop()
		Status() HealthStatus
		StatusDetails() map[string]HealthStatus
	}

	mu       sync.Mutex
	shutdown chan struct{}
	done     chan struct{}
}

// RuntimeOption configures the runtime.
type RuntimeOption func(*Runtime)

// NewRuntime creates an uninitialized runtime instance.
func NewRuntime(opts ...RuntimeOption) *Runtime {
	r := &Runtime{
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
	}
	r.phase.Store(int32(PhaseCreated))

	for _, opt := range opts {
		opt(r)
	}

	return r
}

// Phase returns the current runtime lifecycle phase.
func (r *Runtime) Phase() RuntimePhase {
	return RuntimePhase(r.phase.Load())
}

// Init initializes all subsystems in dependency order.
// It blocks until initialization completes or an error occurs.
func (r *Runtime) Init(ctx context.Context) error {
	if !r.phase.CompareAndSwap(int32(PhaseCreated), int32(PhaseInitializing)) {
		return fmt.Errorf("runtime: init called from invalid state %s", r.Phase())
	}

	// Phase 1: Init logging, signals
	r.initSignals()

	r.log(ctx, "Runtime initialization started")

	// Phase 2: Init configuration
	if r.cfg != nil {
		if err := r.cfg.Init(ctx); err != nil {
			r.transitionTo(PhaseFailed)
			return fmt.Errorf("runtime: config init failed: %w", err)
		}
	}
	r.log(ctx, "Configuration initialized")

	// Phase 3: Init event loop
	if r.evLoop != nil {
		if err := r.evLoop.Init(ctx); err != nil {
			r.transitionTo(PhaseFailed)
			return fmt.Errorf("runtime: event loop init failed: %w", err)
		}
	}
	r.log(ctx, "Event loop initialized")

	// Phase 4: Init plugins
	if r.plugins != nil {
		if err := r.plugins.InitAll(ctx); err != nil {
			r.transitionTo(PhaseFailed)
			return fmt.Errorf("runtime: plugin init failed: %w", err)
		}
	}
	r.log(ctx, "Plugins initialized")

	// Phase 5: Init scheduler (needs plugins to register tasks)
	if r.sched != nil {
		if err := r.sched.Start(ctx); err != nil {
			r.transitionTo(PhaseFailed)
			return fmt.Errorf("runtime: scheduler start failed: %w", err)
		}
	}
	r.log(ctx, "Scheduler started")

	// Phase 6: Start plugins
	if r.plugins != nil {
		if err := r.plugins.StartAll(ctx); err != nil {
			r.transitionTo(PhaseFailed)
			return fmt.Errorf("runtime: plugin start failed: %w", err)
		}
	}
	r.log(ctx, "Plugins started")

	// Phase 7: Start health checks
	if r.health != nil {
		r.health.Start()
	}
	r.log(ctx, "Health checks started")

	r.transitionTo(PhaseRunning)
	r.log(ctx, "Runtime running")
	return nil
}

// Wait blocks until the runtime receives a shutdown signal.
func (r *Runtime) Wait() {
	<-r.shutdown
}

// shutdownWithTimeout runs fn with a per-subsystem deadline derived from ctx.
// If the subsystem doesn't finish before the timeout (or the parent context
// expires), a warning is logged and the function returns nil (force-continue).
// This prevents any single hanging subsystem from blocking the entire daemon
// restart. The parent context's deadline is always respected — if it's shorter
// than the per-subsystem timeout, the parent deadline wins.
func (r *Runtime) shutdownWithTimeout(ctx context.Context, timeout time.Duration, name string, fn func(context.Context) error) error {
	subCtx, subCancel := context.WithTimeout(ctx, timeout)
	defer subCancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- fn(subCtx)
	}()

	select {
	case err := <-errCh:
		return err
	case <-subCtx.Done():
		if ctx.Err() != nil {
			// Parent context expired first (e.g., overall 30s shutdown deadline)
			r.log(ctx, fmt.Sprintf("Shutdown deadline exceeded, skipping %s (parent context: %v)", name, ctx.Err()))
		} else {
			r.log(ctx, fmt.Sprintf("%s stop timed out after %v, force-continuing", name, timeout))
		}
		return nil
	}
}

// Shutdown triggers a graceful shutdown of all subsystems with deadline enforcement.
// Each subsystem gets a per-operation timeout derived from the parent context.
// If a subsystem hangs, it is force-skipped and shutdown continues.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if !r.phase.CompareAndSwap(int32(PhaseRunning), int32(PhaseDraining)) {
		// Already draining or stopped
		return nil
	}

	r.log(ctx, "Runtime shutdown initiated")

	// Phase 1: Stop health checks (fast, no timeout needed)
	if r.health != nil {
		r.health.Stop()
	}

	// Phase 2: Stop scheduler — drain inflight tasks, max 10s
	if r.sched != nil {
		r.shutdownWithTimeout(ctx, 10*time.Second, "scheduler", func(subCtx context.Context) error {
			return r.sched.Stop(subCtx)
		})
	}

	// Phase 3: Stop plugins — max 5s per plugin set
	if r.plugins != nil {
		r.shutdownWithTimeout(ctx, 5*time.Second, "plugins", func(subCtx context.Context) error {
			return r.plugins.StopAll(subCtx)
		})
	}

	// Phase 4: Stop event loop — max 5s
	if r.evLoop != nil {
		r.shutdownWithTimeout(ctx, 5*time.Second, "eventloop", func(_ context.Context) error {
			r.evLoop.Shutdown()
			return nil
		})
	}

	r.transitionTo(PhaseStopped)
	r.log(ctx, "Runtime stopped")
	close(r.done)
	return nil
}

// transitionTo moves the runtime to a new phase.
func (r *Runtime) transitionTo(phase RuntimePhase) {
	r.phase.Store(int32(phase))
}

// initSignals registers OS signal handlers for graceful shutdown.
func (r *Runtime) initSignals() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		r.log(nil, fmt.Sprintf("Received signal %v, initiating shutdown", sig))
		close(r.shutdown)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r.Shutdown(ctx)
	}()
}

// log writes a message via the configured logger.
func (r *Runtime) log(ctx context.Context, msg string) {
	if r.logger != nil {
		r.logger.Info(msg)
	}
}

// Health returns the aggregate runtime health status.
func (r *Runtime) Health() HealthStatus {
	phase := r.Phase()
	if phase == PhaseFailed {
		return HealthCritical
	}
	if phase == PhaseDraining {
		if r.sched != nil {
			return r.sched.Health(nil)
		}
		return HealthOK
	}
	if phase != PhaseRunning {
		return HealthCritical
	}

	worst := HealthOK
	if r.sched != nil {
		if s := r.sched.Health(nil); s > worst {
			worst = s
		}
	}
	if r.plugins != nil {
		if s := r.plugins.Health(nil); s > worst {
			worst = s
		}
	}
	return worst
}
