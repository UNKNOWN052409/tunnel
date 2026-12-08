package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/config"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
	"github.com/fabric/fabric-runtime/pkg/runtime/resilience"
	"github.com/fabric/fabric-runtime/pkg/runtime/twin"
)

func lifecycleRuntime(t *testing.T, builder *RuntimeBuilder) *FabricRuntime {
	t.Helper()
	rt, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	return rt
}

func lifecycleAwait(t *testing.T, ctx context.Context, done <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", name, ctx.Err())
	}
}

type lifecycleOptimizerProbe struct {
	measured chan context.Context
	requests chan chan context.Context
	finished chan struct{}
	finish   sync.Once
	block    bool
}

func newLifecycleOptimizerProbe(block bool) *lifecycleOptimizerProbe {
	return &lifecycleOptimizerProbe{
		measured: make(chan context.Context, 1),
		requests: make(chan chan context.Context, 1),
		finished: make(chan struct{}),
		block:    block,
	}
}

func (*lifecycleOptimizerProbe) Name() string { return "lifecycle probe" }

func (p *lifecycleOptimizerProbe) Measure(ctx context.Context) []optimize.MetricSample {
	select {
	case p.measured <- ctx:
	default:
	}
	select {
	case reply := <-p.requests:
		reply <- ctx
	default:
	}
	if p.block {
		<-ctx.Done()
		p.finish.Do(func() { close(p.finished) })
	}
	return nil
}

func (*lifecycleOptimizerProbe) Optimize(context.Context, []optimize.MetricSample) *optimize.Optimization {
	return nil
}

func (*lifecycleOptimizerProbe) Reset() error { return nil }

func lifecycleOptimizerConfig() optimize.Config {
	cfg := optimize.DefaultConfig()
	cfg.SamplingInterval = time.Millisecond
	cfg.EvaluationInterval = time.Hour
	return cfg
}

// The existing resilience interface provides a startup/teardown barrier without
// replacing the real scheduler, optimizer, or metrics poller under test.
type lifecycleResilience struct {
	resilience.ResilienceManager
	start  func(context.Context) error
	stop   func() error
	starts atomic.Int32
	stops  atomic.Int32
}

func (r *lifecycleResilience) Start(ctx context.Context) error {
	r.starts.Add(1)
	if r.start != nil {
		return r.start(ctx)
	}
	return nil
}

func (r *lifecycleResilience) Stop() error {
	r.stops.Add(1)
	if r.stop != nil {
		return r.stop()
	}
	return nil
}

func TestRuntimeLifetimeSurvivesInitContextCancellation(t *testing.T) {
	rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithOptimizer(lifecycleOptimizerConfig()))
	probe := newLifecycleOptimizerProbe(false)
	if err := rt.Optimizer().RegisterOptimizer(probe); err != nil {
		t.Fatal(err)
	}
	type startupValue struct{}
	startupCtx, startupCancel := context.WithTimeout(context.WithValue(context.Background(), startupValue{}, "retained"), 5*time.Second)
	defer startupCancel()
	if err := rt.Init(startupCtx); err != nil {
		t.Fatal(err)
	}
	startupCancel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	taskResult := make(chan error, 1)
	taskStopped := make(chan struct{})
	_, err := rt.Scheduler().Submit(ctx, core.PriorityNormal, func(workerCtx context.Context) error {
		var result error
		if workerCtx.Err() != nil {
			result = fmt.Errorf("worker inherited startup cancellation: %w", workerCtx.Err())
		} else if _, ok := workerCtx.Deadline(); ok {
			result = fmt.Errorf("worker inherited the startup deadline")
		} else if workerCtx.Value(startupValue{}) != "retained" {
			result = fmt.Errorf("worker lost startup context values")
		}
		taskResult <- result
		<-workerCtx.Done()
		close(taskStopped)
		return workerCtx.Err()
	})
	if err != nil {
		t.Fatalf("submit after Init context cancellation: %v", err)
	}
	select {
	case err := <-taskResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("scheduler stopped with the Init context: %v", ctx.Err())
	}

	// Request a measurement after cancellation, so a stale buffered sample
	// cannot make a stopped optimizer look active.
	reply := make(chan context.Context, 1)
	probe.requests <- reply
	select {
	case optimizerCtx := <-reply:
		if optimizerCtx.Err() != nil {
			t.Fatalf("optimizer context: %v", optimizerCtx.Err())
		}
		if _, ok := optimizerCtx.Deadline(); ok {
			t.Error("optimizer inherited the startup deadline")
		}
	case <-ctx.Done():
		t.Fatalf("optimizer stopped with the Init context: %v", ctx.Err())
	}
	select {
	case <-rt.schedMetricDone:
		t.Fatal("metrics poller stopped with the Init context")
	default:
	}
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	lifecycleAwait(t, ctx, taskStopped, "active scheduler task shutdown")
	lifecycleAwait(t, ctx, rt.schedMetricDone, "metrics poller shutdown")
	if !errors.Is(rt.lifetimeCtx.Err(), context.Canceled) {
		t.Fatalf("Shutdown left the worker lifetime live: %v", rt.lifetimeCtx.Err())
	}
}

func TestRuntimeCanceledInitDoesNotStartWorkers(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%v", expired), func(t *testing.T) {
			rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).
				WithOptimizer(lifecycleOptimizerConfig()).WithRouter(true).
				WithOrchestration(true).WithDigitalTwin(true))
			probe := newLifecycleOptimizerProbe(false)
			if err := rt.Optimizer().RegisterOptimizer(probe); err != nil {
				t.Fatal(err)
			}
			guard := &lifecycleResilience{}
			rt.resilience = guard
			ctx, cancel := context.WithCancel(context.Background())
			want := context.Canceled
			if expired {
				cancel()
				ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				want = context.DeadlineExceeded
			} else {
				cancel()
			}
			defer cancel()
			if err := rt.Init(ctx); !errors.Is(err, want) {
				t.Fatalf("Init = %v, want %v", err, want)
			}
			if got := rt.Config().Version(); got != 0 {
				t.Errorf("canceled startup loaded config %d times", got)
			}
			if guard.starts.Load() != 0 || rt.schedMetricDone != nil || rt.DigitalTwin().Phase() != twin.TwinPhaseInit {
				t.Fatal("canceled startup started a later subsystem")
			}
			select {
			case <-probe.measured:
				t.Error("canceled startup ran the optimizer")
			default:
			}
			if _, err := rt.Scheduler().Submit(context.Background(), core.PriorityNormal, func(context.Context) error { return nil }); err == nil {
				t.Error("scheduler accepted work after failed initialization cleanup")
			}
			if phase := core.RuntimePhase(atomic.LoadInt32((*int32)(rt.phase))); phase != core.PhaseStopped {
				t.Fatalf("phase after canceled Init = %v", phase)
			}
		})
	}
}

func TestRuntimeConfigInitFailureCleansConstructedSubsystems(t *testing.T) {
	rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithRouter(true).
		WithOrchestration(true).WithDigitalTwin(true))
	want := errors.New("reject startup config")
	if err := rt.Config().RegisterSchema(config.ConfigSchema{
		Component: "lifecycle",
		Validator: func(*config.ConfigSnapshot) error { return want },
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Init(context.Background()); !errors.Is(err, want) {
		t.Fatalf("Init = %v, want config validation failure", err)
	}
	if rt.schedMetricDone != nil || rt.DigitalTwin().Phase() != twin.TwinPhaseInit {
		t.Fatal("startup continued after config validation failed")
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatalf("failure cleanup called Stop on an unstarted subsystem: %v", err)
	}
	if _, err := rt.Scheduler().Submit(context.Background(), core.PriorityNormal, func(context.Context) error { return nil }); err == nil {
		t.Fatal("failed runtime still accepts scheduler work")
	}
}

func TestRuntimeInitFailureCancelsStartedWorkers(t *testing.T) {
	for _, cancelStartup := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelStartup), func(t *testing.T) {
			rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithOptimizer(lifecycleOptimizerConfig()).
				WithKnowledge(true).WithOrchestration(true).WithDigitalTwin(true))
			probe := newLifecycleOptimizerProbe(true)
			if err := rt.Optimizer().RegisterOptimizer(probe); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			startupCtx, startupCancel := context.WithCancel(ctx)
			defer startupCancel()
			want := errors.New("resilience startup failed")
			taskStarted, taskStopped := make(chan struct{}), make(chan struct{})
			guard := &lifecycleResilience{start: func(workerCtx context.Context) error {
				if _, err := rt.Scheduler().Submit(ctx, core.PriorityNormal, func(taskCtx context.Context) error {
					close(taskStarted)
					<-taskCtx.Done()
					close(taskStopped)
					return taskCtx.Err()
				}); err != nil {
					return err
				}
				select {
				case <-taskStarted:
				case <-ctx.Done():
					return ctx.Err()
				}
				select {
				case <-probe.measured:
				case <-ctx.Done():
					return ctx.Err()
				}
				if cancelStartup {
					startupCancel()
					select {
					case <-workerCtx.Done():
						return workerCtx.Err()
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return want
			}}
			rt.resilience = guard
			if cancelStartup {
				want = context.Canceled
			}
			if err := rt.Init(startupCtx); !errors.Is(err, want) {
				t.Fatalf("Init = %v, want %v", err, want)
			}
			lifecycleAwait(t, ctx, taskStopped, "scheduler task cancellation")
			lifecycleAwait(t, ctx, probe.finished, "optimizer cancellation")
			lifecycleAwait(t, ctx, rt.schedMetricDone, "poller cleanup")
			if rt.Knowledge().IsRunning() || rt.Orchestration().IsRunning() {
				t.Error("Init failure left a started engine running")
			}
			if guard.starts.Load() != 1 || guard.stops.Load() != 1 {
				t.Fatalf("resilience start/stop counts = %d/%d", guard.starts.Load(), guard.stops.Load())
			}
			if err := rt.Shutdown(ctx); err != nil {
				t.Fatalf("repeated cleanup: %v", err)
			}
			if guard.stops.Load() != 1 {
				t.Fatal("Shutdown repeated failure cleanup")
			}
		})
	}
}

func TestRuntimeLateInitFailureStopsStartedTwin(t *testing.T) {
	rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithDigitalTwin(true).WithICEE(true))
	// Starting ICEE through its existing accessor makes Runtime.Init fail after
	// the twin observation loop has started, exercising the later cleanup path.
	if err := rt.ICEE().Start(); err != nil {
		t.Fatal(err)
	}
	if err := rt.Init(context.Background()); err == nil {
		t.Fatal("Init ignored an ICEE startup failure")
	}
	if phase := rt.DigitalTwin().Phase(); phase != twin.TwinPhaseStopped {
		t.Fatalf("failed Init left the twin loop in phase %d", phase)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lifecycleAwait(t, ctx, rt.schedMetricDone, "late failure poller cleanup")
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("late failure cleanup: %v", err)
	}
}

func TestRuntimeInitFailurePreservesCleanupError(t *testing.T) {
	rt, err := NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	startErr, stopErr := errors.New("startup failure"), errors.New("cleanup failure")
	guard := &lifecycleResilience{
		start: func(context.Context) error { return startErr },
		stop:  func() error { return stopErr },
	}
	rt.resilience = guard
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := rt.Shutdown(cleanupCtx); !errors.Is(err, stopErr) {
			t.Errorf("cleanup result = %v, want %v", err, stopErr)
		}
	})
	if err := rt.Init(ctx); !errors.Is(err, startErr) || !errors.Is(err, stopErr) {
		t.Fatalf("Init lost startup or cleanup failure: %v", err)
	}
	if err := rt.Shutdown(ctx); !errors.Is(err, stopErr) || errors.Is(err, startErr) {
		t.Fatalf("Shutdown did not preserve its cleanup result: %v", err)
	}
	if guard.starts.Load() != 1 || guard.stops.Load() != 1 {
		t.Fatalf("start/stop counts = %d/%d", guard.starts.Load(), guard.stops.Load())
	}
}

func TestRuntimeConcurrentInitStartsOnce(t *testing.T) {
	rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithOptimizer(lifecycleOptimizerConfig()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	guard := &lifecycleResilience{start: func(workerCtx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-workerCtx.Done():
			return workerCtx.Err()
		}
	}}
	rt.resilience = guard
	results := make(chan error, 16)
	for range cap(results) {
		go func() { results <- rt.Init(ctx) }()
	}
	lifecycleAwait(t, ctx, entered, "first initialization")
	releaseOnce.Do(func() { close(release) })
	for range cap(results) {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := rt.Init(ctx); err != nil {
		t.Fatalf("repeated Init: %v", err)
	}
	if guard.starts.Load() != 1 || rt.Config().Version() != 1 {
		t.Fatalf("startup repeated: engine starts=%d config loads=%d", guard.starts.Load(), rt.Config().Version())
	}
}

func TestRuntimeConcurrentShutdownSharesCleanupAndErrors(t *testing.T) {
	rt, err := NewRuntimeBuilder(t.Name()).WithOptimizer(lifecycleOptimizerConfig()).WithKnowledge(true).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	want := errors.New("resilience stop failed")
	guard := &lifecycleResilience{stop: func() error {
		close(entered)
		<-release
		return want
	}}
	rt.resilience = guard
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := rt.Shutdown(cleanupCtx); !errors.Is(err, want) {
			t.Errorf("cleanup = %v, want %v", err, want)
		}
	})
	if err := rt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	canceledCtx, canceled := context.WithCancel(context.Background())
	canceled()
	if err := rt.Shutdown(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled shutdown waiter = %v", err)
	}
	lifecycleAwait(t, ctx, entered, "cleanup owner")
	results := make(chan error, 32)
	ready := make(chan struct{}, cap(results))
	for range cap(results) {
		go func() {
			ready <- struct{}{}
			results <- rt.Shutdown(ctx)
		}()
	}
	for range cap(results) {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case err := <-results:
		t.Fatalf("Shutdown returned before shared cleanup completed: %v", err)
	default:
	}
	if guard.stops.Load() != 1 {
		t.Fatalf("concurrent Stop count = %d, want 1", guard.stops.Load())
	}
	releaseOnce.Do(func() { close(release) })
	var shared error
	for range cap(results) {
		select {
		case err := <-results:
			if !errors.Is(err, want) {
				t.Fatalf("Shutdown = %v, want stop failure", err)
			}
			if shared == nil {
				shared = err
			} else if err != shared {
				t.Error("shutdown callers received different cleanup results")
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := rt.Shutdown(canceledCtx); err != shared {
		t.Fatalf("completed shutdown lost its cached result: %v", err)
	}
	if guard.stops.Load() != 1 || rt.Knowledge().IsRunning() {
		t.Fatal("repeated shutdown reran cleanup or left knowledge running")
	}
	lifecycleAwait(t, ctx, rt.schedMetricDone, "poller shutdown")
	if phase := core.RuntimePhase(atomic.LoadInt32((*int32)(rt.phase))); phase != core.PhaseStopped {
		t.Fatalf("phase after shutdown = %v", phase)
	}
}

func TestRuntimeShutdownDuringInitCancelsAndWaits(t *testing.T) {
	rt := lifecycleRuntime(t, NewRuntimeBuilder(t.Name()).WithOptimizer(lifecycleOptimizerConfig()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	guard := &lifecycleResilience{start: func(workerCtx context.Context) error {
		close(entered)
		<-workerCtx.Done()
		return workerCtx.Err()
	}}
	rt.resilience = guard
	initResult := make(chan error, 1)
	go func() { initResult <- rt.Init(ctx) }()
	lifecycleAwait(t, ctx, entered, "initialization barrier")
	results := make(chan error, 16)
	for range cap(results) {
		go func() { results <- rt.Shutdown(ctx) }()
	}
	for range cap(results) {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatalf("Shutdown raced past initialization: %v", ctx.Err())
		}
	}
	select {
	case err := <-initResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted Init = %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if guard.starts.Load() != 1 || guard.stops.Load() != 1 {
		t.Fatalf("start/stop counts = %d/%d", guard.starts.Load(), guard.stops.Load())
	}
	if err := rt.Init(context.Background()); err == nil {
		t.Fatal("Init restarted a shutdown runtime")
	}
	lifecycleAwait(t, ctx, rt.schedMetricDone, "poller shutdown")
}
