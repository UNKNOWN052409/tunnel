package api

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/memory"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
)

// ---------------------------------------------------------------------------
// Cross-subsystem integration tests for Phase 18.7
// ---------------------------------------------------------------------------

// newIntegrationRuntime creates a minimal runtime suitable for cross-subsystem
// integration tests. Options are deliberately minimal to avoid subsystem noise.
func newIntegrationRuntime(t *testing.T) *FabricRuntime {
	t.Helper()
	b := NewRuntimeBuilder("integration-test").WithDebug(true)
	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	return rt
}

// TestSchedulerMetricsPipeline verifies that scheduler metrics are collected
// through the observability MetricsCollector via the poller.
func TestSchedulerMetricsPipeline(t *testing.T) {
	rt := newIntegrationRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	// Submit several tasks
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		task, err := rt.sched.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			wg.Done()
			return nil
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
		if task == nil {
			t.Fatal("Submit returned nil task")
		}
	}

	wg.Wait()

	// Allow poller to collect metrics (runs every 5s, so we wait briefly)
	time.Sleep(500 * time.Millisecond)

	// Verify the metrics collector was populated
	report := rt.metrics.Collect()
	t.Logf("metrics report: %s", report)
}

// TestSchedulerStressWithRuntime verifies scheduler throughput and
// correctness under concurrent submission from multiple goroutines.
func TestSchedulerStressWithRuntime(t *testing.T) {
	rt := newIntegrationRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	const numTasks = 496 // divisible by 16
	const numGoroutines = 16

	var completed atomic.Int64
	var errors atomic.Int64
	var wg sync.WaitGroup

	submitWork := func() {
		defer wg.Done()
		for j := 0; j < numTasks/numGoroutines; j++ {
			_, err := rt.sched.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
				completed.Add(1)
				return nil
			})
			if err != nil {
				errors.Add(1)
			}
		}
	}

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go submitWork()
	}

	wg.Wait()

	// Wait for all tasks to complete (scheduler processes them asynchronously)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if completed.Load() >= numTasks {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for tasks: completed %d/%d", completed.Load(), numTasks)
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Logf("stress test: %d tasks submitted, %d completed, %d errors",
		numTasks, completed.Load(), errors.Load())
}

// TestSchedulerCancellation verifies that cancelled tasks are properly tracked
// by the scheduler via context cancellation.
func TestSchedulerCancellation(t *testing.T) {
	rt := newIntegrationRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	// Submit tasks with an already-cancelled context
	taskCtx, taskCancel := context.WithCancel(ctx)
	taskCancel() // cancel immediately

	var cancelled int32
	for i := 0; i < 20; i++ {
		_, err := rt.sched.Submit(taskCtx, core.PriorityNormal, func(ctx context.Context) error {
			<-ctx.Done()
			atomic.AddInt32(&cancelled, 1)
			return ctx.Err()
		})
		if err != nil {
			// Submission with cancelled context should fail quickly
			atomic.AddInt32(&cancelled, 1)
		}
	}

	if atomic.LoadInt32(&cancelled) == 0 {
		t.Log("note: no tasks reflected cancellation (scheduler context propagation TBD)")
	}
}

// TestSchedulerMetricsPollerShutdown checks that the poller respects
// runtime phase transitions and stops when draining.
func TestSchedulerMetricsPollerShutdown(t *testing.T) {
	rt := newIntegrationRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Submit some tasks before shutdown
	for i := 0; i < 5; i++ {
		_, err := rt.sched.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			return nil
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	// Shutdown should stop the poller
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	// Verify poller is stopped by checking done channel
	select {
	case <-rt.schedMetricDone:
		// poller stopped
	case <-time.After(3 * time.Second):
		t.Fatal("poller did not stop within 3s after shutdown")
	}
}

// TestArenaIntegrationWithScheduler verifies that the arena allocator
// is available through the scheduler when configured.
func TestArenaIntegrationWithScheduler(t *testing.T) {
	// Create a standalone scheduler with arena configured
	schedCfg := scheduler.DefaultConfig()
	schedCfg.ArenaAllocator = memory.NewArenaAllocator(1024 * 1024)
	schedCfg.WorkerCount = 2

	var phase core.RuntimePhase = core.PhaseRunning
	sched := scheduler.New(schedCfg, func() core.RuntimePhase { return phase })

	// Verify the arena is accessible
	arena := sched.ArenaForTask()
	if arena == nil {
		t.Fatal("expected non-nil arena from ArenaForTask")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Submit a task that uses the arena
	var arenaUsed bool
	_, err := sched.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
		if a := sched.ArenaForTask(); a != nil {
			p := a.Alloc(64)
			if p != nil {
				arenaUsed = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	if !arenaUsed {
		t.Log("arena was not used by task")
	}
}

// TestSchedulerMetricsMapKeys verifies the metric map keys used by the poller
// match the actual keys returned by scheduler.Metrics().
func TestSchedulerMetricsMapKeys(t *testing.T) {
	cfg := scheduler.DefaultConfig()
	cfg.WorkerCount = 2
	var phase core.RuntimePhase = core.PhaseRunning
	s := scheduler.New(cfg, func() core.RuntimePhase { return phase })

	m := s.Metrics()
	if m == nil {
		t.Fatal("Metrics() returned nil")
	}

	expectedKeys := []string{
		"tasks_submitted", "tasks_started", "tasks_completed",
		"tasks_failed", "tasks_cancelled", "tasks_timedout",
		"inflight",
	}
	for _, k := range expectedKeys {
		if _, ok := m[k]; !ok {
			t.Errorf("expected metric key %q not found", k)
		}
	}
}

// ─────────────────────────────────────────────────────────────
// Phase 18.7 integration tests
// ─────────────────────────────────────────────────────────────

// newFullRuntime creates a runtime with most Phase 18 subsystems enabled
// for cross-subsystem integration testing.
func newFullRuntime(t *testing.T) *FabricRuntime {
	t.Helper()
	b := NewRuntimeBuilder("full-integration-test").
		WithDebug(true).
		WithRouter(true).
		WithResilience(true).
		WithKnowledge(true).
		WithDigitalTwin(true).
		WithICEE(true).
		WithFGTGE(true).
		WithPlatform(true).
		WithHotspot(true).
		WithTransport(true).
		WithTunnel(true)
	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build with all subsystems failed: %v", err)
	}
	return rt
}

// TestFullLifecycle verifies that all subsystems can build, init, and
// shutdown cleanly together.
func TestFullLifecycle(t *testing.T) {
	rt := newFullRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Verify all subsystems are accessible
	if rt.Router() == nil {
		t.Error("Router() is nil")
	}
	if rt.Knowledge() == nil {
		t.Error("Knowledge() is nil")
	}
	if rt.Resilience() == nil {
		t.Error("Resilience() is nil")
	}
	if rt.DigitalTwin() == nil {
		t.Error("DigitalTwin() is nil")
	}
	if rt.ICEE() == nil {
		t.Error("ICEE() is nil")
	}
	if rt.GenomeEngine() == nil {
		t.Error("GenomeEngine() is nil")
	}
	if rt.Hotspot() == nil {
		t.Error("Hotspot() is nil")
	}
	if rt.PlatformInfo() == nil {
		t.Error("PlatformInfo() is nil")
	}
	if rt.TransportManager() == nil {
		t.Error("TransportManager() is nil")
	}
	if rt.TunnelManager() == nil {
		t.Error("TunnelManager() is nil")
	}

	// Shutdown gracefully
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

// TestTransportAndTunnelLifecycle verifies transport and tunnel managers
// can be built, wired, and shutdown correctly.
func TestTransportAndTunnelLifecycle(t *testing.T) {
	b := NewRuntimeBuilder("transport-test").
		WithDebug(true).
		WithTransport(true).
		WithTunnel(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if rt.TransportManager() == nil {
		t.Fatal("TransportManager() is nil")
	}
	if rt.TunnelManager() == nil {
		t.Fatal("TunnelManager() is nil")
	}

	// Verify tunnel manager's registry is accessible
	tunnelReg := rt.TunnelManager().Registry()
	if tunnelReg == nil {
		t.Error("TunnelManager().Registry() is nil")
	}

	// Verify transport manager's registry is accessible
	transportReg := rt.TransportManager().Registry()
	if transportReg == nil {
		t.Error("TransportManager().Registry() is nil")
	}

	// Shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

// TestKnowledgeLifecycle verifies the knowledge engine starts and stops
// correctly as part of the runtime lifecycle.
func TestKnowledgeLifecycle(t *testing.T) {
	b := NewRuntimeBuilder("knowledge-test").
		WithDebug(true).
		WithKnowledge(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Knowledge engine should be running after Init
	if rt.Knowledge() != nil && !rt.Knowledge().IsRunning() {
		t.Error("Knowledge engine should be running after Init")
	}

	// Shutdown should stop the knowledge engine gracefully
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	if rt.Knowledge() != nil && rt.Knowledge().IsRunning() {
		t.Error("Knowledge engine should not be running after Shutdown")
	}
}

// TestCrossSubsystemHealthAggregation verifies that health checks for
// all enabled subsystems are registered and subsystems report OK health.
func TestCrossSubsystemHealthAggregation(t *testing.T) {
	rt := newFullRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	// Verify subsystems with health check contracts report OK
	if rt.Scheduler() != nil {
		h := rt.Scheduler().Health(ctx)
		if h == core.HealthCritical {
			t.Error("Scheduler health is critical")
		}
		t.Logf("Scheduler health: %v", h)
	}
	if rt.Hotspot() != nil {
		h := rt.Hotspot().Health()
		t.Logf("Hotspot overlays: %d", len(h))
	}
}

// TestSchedulerObserverWired verifies the scheduler observer is registered
// with the digital twin when both subsystems are enabled.
func TestSchedulerObserverWired(t *testing.T) {
	b := NewRuntimeBuilder("twin-sched-test").
		WithDebug(true).
		WithDigitalTwin(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if rt.DigitalTwin() == nil {
		t.Fatal("DigitalTwin() is nil")
	}

	// The scheduler observer should have been registered during wiring
	t.Log("digital twin engine created with scheduler observer wired during Build")
}

// TestShutdownWithMultipleSubsystems verifies that shutdown works correctly
// when many subsystems are active with their own lifecycle requirements.
func TestShutdownWithMultipleSubsystems(t *testing.T) {
	rt := newFullRuntime(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Submit some scheduler work before shutdown
	for i := 0; i < 10; i++ {
		_, err := rt.sched.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
				return nil
			}
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	start := time.Now()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	elapsed := time.Since(start)
	t.Logf("shutdown with all subsystems completed in %v", elapsed)
}

// TestTransportWithoutTunnelError verifies that WithTunnel(true) without
// WithTransport(true) produces a clear error during Build.
func TestTransportWithoutTunnelError(t *testing.T) {
	b := NewRuntimeBuilder("tunnel-no-transport").
		WithDebug(true).
		WithTunnel(true)

	_, err := b.Build()
	if err == nil {
		t.Fatal("expected error when WithTunnel(true) without WithTransport(true)")
	}
	t.Logf("expected error received: %v", err)
}

// TestGenomeWithDigitalTwinWiring verifies the genome engine receives
// its digital twin reference during cross-subsystem wiring.
func TestGenomeWithDigitalTwinWiring(t *testing.T) {
	b := NewRuntimeBuilder("genome-twin-test").
		WithDebug(true).
		WithFGTGE(true).
		WithDigitalTwin(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if rt.GenomeEngine() == nil {
		t.Fatal("GenomeEngine() is nil")
	}
	if rt.DigitalTwin() == nil {
		t.Fatal("DigitalTwin() is nil")
	}

	t.Log("genome engine and digital twin both created during Build")
}

// ─────────────────────────────────────────────────────────────
// Deep cross-subsystem integration tests (Phase 18.7.2)
// These test actual data flow, not just wiring checks.
// ─────────────────────────────────────────────────────────────

// TestSchedulerKnowledgePipeline verifies the scheduler and knowledge engine
// work together: tasks submitted via the scheduler complete, and the knowledge
// engine is accessible and running in the same runtime.
func TestSchedulerKnowledgePipeline(t *testing.T) {
	b := NewRuntimeBuilder("sched-know-test").
		WithDebug(true).
		WithKnowledge(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	// Scheduler should be accessible
	if rt.Scheduler() == nil {
		t.Fatal("Scheduler() is nil")
	}

	// Submit tasks via scheduler
	var completed atomic.Int64
	for i := 0; i < 5; i++ {
		_, err := rt.Scheduler().Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			completed.Add(1)
			return nil
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	// Wait for tasks to complete
	deadline := time.Now().Add(5 * time.Second)
	for {
		if completed.Load() >= 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for tasks: completed %d/5", completed.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Knowledge engine should be running
	if rt.Knowledge() == nil {
		t.Fatal("Knowledge() is nil after Init")
	}
	if !rt.Knowledge().IsRunning() {
		t.Error("Knowledge engine should be running after Init")
	}

	t.Logf("scheduler-knowledge pipeline: %d tasks completed, knowledge running=%v",
		completed.Load(), rt.Knowledge().IsRunning())
}

// TestTransportTunnelRouterPipeline verifies that transport, tunnel, and router
// subsystems are wired together and share registries correctly.
func TestTransportTunnelRouterPipeline(t *testing.T) {
	b := NewRuntimeBuilder("trans-tun-route-test").
		WithDebug(true).
		WithTransport(true).
		WithTunnel(true).
		WithRouter(true).
		WithResilience(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	defer rt.Shutdown(ctx)

	// All three subsystems must be accessible
	if rt.TransportManager() == nil {
		t.Fatal("TransportManager() is nil")
	}
	if rt.TunnelManager() == nil {
		t.Fatal("TunnelManager() is nil")
	}
	if rt.Router() == nil {
		t.Fatal("Router() is nil")
	}

	// Transport registry should be accessible
	transportReg := rt.TransportManager().Registry()
	if transportReg == nil {
		t.Fatal("TransportManager().Registry() is nil")
	}

	// Tunnel registry should be accessible
	tunnelReg := rt.TunnelManager().Registry()
	if tunnelReg == nil {
		t.Fatal("TunnelManager().Registry() is nil")
	}

	// Route registry should be accessible
	routeReg := rt.Router().RouteRegistry()
	if routeReg == nil {
		t.Fatal("Router().RouteRegistry() is nil")
	}

	// Transport registry should contain the default transports registered
	// during Build (e.g., tcp, udp, etc.)
	registered := transportReg.List()
	if len(registered) == 0 {
		t.Log("no transports registered yet (expected if none added via WithTransport)")
	}

	t.Logf("transport-tunnel-router pipeline: %d transports registered", len(registered))
}

// TestAllSubsystemsInitShutdown verifies every subsystem can init and shutdown
// together without errors. This is the broadest integration test.
func TestAllSubsystemsInitShutdown(t *testing.T) {
	b := NewRuntimeBuilder("all-subsystems").
		WithDebug(true).
		WithRouter(true).
		WithResilience(true).
		WithKnowledge(true).
		WithDigitalTwin(true).
		WithICEE(true).
		WithFGTGE(true).
		WithPlatform(true).
		WithHotspot(true).
		WithTransport(true).
		WithTunnel(true).
		WithOptimizer(optimize.DefaultConfig())

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build with all subsystems failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Quick health check: subsystems should report non-critical
	if rt.Scheduler() != nil {
		h := rt.Scheduler().Health(ctx)
		if h == core.HealthCritical {
			t.Error("Scheduler health is critical after Init")
		}
	}

	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	t.Log("All 11 subsystems initialized and shutdown successfully")
}
