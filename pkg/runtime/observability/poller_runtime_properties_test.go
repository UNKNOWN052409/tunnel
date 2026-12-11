package observability_test

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
)

func TestPollerRuntimeStopCollectsRealQueueAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := scheduler.DefaultConfig()
	cfg.WorkerCount, cfg.MaxInflight = 1, 16
	sched := scheduler.New(cfg, func() core.RuntimePhase { return core.PhaseCreated })
	t.Cleanup(func() { _ = sched.Stop(context.Background()) })
	submit := func(n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			if _, err := sched.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
	}
	// No workers are started: the real shard depths remain stable at each barrier.
	submit(3)
	registry := observability.NewMetricsRegistry()
	collector := observability.NewMetricsCollector(registry)
	snapshots := make(chan map[string]int64, 4)
	var calls atomic.Int64
	poller := observability.NewPoller(time.Hour, sched, collector, func(m map[string]int64) {
		calls.Add(1)
		snapshots <- m
	})
	poller.Start(ctx)
	t.Cleanup(poller.Stop)
	var first map[string]int64
	select {
	case first = <-snapshots:
	case <-ctx.Done():
		t.Fatal("initial real poller collection did not complete")
	}
	queue := registry.NewGauge(observability.MetricDescriptor{Name: observability.MetricGlobalQueueDepth, MetricType: observability.TypeGauge})
	if first["tasks_submitted"] != 3 || queue.Value() != 3 {
		t.Fatalf("initial scheduler snapshot=%v queue=%d; want three actual queued tasks", first, queue.Value())
	}
	// These tasks arrive after the first sample and no periodic tick can occur.
	submit(2)
	cancel()
	select {
	case <-poller.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("canceled poller did not exit")
	}
	poller.Stop()
	select {
	case final := <-snapshots:
		if final["tasks_submitted"] != 5 || queue.Value() != 5 {
			t.Fatalf("final scheduler snapshot=%v queue=%d; want five actual queued tasks", final, queue.Value())
		}
	default:
		t.Fatal("Stop lost the final real scheduler snapshot after context cancellation")
	}
	var stops sync.WaitGroup
	for i := 0; i < 8; i++ {
		stops.Add(1)
		go func() { defer stops.Done(); poller.Stop() }()
	}
	stops.Wait()
	poller.Start(context.Background()) // a stopped generation cannot restart
	if got := calls.Load(); got != 2 {
		t.Fatalf("initial/final publication count=%d, want exactly two", got)
	}
	if text := registry.Collect(); !strings.Contains(text, observability.MetricTaskLatency+"_count 0\n") {
		t.Fatal("queue observations must leave task latency observation count at zero")
	}
}

func TestPollerRuntimeShutdownRetainsFinalCompletionDeltas(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rt, err := api.NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	if err := rt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// Registration/publication of this gauge occurs after the initial real
	// scheduler snapshot, so all following completions belong to a later sample.
	for !strings.Contains(rt.Metrics().Collect(), observability.MetricGlobalQueueDepth+" 0\n") {
		select {
		case <-ctx.Done():
			t.Fatal("runtime poller did not publish an actual initial queue observation")
		default:
			runtime.Gosched()
		}
	}
	const tasks = 7
	for i := 0; i < tasks; i++ {
		if _, err := rt.Scheduler().Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	// Observe the scheduler's atomic terminal counter, not a task's return signal.
	for rt.Scheduler().Metrics()["tasks_completed"] != tasks {
		select {
		case <-ctx.Done():
			t.Fatal("real scheduler tasks did not complete")
		default:
			runtime.Gosched()
		}
	}
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	completed := rt.Metrics().NewCounter(observability.MetricDescriptor{Name: observability.MetricTasksCompleted, MetricType: observability.TypeCounter})
	if got := completed.Value(); got != tasks {
		t.Fatalf("shutdown retained %d completions, want %d actual completed tasks", got, tasks)
	}
	var recorded int64
	for _, sample := range rt.PerformanceRecorder().Window().Query(time.Time{}, time.Time{}, 0) {
		recorded += sample.ThroughputEvents
		if sample.LatencyCount != 0 {
			t.Fatal("completion deltas invented latency observations")
		}
	}
	if recorded != tasks {
		t.Fatalf("shutdown recorder retained %d completion events, want %d", recorded, tasks)
	}
}
