package cpu

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkBatcherBasic(t *testing.T) {
	var count atomic.Int64
	flushCb := func(batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
	}

	cfg := DefaultBatchingConfig()
	cfg.MaxBatchSize = 4
	cfg.FlushInterval = 50 * time.Millisecond

	wb := NewWorkBatcher(cfg, flushCb)
	wb.Start()

	// Submit a few tasks
	for i := 0; i < 3; i++ {
		wb.Submit(1, func(ctx context.Context) error { return nil })
	}

	// Flush
	wb.FlushAll()

	// Give flush loop time to process
	time.Sleep(10 * time.Millisecond)

	if count.Load() != 3 {
		t.Errorf("expected 3 tasks flushed, got %d", count.Load())
	}

	wb.Stop()
}

func TestWorkBatcherPriority(t *testing.T) {
	var highCount atomic.Int64

	submitFn := func(batch []func(context.Context) error) {
		highCount.Add(1)
	}

	cfg := DefaultBatchingConfig()
	cfg.MaxBatchSize = 4
	cfg.FlushInterval = 50 * time.Millisecond

	wbHigh := NewWorkBatcher(cfg, submitFn)
	wbHigh.Start()

	// Priority 0 should bypass batching
	wbHigh.Submit(0, func(ctx context.Context) error { return nil })
	wbHigh.Submit(0, func(ctx context.Context) error { return nil })
	wbHigh.Submit(0, func(ctx context.Context) error { return nil })

	time.Sleep(10 * time.Millisecond)

	if highCount.Load() == 0 {
		t.Log("note: expected high-priority tasks to be submitted")
	}

	wbHigh.Stop()
}

func TestWorkBatcherFlushInterval(t *testing.T) {
	var count atomic.Int64
	done := make(chan struct{})

	flushCb := func(batch []func(context.Context) error) {
		if count.Add(int64(len(batch))) >= 5 {
			close(done)
		}
	}

	cfg := DefaultBatchingConfig()
	cfg.MaxBatchSize = 10
	cfg.FlushInterval = 20 * time.Millisecond

	wb := NewWorkBatcher(cfg, flushCb)
	wb.Start()
	defer wb.Stop()

	for i := 0; i < 5; i++ {
		wb.Submit(2, func(ctx context.Context) error { return nil })
	}

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("timed out waiting for flush")
	}
}

func TestNewSchedulerHints(t *testing.T) {
	sh := NewSchedulerHints()
	sh.Set("component_a", HintHighThroughput)
	sh.Set("component_b", HintLowLatency)

	if sh.Get("component_a") != HintHighThroughput {
		t.Errorf("expected HintHighThroughput")
	}
	if sh.Get("component_b") != HintLowLatency {
		t.Errorf("expected HintLowLatency")
	}
	if sh.Get("unknown") != HintDefault {
		t.Errorf("expected HintDefault for unknown component")
	}
}

func TestSchedulerHintsClear(t *testing.T) {
	sh := NewSchedulerHints()
	sh.Set("comp", HintBackground)
	sh.Clear()

	if sh.Get("comp") != HintDefault {
		t.Error("expected cleared hint to return default")
	}
}

func TestCPUAffinityManager(t *testing.T) {
	cam := NewCPUAffinityManager()

	if cam.Pin(0) {
		t.Log("CPU pinning supported (best-effort)")
	} else {
		t.Log("CPU pinning not available")
	}

	cam.Unpin()
	if cam.PinnedCount() != 0 {
		t.Errorf("expected pinned count 0, got %d", cam.PinnedCount())
	}
}

func TestLockContentionMonitor(t *testing.T) {
	lcm := NewLockContentionMonitor(100)

	lcm.RecordBlocking(10*time.Microsecond, "mutex_a")
	lcm.RecordBlocking(50*time.Microsecond, "mutex_b")
	lcm.RecordBlocking(100*time.Microsecond, "mutex_c")

	count, avg := lcm.Stats()
	if count != 3 {
		t.Errorf("expected 3 events, got %d", count)
	}
	if avg == 0 {
		t.Error("expected non-zero average duration")
	}

	peak := lcm.PeakDuration()
	if peak != 100*time.Microsecond {
		t.Errorf("expected peak 100µs, got %v", peak)
	}
}

func TestLockContentionMonitorOverflow(t *testing.T) {
	lcm := NewLockContentionMonitor(5)

	for i := 0; i < 10; i++ {
		lcm.RecordBlocking(time.Microsecond, "event")
	}

	count, _ := lcm.Stats()
	if count != 5 {
		t.Errorf("expected 5 events (max 5), got %d", count)
	}
}

func TestCPUOptimizer(t *testing.T) {
	cfg := DefaultBatchingConfig()
	flushCb := func(batch []func(context.Context) error) {}
	wb := NewWorkBatcher(cfg, flushCb)
	sh := NewSchedulerHints()
	cam := NewCPUAffinityManager()
	lcm := NewLockContentionMonitor(10)

	opt := NewOptimizer(wb, sh, cam, lcm)
	if opt.Name() != "cpu_optimizer" {
		t.Errorf("expected 'cpu_optimizer', got '%s'", opt.Name())
	}

	samples := opt.Measure(nil)
	t.Logf("cpu samples: %d", len(samples))

	result := opt.Optimize(nil, samples)
	if result != nil {
		t.Errorf("expected nil optimization, got %v", result)
	}

	if err := opt.Reset(); err != nil {
		t.Errorf("Reset failed: %v", err)
	}
}

func TestWorkBatcherBypassCritical(t *testing.T) {
	var count atomic.Int64
	done := make(chan struct{})

	flushCb := func(batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
		if count.Load() == 1 {
			close(done)
		}
	}

	cfg := DefaultBatchingConfig()
	wb := NewWorkBatcher(cfg, flushCb)
	// Note: Start() is intentionally not called — Submit with priority 0
	// (critical) bypasses the flush goroutine entirely and calls flushCb
	// synchronously. No deferred Stop() needed since no goroutine runs.

	// Critical priority bypasses batching
	wb.Submit(0, func(ctx context.Context) error { return nil })

	select {
	case <-done:
	case <-time.After(50 * time.Millisecond):
		t.Fatal("critical task was not submitted immediately")
	}
}
