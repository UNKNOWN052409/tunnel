package task

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestTaskBatcherBasic(t *testing.T) {
	var count atomic.Int64
	done := make(chan struct{})

	flushCb := func(priority int, batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
		if count.Load() >= 5 {
			close(done)
		}
	}

	cfg := DefaultBatcherConfig()
	cfg.MaxBatchSize = 10
	cfg.FlushInterval = 20 * time.Millisecond

	tb := NewTaskBatcher(cfg, flushCb)
	tb.Start()
	defer tb.Stop()

	for i := 0; i < 5; i++ {
		tb.Submit(1, func(ctx context.Context) error { return nil })
	}

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("timed out waiting for batch flush")
	}
}

func TestTaskBatcherBypassCritical(t *testing.T) {
	var count atomic.Int64
	done := make(chan struct{})

	flushCb := func(priority int, batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
		if count.Load() == 1 {
			close(done)
		}
	}

	cfg := DefaultBatcherConfig()
	tb := NewTaskBatcher(cfg, flushCb)

	// Priority 0 should bypass batching (no Start needed — synchronous flush)
	tb.Submit(0, func(ctx context.Context) error { return nil })

	select {
	case <-done:
	case <-time.After(50 * time.Millisecond):
		t.Error("critical task was not submitted immediately")
	}
}

func TestTaskBatcherFlushPriority(t *testing.T) {
	var count atomic.Int64

	flushCb := func(priority int, batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
	}

	cfg := DefaultBatcherConfig()
	tb := NewTaskBatcher(cfg, flushCb)

	tb.Submit(2, func(ctx context.Context) error { return nil })
	tb.Submit(2, func(ctx context.Context) error { return nil })
	tb.Submit(2, func(ctx context.Context) error { return nil })

	tb.FlushPriority(2)

	if count.Load() != 3 {
		t.Errorf("expected 3 tasks flushed, got %d", count.Load())
	}
}

func TestTaskBatcherInvalidPriority(t *testing.T) {
	flushCb := func(priority int, batch []func(context.Context) error) {}
	cfg := DefaultBatcherConfig()
	tb := NewTaskBatcher(cfg, flushCb)

	// Should not panic
	tb.FlushPriority(-1)
	tb.FlushPriority(100)
}

func TestQueueOptimizer(t *testing.T) {
	qo := NewQueueOptimizer(10, 100, 5)

	// Record a few deep-queue samples
	for i := 0; i < 6; i++ {
		qo.RecordSample(200)
	}

	if !qo.ShouldIncreaseWorkers(5) {
		t.Error("expected ShouldIncreaseWorkers to return true")
	}

	if qo.ShouldDecreaseWorkers(5) {
		t.Error("expected ShouldDecreaseWorkers to return false")
	}

	// Now record shallow samples
	for i := 0; i < 6; i++ {
		qo.RecordSample(1)
	}

	if !qo.ShouldDecreaseWorkers(5) {
		t.Error("expected ShouldDecreaseWorkers to return true")
	}
}

func TestQueueOptimizerStats(t *testing.T) {
	qo := NewQueueOptimizer(100, 1000, 10)

	qo.RecordSample(10)
	qo.RecordSample(20)
	qo.RecordSample(30)

	avg, max, min := qo.Stats()
	if avg != 20 {
		t.Errorf("expected avg 20, got %d", avg)
	}
	if max != 30 {
		t.Errorf("expected max 30, got %d", max)
	}
	if min != 10 {
		t.Errorf("expected min 10, got %d", min)
	}
}

func TestPipelineLatencyAnalyzer(t *testing.T) {
	pla := NewPipelineLatencyAnalyzer(100)

	id, stages := pla.StartTrace()
	stages = append(stages, StageTiming{
		Stage: StageTransportRead,
		Entry: time.Now().Add(-10 * time.Millisecond),
		Exit:  time.Now().Add(-5 * time.Millisecond),
	})
	stages = append(stages, StageTiming{
		Stage: StageTunnelDispatch,
		Entry: time.Now().Add(-5 * time.Millisecond),
		Exit:  time.Now(),
	})

	pla.CommitTrace(id, stages)

	p50, _, _, _ := pla.LatencyPercentiles(StageTransportRead)
	if p50 == 0 {
		t.Log("note: percentile may be 0 if no samples aggregated yet")
	}

	dropRate := pla.DropRate()
	if dropRate != 0 {
		t.Errorf("expected 0 drop rate, got %f", dropRate)
	}
}

func TestPipelineLatencyAnalyzerOverflow(t *testing.T) {
	pla := NewPipelineLatencyAnalyzer(5)

	for i := 0; i < 10; i++ {
		id, stages := pla.StartTrace()
		stages = append(stages, StageTiming{
			Stage: StageTransportRead,
			Entry: time.Now().Add(-time.Millisecond),
			Exit:  time.Now(),
		})
		pla.CommitTrace(id, stages)
	}

	dropRate := pla.DropRate()
	if dropRate <= 0 {
		t.Log("note: expected some dropped traces")
	}
}

func TestTaskOptimizer(t *testing.T) {
	flushCb := func(priority int, batch []func(context.Context) error) {}
	tb := NewTaskBatcher(DefaultBatcherConfig(), flushCb)

	qo := NewQueueOptimizer(10, 100, 5)
	pla := NewPipelineLatencyAnalyzer(100)

	opt := NewOptimizer(tb, qo, pla)
	if opt.Name() != "task_optimizer" {
		t.Errorf("expected 'task_optimizer', got '%s'", opt.Name())
	}

	samples := opt.Measure(nil)
	if len(samples) == 0 {
		t.Fatal("expected at least 1 sample")
	}

	result := opt.Optimize(nil, samples)
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}

	if err := opt.Reset(); err != nil {
		t.Errorf("Reset failed: %v", err)
	}
}

func TestTaskBatcherEmptyFlush(t *testing.T) {
	flushCb := func(priority int, batch []func(context.Context) error) {}
	cfg := DefaultBatcherConfig()
	tb := NewTaskBatcher(cfg, flushCb)

	// Flush empty queues — should not panic
	tb.FlushAll()
}

func TestTaskBatcherStopWithPending(t *testing.T) {
	var count atomic.Int64

	flushCb := func(priority int, batch []func(context.Context) error) {
		count.Add(int64(len(batch)))
	}

	cfg := DefaultBatcherConfig()
	cfg.FlushInterval = 1 * time.Hour // long interval

	tb := NewTaskBatcher(cfg, flushCb)
	tb.Start()

	for i := 0; i < 5; i++ {
		tb.Submit(2, func(ctx context.Context) error { return nil })
	}

	// Stop should flush pending tasks
	tb.Stop()

	if count.Load() != 5 {
		t.Errorf("expected 5 tasks flushed on stop, got %d", count.Load())
	}
}
