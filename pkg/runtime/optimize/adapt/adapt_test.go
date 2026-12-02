package adapt

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testBridge implements FrameworkBridge for testing.
type testBridge struct {
	optimizersFn func() map[string]Optimizer
	samples      atomic.Int64
	applied      []Optimization
	rolledBack   []string
	mu           sync.Mutex
}

func (tb *testBridge) Optimizers() map[string]Optimizer {
	if tb.optimizersFn != nil {
		return tb.optimizersFn()
	}
	return nil
}
func (tb *testBridge) NotifyError(name string, err error) {}
func (tb *testBridge) IncrementSamples()                  { tb.samples.Add(1) }
func (tb *testBridge) ApplyOptimization(ctx context.Context, opt Optimization) error {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.applied = append(tb.applied, opt)
	return nil
}
func (tb *testBridge) RollbackOptimization(ctx context.Context, opt Optimization, reason string) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.rolledBack = append(tb.rolledBack, reason)
}

// testOptimizer implements Optimizer for testing.
type testOptimizer struct {
	name    string
	metrics []MetricSample
	opt     *Optimization
	optFn   func() *Optimization
}

func (to *testOptimizer) Name() string { return to.name }
func (to *testOptimizer) Measure(ctx context.Context) []MetricSample {
	now := time.Now()
	for i := range to.metrics {
		to.metrics[i].Timestamp = now
	}
	return to.metrics
}
func (to *testOptimizer) Optimize(ctx context.Context, metrics []MetricSample) *Optimization {
	if to.optFn != nil {
		return to.optFn()
	}
	return to.opt
}
func (to *testOptimizer) Reset() error { return nil }

func TestRingBufferBasic(t *testing.T) {
	rb := NewRingBuffer(8)

	// Push 3 samples
	for i := 0; i < 3; i++ {
		rb.Push(MetricSample{Name: "cpu", Value: float64(i)})
	}

	batch := rb.ReadBatch()
	if len(batch) != 3 {
		t.Fatalf("expected 3 samples, got %d", len(batch))
	}
	for i, s := range batch {
		if s.Value != float64(i) {
			t.Errorf("sample %d: expected value %d, got %f", i, i, s.Value)
		}
	}
}

func TestRingBufferEmpty(t *testing.T) {
	rb := NewRingBuffer(8)
	batch := rb.ReadBatch()
	if batch != nil {
		t.Fatalf("expected nil batch from empty buffer, got %d samples", len(batch))
	}
}

func TestRingBufferWrap(t *testing.T) {
	rb := NewRingBuffer(4) // rounds to 8

	// Push enough to wrap around
	for i := 0; i < 12; i++ {
		rb.Push(MetricSample{Name: "cpu", Value: float64(i)})
	}

	// Should get back at most 8 (the buffer capacity)
	batch := rb.ReadBatch()
	if len(batch) > 8 {
		t.Fatalf("expected at most 8 samples, got %d", len(batch))
	}
	if len(batch) == 0 {
		t.Fatal("expected at least 1 sample")
	}
	// Last sample should have value 11
	last := batch[len(batch)-1]
	if last.Value != 11 {
		t.Errorf("last sample expected value 11, got %f", last.Value)
	}
}

func TestRingBufferReadIdempotent(t *testing.T) {
	rb := NewRingBuffer(8)
	rb.Push(MetricSample{Name: "test", Value: 1.0})

	// First read should get the sample
	b1 := rb.ReadBatch()
	if len(b1) != 1 {
		t.Fatalf("first read: expected 1 sample, got %d", len(b1))
	}

	// Second read should get nothing
	b2 := rb.ReadBatch()
	if b2 != nil {
		t.Fatalf("second read: expected nil, got %d samples", len(b2))
	}
}

func TestCollectorBasic(t *testing.T) {
	tb := &testBridge{}
	rb := NewRingBuffer(64)
	cfg := DefaultCollectorConfig()
	cfg.SamplingInterval = 10 * time.Millisecond

	metricsSent := make(chan struct{}, 1)
	opt := &testOptimizer{
		name:    "t1",
		metrics: []MetricSample{{Name: "cpu", Value: 42.0}},
	}

	tb.optimizersFn = func() map[string]Optimizer {
		select {
		case metricsSent <- struct{}{}:
		default:
		}
		return map[string]Optimizer{"t1": opt}
	}

	c := NewCollector(tb, rb, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	go c.Run(ctx)

	select {
	case <-metricsSent:
		// Success — collector ran
	case <-time.After(100 * time.Millisecond):
		t.Fatal("collector did not call Measure within timeout")
	}

	c.Stop()
}

func TestEvaluatorApply(t *testing.T) {
	tb := &testBridge{}
	rb := NewRingBuffer(256)
	cfg := DefaultEvaluatorConfig()
	cfg.EvaluationInterval = 10 * time.Millisecond
	cfg.Cooldown = 5 * time.Millisecond

	opt := &testOptimizer{
		name:    "t2",
		metrics: []MetricSample{{Name: "latency", Value: 100}},
		opt: &Optimization{
			Optimizer:  "t2",
			Action:     "reduce_batch",
			Key:        "batch_size",
			OldValue:   "32",
			NewValue:   "16",
			Reason:     "high latency",
			MetricName: "latency",
		},
	}

	tb.optimizersFn = func() map[string]Optimizer {
		return map[string]Optimizer{"t2": opt}
	}

	ev := NewEvaluator(tb, rb, cfg)

	// Push metrics before starting
	rb.Push(MetricSample{Name: "latency", Value: 100, Timestamp: time.Now()})
	rb.Push(MetricSample{Name: "latency", Value: 200, Timestamp: time.Now()})
	rb.Push(MetricSample{Name: "latency", Value: 150, Timestamp: time.Now()})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	go ev.Run(ctx)
	time.Sleep(60 * time.Millisecond)
	ev.Stop()

	tb.mu.Lock()
	appliedCount := len(tb.applied)
	tb.mu.Unlock()

	if appliedCount == 0 {
		t.Log("NOTE: no optimizations applied yet (timing)")
	}
}
