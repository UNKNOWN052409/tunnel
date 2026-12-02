// Package adapt implements the core Adaptive Optimization Framework components:
// lock-free ring buffer, collector, evaluator, and feedback engine.
// It is self-contained with no dependencies on the outer optimize package.
package adapt

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// MetricSample is a single observation from an optimizer.
type MetricSample struct {
	Name      string
	Value     float64
	Timestamp time.Time
}

// Optimization describes a single action taken by an optimizer.
type Optimization struct {
	Optimizer  string
	Action     string
	Key        string
	OldValue   string
	NewValue   string
	Reason     string
	MetricName string // the metric this optimization targets
}

// Optimizer is the interface every optimizer must implement.
type Optimizer interface {
	Name() string
	Measure(ctx context.Context) []MetricSample
	Optimize(ctx context.Context, metrics []MetricSample) *Optimization
	Reset() error
}

// FrameworkBridge is the interface the framework provides to adapt components.
type FrameworkBridge interface {
	Optimizers() map[string]Optimizer
	NotifyError(name string, err error)
	IncrementSamples()
	ApplyOptimization(ctx context.Context, opt Optimization) error
	RollbackOptimization(ctx context.Context, opt Optimization, reason string)
}

// RingBuffer is a fixed-size, lock-free, single-producer-multiple-consumer
// circular buffer for metric samples.
type RingBuffer struct {
	buf  []MetricSample
	size uint64
	mask uint64
	head atomic.Uint64
	tail atomic.Uint64
}

// NewRingBuffer creates a new ring buffer. Size is rounded up to nearest power of 2.
func NewRingBuffer(size int) *RingBuffer {
	actualSize := 1
	for actualSize < size {
		actualSize <<= 1
	}
	return &RingBuffer{
		buf:  make([]MetricSample, actualSize),
		size: uint64(actualSize),
		mask: uint64(actualSize - 1),
	}
}

// Push adds a sample. Thread-safe for single producer.
func (rb *RingBuffer) Push(s MetricSample) {
	h := rb.head.Load()
	next := (h + 1) & rb.mask
	t := rb.tail.Load()

	if next == t {
		rb.tail.Store((t + 1) & rb.mask)
	}

	rb.buf[h&rb.mask] = s
	rb.head.Store(next)
}

// ReadBatch reads all available samples since last read. Thread-safe for consumers.
func (rb *RingBuffer) ReadBatch() []MetricSample {
	t := rb.tail.Load()
	h := rb.head.Load()

	if t == h {
		return nil
	}

	batch := make([]MetricSample, 0, (h-t)&rb.mask)
	for t != h {
		sample := rb.buf[t&rb.mask]
		batch = append(batch, sample)
		t = (t + 1) & rb.mask
	}
	rb.tail.Store(h)

	return batch
}

// Len returns approximate number of samples.
func (rb *RingBuffer) Len() uint64 {
	h := rb.head.Load()
	t := rb.tail.Load()
	if h >= t {
		return h - t
	}
	return rb.size - (t - h)
}

// Reset clears the ring buffer.
func (rb *RingBuffer) Reset() {
	rb.head.Store(0)
	rb.tail.Store(0)
}

// CollectorConfig configures the collector.
type CollectorConfig struct {
	SamplingInterval time.Duration
}

// DefaultCollectorConfig returns a default collector configuration.
func DefaultCollectorConfig() CollectorConfig {
	return CollectorConfig{
		SamplingInterval: time.Second,
	}
}

// Collector runs periodic measurement on all registered optimizers.
type Collector struct {
	bridge   FrameworkBridge
	buf      *RingBuffer
	interval time.Duration
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// NewCollector creates a new collector.
func NewCollector(bridge FrameworkBridge, buf *RingBuffer, cfg CollectorConfig) *Collector {
	return &Collector{
		bridge:   bridge,
		buf:      buf,
		interval: cfg.SamplingInterval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
}

// Run starts the collector's measurement loop.
func (c *Collector) Run(ctx context.Context) {
	defer close(c.doneCh)

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.collect(ctx)
		}
	}
}

func (c *Collector) collect(ctx context.Context) {
	opts := c.bridge.Optimizers()
	for _, opt := range opts {
		samples, err := func() (s []MetricSample, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = &CollectPanicError{Optimizer: opt.Name(), Panic: r}
				}
			}()
			return opt.Measure(ctx), nil
		}()
		if err != nil {
			c.bridge.NotifyError(opt.Name(), err)
			continue
		}
		for _, s := range samples {
			c.buf.Push(s)
			c.bridge.IncrementSamples()
		}
	}
}

// Stop signals the collector to stop.
func (c *Collector) Stop() {
	close(c.stopCh)
	<-c.doneCh
}

// CollectPanicError is returned when an optimizer's Measure panics.
type CollectPanicError struct {
	Optimizer string
	Panic     interface{}
}

func (e *CollectPanicError) Error() string {
	return "collector panic in optimizer " + e.Optimizer
}

// EvaluatorConfig configures the evaluator.
type EvaluatorConfig struct {
	EvaluationInterval time.Duration
	Cooldown           time.Duration
	RollbackFraction   float64
}

// DefaultEvaluatorConfig returns a default evaluator configuration.
func DefaultEvaluatorConfig() EvaluatorConfig {
	return EvaluatorConfig{
		EvaluationInterval: 5 * time.Second,
		Cooldown:           10 * time.Second,
		RollbackFraction:   0.05,
	}
}

// activeOptimization tracks a recently applied optimization for rollback monitoring.
type activeOptimization struct {
	Optimization Optimization
	AppliedAt    time.Time
	Baseline     float64
}

// Evaluator runs periodic analysis of collected metrics.
type Evaluator struct {
	bridge           FrameworkBridge
	buf              *RingBuffer
	evalInterval     time.Duration
	cooldown         time.Duration
	rollbackFraction float64

	active map[string]*activeOptimization
	mu     sync.Mutex
	stopCh chan struct{}
	doneCh chan struct{}
}

// NewEvaluator creates a new evaluator.
func NewEvaluator(bridge FrameworkBridge, buf *RingBuffer, cfg EvaluatorConfig) *Evaluator {
	return &Evaluator{
		bridge:           bridge,
		buf:              buf,
		evalInterval:     cfg.EvaluationInterval,
		cooldown:         cfg.Cooldown,
		rollbackFraction: cfg.RollbackFraction,
		active:           make(map[string]*activeOptimization),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}
}

// Run starts the evaluator's evaluation loop.
func (ev *Evaluator) Run(ctx context.Context) {
	defer close(ev.doneCh)

	ticker := time.NewTicker(ev.evalInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ev.stopCh:
			return
		case <-ticker.C:
			ev.evaluate(ctx)
		}
	}
}

func (ev *Evaluator) evaluate(ctx context.Context) {
	ev.checkRollbacks(ctx)

	metrics := ev.buf.ReadBatch()
	if len(metrics) == 0 {
		return
	}

	opts := ev.bridge.Optimizers()
	for _, opt := range opts {
		optimization, err := func() (o *Optimization, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = &EvalPanicError{Optimizer: opt.Name(), Panic: r}
				}
			}()
			return opt.Optimize(ctx, metrics), nil
		}()
		if err != nil {
			ev.bridge.NotifyError(opt.Name(), err)
			continue
		}
		if optimization == nil {
			continue
		}

		// Check cooldown
		ev.mu.Lock()
		existing, exists := ev.active[opt.Name()]
		if exists && time.Since(existing.AppliedAt) < ev.cooldown {
			ev.mu.Unlock()
			continue
		}
		ev.mu.Unlock()

		// Apply
		if err := ev.bridge.ApplyOptimization(ctx, *optimization); err != nil {
			ev.bridge.NotifyError(opt.Name(), err)
			continue
		}

		baseline := ev.computeBaseline(metrics, optimization.MetricName)
		ev.mu.Lock()
		ev.active[opt.Name()] = &activeOptimization{
			Optimization: *optimization,
			AppliedAt:    time.Now(),
			Baseline:     baseline,
		}
		ev.mu.Unlock()
	}
}

func (ev *Evaluator) checkRollbacks(ctx context.Context) {
	ev.mu.Lock()
	defer ev.mu.Unlock()

	now := time.Now()
	for name, active := range ev.active {
		if now.Sub(active.AppliedAt) < ev.cooldown {
			continue
		}

		metrics := ev.buf.ReadBatch()
		current := ev.computeBaseline(metrics, active.Optimization.MetricName)

		if active.Baseline != 0 {
			delta := (current - active.Baseline) / active.Baseline
			if delta < -ev.rollbackFraction {
				ev.mu.Unlock()
				ev.bridge.RollbackOptimization(ctx, active.Optimization,
					"degradation: delta="+fmtFloat(delta))
				ev.mu.Lock()
				delete(ev.active, name)
				continue
			}
		}

		// Successful — remove from tracking
		delete(ev.active, name)
	}
}

func (ev *Evaluator) computeBaseline(metrics []MetricSample, metricName string) float64 {
	if metricName == "" {
		return 0
	}
	var sum float64
	var count int
	for _, m := range metrics {
		if m.Name == metricName {
			sum += m.Value
			count++
		}
	}
	if count == 0 {
		return 0
	}
	return sum / float64(count)
}

// Stop signals the evaluator to stop.
func (ev *Evaluator) Stop() {
	close(ev.stopCh)
	<-ev.doneCh
}

// EvalPanicError is returned when an optimizer's Optimize panics.
type EvalPanicError struct {
	Optimizer string
	Panic     interface{}
}

func (e *EvalPanicError) Error() string {
	return "evaluator panic in optimizer " + e.Optimizer
}

func fmtFloat(v float64) string {
	if v == math.Trunc(v) {
		return fmtInt64(int64(v))
	}
	scaled := int64(v * 100)
	sign := ""
	if scaled < 0 {
		sign = "-"
		scaled = -scaled
	}
	intPart := scaled / 100
	fracPart := scaled % 100
	if fracPart < 10 {
		return sign + fmtInt64(intPart) + ".0" + fmtInt64(fracPart)
	}
	return sign + fmtInt64(intPart) + "." + fmtInt64(fracPart)
}

func fmtInt64(v int64) string {
	if v < 0 {
		return "-" + fmtInt64(-v)
	}
	if v < 10 {
		return string(rune('0' + v))
	}
	return fmtInt64(v/10) + string(rune('0'+v%10))
}
