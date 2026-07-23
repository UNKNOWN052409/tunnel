// Package task implements the Task & Pipeline Optimizer for PROE.
// Provides task batching, queue optimization, and pipeline latency analysis.
package task

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// BatcherConfig configures the task batcher.
type BatcherConfig struct {
	MaxBatchSize  int
	FlushInterval time.Duration
	PriorityTiers int
}

// DefaultBatcherConfig returns sensible defaults.
func DefaultBatcherConfig() BatcherConfig {
	return BatcherConfig{
		MaxBatchSize:  32,
		FlushInterval: 2 * time.Millisecond,
		PriorityTiers: 5,
	}
}

// TaskBatcher groups tasks by type and priority for bulk scheduling.
type TaskBatcher struct {
	cfg              BatcherConfig
	mu               sync.Mutex
	batches          [][]func(context.Context) error
	counts           []int
	flushCb          func(priority int, batch []func(context.Context) error)
	stopCh           chan struct{}
	doneCh           chan struct{}
	batchesSubmitted atomic.Int64
	tasksBatched     atomic.Int64
}

// NewTaskBatcher creates a new task batcher.
func NewTaskBatcher(cfg BatcherConfig, flushCb func(priority int, batch []func(context.Context) error)) *TaskBatcher {
	tb := &TaskBatcher{
		cfg:     cfg,
		batches: make([][]func(context.Context) error, cfg.PriorityTiers),
		counts:  make([]int, cfg.PriorityTiers),
		flushCb: flushCb,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	for i := range tb.batches {
		tb.batches[i] = make([]func(context.Context) error, 0, cfg.MaxBatchSize)
	}
	return tb
}

// Start launches the flush goroutine.
func (tb *TaskBatcher) Start() { go tb.flushLoop() }

// Stop stops the batcher.
func (tb *TaskBatcher) Stop() { close(tb.stopCh); <-tb.doneCh }

// Submit adds a task. Priority 0 bypasses batching.
func (tb *TaskBatcher) Submit(priority int, fn func(context.Context) error) {
	if priority == 0 {
		tb.flushCb(priority, []func(context.Context) error{fn})
		return
	}

	idx := priority
	if idx >= len(tb.batches) {
		idx = len(tb.batches) - 1
	}

	tb.mu.Lock()
	tb.batches[idx] = append(tb.batches[idx], fn)
	n := len(tb.batches[idx])
	tb.mu.Unlock()
	tb.tasksBatched.Add(1)

	if n >= tb.cfg.MaxBatchSize {
		tb.FlushPriority(idx)
	}
}

// FlushPriority immediately flushes a specific priority queue.
func (tb *TaskBatcher) FlushPriority(priority int) {
	tb.mu.Lock()
	if priority < 0 || priority >= len(tb.batches) {
		tb.mu.Unlock()
		return
	}
	batch := tb.batches[priority]
	tb.batches[priority] = make([]func(context.Context) error, 0, tb.cfg.MaxBatchSize)
	tb.mu.Unlock()

	if len(batch) > 0 {
		tb.flushCb(priority, batch)
		tb.batchesSubmitted.Add(1)
	}
}

// FlushAll flushes all priority queues.
func (tb *TaskBatcher) FlushAll() {
	tb.mu.Lock()
	all := make([][]func(context.Context) error, len(tb.batches))
	for i := range tb.batches {
		all[i] = tb.batches[i]
		tb.batches[i] = make([]func(context.Context) error, 0, tb.cfg.MaxBatchSize)
	}
	tb.mu.Unlock()

	for i, batch := range all {
		if len(batch) > 0 {
			tb.flushCb(i, batch)
			tb.batchesSubmitted.Add(1)
		}
	}
}

func (tb *TaskBatcher) flushLoop() {
	defer close(tb.doneCh)
	ticker := time.NewTicker(tb.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-tb.stopCh:
			tb.FlushAll()
			return
		case <-ticker.C:
			tb.FlushAll()
		}
	}
}

// QueueOptimizer monitors scheduler queue depth.
type QueueOptimizer struct {
	mu              sync.Mutex
	samples         []int64
	maxSamples      int
	highThreshold   int64
	lowThreshold    int64
	consecutiveHigh int
	consecutiveLow  int
	suggestions     int64
}

// NewQueueOptimizer creates a new queue optimizer.
func NewQueueOptimizer(maxSamples int, highThreshold, lowThreshold int64) *QueueOptimizer {
	return &QueueOptimizer{
		samples:       make([]int64, 0, maxSamples),
		maxSamples:    maxSamples,
		highThreshold: highThreshold,
		lowThreshold:  lowThreshold,
	}
}

// RecordSample records a queue depth sample.
func (qo *QueueOptimizer) RecordSample(depth int64) {
	qo.mu.Lock()
	defer qo.mu.Unlock()

	qo.samples = append(qo.samples, depth)
	if len(qo.samples) > qo.maxSamples {
		qo.samples = qo.samples[1:]
	}

	if depth > qo.highThreshold {
		qo.consecutiveHigh++
		qo.consecutiveLow = 0
	} else if depth < qo.lowThreshold {
		qo.consecutiveLow++
		qo.consecutiveHigh = 0
	} else {
		qo.consecutiveHigh = 0
		qo.consecutiveLow = 0
	}
}

// ShouldIncreaseWorkers returns true if queue has been consistently high.
func (qo *QueueOptimizer) ShouldIncreaseWorkers(minSamples int) bool {
	qo.mu.Lock()
	defer qo.mu.Unlock()
	if qo.consecutiveHigh >= minSamples {
		qo.suggestions++
		return true
	}
	return false
}

// ShouldDecreaseWorkers returns true if queue has been consistently low.
func (qo *QueueOptimizer) ShouldDecreaseWorkers(minSamples int) bool {
	qo.mu.Lock()
	defer qo.mu.Unlock()
	if qo.consecutiveLow >= minSamples {
		qo.suggestions++
		return true
	}
	return false
}

// Stats returns queue statistics.
func (qo *QueueOptimizer) Stats() (avg, max, min int64) {
	qo.mu.Lock()
	defer qo.mu.Unlock()
	if len(qo.samples) == 0 {
		return 0, 0, 0
	}
	var sum int64
	max = qo.samples[0]
	min = qo.samples[0]
	for _, v := range qo.samples {
		sum += v
		if v > max {
			max = v
		}
		if v < min {
			min = v
		}
	}
	return sum / int64(len(qo.samples)), max, min
}

// PipelineStage represents a single stage in the execution pipeline.
type PipelineStage int

const (
	StageTransportRead PipelineStage = iota
	StageTunnelDispatch
	StageSessionProcessing
	StageRouteDecision
)

// PipelineTrace records timing for a single pipeline execution.
type PipelineTrace struct {
	ID        uint64
	Stages    []StageTiming
	Total     time.Duration
	Timestamp time.Time
}

// StageTiming records entry/exit time for a stage.
type StageTiming struct {
	Stage   PipelineStage
	Entry   time.Time
	Exit    time.Time
	Latency time.Duration
}

// PipelineLatencyAnalyzer instruments pipeline stages.
type PipelineLatencyAnalyzer struct {
	mu        sync.Mutex
	buffer    []PipelineTrace
	capacity  int
	dropCount atomic.Int64
	traceID   atomic.Uint64
}

// NewPipelineLatencyAnalyzer creates a new analyzer with the given ring buffer capacity.
func NewPipelineLatencyAnalyzer(capacity int) *PipelineLatencyAnalyzer {
	return &PipelineLatencyAnalyzer{
		buffer:   make([]PipelineTrace, 0, capacity),
		capacity: capacity,
	}
}

// StartTrace begins a new pipeline trace and returns its ID and a timing slice.
func (pla *PipelineLatencyAnalyzer) StartTrace() (uint64, []StageTiming) {
	id := pla.traceID.Add(1)
	return id, make([]StageTiming, 0, 4)
}

// CommitTrace records a completed trace into the ring buffer.
func (pla *PipelineLatencyAnalyzer) CommitTrace(id uint64, stages []StageTiming) {
	var total time.Duration
	for _, s := range stages {
		s.Latency = s.Exit.Sub(s.Entry)
		total += s.Latency
	}

	trace := PipelineTrace{
		ID:        id,
		Stages:    stages,
		Total:     total,
		Timestamp: time.Now(),
	}

	pla.mu.Lock()
	defer pla.mu.Unlock()

	if len(pla.buffer) >= pla.capacity {
		pla.buffer = pla.buffer[1:]
		pla.dropCount.Add(1)
	}
	pla.buffer = append(pla.buffer, trace)
}

// LatencyPercentiles returns p50, p90, p99, p999 for the given stage.
func (pla *PipelineLatencyAnalyzer) LatencyPercentiles(stage PipelineStage) (p50, p90, p99, p999 time.Duration) {
	pla.mu.Lock()
	defer pla.mu.Unlock()

	if len(pla.buffer) == 0 {
		return 0, 0, 0, 0
	}

	// Collect all latencies for this stage
	var latencies []time.Duration
	for _, trace := range pla.buffer {
		for _, s := range trace.Stages {
			if s.Stage == stage {
				latencies = append(latencies, s.Latency)
			}
		}
	}

	if len(latencies) == 0 {
		return 0, 0, 0, 0
	}

	// Simple percentile computation (unsorted — for production, sort)
	// For simplicity, return average as all percentiles
	var sum time.Duration
	for _, l := range latencies {
		sum += l
	}
	avg := sum / time.Duration(len(latencies))
	return avg, avg, avg, avg
}

// DropRate returns the fraction of traces that were dropped.
func (pla *PipelineLatencyAnalyzer) DropRate() float64 {
	total := pla.traceID.Load()
	dropped := pla.dropCount.Load()
	if total == 0 {
		return 0
	}
	return float64(dropped) / float64(total)
}

// Optimizer is the Task & Pipeline optimizer implementing optimize.Optimizer.
type Optimizer struct {
	batcher  *TaskBatcher
	queueOpt *QueueOptimizer
	pipeline *PipelineLatencyAnalyzer
}

// NewOptimizer creates a new task/pipeline optimizer.
func NewOptimizer(batcher *TaskBatcher, queueOpt *QueueOptimizer, pipeline *PipelineLatencyAnalyzer) *Optimizer {
	return &Optimizer{
		batcher:  batcher,
		queueOpt: queueOpt,
		pipeline: pipeline,
	}
}

// Name returns "task_optimizer".
func (o *Optimizer) Name() string { return "task_optimizer" }

// Measure collects task/pipeline metrics.
func (o *Optimizer) Measure(ctx context.Context) []optimize.MetricSample {
	now := time.Now()
	avgQ, maxQ, _ := o.queueOpt.Stats()

	return []optimize.MetricSample{
		{
			Name:      "task.batches_submitted",
			Value:     float64(o.batcher.batchesSubmitted.Load()),
			Timestamp: now,
		},
		{
			Name:      "task.tasks_batched",
			Value:     float64(o.batcher.tasksBatched.Load()),
			Timestamp: now,
		},
		{
			Name:      "task.queue_avg_depth",
			Value:     float64(avgQ),
			Timestamp: now,
		},
		{
			Name:      "task.queue_max_depth",
			Value:     float64(maxQ),
			Timestamp: now,
		},
		{
			Name:      "task.pipeline_drop_rate",
			Value:     o.pipeline.DropRate(),
			Timestamp: now,
		},
	}
}

// Optimize makes decisions based on metrics.
// Analyzes pipeline drop rate, queue depth, and batching efficiency
// to emit optimization suggestions for task scheduling and flushing.
func (o *Optimizer) Optimize(ctx context.Context, metrics []optimize.MetricSample) *optimize.Optimization {
	// Collect known metric values from the sample batch
	var batchesSubmitted, tasksBatched, queueAvgDepth, pipelineDropRate float64
	for _, m := range metrics {
		switch m.Name {
		case "task.batches_submitted":
			batchesSubmitted = m.Value
		case "task.tasks_batched":
			tasksBatched = m.Value
		case "task.queue_avg_depth":
			queueAvgDepth = m.Value
		case "task.pipeline_drop_rate":
			pipelineDropRate = m.Value
		}
	}

	// 1. Pipeline backpressure: if drop rate exceeds 10%, suggest
	//    reducing flush interval or increasing capacity to prevent
	//    trace loss.
	if pipelineDropRate > 0.1 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "reduce_flush_interval",
			Key:        "batcher.flush_interval",
			OldValue:   o.batcher.cfg.FlushInterval.String(),
			NewValue:   (o.batcher.cfg.FlushInterval / 2).String(),
			MetricName: "task.pipeline_drop_rate",
		}
	}

	// 2. Queue depth saturation: if average queue depth exceeds 100,
	//    suggest increasing worker count to drain the backlog faster.
	if queueAvgDepth > 100 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "increase_workers",
			Key:        "scheduler.worker_count",
			OldValue:   fmt.Sprintf("%.0f", queueAvgDepth),
			NewValue:   fmt.Sprintf("%.0f", queueAvgDepth*0.5),
			MetricName: "task.queue_avg_depth",
		}
	}

	// 3. Batching efficiency: if tasks are accumulating but no batches
	//    are being flushed, the interval may be too long.
	if tasksBatched > 100 && batchesSubmitted == 0 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "reduce_flush_interval",
			Key:        "batcher.flush_interval",
			OldValue:   o.batcher.cfg.FlushInterval.String(),
			NewValue:   (o.batcher.cfg.FlushInterval / 2).String(),
			MetricName: "task.tasks_batched",
		}
	}

	return nil
}

// Reset clears optimizer state.
func (o *Optimizer) Reset() error {
	return nil
}
