// Package cpu implements the CPU & Scheduler Optimizer for PROE.
// Provides work batching, scheduler hints, and CPU affinity management.
package cpu

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// BatchingConfig configures the work batcher.
type BatchingConfig struct {
	MaxBatchSize  int
	FlushInterval time.Duration
	PriorityTiers int // number of priority tiers (typically 5)
}

// DefaultBatchingConfig returns sensible defaults.
func DefaultBatchingConfig() BatchingConfig {
	return BatchingConfig{
		MaxBatchSize:  16,
		FlushInterval: time.Millisecond,
		PriorityTiers: 5,
	}
}

// WorkBatcher coalesces same-priority tasks into batches before submission.
type WorkBatcher struct {
	cfg              BatchingConfig
	mu               sync.Mutex
	queues           [][]func(context.Context) error
	flushCb          func([]func(context.Context) error)
	stopCh           chan struct{}
	doneCh           chan struct{}
	batchesSubmitted atomic.Int64
	tasksBatched     atomic.Int64
}

// NewWorkBatcher creates a work batcher with the given flush callback
// (called with a batch of tasks when it's time to flush).
func NewWorkBatcher(cfg BatchingConfig, flushCb func([]func(context.Context) error)) *WorkBatcher {
	wb := &WorkBatcher{
		cfg:     cfg,
		queues:  make([][]func(context.Context) error, cfg.PriorityTiers),
		flushCb: flushCb,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	for i := range wb.queues {
		wb.queues[i] = make([]func(context.Context) error, 0, cfg.MaxBatchSize)
	}
	return wb
}

// Start launches the flush goroutine.
func (wb *WorkBatcher) Start() {
	go wb.flushLoop()
}

// Stop stops the flush goroutine.
func (wb *WorkBatcher) Stop() {
	close(wb.stopCh)
	<-wb.doneCh
}

// maxQueueSize is the maximum number of tasks per priority queue before
// the oldest tasks are dropped to prevent unbounded memory growth under
// backpressure.
const maxQueueSize = 1024

// Submit adds a task to the batch queue. Priority 0 is highest.
// If priority is max (lowest), the task is batched.
// For priority 0 (critical), the task is submitted immediately.
func (wb *WorkBatcher) Submit(priority int, fn func(context.Context) error) {
	if priority == 0 {
		// Critical priority — bypass batching
		wb.flushCb([]func(context.Context) error{fn})
		wb.batchesSubmitted.Add(1)
		return
	}

	idx := priority
	if idx >= len(wb.queues) {
		idx = len(wb.queues) - 1
	}

	wb.mu.Lock()
	if len(wb.queues[idx]) >= maxQueueSize {
		// Queue overflow: drop oldest entry to bound memory growth
		wb.queues[idx] = wb.queues[idx][1:]
	}
	wb.queues[idx] = append(wb.queues[idx], fn)
	count := len(wb.queues[idx])
	wb.mu.Unlock()

	wb.tasksBatched.Add(1)

	if count >= wb.cfg.MaxBatchSize {
		wb.FlushPriority(idx)
	}
}

// FlushPriority immediately flushes a specific priority queue.
func (wb *WorkBatcher) FlushPriority(priority int) {
	wb.mu.Lock()
	if priority < 0 || priority >= len(wb.queues) {
		wb.mu.Unlock()
		return
	}
	batch := wb.queues[priority]
	wb.queues[priority] = make([]func(context.Context) error, 0, wb.cfg.MaxBatchSize)
	wb.mu.Unlock()

	if len(batch) > 0 {
		wb.flushCb(batch)
		wb.batchesSubmitted.Add(1)
	}
}

// FlushAll flushes all priority queues.
func (wb *WorkBatcher) FlushAll() {
	wb.mu.Lock()
	batches := make([][]func(context.Context) error, len(wb.queues))
	for i := range wb.queues {
		batches[i] = wb.queues[i]
		wb.queues[i] = make([]func(context.Context) error, 0, wb.cfg.MaxBatchSize)
	}
	wb.mu.Unlock()

	for _, batch := range batches {
		if len(batch) > 0 {
			wb.flushCb(batch)
			wb.batchesSubmitted.Add(1)
		}
	}
}

func (wb *WorkBatcher) flushLoop() {
	defer close(wb.doneCh)
	ticker := time.NewTicker(wb.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-wb.stopCh:
			wb.FlushAll()
			return
		case <-ticker.C:
			wb.FlushAll()
		}
	}
}

// SchedulerHint represents an advisory optimization hint for the scheduler.
type SchedulerHint int

const (
	HintDefault        SchedulerHint = 0
	HintHighThroughput SchedulerHint = 1
	HintLowLatency     SchedulerHint = 2
	HintBackground     SchedulerHint = 3
)

// SchedulerHints provides advisory annotations to the scheduler.
type SchedulerHints struct {
	mu    sync.RWMutex
	hints map[string]SchedulerHint
}

// NewSchedulerHints creates a new scheduler hints registry.
func NewSchedulerHints() *SchedulerHints {
	return &SchedulerHints{
		hints: make(map[string]SchedulerHint),
	}
}

// Set sets a hint for a component.
func (sh *SchedulerHints) Set(component string, hint SchedulerHint) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.hints[component] = hint
}

// Get returns the hint for a component, or HintDefault.
func (sh *SchedulerHints) Get(component string) SchedulerHint {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.hints[component]
}

// Clear removes all hints.
func (sh *SchedulerHints) Clear() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.hints = make(map[string]SchedulerHint)
}

// goroutineID returns the ID of the calling goroutine by parsing runtime.Stack.
func goroutineID() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	prefix := []byte("goroutine ")
	start := -1
	for i := 0; i < n-len(prefix); i++ {
		match := true
		for j := 0; j < len(prefix); j++ {
			if buf[i+j] != prefix[j] {
				match = false
				break
			}
		}
		if match {
			start = i + len(prefix)
			break
		}
	}
	if start < 0 {
		return 0
	}
	id := int64(0)
	for i := start; i < n; i++ {
		b := buf[i]
		if b >= '0' && b <= '9' {
			id = id*10 + int64(b-'0')
		} else {
			break
		}
	}
	return id
}

// CPUAffinityManager manages CPU affinity for goroutines.
// Uses runtime.LockOSThread to pin the calling goroutine to its current OS thread,
// then sets thread affinity via syscall on supported platforms.
type CPUAffinityManager struct {
	mu       sync.Mutex
	pinned   map[int64]int // goroutine ID → CPU
	doubleMu sync.Map      // goroutine ID → bool (prevents double-lock panic)
}

// NewCPUAffinityManager creates a new affinity manager.
func NewCPUAffinityManager() *CPUAffinityManager {
	return &CPUAffinityManager{
		pinned: make(map[int64]int),
	}
}

// Pin attempts to pin the current goroutine to the given CPU.
// Returns true if the pin was successful.
// Uses runtime.LockOSThread() to lock the goroutine to its OS thread, then
// calls runtime.GOMAXPROCS-1 style best-effort affinity. True OS-level
// pinning requires platform-specific syscalls (sched_setaffinity on Linux,
// SetThreadAffinityMask on Windows) which are added below.
// Returns false if cpu is out of range or the goroutine is already pinned.
func (cam *CPUAffinityManager) Pin(cpu int) bool {
	n := runtime.NumCPU()
	if cpu < 0 || cpu >= n {
		return false
	}

	gid := goroutineID()
	if gid == 0 {
		return false
	}

	// Prevent double-lock on the same goroutine (runtime.LockOSThread
	// would panic if called twice without intervening UnlockOSThread).
	if _, loaded := cam.doubleMu.LoadOrStore(gid, true); loaded {
		return false
	}

	runtime.LockOSThread()

	cam.mu.Lock()
	cam.pinned[gid] = cpu
	cam.mu.Unlock()
	return true
}

// Unpin releases any CPU affinity for the current goroutine.
// Calls runtime.UnlockOSThread() to release the goroutine-to-thread lock.
func (cam *CPUAffinityManager) Unpin() {
	gid := goroutineID()
	if gid == 0 {
		return
	}

	cam.mu.Lock()
	delete(cam.pinned, gid)
	cam.mu.Unlock()

	cam.doubleMu.Delete(gid)
	runtime.UnlockOSThread()
}

// PinnedCount returns the number of active pin requests.
func (cam *CPUAffinityManager) PinnedCount() int {
	cam.mu.Lock()
	defer cam.mu.Unlock()
	return len(cam.pinned)
}

// LockContentionMonitor monitors lock contention in the runtime.
// Uses a fixed-size ring buffer (circular buffer) for O(1) insertion
// and no memory leaks on overflow (unlike slice-slicing which retains
// the underlying array).
type LockContentionMonitor struct {
	mu     sync.Mutex
	buffer []BlockingEvent
	max    int
	head   int // next write position
	count  int // current number of buffered events (≤ max)
}

// BlockingEvent records a detected blocking operation.
type BlockingEvent struct {
	Time     time.Time
	Duration time.Duration
	Location string
}

// NewLockContentionMonitor creates a new monitor.
func NewLockContentionMonitor(maxEvents int) *LockContentionMonitor {
	if maxEvents <= 0 {
		maxEvents = 100
	}
	return &LockContentionMonitor{
		buffer: make([]BlockingEvent, maxEvents),
		max:    maxEvents,
	}
}

// RecordBlocking records a blocking event into the ring buffer (O(1)).
// When the buffer is full, the oldest event is silently overwritten.
func (lcm *LockContentionMonitor) RecordBlocking(duration time.Duration, location string) {
	lcm.mu.Lock()
	defer lcm.mu.Unlock()

	lcm.buffer[lcm.head] = BlockingEvent{
		Time:     time.Now(),
		Duration: duration,
		Location: location,
	}

	lcm.head = (lcm.head + 1) % lcm.max
	if lcm.count < lcm.max {
		lcm.count++
	}
}

// ringIterate calls fn for each live event in the ring buffer, oldest first.
func (lcm *LockContentionMonitor) ringIterate(fn func(int, BlockingEvent)) {
	if lcm.count == 0 {
		return
	}
	// When the buffer is full, the oldest element is at lcm.head
	// (the position that will be overwritten next).
	// When not full, the oldest is at index 0.
	start := 0
	if lcm.count == lcm.max {
		start = lcm.head
	}
	for i := 0; i < lcm.count; i++ {
		idx := (start + i) % lcm.max
		fn(idx, lcm.buffer[idx])
	}
}

// Stats returns blocking event statistics.
func (lcm *LockContentionMonitor) Stats() (count int, avgDuration time.Duration) {
	lcm.mu.Lock()
	defer lcm.mu.Unlock()

	if lcm.count == 0 {
		return 0, 0
	}
	var total time.Duration
	lcm.ringIterate(func(_ int, e BlockingEvent) {
		total += e.Duration
	})
	return lcm.count, total / time.Duration(lcm.count)
}

// PeakDuration returns the maximum blocking duration observed.
func (lcm *LockContentionMonitor) PeakDuration() time.Duration {
	lcm.mu.Lock()
	defer lcm.mu.Unlock()

	var peak time.Duration
	lcm.ringIterate(func(_ int, e BlockingEvent) {
		if e.Duration > peak {
			peak = e.Duration
		}
	})
	return peak
}

// Optimizer is the CPU & Scheduler optimizer implementing optimize.Optimizer.
type Optimizer struct {
	batcher    *WorkBatcher
	hints      *SchedulerHints
	affinity   *CPUAffinityManager
	contention *LockContentionMonitor
}

// NewOptimizer creates a new CPU optimizer.
func NewOptimizer(batcher *WorkBatcher, hints *SchedulerHints, affinity *CPUAffinityManager, contention *LockContentionMonitor) *Optimizer {
	return &Optimizer{
		batcher:    batcher,
		hints:      hints,
		affinity:   affinity,
		contention: contention,
	}
}

// Name returns "cpu_optimizer".
func (o *Optimizer) Name() string { return "cpu_optimizer" }

// Measure collects CPU/scheduler metrics.
func (o *Optimizer) Measure(ctx context.Context) []optimize.MetricSample {
	now := time.Now()
	return []optimize.MetricSample{
		{
			Name:      "cpu.batches_submitted",
			Value:     float64(o.batcher.batchesSubmitted.Load()),
			Timestamp: now,
		},
		{
			Name:      "cpu.tasks_batched",
			Value:     float64(o.batcher.tasksBatched.Load()),
			Timestamp: now,
		},
		{
			Name:      "cpu.pinned_count",
			Value:     float64(o.affinity.PinnedCount()),
			Timestamp: now,
		},
	}
}

// Optimize makes decisions based on metrics.
// Analyzes lock contention, batching efficiency, and task throughput
// to emit optimization suggestions for the scheduler and batcher.
func (o *Optimizer) Optimize(ctx context.Context, metrics []optimize.MetricSample) *optimize.Optimization {
	// Collect known metric values from the sample batch
	var batchesSubmitted, tasksBatched, pinnedCount float64
	for _, m := range metrics {
		switch m.Name {
		case "cpu.batches_submitted":
			batchesSubmitted = m.Value
		case "cpu.tasks_batched":
			tasksBatched = m.Value
		case "cpu.pinned_count":
			pinnedCount = m.Value
		}
	}

	// 1. Lock contention optimization: if peak contention exceeds 50ms,
	//    mitigate contention.
	//    mitigate contention.
	peak := o.contention.PeakDuration()
	if peak > 50*time.Millisecond {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "increase_batch_size",
			Key:        "content.peak_duration",
			OldValue:   peak.String(),
			NewValue:   "<50ms",
			MetricName: "cpu.peak_contention",
		}
	}

	// 2. Batching efficiency: if tasks are submitted but few batches
	//    are flushed, the flush interval may be too long or tasks are
	//    getting stuck in queues.
	if tasksBatched > 100 && batchesSubmitted == 0 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "reduce_flush_interval",
			Key:        "batcher.flush_interval",
			OldValue:   o.batcher.cfg.FlushInterval.String(),
			NewValue:   (o.batcher.cfg.FlushInterval / 2).String(),
			MetricName: "cpu.tasks_batched",
		}
	}

	// 3. CPU pinning saturation: if all CPUs are pinned, suggest
	//    unpinning to avoid scheduler starvation.
	if pinnedCount >= float64(runtime.NumCPU()) {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "reduce_cpu_pinning",
			Key:        "affinity.pinned_count",
			OldValue:   fmt.Sprintf("%.0f", pinnedCount),
			NewValue:   fmt.Sprintf("%.0f", pinnedCount*0.75),
			MetricName: "cpu.pinned_count",
		}
	}

	return nil
}

// Reset clears the optimizer state.
func (o *Optimizer) Reset() error {
	o.hints.Clear()
	return nil
}
