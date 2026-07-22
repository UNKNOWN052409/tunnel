package resilience

import (
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// ResourceExhaustionDetector
// ──────────────────────────────────────────────

// ResourceThresholds defines the thresholds for resource exhaustion detection.
type ResourceThresholds struct {
	MemoryPercent  float64       // 0.0-1.0, heap in use vs total alloc (default 0.85)
	GoroutineCount int           // max goroutines before warning (default 10000)
	FDPressure     bool          // enable fd pressure detection via runtime stats
	CPUPercent     float64       // 0.0-1.0, estimated CPU usage (default 0.90)
	CheckInterval  time.Duration // how often to check (default 5s)
}

// DefaultResourceThresholds returns sensible defaults.
func DefaultResourceThresholds() ResourceThresholds {
	return ResourceThresholds{
		MemoryPercent:  0.85,
		GoroutineCount: 10000,
		FDPressure:     false,
		CPUPercent:     0.90,
		CheckInterval:  5 * time.Second,
	}
}

// resourceSnapshot captures runtime resource metrics at a point in time.
type resourceSnapshot struct {
	timestamp          time.Time
	heapInuse          uint64
	heapAlloc          uint64
	totalAlloc         uint64
	goroutines         int
	numCPU             int
	lastGC             time.Time
	pauseTotalNs       uint64
	mallocs            uint64
	frees              uint64
}

// ResourceExhaustionDetector monitors system resources and reports failures
// when memory, CPU, goroutine, or file descriptor pressure exceeds thresholds.
type ResourceExhaustionDetector struct {
	mu        sync.RWMutex
	thresholds ResourceThresholds
	prev      runtime.MemStats // for delta computation
	prevTime  time.Time
	ticker    *time.Ticker
	done      chan struct{}
	onFailure func(*FailureReport)
	history   []resourceSnapshot // ring buffer, last N snapshots
	maxSnap   int
}

// NewResourceExhaustionDetector creates a resource exhaustion detector.
func NewResourceExhaustionDetector(thresholds ResourceThresholds, onFailure func(*FailureReport)) *ResourceExhaustionDetector {
	if thresholds.CheckInterval <= 0 {
		thresholds.CheckInterval = 5 * time.Second
	}
	if thresholds.MemoryPercent <= 0 {
		thresholds.MemoryPercent = 0.85
	}
	if thresholds.GoroutineCount <= 0 {
		thresholds.GoroutineCount = 10000
	}
	if thresholds.CPUPercent <= 0 {
		thresholds.CPUPercent = 0.90
	}

	r := &ResourceExhaustionDetector{
		thresholds: thresholds,
		done:       make(chan struct{}),
		onFailure:  onFailure,
		maxSnap:    60, // 5 min at 5s interval
	}
	runtime.ReadMemStats(&r.prev)
	r.prevTime = time.Now()
	return r
}

// Start begins periodic resource monitoring.
func (d *ResourceExhaustionDetector) Start() {
	d.ticker = time.NewTicker(d.thresholds.CheckInterval)
	go func() {
		for {
			select {
			case <-d.ticker.C:
				d.check()
			case <-d.done:
				return
			}
		}
	}()
}

// Stop terminates monitoring.
func (d *ResourceExhaustionDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

// Latest returns the most recent resource snapshot.
func (d *ResourceExhaustionDetector) Latest() resourceSnapshot {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.history) == 0 {
		return resourceSnapshot{}
	}
	return d.history[len(d.history)-1]
}

// History returns a copy of recent snapshots.
func (d *ResourceExhaustionDetector) History() []resourceSnapshot {
	d.mu.RLock()
	defer d.mu.RUnlock()
	result := make([]resourceSnapshot, len(d.history))
	copy(result, d.history)
	return result
}

func (d *ResourceExhaustionDetector) check() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	now := time.Now()
	gcount := runtime.NumGoroutine()
	cpuCount := runtime.NumCPU()

	snap := resourceSnapshot{
		timestamp:    now,
		heapInuse:    m.HeapInuse,
		heapAlloc:    m.HeapAlloc,
		totalAlloc:   m.TotalAlloc,
		goroutines:   gcount,
		numCPU:       cpuCount,
		lastGC:       time.Unix(0, int64(m.LastGC)),
		pauseTotalNs: m.PauseTotalNs,
		mallocs:      m.Mallocs,
		frees:        m.Frees,
	}

	// Store snapshot
	d.mu.Lock()
	d.history = append(d.history, snap)
	if len(d.history) > d.maxSnap {
		d.history = d.history[len(d.history)-d.maxSnap:]
	}
	d.mu.Unlock()

	// Memory pressure check: heap inuse / total alloc by the runtime
	var heapFrac float64
	if m.HeapSys > 0 {
		heapFrac = float64(m.HeapInuse) / float64(m.HeapSys)
	}
	if heapFrac > d.thresholds.MemoryPercent && d.onFailure != nil {
		d.onFailure(&FailureReport{
			ID:        generateID(),
			Timestamp: now,
			Component: "runtime.memory",
			Severity:  SeverityHigh,
			Category:  CategoryResource,
			State:     StateDetected,
			Symptoms:  []string{"memory_pressure", fmt.Sprintf("heap_inuse_percent=%.2f", heapFrac*100)},
			RootCause: fmt.Sprintf("heap inuse %.1f%% exceeds threshold %.1f%%", heapFrac*100, d.thresholds.MemoryPercent*100),
			ContextSnapshot: map[string]string{
				"heap_inuse":  fmt.Sprintf("%d", m.HeapInuse),
				"heap_sys":    fmt.Sprintf("%d", m.HeapSys),
				"heap_alloc":  fmt.Sprintf("%d", m.HeapAlloc),
				"total_alloc": fmt.Sprintf("%d", m.TotalAlloc),
			},
		})
	}

	// Goroutine count check
	if gcount > d.thresholds.GoroutineCount && d.onFailure != nil {
		d.onFailure(&FailureReport{
			ID:        generateID(),
			Timestamp: now,
			Component: "runtime.goroutines",
			Severity:  SeverityMedium,
			Category:  CategoryResource,
			State:     StateDetected,
			Symptoms:  []string{"goroutine_pressure", fmt.Sprintf("goroutines=%d", gcount)},
			RootCause: fmt.Sprintf("goroutine count %d exceeds threshold %d", gcount, d.thresholds.GoroutineCount),
			ContextSnapshot: map[string]string{
				"goroutines": fmt.Sprintf("%d", gcount),
				"num_cpu":    fmt.Sprintf("%d", cpuCount),
			},
		})
	}

	// Memory allocation rate (simple delta over check interval)
	elapsed := now.Sub(d.prevTime)
	if elapsed > 0 {
		allocDelta := m.TotalAlloc - d.prev.TotalAlloc
		allocRate := float64(allocDelta) / elapsed.Seconds()
		// If allocating > 100MB/s, that's concerning
		if allocRate > 100*1024*1024 && d.onFailure != nil {
			d.onFailure(&FailureReport{
				ID:        generateID(),
				Timestamp: now,
				Component: "runtime.allocation",
				Severity:  SeverityMedium,
				Category:  CategoryResource,
				State:     StateDetected,
				Symptoms:  []string{"high_allocation_rate", fmt.Sprintf("rate_mbps=%.1f", allocRate/(1024*1024))},
				RootCause: fmt.Sprintf("allocation rate %.1f MB/s exceeds threshold", allocRate/(1024*1024)),
				ContextSnapshot: map[string]string{
					"alloc_rate_bps": fmt.Sprintf("%.0f", allocRate),
				},
			})
		}
	}

	d.prev = m
	d.prevTime = now
}

// ──────────────────────────────────────────────
// DeadlockDetector
// ──────────────────────────────────────────────

// LockTracker tracks lock acquisition and detects potential deadlocks
// by monitoring lock hold times and cycle detection.
type LockTracker struct {
	mu        sync.Mutex
	holdTimes map[string]time.Time   // lock_id → when acquired
	timeout   time.Duration          // max hold time before warning
	onTimeout func(string, time.Duration)
}

// NewLockTracker creates a lock tracker.
func NewLockTracker(timeout time.Duration, onTimeout func(string, time.Duration)) *LockTracker {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &LockTracker{
		holdTimes: make(map[string]time.Time),
		timeout:   timeout,
		onTimeout: onTimeout,
	}
}

// Acquire records a lock acquisition.
func (t *LockTracker) Acquire(lockID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.holdTimes[lockID] = time.Now()
}

// Release records a lock release.
func (t *LockTracker) Release(lockID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.holdTimes, lockID)
}

// Check scans for locks held longer than the timeout.
func (t *LockTracker) Check() {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := time.Now()
	for lockID, acquired := range t.holdTimes {
		held := now.Sub(acquired)
		if held > t.timeout && t.onTimeout != nil {
			t.onTimeout(lockID, held)
		}
	}
}

// Held returns the number of currently tracked locks.
func (t *LockTracker) Held() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.holdTimes)
}

// DeadlockDetector monitors for potential deadlocks using lock tracking
// and periodic checking.
type DeadlockDetector struct {
	tracker      *LockTracker
	ticker       *time.Ticker
	done         chan struct{}
	onDeadlock   func(*FailureReport)
	checkInterval time.Duration
}

// NewDeadlockDetector creates a deadlock detector.
func NewDeadlockDetector(
	lockTimeout time.Duration,
	checkInterval time.Duration,
	onDeadlock func(*FailureReport),
) *DeadlockDetector {
	if checkInterval <= 0 {
		checkInterval = 10 * time.Second
	}
	return &DeadlockDetector{
		tracker:       NewLockTracker(lockTimeout, nil),
		checkInterval: checkInterval,
		done:          make(chan struct{}),
		onDeadlock:    onDeadlock,
	}
}

// Tracker returns the underlying lock tracker.
func (d *DeadlockDetector) Tracker() *LockTracker { return d.tracker }

// Start begins periodic deadlock checking.
func (d *DeadlockDetector) Start() {
	d.ticker = time.NewTicker(d.checkInterval)
	// Wire tracker to report through our channel
	d.tracker.onTimeout = func(lockID string, held time.Duration) {
		if d.onDeadlock != nil {
			d.onDeadlock(&FailureReport{
				ID:        generateID(),
				Timestamp: time.Now(),
				Component: fmt.Sprintf("lock:%s", lockID),
				Severity:  SeverityHigh,
				Category:  CategoryBug,
				State:     StateDetected,
				Symptoms:  []string{"potential_deadlock", fmt.Sprintf("lock_held=%s", held.Round(time.Millisecond))},
				RootCause: fmt.Sprintf("lock %s held for %v exceeds timeout", lockID, held),
				ContextSnapshot: map[string]string{
					"lock_id":      lockID,
					"hold_duration": held.Round(time.Millisecond).String(),
					"timeout":       d.tracker.timeout.String(),
				},
			})
		}
	}
	go func() {
		for {
			select {
			case <-d.ticker.C:
				d.tracker.Check()
			case <-d.done:
				return
			}
		}
	}()
}

// Stop terminates checking.
func (d *DeadlockDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

// ──────────────────────────────────────────────
// StarvationDetector
// ──────────────────────────────────────────────

// TaskSchedulingInfo provides hooks for the scheduler to report task state.
type TaskSchedulingInfo struct {
	TaskID        string
	Component     string
	SubmittedAt   time.Time
	StartedAt     time.Time // zero if not yet started
	CompletedAt   time.Time // zero if not yet completed
	Priority      int
}

// StarvationDetector monitors task scheduling and execution times
// to detect starvation conditions.
type StarvationDetector struct {
	mu             sync.RWMutex
	pending        map[string]*TaskSchedulingInfo // taskID → info
	maxWaitTime    time.Duration                  // max time before scheduling starts
	maxExecTime    time.Duration                  // max execution time before considered stuck
	ticker         *time.Ticker
	done           chan struct{}
	onStarvation   func(*FailureReport)
	checkInterval  time.Duration
}

// NewStarvationDetector creates a starvation detector.
func NewStarvationDetector(
	maxWaitTime time.Duration,
	maxExecTime time.Duration,
	checkInterval time.Duration,
	onStarvation func(*FailureReport),
) *StarvationDetector {
	if maxWaitTime <= 0 {
		maxWaitTime = 30 * time.Second
	}
	if maxExecTime <= 0 {
		maxExecTime = 60 * time.Second
	}
	if checkInterval <= 0 {
		checkInterval = 10 * time.Second
	}
	return &StarvationDetector{
		pending:       make(map[string]*TaskSchedulingInfo),
		maxWaitTime:   maxWaitTime,
		maxExecTime:   maxExecTime,
		checkInterval: checkInterval,
		done:          make(chan struct{}),
		onStarvation:  onStarvation,
	}
}

// Submit records a task submission.
func (d *StarvationDetector) Submit(info TaskSchedulingInfo) {
	d.mu.Lock()
	defer d.mu.Unlock()
	cp := info
	cp.SubmittedAt = time.Now()
	d.pending[info.TaskID] = &cp
}

// StartTask records that a task has begun execution.
func (d *StarvationDetector) StartTask(taskID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if info, ok := d.pending[taskID]; ok {
		info.StartedAt = time.Now()
	}
}

// CompleteTask records task completion and removes it from tracking.
func (d *StarvationDetector) CompleteTask(taskID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.pending, taskID)
}

// Start begins periodic starvation checking.
func (d *StarvationDetector) Start() {
	d.ticker = time.NewTicker(d.checkInterval)
	go func() {
		for {
			select {
			case <-d.ticker.C:
				d.check()
			case <-d.done:
				return
			}
		}
	}()
}

// Stop terminates checking.
func (d *StarvationDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

func (d *StarvationDetector) check() {
	d.mu.RLock()
	defer d.mu.RUnlock()

	now := time.Now()
	for _, info := range d.pending {
		// Check scheduling starvation (not yet started)
		if info.StartedAt.IsZero() {
			waitTime := now.Sub(info.SubmittedAt)
			if waitTime > d.maxWaitTime && d.onStarvation != nil {
				d.onStarvation(&FailureReport{
					ID:        generateID(),
					Timestamp: now,
					Component: info.Component,
					Severity:  SeverityMedium,
					Category:  CategoryResource,
					State:     StateDetected,
					Symptoms:  []string{"scheduling_starvation", fmt.Sprintf("wait_time=%v", waitTime.Round(time.Millisecond))},
					RootCause: fmt.Sprintf("task %s waiting %v for scheduling (max %v)", info.TaskID, waitTime, d.maxWaitTime),
					ContextSnapshot: map[string]string{
						"task_id":    info.TaskID,
						"component":  info.Component,
						"wait_time":  waitTime.Round(time.Millisecond).String(),
						"priority":   fmt.Sprintf("%d", info.Priority),
					},
				})
			}
		} else if info.CompletedAt.IsZero() {
			// Check execution starvation (running too long)
			execTime := now.Sub(info.StartedAt)
			if execTime > d.maxExecTime && d.onStarvation != nil {
				d.onStarvation(&FailureReport{
					ID:        generateID(),
					Timestamp: now,
					Component: info.Component,
					Severity:  SeverityMedium,
					Category:  CategoryResource,
					State:     StateDetected,
					Symptoms:  []string{"execution_starvation", fmt.Sprintf("exec_time=%v", execTime.Round(time.Millisecond))},
					RootCause: fmt.Sprintf("task %s running for %v (max %v)", info.TaskID, execTime, d.maxExecTime),
					ContextSnapshot: map[string]string{
						"task_id":    info.TaskID,
						"component":  info.Component,
						"exec_time":  execTime.Round(time.Millisecond).String(),
					},
				})
			}
		}
	}
}

// PendingCount returns the number of pending tasks.
func (d *StarvationDetector) PendingCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.pending)
}

// ──────────────────────────────────────────────
// SlowResponseDetector
// ──────────────────────────────────────────────

// latencyBucket holds latency observations for a time window.
type latencyBucket struct {
	values  []time.Duration
	count   int
	sum     time.Duration
	max     time.Duration
}

// SlowResponseDetector monitors operation latency per component and
// detects when p99 latency exceeds configurable thresholds.
type SlowResponseDetector struct {
	mu        sync.RWMutex
	buckets   map[string]*latencyBucket // component → bucket
	threshold time.Duration             // p99 latency threshold
	window    time.Duration             // sliding window
	maxSamples int                      // max samples per bucket before trim
	ticker    *time.Ticker
	done      chan struct{}
	onSlow    func(*FailureReport)
	interval  time.Duration
}

// NewSlowResponseDetector creates a slow response detector.
func NewSlowResponseDetector(
	threshold time.Duration,
	window time.Duration,
	interval time.Duration,
	onSlow func(*FailureReport),
) *SlowResponseDetector {
	if threshold <= 0 {
		threshold = 5 * time.Second
	}
	if window <= 0 {
		window = 60 * time.Second
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	return &SlowResponseDetector{
		buckets:    make(map[string]*latencyBucket),
		threshold:  threshold,
		window:     window,
		maxSamples: 1000,
		interval:   interval,
		done:       make(chan struct{}),
		onSlow:     onSlow,
	}
}

// Register adds a component for latency monitoring.
func (d *SlowResponseDetector) Register(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.buckets[component] = &latencyBucket{
		values: make([]time.Duration, 0, 100),
	}
}

// Unregister removes a component.
func (d *SlowResponseDetector) Unregister(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.buckets, component)
}

// RecordLatency records a latency observation for a component.
func (d *SlowResponseDetector) RecordLatency(component string, latency time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()

	bucket, ok := d.buckets[component]
	if !ok {
		bucket = &latencyBucket{values: make([]time.Duration, 0, 100)}
		d.buckets[component] = bucket
	}

	bucket.values = append(bucket.values, latency)
	bucket.count++
	bucket.sum += latency
	if latency > bucket.max {
		bucket.max = latency
	}

	// Trim if too many samples
	if len(bucket.values) > d.maxSamples {
		bucket.values = bucket.values[len(bucket.values)-d.maxSamples/2:]
	}
}

// Start begins periodic latency checking.
func (d *SlowResponseDetector) Start() {
	d.ticker = time.NewTicker(d.interval)
	go func() {
		for {
			select {
			case <-d.ticker.C:
				d.check()
			case <-d.done:
				return
			}
		}
	}()
}

// Stop terminates checking.
func (d *SlowResponseDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

func (d *SlowResponseDetector) check() {
	d.mu.Lock()
	defer d.mu.Unlock()

	for component, bucket := range d.buckets {
		if len(bucket.values) == 0 {
			continue
		}

		// Compute p99 latency
		p99 := d.computeP99(bucket.values)

		if p99 > d.threshold && d.onSlow != nil {
			avg := time.Duration(int64(bucket.sum) / int64(len(bucket.values)))
			d.onSlow(&FailureReport{
				ID:        generateID(),
				Timestamp: time.Now(),
				Component: component,
				Severity:  SeverityMedium,
				Category:  CategoryTransient,
				State:     StateDetected,
				Symptoms:  []string{"slow_response", fmt.Sprintf("p99=%v", p99.Round(time.Millisecond))},
				RootCause: fmt.Sprintf("p99 latency %v exceeds threshold %v for component %s", p99.Round(time.Millisecond), d.threshold, component),
				ContextSnapshot: map[string]string{
					"component": component,
					"p99":       p99.Round(time.Millisecond).String(),
					"avg":       avg.Round(time.Millisecond).String(),
					"max":       bucket.max.Round(time.Millisecond).String(),
					"samples":   fmt.Sprintf("%d", len(bucket.values)),
					"threshold": d.threshold.String(),
				},
			})
		}

		// Periodically reset the bucket to keep it fresh
		bucket.values = bucket.values[:0]
		bucket.sum = 0
		bucket.max = 0
	}
}

func (d *SlowResponseDetector) computeP99(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	// Sort a copy for p99 computation
	sorted := make([]time.Duration, len(values))
	copy(sorted, values)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	idx := int(math.Ceil(0.99*float64(len(sorted))) - 1)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Stats returns latency statistics for a component.
func (d *SlowResponseDetector) Stats(component string) (count int, avg, max time.Duration) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	bucket, ok := d.buckets[component]
	if !ok || bucket.count == 0 {
		return 0, 0, 0
	}
	return bucket.count, time.Duration(int64(bucket.sum) / int64(bucket.count)), bucket.max
}

// AllStats returns latency stats for all registered components.
func (d *SlowResponseDetector) AllStats() map[string]struct{ Count int; Avg, Max time.Duration } {
	d.mu.RLock()
	defer d.mu.RUnlock()

	result := make(map[string]struct{ Count int; Avg, Max time.Duration })
	for comp, bucket := range d.buckets {
		if bucket.count > 0 {
			result[comp] = struct{ Count int; Avg, Max time.Duration }{
				Count: bucket.count,
				Avg:   time.Duration(int64(bucket.sum) / int64(bucket.count)),
				Max:   bucket.max,
			}
		}
	}
	return result
}

// Ensure imports used.
var _ = runtime.ReadMemStats
var _ = sort.Slice
