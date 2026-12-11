package observability

import (
	"math"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Performance Data Types
// ──────────────────────────────────────────────

// PerformanceSnapshot captures runtime performance at a point in time.
type PerformanceSnapshot struct {
	Time            time.Time `json:"time"`
	CPU             float64   `json:"cpu_fraction"` // meaningful only when CPUStatus reports a measurement
	CPUStatus       string    `json:"cpu_status"`
	CPUSource       string    `json:"cpu_source"`
	AllocBytes      uint64    `json:"alloc_bytes"`
	TotalAllocBytes uint64    `json:"total_alloc_bytes"`
	SysBytes        uint64    `json:"sys_bytes"`
	HeapObjects     uint64    `json:"heap_objects"`
	Goroutines      int       `json:"goroutines"`
	NumGC           uint32    `json:"num_gc"`
	PauseTotalNs    uint64    `json:"pause_total_ns"`
	LastPauseNs     uint64    `json:"last_pause_ns"`
	Throughput      float64   `json:"throughput"` // events/second since last sample
	LatencyP50      float64   `json:"latency_p50_ms"`
	LatencyP90      float64   `json:"latency_p90_ms"`
	LatencyP99      float64   `json:"latency_p99_ms"`
	AllocCount      int64     `json:"alloc_count"`
	AllocSize       int64     `json:"alloc_size_bytes"`
	ContextSwitches int64     `json:"context_switches,omitempty"`
	QueueLength     int64     `json:"queue_length,omitempty"`
}

// LatencyBucket is a cumulative count of retained interval observations. UpperBound
// is a millisecond boundary, or "+Inf" for the total retained count.
type LatencyBucket struct {
	UpperBound string `json:"le_ms"`
	Count      uint64 `json:"count"`
}

// PerformanceSample is a single measurement point for the recorder. Runtime
// memory gauges come from runtime.ReadMemStats; event counts come only from the
// Record methods, not inferred application traffic. CPU is not measured.
type PerformanceSample struct {
	Timestamp    time.Time `json:"timestamp"`
	AllocBytes   uint64    `json:"alloc_bytes"`
	TotalAlloc   uint64    `json:"total_alloc"`
	SysBytes     uint64    `json:"sys_bytes"`
	NumGoroutine int       `json:"num_goroutine"`
	NumGC        uint32    `json:"num_gc"`
	PauseNs      uint64    `json:"pause_ns"`
	AllocOps     int64     `json:"alloc_ops"`
	FreeOps      int64     `json:"free_ops"`
	MetricValue  float64   `json:"metric_value,omitempty"` // runtime allocation bytes/second

	IntervalStart      time.Time       `json:"interval_start"`
	IntervalSeconds    float64         `json:"interval_seconds"`
	MemorySource       string          `json:"memory_source"`
	CPUStatus          string          `json:"cpu_status"`
	CPUSource          string          `json:"cpu_source"`
	RecordedAllocBytes uint64          `json:"recorded_alloc_bytes"`
	ThroughputEvents   int64           `json:"throughput_events"` // lower bound when throughput_status is saturated_lower_bound
	Throughput         float64         `json:"throughput"`        // caller-observed events/second
	ThroughputSource   string          `json:"throughput_source"`
	ThroughputStatus   string          `json:"throughput_status"`
	LatencyP50         float64         `json:"latency_p50_ms"`
	LatencyP90         float64         `json:"latency_p90_ms"`
	LatencyP99         float64         `json:"latency_p99_ms"`
	LatencyCount       uint64          `json:"latency_count"`   // retained, valid observations
	LatencyDropped     uint64          `json:"latency_dropped"` // valid observations overwritten by the bound
	LatencyInvalid     uint64          `json:"latency_invalid"` // negative, NaN or infinite inputs
	LatencySource      string          `json:"latency_source"`
	LatencyStatus      string          `json:"latency_status"`
	LatencyMethod      string          `json:"latency_method"`
	LatencyHistogram   []LatencyBucket `json:"latency_histogram"`
}

// ──────────────────────────────────────────────
// Rolling Window
// ──────────────────────────────────────────────

// RollingWindow maintains a ring buffer of performance samples with
// configurable duration and granularity.
type RollingWindow struct {
	mu         sync.RWMutex
	samples    []PerformanceSample
	maxSamples int
	windowSize time.Duration
	nextIdx    int
	count      int
}

// NewRollingWindow creates a rolling performance window.
// maxSamples controls how many samples are kept in memory.
// windowSize controls the total time window covered.
func NewRollingWindow(maxSamples int, windowSize time.Duration) *RollingWindow {
	if maxSamples <= 0 {
		maxSamples = 1000
	}
	if windowSize <= 0 {
		windowSize = 5 * time.Minute
	}
	return &RollingWindow{
		samples:    make([]PerformanceSample, maxSamples),
		maxSamples: maxSamples,
		windowSize: windowSize,
	}
}

// Record adds a sample to the window, taking ownership of a private copy.
func (rw *RollingWindow) Record(s PerformanceSample) {
	rw.mu.Lock()
	rw.samples[rw.nextIdx] = clonePerformanceSample(s)
	rw.nextIdx = (rw.nextIdx + 1) % rw.maxSamples
	if rw.count < rw.maxSamples {
		rw.count++
	}
	rw.mu.Unlock()
}

func clonePerformanceSample(s PerformanceSample) PerformanceSample {
	if s.LatencyHistogram != nil {
		s.LatencyHistogram = append([]LatencyBucket{}, s.LatencyHistogram...)
	}
	return s
}

func (rw *RollingWindow) contains(s PerformanceSample, now time.Time) bool {
	return !s.Timestamp.IsZero() && !s.Timestamp.After(now) &&
		!s.Timestamp.Before(now.Add(-rw.windowSize))
}

// Query returns private copies in newest-recorded order. Both query endpoints
// and the retention cutoff are inclusive. Expired and future samples are omitted.
func (rw *RollingWindow) Query(since, until time.Time, limit int) []PerformanceSample {
	return rw.queryAt(time.Now(), since, until, limit)
}

func (rw *RollingWindow) queryAt(now, since, until time.Time, limit int) []PerformanceSample {
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	if limit <= 0 || limit > rw.maxSamples {
		limit = rw.maxSamples
	}
	result := make([]PerformanceSample, 0, limit)
	for i := 0; i < rw.count && len(result) < limit; i++ {
		idx := (rw.nextIdx - 1 - i + rw.maxSamples) % rw.maxSamples
		s := rw.samples[idx]
		if !rw.contains(s, now) || (!since.IsZero() && s.Timestamp.Before(since)) ||
			(!until.IsZero() && s.Timestamp.After(until)) {
			continue
		}
		result = append(result, clonePerformanceSample(s))
	}
	return result
}

// Latest returns a private copy of the newest-recorded unexpired sample, if any.
func (rw *RollingWindow) Latest() (PerformanceSample, bool) {
	return rw.latestAt(time.Now())
}

func (rw *RollingWindow) latestAt(now time.Time) (PerformanceSample, bool) {
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	for i := 0; i < rw.count; i++ {
		idx := (rw.nextIdx - 1 - i + rw.maxSamples) % rw.maxSamples
		if s := rw.samples[idx]; rw.contains(s, now) {
			return clonePerformanceSample(s), true
		}
	}
	return PerformanceSample{}, false
}

// Stats returns the samples with minimum/maximum AllocBytes, and the mean of
// AllocBytes and NumGoroutine only. Other average measurements are unset; rates
// and latency percentiles are not averaged. All returned histograms are private.
func (rw *RollingWindow) Stats() (min, max, avg PerformanceSample, count int) {
	return rw.statsAt(time.Now())
}

func (rw *RollingWindow) statsAt(now time.Time) (min, max, avg PerformanceSample, count int) {
	samples := rw.queryAt(now, time.Time{}, time.Time{}, 0)
	count = len(samples)
	if count == 0 {
		return
	}
	min, max = samples[0], samples[0]
	var allocRemainder uint64
	var goroutineRemainder int
	for _, s := range samples {
		if s.AllocBytes < min.AllocBytes {
			min = s
		}
		if s.AllocBytes > max.AllocBytes {
			max = s
		}
		// Divide before summing to avoid overflowing the allocation mean.
		avg.AllocBytes += s.AllocBytes / uint64(count)
		allocRemainder += s.AllocBytes % uint64(count)
		avg.NumGoroutine += s.NumGoroutine / count
		goroutineRemainder += s.NumGoroutine % count
	}
	avg.AllocBytes += allocRemainder / uint64(count)
	avg.NumGoroutine += goroutineRemainder / count
	avg.Timestamp = now
	avg.MemorySource = "window_mean_alloc_bytes_and_goroutines"
	avg.CPUStatus, avg.CPUSource = "unknown", "not_measured"
	avg.ThroughputStatus, avg.LatencyStatus = "not_aggregated", "not_aggregated"
	min, max = clonePerformanceSample(min), clonePerformanceSample(max)
	return
}

// ──────────────────────────────────────────────
// Performance Recorder
// ──────────────────────────────────────────────

// PerformanceRecorder periodically samples runtime performance and
// stores the results in a rolling window for querying. It uses atomic
// accumulators for hot-path counters and flushes them on ticker intervals.
type PerformanceRecorder struct {
	window   *RollingWindow
	interval time.Duration

	// Stop holds lifecycleMu until its generation has joined. The worker uses
	// captured channels and never acquires lifecycleMu, so restart cannot overlap.
	lifecycleMu sync.Mutex
	running     atomic.Bool
	stopCh      chan struct{}
	doneCh      chan struct{}

	// Counters drain independently via Swap: a concurrent event belongs to this
	// interval or the next, never neither. Multi-counter events are not one
	// transactional snapshot (allocation bytes and operations can straddle it).
	totalAlloc      atomic.Uint64
	allocOps        atomic.Int64
	freeOps         atomic.Int64
	sampleCount     atomic.Int64
	throughputCount atomic.Int64

	sampleMu sync.Mutex
	lastMem  memSnapshot
	lastTime time.Time

	// The most recent valid latency observations in the current interval.
	// Quantiles and the fixed-size histogram describe this retained set, with
	// overwritten and invalid observations reported separately.
	mu                sync.Mutex
	latencyValues     []float64
	latencyNext       int
	latencyDropped    uint64
	latencyInvalid    uint64
	maxLatencySamples int
}

// NewPerformanceRecorder creates a performance recorder. The first interval
// begins at construction; later intervals begin at the preceding sample. Record
// calls while stopped remain pending, so a restart's interval includes downtime.
func NewPerformanceRecorder(interval time.Duration, windowSize time.Duration, maxSamples int) *PerformanceRecorder {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	if maxSamples <= 0 {
		maxSamples = 1000
	}
	if windowSize <= 0 {
		windowSize = 5 * time.Minute
	}
	mem := collectMemStats()
	return &PerformanceRecorder{
		window:            NewRollingWindow(maxSamples, windowSize),
		interval:          interval,
		lastMem:           mem,
		lastTime:          time.Now(),
		maxLatencySamples: 10000,
	}
}

// Start begins one sampler generation. Concurrent/repeated starts are no-ops
// while that generation is running. A start racing with Stop waits for its join.
func (pr *PerformanceRecorder) Start() {
	pr.lifecycleMu.Lock()
	defer pr.lifecycleMu.Unlock()
	if pr.running.Load() {
		return
	}
	pr.stopCh, pr.doneCh = make(chan struct{}), make(chan struct{})
	pr.running.Store(true)
	go pr.run(pr.stopCh, pr.doneCh)
}

// Stop requests a final sample and joins the active sampler. Repeated stops are
// safe. Another concurrent Start may begin a new generation after this join.
func (pr *PerformanceRecorder) Stop() {
	pr.lifecycleMu.Lock()
	defer pr.lifecycleMu.Unlock()
	if !pr.running.Load() {
		return
	}
	close(pr.stopCh)
	<-pr.doneCh
	pr.running.Store(false)
}

// RecordAllocation records caller-reported allocation bytes and one operation.
func (pr *PerformanceRecorder) RecordAllocation(bytes uint64) {
	pr.totalAlloc.Add(bytes)
	pr.allocOps.Add(1)
}

// RecordFree records a caller-reported free event.
func (pr *PerformanceRecorder) RecordFree() {
	pr.freeOps.Add(1)
}

// RecordThroughput records one caller-observed event.
func (pr *PerformanceRecorder) RecordThroughput() {
	pr.RecordThroughputCount(1)
}

// RecordThroughputCount records n caller-observed events. Zero and negative
// counts are ignored. If an interval exceeds MaxInt64 events, its published count
// and rate saturate to a lower bound with status saturated_lower_bound; the exact
// count is unavailable. A polled completion delta records event observations at
// the call time, not per-event timestamps, latency, or inferred network I/O.
func (pr *PerformanceRecorder) RecordThroughputCount(n int64) {
	if n <= 0 {
		return
	}
	const maxCount int64 = 1<<63 - 1
	for {
		current := pr.throughputCount.Load()
		if current < 0 {
			return // This interval is already saturated.
		}
		// A negative sentinel atomically binds saturation to the count drained by
		// Swap. A separate overflow flag could race with the interval boundary.
		next := int64(-1)
		if n <= maxCount-current {
			next = current + n
		}
		if pr.throughputCount.CompareAndSwap(current, next) {
			return
		}
	}
}

// RecordLatency records milliseconds. Negative and non-finite inputs are
// excluded and counted. At most 10000 recent observations are retained per
// interval; older observations are overwritten and reported as dropped.
func (pr *PerformanceRecorder) RecordLatency(ms float64) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if ms < 0 || math.IsNaN(ms) || math.IsInf(ms, 0) {
		pr.latencyInvalid++
		return
	}
	if pr.maxLatencySamples <= 0 {
		pr.latencyDropped++
		return
	}
	if len(pr.latencyValues) < pr.maxLatencySamples {
		pr.latencyValues = append(pr.latencyValues, ms)
		return
	}
	pr.latencyValues[pr.latencyNext] = ms
	pr.latencyNext = (pr.latencyNext + 1) % pr.maxLatencySamples
	pr.latencyDropped++
}

func (pr *PerformanceRecorder) run(stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)
	ticker := time.NewTicker(pr.interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			pr.sample()
			return
		default:
		}
		select {
		case <-ticker.C:
			pr.sample()
		case <-stopCh:
			pr.sample()
			return
		}
	}
}

func (pr *PerformanceRecorder) sample() {
	mem := collectMemStats()
	pr.sampleAt(time.Now(), mem, runtimeNumGoroutine())
}

// sampleAt separates interval arithmetic from clocks/runtime reads for tests.
// Nonpositive intervals leave all pending counters and observations untouched.
func (pr *PerformanceRecorder) sampleAt(now time.Time, currentMem memSnapshot, goroutines int) bool {
	pr.sampleMu.Lock()
	defer pr.sampleMu.Unlock()
	elapsed := now.Sub(pr.lastTime).Seconds()
	if elapsed <= 0 {
		return false
	}
	throughputEvents := pr.throughputCount.Swap(0)
	throughputSaturated := throughputEvents < 0
	if throughputSaturated {
		throughputEvents = 1<<63 - 1
	}
	allocOps, freeOps := pr.allocOps.Swap(0), pr.freeOps.Swap(0)
	allocBytes := pr.totalAlloc.Swap(0)
	values, dropped, invalid := pr.latencySnapshot(true)
	sort.Float64s(values)
	p50, p90, p99 := recorderPercentiles(values)
	sample := PerformanceSample{
		Timestamp: now, IntervalStart: pr.lastTime, IntervalSeconds: elapsed,
		AllocBytes: currentMem.Alloc, TotalAlloc: currentMem.TotalAlloc, SysBytes: currentMem.Sys,
		NumGoroutine: goroutines, NumGC: currentMem.NumGC - pr.lastMem.NumGC,
		PauseNs:  recorderCounterDelta(currentMem.PauseTotalNs, pr.lastMem.PauseTotalNs),
		AllocOps: allocOps, FreeOps: freeOps, RecordedAllocBytes: allocBytes,
		MetricValue:  float64(recorderCounterDelta(currentMem.TotalAlloc, pr.lastMem.TotalAlloc)) / elapsed,
		MemorySource: "runtime.ReadMemStats", CPUStatus: "unknown", CPUSource: "not_measured",
		ThroughputEvents: throughputEvents, Throughput: float64(throughputEvents) / elapsed,
		ThroughputSource: "recorded_event_observations", ThroughputStatus: "no_events_recorded",
		LatencyP50: p50, LatencyP90: p90, LatencyP99: p99,
		LatencyCount: uint64(len(values)), LatencyDropped: dropped, LatencyInvalid: invalid,
		LatencySource: "RecordLatency", LatencyStatus: "no_observations",
		LatencyMethod: "nearest_rank_retained_interval", LatencyHistogram: recorderHistogram(values),
	}
	if currentMem.NumGC < pr.lastMem.NumGC {
		sample.NumGC = currentMem.NumGC
	}
	if throughputSaturated {
		sample.ThroughputStatus = "saturated_lower_bound"
	} else if throughputEvents > 0 {
		sample.ThroughputStatus = "observed"
	}
	if len(values) > 0 {
		sample.LatencyStatus = "observed"
	}
	pr.window.Record(sample)
	pr.lastMem, pr.lastTime = currentMem, now
	pr.sampleCount.Add(1)
	return true
}

func recorderCounterDelta(current, previous uint64) uint64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (pr *PerformanceRecorder) latencySnapshot(drain bool) (values []float64, dropped, invalid uint64) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	values = append([]float64(nil), pr.latencyValues...)
	dropped, invalid = pr.latencyDropped, pr.latencyInvalid
	if drain {
		pr.latencyValues = pr.latencyValues[:0]
		pr.latencyNext, pr.latencyDropped, pr.latencyInvalid = 0, 0, 0
	}
	return
}

// computeLatencyPercentiles is a non-destructive view of pending observations.
func (pr *PerformanceRecorder) computeLatencyPercentiles() (p50, p90, p99 float64) {
	values, _, _ := pr.latencySnapshot(false)
	sort.Float64s(values)
	return recorderPercentiles(values)
}

// recorderPercentiles uses nearest rank on an owned, sorted observation slice.
func recorderPercentiles(values []float64) (p50, p90, p99 float64) {
	if n := len(values); n > 0 {
		return values[(n*50+99)/100-1], values[(n*90+99)/100-1], values[(n*99+99)/100-1]
	}
	return 0, 0, 0
}

func recorderHistogram(sortedValues []float64) []LatencyBucket {
	// Fixed finite millisecond boundaries, followed by an explicit +Inf bucket.
	bounds := [...]float64{0, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000}
	buckets := make([]LatencyBucket, 0, len(bounds)+1)
	for _, bound := range bounds {
		count := sort.Search(len(sortedValues), func(i int) bool { return sortedValues[i] > bound })
		buckets = append(buckets, LatencyBucket{UpperBound: strconv.FormatFloat(bound, 'g', -1, 64), Count: uint64(count)})
	}
	return append(buckets, LatencyBucket{UpperBound: "+Inf", Count: uint64(len(sortedValues))})
}

// Window returns the underlying rolling window. Its reads return private copies.
func (pr *PerformanceRecorder) Window() *RollingWindow {
	return pr.window
}

// SampleCount returns samples persisted, including final samples from Stop.
func (pr *PerformanceRecorder) SampleCount() int64 {
	return pr.sampleCount.Load()
}

// ──────────────────────────────────────────────
// Internal helpers
// ──────────────────────────────────────────────

type memSnapshot struct {
	Alloc        uint64
	TotalAlloc   uint64
	Sys          uint64
	NumGC        uint32
	PauseTotalNs uint64
}

func collectMemStats() memSnapshot {
	var m runtimeMemStats
	readMemStats(&m)
	return memSnapshot{
		Alloc:        m.Alloc,
		TotalAlloc:   m.TotalAlloc,
		Sys:          m.Sys,
		NumGC:        m.NumGC,
		PauseTotalNs: m.PauseTotalNs,
	}
}

// Abstracted runtime calls for testability.
var runtimeNumGoroutine = func() int { return 0 } // overridden below

type runtimeMemStats struct {
	Alloc        uint64
	TotalAlloc   uint64
	Sys          uint64
	NumGC        uint32
	PauseTotalNs uint64
}

var readMemStats = func(m *runtimeMemStats) {
	// Will be set to runtime.ReadMemStats during init
}

func init() {
	runtimeNumGoroutine = func() int {
		return runtime.NumGoroutine()
	}
	readMemStats = func(m *runtimeMemStats) {
		var rm runtime.MemStats
		runtime.ReadMemStats(&rm)
		m.Alloc = rm.Alloc
		m.TotalAlloc = rm.TotalAlloc
		m.Sys = rm.Sys
		m.NumGC = rm.NumGC
		m.PauseTotalNs = rm.PauseTotalNs
	}
}

// Ensure runtime import is used.
