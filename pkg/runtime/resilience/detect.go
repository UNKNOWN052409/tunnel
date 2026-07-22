package resilience

import (
	"context"
	"crypto/rand"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// TimeoutDetector
// ──────────────────────────────────────────────

// TimeoutDetector tracks operation durations and reports timeouts.
type TimeoutDetector struct {
	mu          sync.RWMutex
	thresholds  map[string]time.Duration // component → timeout threshold
	operations  map[string]int64         // component → current operation count (atomic friendly)
	ticker      *time.Ticker
	done        chan struct{}
	onTimeout   func(*FailureReport)
}

// NewTimeoutDetector creates a timeout detector. onTimeout is called when a timeout is detected.
func NewTimeoutDetector(onTimeout func(*FailureReport)) *TimeoutDetector {
	return &TimeoutDetector{
		thresholds: make(map[string]time.Duration),
		operations: make(map[string]int64),
		done:       make(chan struct{}),
		onTimeout:  onTimeout,
	}
}

// Register adds a component with a timeout threshold.
func (d *TimeoutDetector) Register(component string, threshold time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.thresholds[component] = threshold
}

// Unregister removes a component from monitoring.
func (d *TimeoutDetector) Unregister(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.thresholds, component)
	delete(d.operations, component)
}

// RecordOperationStart increments the operation counter for a component.
func (d *TimeoutDetector) RecordOperationStart(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.operations[component]++
}

// RecordOperationEnd decrements the operation counter for a component.
func (d *TimeoutDetector) RecordOperationEnd(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.operations[component] > 0 {
		d.operations[component]--
	}
}

// Start begins periodic checks for timed-out operations.
func (d *TimeoutDetector) Start(interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	d.ticker = time.NewTicker(interval)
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

// Stop terminates the check loop.
func (d *TimeoutDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

func (d *TimeoutDetector) check() {
	d.mu.RLock()
	defer d.mu.RUnlock()
	for component, count := range d.operations {
		if count == 0 {
			continue
		}
		threshold, ok := d.thresholds[component]
		if !ok {
			continue
		}
		// If operations have been running longer than 2x threshold, report timeout
		if count > 1 && count > int64(threshold.Seconds())*2 {
			report := &FailureReport{
				ID:        generateID(),
				Timestamp: time.Now(),
				Component: component,
				Severity:  SeverityMedium,
				Category:  CategoryTransient,
				State:     StateDetected,
				Symptoms:  []string{"operation_timeout", fmt.Sprintf("pending_operations=%d", count)},
				RootCause: "operation exceeded timeout threshold",
			}
			if d.onTimeout != nil {
				d.onTimeout(report)
			}
		}
	}
}

// ──────────────────────────────────────────────
// ErrorRateDetector
// ──────────────────────────────────────────────

// errorBucket holds error counts for a time window.
type errorBucket struct {
	timestamp time.Time
	successes int64
	failures  int64
}

// ErrorRateDetector tracks error rates using a sliding window of buckets.
type ErrorRateDetector struct {
	mu        sync.RWMutex
	buckets   map[string][]*errorBucket // component → ring buffer of buckets
	window    time.Duration
	threshold float64 // 0.0-1.0, error rate above this triggers detection
	interval  time.Duration // how often a new bucket is added
	maxBuckets int
	ticker    *time.Ticker
	done      chan struct{}
	onFailure func(*FailureReport)
}

// NewErrorRateDetector creates an error rate detector.
func NewErrorRateDetector(window time.Duration, threshold float64, onFailure func(*FailureReport)) *ErrorRateDetector {
	if window <= 0 {
		window = 60 * time.Second
	}
	if threshold <= 0 {
		threshold = 0.1
	}
	interval := 10 * time.Second
	maxBuckets := int(window / interval)
	if maxBuckets < 2 {
		maxBuckets = 2
	}
	return &ErrorRateDetector{
		buckets:    make(map[string][]*errorBucket),
		window:     window,
		threshold:  threshold,
		interval:   interval,
		maxBuckets: maxBuckets,
		done:       make(chan struct{}),
		onFailure:  onFailure,
	}
}

// Register adds a component for error rate monitoring.
func (d *ErrorRateDetector) Register(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.buckets[component] = make([]*errorBucket, 0, d.maxBuckets)
}

// Unregister removes a component.
func (d *ErrorRateDetector) Unregister(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.buckets, component)
}

// RecordSuccess records a successful operation.
func (d *ErrorRateDetector) RecordSuccess(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	buckets, ok := d.buckets[component]
	if !ok {
		return
	}
	if len(buckets) == 0 {
		buckets = append(buckets, &errorBucket{timestamp: time.Now()})
		d.buckets[component] = buckets
	}
	last := buckets[len(buckets)-1]
	last.successes++
}

// RecordFailure records a failed operation.
func (d *ErrorRateDetector) RecordFailure(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	buckets, ok := d.buckets[component]
	if !ok {
		return
	}
	if len(buckets) == 0 {
		buckets = append(buckets, &errorBucket{timestamp: time.Now()})
		d.buckets[component] = buckets
	}
	last := buckets[len(buckets)-1]
	last.failures++
}

// Start begins periodic window advancement and checking.
func (d *ErrorRateDetector) Start() {
	d.ticker = time.NewTicker(d.interval)
	go func() {
		for {
			select {
			case <-d.ticker.C:
				d.advance()
				d.check()
			case <-d.done:
				return
			}
		}
	}()
}

// Stop terminates the check loop.
func (d *ErrorRateDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

func (d *ErrorRateDetector) advance() {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for component, buckets := range d.buckets {
		// Trim old buckets
		cutoff := now.Add(-d.window)
		trimmed := 0
		for _, b := range buckets {
			if b.timestamp.Before(cutoff) {
				trimmed++
			} else {
				break
			}
		}
		if trimmed > 0 {
			d.buckets[component] = buckets[trimmed:]
		}
		// Add new bucket if last one is too old
		if len(d.buckets[component]) == 0 || time.Since(d.buckets[component][len(d.buckets[component])-1].timestamp) >= d.interval {
			d.buckets[component] = append(d.buckets[component], &errorBucket{timestamp: now})
		}
		// Enforce max buckets
		if len(d.buckets[component]) > d.maxBuckets {
			d.buckets[component] = d.buckets[component][len(d.buckets[component])-d.maxBuckets:]
		}
	}
}

func (d *ErrorRateDetector) check() {
	d.mu.RLock()
	defer d.mu.RUnlock()
	for component, buckets := range d.buckets {
		var totalSuccess, totalFailure int64
		for _, b := range buckets {
			totalSuccess += b.successes
			totalFailure += b.failures
		}
		total := totalSuccess + totalFailure
		if total == 0 {
			continue
		}
		rate := float64(totalFailure) / float64(total)
		if rate > d.threshold {
			if d.onFailure != nil {
				d.onFailure(&FailureReport{
					ID:        generateID(),
					Timestamp: time.Now(),
					Component: component,
					Severity:  SeverityHigh,
					Category:  CategoryPermanent,
					State:     StateDetected,
					Symptoms:  []string{"high_error_rate", fmt.Sprintf("rate=%.2f", rate), fmt.Sprintf("failures=%d", totalFailure), fmt.Sprintf("total=%d", total)},
					RootCause: fmt.Sprintf("error rate %.2f exceeds threshold %.2f", rate, d.threshold),
				})
			}
		}
	}
}

// ──────────────────────────────────────────────
// HeartbeatDetector
// ──────────────────────────────────────────────

// HeartbeatDetector monitors component heartbeats and detects missed beats.
type HeartbeatDetector struct {
	mu          sync.RWMutex
	lastBeat    map[string]time.Time
	missCount   map[string]int
	threshold   int // consecutive misses before reporting failure
	ticker      *time.Ticker
	interval    time.Duration
	done        chan struct{}
	onMiss      func(*FailureReport)
}

// NewHeartbeatDetector creates a heartbeat detector.
func NewHeartbeatDetector(interval time.Duration, missThreshold int, onMiss func(*FailureReport)) *HeartbeatDetector {
	if interval <= 0 {
		interval = 1 * time.Second
	}
	if missThreshold <= 0 {
		missThreshold = 3
	}
	return &HeartbeatDetector{
		lastBeat:  make(map[string]time.Time),
		missCount: make(map[string]int),
		threshold: missThreshold,
		interval:  interval,
		done:      make(chan struct{}),
		onMiss:    onMiss,
	}
}

// Register adds a component for heartbeat monitoring.
func (d *HeartbeatDetector) Register(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastBeat[component] = time.Now()
	d.missCount[component] = 0
}

// Unregister removes a component.
func (d *HeartbeatDetector) Unregister(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.lastBeat, component)
	delete(d.missCount, component)
}

// Heartbeat records a heartbeat from a component.
func (d *HeartbeatDetector) Heartbeat(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastBeat[component] = time.Now()
	d.missCount[component] = 0
}

// Start begins periodic checking.
func (d *HeartbeatDetector) Start() {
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
func (d *HeartbeatDetector) Stop() {
	if d.ticker != nil {
		d.ticker.Stop()
	}
	close(d.done)
}

func (d *HeartbeatDetector) check() {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for component, last := range d.lastBeat {
		if now.Sub(last) > d.interval {
			d.missCount[component]++
			if d.missCount[component] >= d.threshold && d.onMiss != nil {
				d.onMiss(&FailureReport{
					ID:        generateID(),
					Timestamp: now,
					Component: component,
					Severity:  SeverityMedium,
					Category:  CategoryTransient,
					State:     StateDetected,
					Symptoms:  []string{"missed_heartbeat", fmt.Sprintf("consecutive_misses=%d", d.missCount[component])},
					RootCause: fmt.Sprintf("component %s missed %d consecutive heartbeats", component, d.missCount[component]),
				})
			}
		}
	}
}

// ──────────────────────────────────────────────
// PanicDetector
// ──────────────────────────────────────────────

// PanicDetector recovers panics and reports them as failures.
type PanicDetector struct {
	onPanic func(*FailureReport)
}

// NewPanicDetector creates a panic detector.
func NewPanicDetector(onPanic func(*FailureReport)) *PanicDetector {
	return &PanicDetector{onPanic: onPanic}
}

// Wrap returns a function that recovers panics from fn and reports them.
func (d *PanicDetector) Wrap(fn func()) func() {
	return func() {
		defer func() {
			if r := recover(); r != nil {
				stack := string(debug.Stack())
				if d.onPanic != nil {
					d.onPanic(&FailureReport{
						ID:        generateID(),
						Timestamp: time.Now(),
						Component: "unknown",
						Severity:  SeverityCritical,
						Category:  CategoryBug,
						State:     StateDetected,
						Symptoms:  []string{"panic", fmt.Sprintf("recovered=%v", r), "stack_trace"},
						RootCause: fmt.Sprintf("panic recovered: %v", r),
						ContextSnapshot: map[string]string{
							"stack": stack,
						},
					})
				}
			}
		}()
		fn()
	}
}

// ──────────────────────────────────────────────
// DetectorRegistry
// ──────────────────────────────────────────────

// DetectorConfig stores configuration for a registered detector.
type DetectorConfig struct {
	Component   string
	Detector    interface{} // one of the detector types
	Description string
}

// DetectorRegistry manages component-specific detectors.
type DetectorRegistry struct {
	detectors sync.Map // component → DetectorConfig
}

// NewDetectorRegistry creates a detector registry.
func NewDetectorRegistry() *DetectorRegistry {
	return &DetectorRegistry{}
}

// Register adds a detector for a component.
func (r *DetectorRegistry) Register(cfg DetectorConfig) {
	r.detectors.Store(cfg.Component, cfg)
}

// Unregister removes a detector.
func (r *DetectorRegistry) Unregister(component string) {
	r.detectors.Delete(component)
}

// Get returns the detector config for a component.
func (r *DetectorRegistry) Get(component string) (DetectorConfig, bool) {
	v, ok := r.detectors.Load(component)
	if !ok {
		return DetectorConfig{}, false
	}
	return v.(DetectorConfig), true
}

// List returns all registered detectors.
func (r *DetectorRegistry) List() []DetectorConfig {
	var result []DetectorConfig
	r.detectors.Range(func(key, value interface{}) bool {
		result = append(result, value.(DetectorConfig))
		return true
	})
	return result
}

// ──────────────────────────────────────────────
// MultiDetector — composite detector
// ──────────────────────────────────────────────

// MultiDetector combines multiple detection strategies into one FailureDetector.
type MultiDetector struct {
	timeout     *TimeoutDetector
	errorRate   *ErrorRateDetector
	heartbeat   *HeartbeatDetector
	panic       *PanicDetector
	resource    *ResourceExhaustionDetector
	deadlock    *DeadlockDetector
	starvation  *StarvationDetector
	slowResp    *SlowResponseDetector
	registry    *DetectorRegistry
	subs        []chan *FailureReport
	subsMu      sync.RWMutex
	cancel      atomic.Value // context.CancelFunc
	running     atomic.Bool
}

// NewMultiDetector creates a composite detector with all strategies.
func NewMultiDetector(cfg Config) *MultiDetector {
	md := &MultiDetector{
		registry: NewDetectorRegistry(),
		subs:     make([]chan *FailureReport, 0),
	}

	md.timeout = NewTimeoutDetector(func(report *FailureReport) {
		md.broadcast(report)
	})
	md.errorRate = NewErrorRateDetector(60*time.Second, 0.1, func(report *FailureReport) {
		md.broadcast(report)
	})
	md.heartbeat = NewHeartbeatDetector(cfg.DetectInterval, 3, func(report *FailureReport) {
		md.broadcast(report)
	})
	md.panic = NewPanicDetector(func(report *FailureReport) {
		md.broadcast(report)
	})
	md.resource = NewResourceExhaustionDetector(DefaultResourceThresholds(), func(report *FailureReport) {
		md.broadcast(report)
	})
	md.deadlock = NewDeadlockDetector(30*time.Second, cfg.DetectInterval, func(report *FailureReport) {
		md.broadcast(report)
	})
	md.starvation = NewStarvationDetector(30*time.Second, 60*time.Second, cfg.DetectInterval, func(report *FailureReport) {
		md.broadcast(report)
	})
	md.slowResp = NewSlowResponseDetector(5*time.Second, 60*time.Second, cfg.DetectInterval, func(report *FailureReport) {
		md.broadcast(report)
	})

	return md
}

func (d *MultiDetector) broadcast(report *FailureReport) {
	d.subsMu.RLock()
	defer d.subsMu.RUnlock()
	for _, sub := range d.subs {
		select {
		case sub <- report:
		default:
			// drop if subscriber is slow
		}
	}
}

// Register adds a component with optional detector config.
func (d *MultiDetector) Register(component string, config interface{}) error {
	d.timeout.Register(component, 5*time.Second)
	d.heartbeat.Register(component)
	d.errorRate.Register(component)
	d.registry.Register(DetectorConfig{
		Component:   component,
		Detector:    config,
		Description: "multi-detector",
	})
	return nil
}

// Unregister removes a component.
func (d *MultiDetector) Unregister(component string) {
	d.timeout.Unregister(component)
	d.heartbeat.Unregister(component)
	d.errorRate.Unregister(component)
	d.registry.Unregister(component)
}

// ReportFailure submits an observed failure (pass-through from external callers).
func (d *MultiDetector) ReportFailure(report *FailureReport) {
	if report.ID == "" {
		report.ID = generateID()
	}
	if report.Timestamp.IsZero() {
		report.Timestamp = time.Now()
	}
	if report.State == 0 {
		report.State = StateDetected
	}
	d.broadcast(report)
}

// Subscribe returns a channel that receives failure reports.
func (d *MultiDetector) Subscribe() <-chan *FailureReport {
	ch := make(chan *FailureReport, 64)
	d.subsMu.Lock()
	d.subs = append(d.subs, ch)
	d.subsMu.Unlock()
	return ch
}

// Start begins all sub-detectors.
func (d *MultiDetector) Start(ctx context.Context) error {
	if d.running.Load() {
		return nil
	}
	d.running.Store(true)
	ctx, cancel := context.WithCancel(ctx)
	d.cancel.Store(cancel)

	d.timeout.Start(5 * time.Second)
	d.errorRate.Start()
	d.heartbeat.Start()
	d.resource.Start()
	d.deadlock.Start()
	d.starvation.Start()
	d.slowResp.Start()

	// Cleanup on context cancel
	go func() {
		<-ctx.Done()
		d.Stop()
	}()

	return nil
}

// Stop terminates all sub-detectors.
func (d *MultiDetector) Stop() error {
	if !d.running.Load() {
		return nil
	}
	d.running.Store(false)
	d.timeout.Stop()
	d.errorRate.Stop()
	d.heartbeat.Stop()
	d.resource.Stop()
	d.deadlock.Stop()
	d.starvation.Stop()
	d.slowResp.Stop()

	if cancel, ok := d.cancel.Load().(context.CancelFunc); ok {
		cancel()
	}
	return nil
}

// TimeoutDetector returns the underlying timeout detector.
func (d *MultiDetector) TimeoutDetector() *TimeoutDetector { return d.timeout }

// ErrorRateDetector returns the underlying error rate detector.
func (d *MultiDetector) ErrorRateDetector() *ErrorRateDetector { return d.errorRate }

// HeartbeatDetector returns the underlying heartbeat detector.
func (d *MultiDetector) HeartbeatDetector() *HeartbeatDetector { return d.heartbeat }

// PanicDetector returns the underlying panic detector.
func (d *MultiDetector) PanicDetector() *PanicDetector { return d.panic }

// ResourceDetector returns the underlying resource exhaustion detector.
func (d *MultiDetector) ResourceDetector() *ResourceExhaustionDetector { return d.resource }

// DeadlockDetector returns the underlying deadlock detector.
func (d *MultiDetector) DeadlockDetector() *DeadlockDetector { return d.deadlock }

// StarvationDetector returns the underlying starvation detector.
func (d *MultiDetector) StarvationDetector() *StarvationDetector { return d.starvation }

// SlowResponseDetector returns the underlying slow response detector.
func (d *MultiDetector) SlowResponseDetector() *SlowResponseDetector { return d.slowResp }

// Registry returns the detector registry.
func (d *MultiDetector) Registry() *DetectorRegistry { return d.registry }

// generateID produces a unique failure ID using crypto/rand.
func generateID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("fail-%x-%d", b, time.Now().UnixNano())
}
