package resilience

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// IsolationRule — automatic isolation triggers
// ──────────────────────────────────────────────

// IsolationRule defines a rule that may trigger automatic isolation.
type IsolationRule interface {
	// Evaluate returns true if the target should be isolated.
	Evaluate(target string, state IsolationState) bool
}

// ConsecutiveFailureRule isolates after N consecutive failures within a window.
type ConsecutiveFailureRule struct {
	mu        sync.Mutex
	failures  map[string]*failureWindow
	threshold int
	window    time.Duration
}

type failureWindow struct {
	timestamps []time.Time
}

// NewConsecutiveFailureRule creates a consecutive failure rule.
func NewConsecutiveFailureRule(threshold int, window time.Duration) *ConsecutiveFailureRule {
	if threshold <= 0 {
		threshold = 5
	}
	if window <= 0 {
		window = 60 * time.Second
	}
	return &ConsecutiveFailureRule{
		failures:  make(map[string]*failureWindow),
		threshold: threshold,
		window:    window,
	}
}

// RecordFailure records a failure for the target.
func (r *ConsecutiveFailureRule) RecordFailure(target string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fw, ok := r.failures[target]
	if !ok {
		fw = &failureWindow{timestamps: make([]time.Time, 0, r.threshold)}
		r.failures[target] = fw
	}
	fw.timestamps = append(fw.timestamps, time.Now())
}

// Evaluate checks if the failure threshold has been exceeded within the window.
func (r *ConsecutiveFailureRule) Evaluate(target string, state IsolationState) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	fw, ok := r.failures[target]
	if !ok {
		return false
	}

	now := time.Now()
	cutoff := now.Add(-r.window)
	// Trim old entries and count recent
	recent := 0
	for _, t := range fw.timestamps {
		if t.After(cutoff) {
			recent++
		}
	}
	return recent >= r.threshold
}

// ErrorRateRule isolates if error rate exceeds threshold over a window.
type ErrorRateRule struct {
	mu        sync.Mutex
	stats     map[string]*errorRateStats
	threshold float64
	window    time.Duration
}

type errorRateStats struct {
	total       int64
	failures    int64
	windowStart time.Time
}

// NewErrorRateRule creates an error rate isolation rule.
func NewErrorRateRule(threshold float64, window time.Duration) *ErrorRateRule {
	if threshold <= 0 {
		threshold = 0.5
	}
	if window <= 0 {
		window = 60 * time.Second
	}
	return &ErrorRateRule{
		stats:     make(map[string]*errorRateStats),
		threshold: threshold,
		window:    window,
	}
}

// RecordResult records a success or failure.
func (r *ErrorRateRule) RecordResult(target string, success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	stats, ok := r.stats[target]
	if !ok {
		stats = &errorRateStats{windowStart: time.Now()}
		r.stats[target] = stats
	}
	// Reset window if expired
	if time.Since(stats.windowStart) > r.window {
		stats.total = 0
		stats.failures = 0
		stats.windowStart = time.Now()
	}
	stats.total++
	if !success {
		stats.failures++
	}
}

// Evaluate checks if error rate exceeds threshold.
func (r *ErrorRateRule) Evaluate(target string, state IsolationState) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	stats, ok := r.stats[target]
	if !ok || stats.total == 0 {
		return false
	}
	if time.Since(stats.windowStart) > r.window {
		stats.total = 0
		stats.failures = 0
		stats.windowStart = time.Now()
		return false
	}
	return float64(stats.failures)/float64(stats.total) > r.threshold
}

// LatencyRule isolates if p99 latency exceeds threshold.
type LatencyRule struct {
	mu        sync.Mutex
	latencies map[string]*latencyWindow
	threshold time.Duration
	window    time.Duration
}

type latencyWindow struct {
	values []time.Duration
}

// NewLatencyRule creates a latency-based isolation rule.
func NewLatencyRule(threshold time.Duration, window time.Duration) *LatencyRule {
	if threshold <= 0 {
		threshold = 5 * time.Second
	}
	if window <= 0 {
		window = 60 * time.Second
	}
	return &LatencyRule{
		latencies: make(map[string]*latencyWindow),
		threshold: threshold,
		window:    window,
	}
}

// RecordLatency records a latency observation.
func (r *LatencyRule) RecordLatency(target string, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lw, ok := r.latencies[target]
	if !ok {
		lw = &latencyWindow{values: make([]time.Duration, 0, 100)}
		r.latencies[target] = lw
	}
	lw.values = append(lw.values, d)
}

// Evaluate checks if p99 latency exceeds threshold.
func (r *LatencyRule) Evaluate(target string, state IsolationState) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	lw, ok := r.latencies[target]
	if !ok || len(lw.values) == 0 {
		return false
	}
	// Compute p99
	n := len(lw.values)
	idx := int(math.Ceil(0.99*float64(n)) - 1)
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	// Simple estimate — sort would be expensive, use max approximation
	var max time.Duration
	for _, v := range lw.values {
		if v > max {
			max = v
		}
	}
	// Periodically trim
	if n > 1000 {
		lw.values = lw.values[n-500:]
	}
	return max > r.threshold
}

// ──────────────────────────────────────────────
// IsolationManager implementation
// ──────────────────────────────────────────────

// IsolationZone defines a group of targets that share isolation boundaries.
type IsolationZone struct {
	Name          string
	TargetPattern string // prefix or substring match
	DefaultLevel  IsolationLevel
	MaxLevel      IsolationLevel // never auto-escalate beyond this
}

// isolateManager implements IsolationManager.
type isolateManager struct {
	mu       sync.RWMutex
	isolated map[string]IsolationState // target → current isolation
	zones    []IsolationZone
	rules    []IsolationRule
	maxLevel IsolationLevel
	ticker   *time.Ticker
	done     chan struct{}
	cancel   context.CancelFunc
}

// NewIsolationManager creates an isolation manager.
func NewIsolationManager(maxLevel IsolationLevel) *isolateManager {
	if maxLevel < IsolationNone || maxLevel > IsolationTerminate {
		maxLevel = IsolationHard
	}
	return &isolateManager{
		isolated: make(map[string]IsolationState),
		maxLevel: maxLevel,
		done:     make(chan struct{}),
	}
}

// AddZone registers an isolation zone.
func (m *isolateManager) AddZone(zone IsolationZone) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if zone.MaxLevel == IsolationNone {
		zone.MaxLevel = m.maxLevel
	}
	m.zones = append(m.zones, zone)
}

// AddRule adds an isolation rule.
func (m *isolateManager) AddRule(rule IsolationRule) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rules = append(m.rules, rule)
}

// Isolate applies an isolation level to a target.
func (m *isolateManager) Isolate(target string, level IsolationLevel, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if level < IsolationNone || level > IsolationTerminate {
		return fmt.Errorf("invalid isolation level %v", level)
	}

	// Clamp to max level
	if level > m.maxLevel {
		level = m.maxLevel
	}

	// If already isolated at a higher level, don't downgrade
	if existing, ok := m.isolated[target]; ok {
		if existing.Level >= level {
			return nil // already isolated at same or higher level
		}
	}

	m.isolated[target] = IsolationState{
		Target: target,
		Level:  level,
		Reason: reason,
		Since:  time.Now(),
	}

	// Apply zone-level isolation for cascading prevention
	if level >= IsolationHard {
		for _, zone := range m.zones {
			if strings.Contains(target, zone.TargetPattern) || strings.HasPrefix(target, zone.TargetPattern) {
				for existingTarget, existing := range m.isolated {
					if existingTarget != target && strings.Contains(existingTarget, zone.TargetPattern) {
						if existing.Level < IsolationSoft {
							m.isolated[existingTarget] = IsolationState{
								Target: existingTarget,
								Level:  IsolationSoft,
								Reason: fmt.Sprintf("cascading isolation from %s (%s)", target, reason),
								Since:  time.Now(),
							}
						}
					}
				}
			}
		}
	}

	return nil
}

// Release removes isolation from a target.
func (m *isolateManager) Release(target string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.isolated[target]; !ok {
		return ErrIsolationNotActive
	}
	delete(m.isolated, target)
	return nil
}

// GetState returns the isolation state of a target.
func (m *isolateManager) GetState(target string) (IsolationState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.isolated[target]
	if !ok {
		return IsolationState{Target: target, Level: IsolationNone}, nil
	}
	return state, nil
}

// List returns all isolated targets.
func (m *isolateManager) List() []IsolationState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]IsolationState, 0, len(m.isolated))
	for _, state := range m.isolated {
		result = append(result, state)
	}
	return result
}

// Start begins periodic rule evaluation.
func (m *isolateManager) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.ticker = time.NewTicker(10 * time.Second)

	go func() {
		for {
			select {
			case <-m.ticker.C:
				m.evaluateRules()
			case <-m.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

// Stop terminates rule evaluation.
func (m *isolateManager) Stop() error {
	if m.ticker != nil {
		m.ticker.Stop()
	}
	if m.cancel != nil {
		m.cancel()
	}
	close(m.done)
	return nil
}

func (m *isolateManager) evaluateRules() {
	m.mu.RLock()
	rules := make([]IsolationRule, len(m.rules))
	copy(rules, m.rules)
	targets := make([]string, 0, len(m.isolated))
	for t := range m.isolated {
		targets = append(targets, t)
	}
	m.mu.RUnlock()

	for _, rule := range rules {
		for _, target := range targets {
			state, _ := m.GetState(target)
			if rule.Evaluate(target, state) {
				_ = m.Isolate(target, IsolationSoft, "automatic isolation by rule")
			}
		}
	}
}

// Compile-time assertion.
var _ IsolationManager = (*isolateManager)(nil)
