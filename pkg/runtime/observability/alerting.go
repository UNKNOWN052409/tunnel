package observability

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Alert Types
// ──────────────────────────────────────────────

// AlertSeverity represents the severity of an alert.
type AlertSeverity int8

const (
	AlertSeverityInfo     AlertSeverity = 0
	AlertSeverityWarning  AlertSeverity = 1
	AlertSeverityError    AlertSeverity = 2
	AlertSeverityCritical AlertSeverity = 3
)

func (s AlertSeverity) String() string {
	switch s {
	case AlertSeverityInfo:
		return "INFO"
	case AlertSeverityWarning:
		return "WARNING"
	case AlertSeverityError:
		return "ERROR"
	case AlertSeverityCritical:
		return "CRITICAL"
	default:
		return "UNKNOWN"
	}
}

// AlertRule defines a condition that triggers an alert.
type AlertRule struct {
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Severity    AlertSeverity `json:"severity"`
	Enabled     bool          `json:"enabled"`

	// Cooldown prevents repeated alerts within this duration.
	Cooldown time.Duration `json:"cooldown"`

	// Threshold for numeric comparisons.
	Threshold float64 `json:"threshold,omitempty"`

	// Rate tracking for "repeated failures" style alerts.
	WindowSize  time.Duration `json:"window_size,omitempty"`
	MinEvents   int           `json:"min_events,omitempty"`

	// EvaluateFn is called when the rule is evaluated.
	// Return true to fire the alert.
	EvaluateFn func() (bool, string, map[string]string) `json:"-"`

	// Category groups related alerts (e.g., "security", "resource", "performance").
	Category string `json:"category,omitempty"`
}

// AlertEvent represents a single alert firing.
type AlertEvent struct {
	RuleName    string            `json:"rule_name"`
	Severity    AlertSeverity     `json:"severity"`
	Message     string            `json:"message"`
	Tags        map[string]string `json:"tags,omitempty"`
	FiredAt     time.Time         `json:"fired_at"`
	ResolvedAt  *time.Time        `json:"resolved_at,omitempty"`
	Resolved    bool              `json:"resolved"`
	Sequence    uint64            `json:"sequence"`
}

// ──────────────────────────────────────────────
// Alert Manager
// ──────────────────────────────────────────────

// AlertSink is the interface for alert notification delivery.
// Sinks are called synchronously during alert evaluation — implementors
// must not block.
type AlertSink interface {
	// SendAlert delivers an alert event.
	SendAlert(event AlertEvent)
}

// AlertSinkFunc is a function-based AlertSink.
type AlertSinkFunc func(AlertEvent)

func (f AlertSinkFunc) SendAlert(evt AlertEvent) { f(evt) }

// AlertStore is an in-memory ring buffer of alert events for querying.
type AlertStore struct {
	mu       sync.RWMutex
	alerts   []AlertEvent
	maxSize  int
	nextIdx  int
	count    int
	emitted  atomic.Int64
	dropped  atomic.Int64
}

// NewAlertStore creates an alert store with the given capacity.
func NewAlertStore(maxSize int) *AlertStore {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &AlertStore{
		alerts:  make([]AlertEvent, maxSize),
		maxSize: maxSize,
	}
}

// Record stores an alert event.
func (as *AlertStore) Record(evt AlertEvent) {
	as.mu.Lock()
	as.alerts[as.nextIdx] = evt
	as.nextIdx = (as.nextIdx + 1) % as.maxSize
	if as.count < as.maxSize {
		as.count++
	}
	as.emitted.Add(1)
	as.mu.Unlock()
}

// Recent returns the most recent n alerts.
func (as *AlertStore) Recent(n int) []AlertEvent {
	as.mu.RLock()
	defer as.mu.RUnlock()

	if n <= 0 || n > as.count {
		n = as.count
	}
	result := make([]AlertEvent, 0, n)
	for i := 0; i < n; i++ {
		idx := (as.nextIdx - 1 - i + as.maxSize) % as.maxSize
		result = append(result, as.alerts[idx])
	}
	return result
}

// Active returns all unresolved alerts.
func (as *AlertStore) Active() []AlertEvent {
	as.mu.RLock()
	defer as.mu.RUnlock()

	result := make([]AlertEvent, 0)
	for i := 0; i < as.count; i++ {
		idx := (as.nextIdx - 1 - i + as.maxSize) % as.maxSize
		if !as.alerts[idx].Resolved {
			result = append(result, as.alerts[idx])
		}
	}
	return result
}

// Stats returns store statistics.
func (as *AlertStore) Stats() (stored, emitted, dropped int64) {
	as.mu.RLock()
	stored = int64(as.count)
	as.mu.RUnlock()
	return stored, as.emitted.Load(), as.dropped.Load()
}

// ──────────────────────────────────────────────
// Alert Manager
// ──────────────────────────────────────────────

// AlertManager manages rule registration, evaluation, deduplication,
// cooldowns, and notification dispatch.
type AlertManager struct {
	mu         sync.RWMutex
	rules      map[string]*AlertRule
	lastFired  map[string]time.Time // rule name -> last fire time
	sinks      []AlertSink
	store      *AlertStore
	sequence   atomic.Uint64
	running    atomic.Bool
	stopCh     chan struct{}
	evalTick   time.Duration
}

// NewAlertManager creates an alert manager.
func NewAlertManager(evalInterval time.Duration, maxAlerts int) *AlertManager {
	if evalInterval <= 0 {
		evalInterval = 10 * time.Second
	}
	if maxAlerts <= 0 {
		maxAlerts = 1000
	}
	return &AlertManager{
		rules:     make(map[string]*AlertRule),
		lastFired: make(map[string]time.Time),
		store:     NewAlertStore(maxAlerts),
		stopCh:    make(chan struct{}),
		evalTick:  evalInterval,
	}
}

// RegisterRule adds an alert rule.
func (am *AlertManager) RegisterRule(rule *AlertRule) {
	am.mu.Lock()
	defer am.mu.Unlock()
	am.rules[rule.Name] = rule
}

// UnregisterRule removes an alert rule.
func (am *AlertManager) UnregisterRule(name string) {
	am.mu.Lock()
	defer am.mu.Unlock()
	delete(am.rules, name)
}

// AddSink registers an alert notification sink.
func (am *AlertManager) AddSink(sink AlertSink) {
	am.mu.Lock()
	defer am.mu.Unlock()
	am.sinks = append(am.sinks, sink)
}

// RemoveSink removes an alert sink.
func (am *AlertManager) RemoveSink(sink AlertSink) {
	am.mu.Lock()
	defer am.mu.Unlock()
	for i, s := range am.sinks {
		if s == sink {
			am.sinks = append(am.sinks[:i], am.sinks[i+1:]...)
			return
		}
	}
}

// Start begins periodic rule evaluation.
func (am *AlertManager) Start() {
	if am.running.Load() {
		return
	}
	am.running.Store(true)
	am.stopCh = make(chan struct{})
	go am.evalLoop()
}

// Stop terminates periodic evaluation.
func (am *AlertManager) Stop() {
	if !am.running.Load() {
		return
	}
	am.running.Store(false)
	close(am.stopCh)
}

// EvaluateNow runs a single evaluation of all enabled rules.
func (am *AlertManager) EvaluateNow() {
	am.mu.RLock()
	rules := make([]*AlertRule, 0, len(am.rules))
	for _, rule := range am.rules {
		rules = append(rules, rule)
	}
	am.mu.RUnlock()

	for _, rule := range rules {
		am.evaluateRule(rule)
	}
}

func (am *AlertManager) evalLoop() {
	ticker := time.NewTicker(am.evalTick)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			am.EvaluateNow()
		case <-am.stopCh:
			return
		}
	}
}

func (am *AlertManager) evaluateRule(rule *AlertRule) {
	if rule == nil || !rule.Enabled || rule.EvaluateFn == nil {
		return
	}

	// Check cooldown
	am.mu.RLock()
	last, hasCooldown := am.lastFired[rule.Name]
	am.mu.RUnlock()
	if hasCooldown && rule.Cooldown > 0 && time.Since(last) < rule.Cooldown {
		return
	}

	fired, message, tags := rule.EvaluateFn()
	if !fired {
		return
	}

	seq := am.sequence.Add(1)
	evt := AlertEvent{
		RuleName: rule.Name,
		Severity: rule.Severity,
		Message:  message,
		Tags:     tags,
		FiredAt:  time.Now(),
		Sequence: seq,
	}

	// Store
	am.store.Record(evt)

	// Update cooldown
	if rule.Cooldown > 0 {
		am.mu.Lock()
		am.lastFired[rule.Name] = time.Now()
		am.mu.Unlock()
	}

	// Notify sinks
	am.mu.RLock()
	sinks := make([]AlertSink, len(am.sinks))
	copy(sinks, am.sinks)
	am.mu.RUnlock()

	for _, sink := range sinks {
		sink.SendAlert(evt)
	}
}

// ResolveAlert marks an alert as resolved.
func (am *AlertManager) ResolveAlert(ruleName string) {
	now := time.Now()
	am.mu.Lock()
	defer am.mu.Unlock()

	// Find the most recent unresolved alert for this rule
	for i := am.store.nextIdx - 1; i >= 0; i-- {
		idx := i % am.store.maxSize
		if am.store.alerts[idx].RuleName == ruleName && !am.store.alerts[idx].Resolved {
			am.store.alerts[idx].Resolved = true
			am.store.alerts[idx].ResolvedAt = &now
			break
		}
	}
}

// Store returns the underlying alert store.
func (am *AlertManager) Store() *AlertStore { return am.store }

// Rules returns a copy of all registered rules.
func (am *AlertManager) Rules() []*AlertRule {
	am.mu.RLock()
	defer am.mu.RUnlock()
	rules := make([]*AlertRule, 0, len(am.rules))
	for _, r := range am.rules {
		rules = append(rules, r)
	}
	return rules
}

// ──────────────────────────────────────────────
// Pre-defined Alert Factories
// ──────────────────────────────────────────────

// NewResourceExhaustionAlertRule creates a rule that fires when
// a resource metric exceeds a threshold.
func NewResourceExhaustionAlertRule(name, description, category string,
	severity AlertSeverity, cooldown time.Duration,
	metricFn func() float64, threshold float64) *AlertRule {

	return &AlertRule{
		Name:        name,
		Description: description,
		Severity:    severity,
		Category:    category,
		Enabled:     true,
		Cooldown:    cooldown,
		Threshold:   threshold,
		EvaluateFn: func() (bool, string, map[string]string) {
			val := metricFn()
			if val >= threshold {
				message := fmt.Sprintf("%s exceeded threshold: %.2f >= %.2f", description, val, threshold)
				return true, message, map[string]string{
					"actual":    fmt.Sprintf("%.2f", val),
					"threshold": fmt.Sprintf("%.2f", threshold),
				}
			}
			return false, "", nil
		},
	}
}

// NewRateAlertRule creates a rule that fires when an event rate
// exceeds a threshold over a window.
func NewRateAlertRule(name, description, category string,
	severity AlertSeverity, cooldown time.Duration,
	countFn func() int64, window time.Duration, threshold float64) *AlertRule {

	return &AlertRule{
		Name:        name,
		Description: description,
		Severity:    severity,
		Category:    category,
		Enabled:     true,
		Cooldown:    cooldown,
		Threshold:   threshold,
		WindowSize:  window,
		EvaluateFn: func() (bool, string, map[string]string) {
			count := countFn()
			rate := float64(count) / window.Seconds()
			if rate >= threshold {
				message := fmt.Sprintf("%s rate %.2f/s exceeds threshold %.2f/s", description, rate, threshold)
				return true, message, map[string]string{
					"rate":      fmt.Sprintf("%.2f", rate),
					"threshold": fmt.Sprintf("%.2f", threshold),
					"count":     fmt.Sprintf("%d", count),
				}
			}
			return false, "", nil
		},
	}
}

// NewBooleanAlertRule creates a rule that fires when a boolean function
// returns true (e.g., "is_system_degraded") or false.
func NewBooleanAlertRule(name, description, category string,
	severity AlertSeverity, cooldown time.Duration,
	fn func() bool, fireOnTrue bool) *AlertRule {

	return &AlertRule{
		Name:        name,
		Description: description,
		Severity:    severity,
		Category:    category,
		Enabled:     true,
		Cooldown:    cooldown,
		EvaluateFn: func() (bool, string, map[string]string) {
			result := fn()
			if result == fireOnTrue {
				return true, description, nil
			}
			return false, "", nil
		},
	}
}

// ──────────────────────────────────────────────
// Error Rate Tracker
// ──────────────────────────────────────────────

// ErrorRateTracker tracks error events in a sliding window for
// "repeated failures" style alerting.
type ErrorRateTracker struct {
	mu       sync.Mutex
	events   []time.Time
	window   time.Duration
}

// NewErrorRateTracker creates an error rate tracker.
func NewErrorRateTracker(window time.Duration) *ErrorRateTracker {
	if window <= 0 {
		window = 5 * time.Minute
	}
	return &ErrorRateTracker{
		window: window,
	}
}

// Record records an error event.
func (ert *ErrorRateTracker) Record() {
	ert.mu.Lock()
	ert.events = append(ert.events, time.Now())
	ert.mu.Unlock()
}

// Rate returns the error rate in events/second over the sliding window.
func (ert *ErrorRateTracker) Rate() float64 {
	ert.mu.Lock()
	defer ert.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-ert.window)

	// Prune old events
	start := 0
	for i, t := range ert.events {
		if t.After(cutoff) {
			start = i
			break
		}
		start = i + 1
	}
	ert.events = ert.events[start:]

	if len(ert.events) == 0 {
		return 0
	}

	return float64(len(ert.events)) / ert.window.Seconds()
}

// Count returns the number of events in the current window.
func (ert *ErrorRateTracker) Count() int64 {
	ert.mu.Lock()
	defer ert.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-ert.window)

	count := 0
	for _, t := range ert.events {
		if t.After(cutoff) {
			count++
		}
	}
	return int64(count)
}

// ──────────────────────────────────────────────
// Log Alert Sink
// ──────────────────────────────────────────────

// LogAlertSink forwards alerts to a Logger.
type LogAlertSink struct {
	logger *Logger
}

// NewLogAlertSink creates a log-based alert sink.
func NewLogAlertSink(logger *Logger) *LogAlertSink {
	return &LogAlertSink{logger: logger}
}

func (s *LogAlertSink) SendAlert(evt AlertEvent) {
	if s.logger == nil {
		return
	}
	msg := fmt.Sprintf("ALERT [%s] %s: %s", evt.Severity, evt.RuleName, evt.Message)
	switch evt.Severity {
	case AlertSeverityCritical, AlertSeverityError:
		s.logger.Error(msg, nil, "alert_rule", evt.RuleName, "severity", evt.Severity.String())
	case AlertSeverityWarning:
		s.logger.Warn(msg, nil, "alert_rule", evt.RuleName, "severity", evt.Severity.String())
	default:
		s.logger.Info(msg, "alert_rule", evt.RuleName, "severity", evt.Severity.String())
	}
}

// Ensure no unused imports.
var _ = math.Floor
var _ = strings.Builder{}
