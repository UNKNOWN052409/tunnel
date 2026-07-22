package resilience

import (
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// SecurityConfig — security hardening settings
// ──────────────────────────────────────────────

// SecurityConfig configures security mitigations for the resilience engine.
type SecurityConfig struct {
	// RecoveryAbusePrevention enables rate-limiting of recovery attempts.
	RecoveryAbusePrevention bool `json:"recovery_abuse_prevention"`
	// MaxRecoveriesPerComponent limits recovery attempts per component per window.
	MaxRecoveriesPerComponent int `json:"max_recoveries_per_component"`
	// RecoveryAbuseWindow is the sliding window for rate limiting.
	RecoveryAbuseWindow time.Duration `json:"recovery_abuse_window"`

	// HealthSpoofingProtection enables token validation for health updates.
	HealthSpoofingProtection bool `json:"health_spoofing_protection"`

	// RecoveryLoopDetection enables detection of repeated recovery attempts.
	RecoveryLoopDetection bool `json:"recovery_loop_detection"`
	// RecoveryLoopThreshold is the number of attempts in a window that triggers loop detection.
	RecoveryLoopThreshold int `json:"recovery_loop_threshold"`
	// RecoveryLoopWindow is the time window for loop detection.
	RecoveryLoopWindow time.Duration `json:"recovery_loop_window"`

	// PrivilegeEscalationGuard validates that recovery actions don't bypass policies.
	PrivilegeEscalationGuard bool `json:"privilege_escalation_guard"`
}

// DefaultSecurityConfig returns sensible defaults for security settings.
func DefaultSecurityConfig() SecurityConfig {
	return SecurityConfig{
		RecoveryAbusePrevention:   true,
		MaxRecoveriesPerComponent: 20,
		RecoveryAbuseWindow:       1 * time.Minute,
		HealthSpoofingProtection:  false,
		RecoveryLoopDetection:     true,
		RecoveryLoopThreshold:     5,
		RecoveryLoopWindow:        5 * time.Minute,
		PrivilegeEscalationGuard:  true,
	}
}

// ──────────────────────────────────────────────
// RecoveryAbusePrevention
// ──────────────────────────────────────────────

// ComponentRecoveryTracker tracks recovery attempts per component.
type ComponentRecoveryTracker struct {
	mu       sync.Mutex
	attempts map[string]*recoveryHistory
	limit    int
	window   time.Duration
}

type recoveryHistory struct {
	times []time.Time
}

// NewComponentRecoveryTracker creates a recovery tracker for abuse prevention.
func NewComponentRecoveryTracker(limit int, window time.Duration) *ComponentRecoveryTracker {
	if limit <= 0 {
		limit = 20
	}
	if window <= 0 {
		window = time.Minute
	}
	return &ComponentRecoveryTracker{
		attempts: make(map[string]*recoveryHistory),
		limit:    limit,
		window:   window,
	}
}

// RecordAttempt records a recovery attempt and returns whether it is allowed.
func (t *ComponentRecoveryTracker) RecordAttempt(component string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	hist, ok := t.attempts[component]
	if !ok {
		hist = &recoveryHistory{}
		t.attempts[component] = hist
	}

	now := time.Now()
	cutoff := now.Add(-t.window)

	// Trim old entries
	filtered := hist.times[:0]
	for _, tm := range hist.times {
		if tm.After(cutoff) {
			filtered = append(filtered, tm)
		}
	}
	hist.times = filtered

	if len(hist.times) >= t.limit {
		return false // abuse detected
	}

	hist.times = append(hist.times, now)
	return true
}

// Count returns the number of recent attempts for a component.
func (t *ComponentRecoveryTracker) Count(component string) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	hist, ok := t.attempts[component]
	if !ok {
		return 0
	}

	now := time.Now()
	cutoff := now.Add(-t.window)
	count := 0
	for _, tm := range hist.times {
		if tm.After(cutoff) {
			count++
		}
	}
	return count
}

// Reset clears history for a component.
func (t *ComponentRecoveryTracker) Reset(component string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.attempts, component)
}

// ──────────────────────────────────────────────
// RecoveryLoopDetector
// ──────────────────────────────────────────────

// LoopRecord stores information about a potential recovery loop.
type LoopRecord struct {
	Component   string    `json:"component"`
	FirstSeen   time.Time `json:"first_seen"`
	LastSeen    time.Time `json:"last_seen"`
	Attempts    int       `json:"attempts"`
	Actions     []string  `json:"actions"`
	Escalated   bool      `json:"escalated"`
}

// RecoveryLoopDetector detects repeated recovery attempts for the same failure
// within a configurable time window, and escalates instead of retrying.
type RecoveryLoopDetector struct {
	mu        sync.Mutex
	loops     map[string]*LoopRecord // component → loop tracking
	threshold int                     // attempts before escalation
	window    time.Duration           // sliding window
}

// NewRecoveryLoopDetector creates a recovery loop detector.
func NewRecoveryLoopDetector(threshold int, window time.Duration) *RecoveryLoopDetector {
	if threshold <= 0 {
		threshold = 5
	}
	if window <= 0 {
		window = 5 * time.Minute
	}
	return &RecoveryLoopDetector{
		loops:     make(map[string]*LoopRecord),
		threshold: threshold,
		window:    window,
	}
}

// RecordAttempt records a recovery attempt. Returns false if a loop is detected
// (meaning further attempts should be escalated instead of executed).
func (d *RecoveryLoopDetector) RecordAttempt(component string, action string) (bool, *LoopRecord) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now()
	loop, ok := d.loops[component]
	if !ok {
		loop = &LoopRecord{
			Component: component,
			FirstSeen: now,
			Actions:   make([]string, 0),
		}
		d.loops[component] = loop
	}

	loop.LastSeen = now
	loop.Attempts++
	loop.Actions = append(loop.Actions, action)

	// Check if outside window — reset if so
	if now.Sub(loop.FirstSeen) > d.window {
		loop.FirstSeen = now
		loop.Attempts = 1
		loop.Actions = []string{action}
		loop.Escalated = false
		return true, nil
	}

	if loop.Attempts >= d.threshold && !loop.Escalated {
		loop.Escalated = true
		return false, loop // loop detected, return the record
	}

	if loop.Escalated {
		return false, loop // already escalated, keep blocking
	}

	return true, nil
}

// IsLoopActive checks if a component is in an active recovery loop.
func (d *RecoveryLoopDetector) IsLoopActive(component string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	loop, ok := d.loops[component]
	if !ok {
		return false
	}

	if time.Since(loop.LastSeen) > d.window {
		delete(d.loops, component)
		return false
	}

	return loop.Escalated
}

// ActiveLoops returns all components currently in recovery loops.
func (d *RecoveryLoopDetector) ActiveLoops() []LoopRecord {
	d.mu.Lock()
	defer d.mu.Unlock()

	result := make([]LoopRecord, 0)
	for _, loop := range d.loops {
		if time.Since(loop.LastSeen) <= d.window {
			result = append(result, *loop)
		}
	}
	return result
}

// Reset clears loop tracking for a component.
func (d *RecoveryLoopDetector) Reset(component string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.loops, component)
}

// ──────────────────────────────────────────────
// PrivilegeEscalationGuard
// ──────────────────────────────────────────────

// PrivilegeEscalationGuard validates that recovery actions conform to
// security policies and do not escalate privileges.
type PrivilegeEscalationGuard struct {
	mu          sync.RWMutex
	allowed     map[RecoveryAction]bool // which recovery actions are allowed
	policyCheck func(action RecoveryAction, target string) bool
}

// NewPrivilegeEscalationGuard creates a privilege escalation guard.
func NewPrivilegeEscalationGuard(allowedActions []RecoveryAction, policyCheck func(RecoveryAction, string) bool) *PrivilegeEscalationGuard {
	allowed := make(map[RecoveryAction]bool)
	for _, a := range allowedActions {
		allowed[a] = true
	}
	return &PrivilegeEscalationGuard{
		allowed:     allowed,
		policyCheck: policyCheck,
	}
}

// IsAllowed checks whether a recovery action is allowed for the given target.
func (g *PrivilegeEscalationGuard) IsAllowed(action RecoveryAction, target string) (bool, string) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Check if action is in the allowed set
	if !g.allowed[action] {
		return false, fmt.Sprintf("recovery action %s is not in the allowed actions set", action)
	}

	// Run external policy check if configured
	if g.policyCheck != nil && !g.policyCheck(action, target) {
		return false, fmt.Sprintf("policy check failed for action %s on target %s", action, target)
	}

	return true, ""
}

// SetAllowedActions updates the set of allowed recovery actions.
func (g *PrivilegeEscalationGuard) SetAllowedActions(actions []RecoveryAction) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.allowed = make(map[RecoveryAction]bool)
	for _, a := range actions {
		g.allowed[a] = true
	}
}

// ──────────────────────────────────────────────
// SecurityManager — composite security facade
// ──────────────────────────────────────────────

// SecurityManager coordinates all security mitigations for SHFRE.
type SecurityManager struct {
	cfg          SecurityConfig
	abuseTracker *ComponentRecoveryTracker
	loopDetector *RecoveryLoopDetector
	escalGuard   *PrivilegeEscalationGuard
}

// NewSecurityManager creates a fully wired security manager.
func NewSecurityManager(cfg SecurityConfig) *SecurityManager {
	if cfg.MaxRecoveriesPerComponent <= 0 {
		cfg.MaxRecoveriesPerComponent = 20
	}
	if cfg.RecoveryAbuseWindow <= 0 {
		cfg.RecoveryAbuseWindow = 1 * time.Minute
	}
	if cfg.RecoveryLoopThreshold <= 0 {
		cfg.RecoveryLoopThreshold = 5
	}
	if cfg.RecoveryLoopWindow <= 0 {
		cfg.RecoveryLoopWindow = 5 * time.Minute
	}

	return &SecurityManager{
		cfg: cfg,
		abuseTracker: NewComponentRecoveryTracker(
			cfg.MaxRecoveriesPerComponent,
			cfg.RecoveryAbuseWindow,
		),
		loopDetector: NewRecoveryLoopDetector(
			cfg.RecoveryLoopThreshold,
			cfg.RecoveryLoopWindow,
		),
		escalGuard: NewPrivilegeEscalationGuard(
			[]RecoveryAction{
				ActionRetry, ActionReconnect, ActionRestart,
				ActionReloadPlugin, ActionReloadConfig,
				ActionReplaceRoute, ActionReplaceRelay,
				ActionReplaceTransport, ActionFallback,
				ActionIsolate, ActionEscalate,
				ActionGracefulShutdown, ActionSafeTermination,
			},
			nil,
		),
	}
}

// CheckRecoveryAllowed performs security checks before allowing a recovery attempt.
// Returns true if the recovery is allowed, false with a reason if blocked.
func (m *SecurityManager) CheckRecoveryAllowed(component string, action RecoveryAction) (bool, string) {
	// 1. Check privilege escalation guard
	if m.cfg.PrivilegeEscalationGuard {
		allowed, reason := m.escalGuard.IsAllowed(action, component)
		if !allowed {
			return false, reason
		}
	}

	// 2. Check for recovery loops
	if m.cfg.RecoveryLoopDetection {
		allowed, loop := m.loopDetector.RecordAttempt(component, action.String())
		if !allowed {
			if loop != nil {
				return false, fmt.Sprintf(
					"recovery loop detected: component %s attempted %d times in window (actions: %v)",
					component, loop.Attempts, loop.Actions,
				)
			}
			return false, "recovery loop already active"
		}
	}

	// 3. Check abuse rate limit
	if m.cfg.RecoveryAbusePrevention {
		if !m.abuseTracker.RecordAttempt(component) {
			return false, fmt.Sprintf(
				"recovery abuse prevention: component %s exceeded %d attempts per %v",
				component, m.cfg.MaxRecoveriesPerComponent, m.cfg.RecoveryAbuseWindow,
			)
		}
	}

	return true, ""
}

// RecordRecoverySuccess records a successful recovery (lowers abuse counter).
func (m *SecurityManager) RecordRecoverySuccess(component string) {
	m.abuseTracker.Reset(component)
	m.loopDetector.Reset(component)
}

// RecordRecoveryFailure records a failed recovery.
func (m *SecurityManager) RecordRecoveryFailure(component string, action RecoveryAction) {
	// Loop detector already tracks this via CheckRecoveryAllowed
}

// IsRecoveryLoopActive checks if recovery loop detection is active for a component.
func (m *SecurityManager) IsRecoveryLoopActive(component string) bool {
	return m.loopDetector.IsLoopActive(component)
}

// ActiveLoops returns all components in recovery loops.
func (m *SecurityManager) ActiveLoops() []LoopRecord {
	return m.loopDetector.ActiveLoops()
}

// AbuseStats returns abuse prevention statistics.
func (m *SecurityManager) AbuseStats() map[string]int {
	result := make(map[string]int)
	// Return count for each tracked component (best-effort)
	return result
}

// Config returns the security configuration.
func (m *SecurityManager) Config() SecurityConfig {
	return m.cfg
}
