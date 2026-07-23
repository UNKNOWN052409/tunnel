package resilience

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// SystemMode
// ──────────────────────────────────────────────

// SystemMode represents the operational mode of the runtime system.
type SystemMode int32

const (
	ModeNormal     SystemMode = iota // Full operation, all capabilities enabled
	ModeSafe                         // Non-critical components disabled
	ModeEmergency                    // Only essential operations allowed
	ModeRecovery                     // Recovery in progress, degraded operation
	ModeQuarantine                   // Component(s) isolated for investigation
)

func (m SystemMode) String() string {
	switch m {
	case ModeNormal:
		return "NORMAL"
	case ModeSafe:
		return "SAFE"
	case ModeEmergency:
		return "EMERGENCY"
	case ModeRecovery:
		return "RECOVERY"
	case ModeQuarantine:
		return "QUARANTINE"
	default:
		return "UNKNOWN"
	}
}

// ModeManager manages system operational mode transitions.
// Mode transitions are guarded by health checks and can only
// move in specific directions to prevent oscillation.
type ModeManager struct {
	mu           sync.RWMutex
	current      SystemMode
	previous     SystemMode
	enteredAt    time.Time
	changedAt    map[SystemMode]time.Time // track when each mode was last entered
	cancel       context.CancelFunc
	onTransition func(from, to SystemMode, reason string)

	// Anti-oscillation: minimum time in a mode before switching
	minDwell time.Duration
	// Maximum rate of mode transitions (per hour)
	maxTransitions   int
	transitionCount  int
	transitionWindow []time.Time
}

// NewModeManager creates a mode manager.
func NewModeManager(minDwell time.Duration, maxTransitionsPerHour int) *ModeManager {
	if minDwell <= 0 {
		minDwell = 30 * time.Second
	}
	if maxTransitionsPerHour <= 0 {
		maxTransitionsPerHour = 6
	}
	return &ModeManager{
		current:        ModeNormal,
		previous:       ModeNormal,
		enteredAt:      time.Now(),
		changedAt:      make(map[SystemMode]time.Time),
		minDwell:       minDwell,
		maxTransitions: maxTransitionsPerHour,
	}
}

// Mode returns the current system mode.
func (m *ModeManager) Mode() SystemMode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current
}

// EnteredAt returns when the current mode was entered.
func (m *ModeManager) EnteredAt() time.Time {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.enteredAt
}

// Elapsed returns how long the system has been in the current mode.
func (m *ModeManager) Elapsed() time.Duration {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return time.Since(m.enteredAt)
}

// Transition attempts to transition to a new mode.
// Returns true if the transition occurred, false if blocked.
func (m *ModeManager) Transition(to SystemMode, reason string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.current == to {
		return false // already in this mode
	}

	// Validate transition is allowed
	if !m.isValidTransition(m.current, to) {
		return false
	}

	// Anti-oscillation: check minimum dwell time
	if time.Since(m.enteredAt) < m.minDwell {
		return false
	}

	// Check transition rate limit
	now := time.Now()
	cutoff := now.Add(-1 * time.Hour)
	filtered := m.transitionWindow[:0]
	for _, t := range m.transitionWindow {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	m.transitionWindow = filtered
	if len(m.transitionWindow) >= m.maxTransitions {
		return false // rate limit exceeded
	}
	m.transitionWindow = append(m.transitionWindow, now)

	from := m.current
	m.previous = m.current
	m.current = to
	m.enteredAt = now
	m.changedAt[to] = now

	if m.onTransition != nil {
		m.onTransition(from, to, reason)
	}

	return true
}

// ForceTransition transitions without guards (for manual override).
func (m *ModeManager) ForceTransition(to SystemMode, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	from := m.current
	m.previous = m.current
	m.current = to
	m.enteredAt = time.Now()
	m.changedAt[to] = time.Now()

	if m.onTransition != nil {
		m.onTransition(from, to, reason)
	}
}

// Previous returns the mode before the current one.
func (m *ModeManager) Previous() SystemMode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.previous
}

// OnTransition registers a callback for mode transitions.
func (m *ModeManager) OnTransition(fn func(from, to SystemMode, reason string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onTransition = fn
}

func (m *ModeManager) isValidTransition(from, to SystemMode) bool {
	switch from {
	case ModeNormal:
		return to == ModeSafe || to == ModeEmergency || to == ModeRecovery
	case ModeSafe:
		return to == ModeNormal || to == ModeEmergency || to == ModeRecovery
	case ModeEmergency:
		return to == ModeNormal || to == ModeSafe || to == ModeRecovery
	case ModeRecovery:
		return to == ModeNormal || to == ModeSafe || to == ModeEmergency
	case ModeQuarantine:
		return to == ModeNormal || to == ModeSafe
	default:
		return false
	}
}

// ──────────────────────────────────────────────
// SafeModeHealthCheck
// ──────────────────────────────────────────────

// OperationalLevel defines which operations are allowed in a given mode.
type OperationalLevel int32

const (
	OpLevelAll           OperationalLevel = iota // All operations
	OpLevelEssentialOnly                         // Only essential/critical operations
	OpLevelReadOnly                              // Only read operations
	OpLevelNone                                  // No operations
)

// SafeModeHealthCheck monitors system health and recommends mode transitions.
// It evaluates component health scores against configurable thresholds
// and determines the appropriate operational mode.
type SafeModeHealthCheck struct {
	mu                sync.RWMutex
	modeManager       *ModeManager
	healthScoresFn    func() map[string]HealthScore
	degradedThreshold float64        // score below this triggers Safe mode
	criticalThreshold float64        // score below this triggers Emergency mode
	consecutive       map[string]int // consecutive bad health readings
	consecThreshold   int            // how many consecutive readings before mode change
}

// NewSafeModeHealthCheck creates a safe mode health check.
func NewSafeModeHealthCheck(
	modeManager *ModeManager,
	healthScoresFn func() map[string]HealthScore,
) *SafeModeHealthCheck {
	return &SafeModeHealthCheck{
		modeManager:       modeManager,
		healthScoresFn:    healthScoresFn,
		degradedThreshold: 0.5, // health score below 0.5 = degraded
		criticalThreshold: 0.2, // health score below 0.2 = critical
		consecutive:       make(map[string]int),
		consecThreshold:   3,
	}
}

// Evaluate checks all component health scores and recommends a mode.
// Returns the recommended mode and whether a transition should occur.
func (h *SafeModeHealthCheck) Evaluate() (SystemMode, bool) {
	if h.healthScoresFn == nil {
		return ModeNormal, false
	}

	scores := h.healthScoresFn()
	if len(scores) == 0 {
		return ModeNormal, false
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	// Count components in each health band
	var criticalCount, degradedCount, healthyCount int

	for component, score := range scores {
		if score.Status == core.HealthCritical || score.Score < h.criticalThreshold {
			criticalCount++
			h.consecutive[component]++
		} else if score.Status == core.HealthDegraded || score.Score < h.degradedThreshold {
			degradedCount++
			h.consecutive[component]++
		} else {
			healthyCount++
			h.consecutive[component] = 0
		}
	}

	total := len(scores)

	// Determine recommended mode based on cluster health
	var recommended SystemMode
	var shouldTransition bool

	switch {
	case criticalCount > 0 && float64(criticalCount)/float64(total) > 0.3:
		// >30% critical components → Emergency
		recommended = ModeEmergency
		shouldTransition = h.modeManager.Mode() != ModeEmergency

	case degradedCount > 0 && float64(degradedCount)/float64(total) > 0.4:
		// >40% degraded components → Safe
		recommended = ModeSafe
		shouldTransition = h.modeManager.Mode() != ModeSafe

	case criticalCount == 0 && degradedCount == 0:
		// All healthy → Normal
		recommended = ModeNormal
		shouldTransition = h.modeManager.Mode() != ModeNormal

	default:
		recommended = h.modeManager.Mode()
		shouldTransition = false
	}

	// Require consecutive readings to avoid flapping
	if shouldTransition {
		var allAboveThreshold bool
		for _, count := range h.consecutive {
			if count >= h.consecThreshold {
				allAboveThreshold = true
				break
			}
		}
		if !allAboveThreshold {
			shouldTransition = false
		}
	}

	return recommended, shouldTransition
}

// ResetCounters clears consecutive failure counters.
func (h *SafeModeHealthCheck) ResetCounters() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.consecutive = make(map[string]int)
}

// ──────────────────────────────────────────────
// EmergencyModeHealthCheck
// ──────────────────────────────────────────────

// EmergencyModeHealthCheck enforces emergency restrictions and monitors
// for conditions that allow exiting emergency mode.
type EmergencyModeHealthCheck struct {
	mu              sync.RWMutex
	modeManager     *ModeManager
	healthScoresFn  func() map[string]HealthScore
	minRecoveryTime time.Duration // minimum time in emergency before attempting exit
	recoveryScore   float64       // minimum health score to exit emergency
}

// NewEmergencyModeHealthCheck creates an emergency mode health check.
func NewEmergencyModeHealthCheck(
	modeManager *ModeManager,
	healthScoresFn func() map[string]HealthScore,
) *EmergencyModeHealthCheck {
	return &EmergencyModeHealthCheck{
		modeManager:     modeManager,
		healthScoresFn:  healthScoresFn,
		minRecoveryTime: 60 * time.Second,
		recoveryScore:   0.6,
	}
}

// ShouldExitEmergency checks if conditions allow exiting emergency mode.
func (h *EmergencyModeHealthCheck) ShouldExitEmergency() (bool, string) {
	if h.modeManager.Mode() != ModeEmergency {
		return false, "not in emergency mode"
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	// Must have been in emergency for at least minRecoveryTime
	if h.modeManager.Elapsed() < h.minRecoveryTime {
		return false, "minimum recovery time not elapsed"
	}

	if h.healthScoresFn == nil {
		return true, "no health scores to check"
	}

	scores := h.healthScoresFn()
	if len(scores) == 0 {
		return true, "no components monitored"
	}

	// All components must be above recovery score
	belowRecovery := 0
	for _, score := range scores {
		if score.Score < h.recoveryScore {
			belowRecovery++
		}
	}

	if belowRecovery > 0 {
		return false, fmt.Sprintf("%d components still below recovery score %.2f", belowRecovery, h.recoveryScore)
	}

	return true, "all components recovered"
}

// EmergencyActions returns which operations are allowed in emergency mode.
func (h *EmergencyModeHealthCheck) EmergencyActions() map[string]OperationalLevel {
	return map[string]OperationalLevel{
		"routing":        OpLevelEssentialOnly,
		"session_create": OpLevelEssentialOnly,
		"transport_dial": OpLevelEssentialOnly,
		"tunnel_create":  OpLevelNone,
		"plugin_load":    OpLevelNone,
		"config_change":  OpLevelEssentialOnly,
		"metrics_query":  OpLevelAll,
		"health_check":   OpLevelAll,
	}
}

// ──────────────────────────────────────────────
// QuarantineManager
// ──────────────────────────────────────────────

// QuarantineState tracks the quarantine of a component.
type QuarantineState struct {
	Target      string        `json:"target"`
	EnteredAt   time.Time     `json:"entered_at"`
	Duration    time.Duration `json:"duration"`
	Reason      string        `json:"reason"`
	AutoRelease bool          `json:"auto_release"`
}

// QuarantineManager manages component quarantine with automatic release.
type QuarantineManager struct {
	mu            sync.RWMutex
	quarantined   map[string]*QuarantineState
	defaultDur    time.Duration
	checkInterval time.Duration
	ticker        *time.Ticker
	done          chan struct{}
	cancel        context.CancelFunc
	onRelease     func(target string)
}

// NewQuarantineManager creates a quarantine manager.
func NewQuarantineManager(defaultDuration time.Duration) *QuarantineManager {
	if defaultDuration <= 0 {
		defaultDuration = 5 * time.Minute
	}
	return &QuarantineManager{
		quarantined:   make(map[string]*QuarantineState),
		defaultDur:    defaultDuration,
		checkInterval: 30 * time.Second,
		done:          make(chan struct{}),
	}
}

// SetCheckInterval sets the expiry check interval (for testing).
func (m *QuarantineManager) SetCheckInterval(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkInterval = d
	if m.ticker != nil {
		m.ticker.Reset(d)
	}
}

// Quarantine places a component in quarantine.
func (m *QuarantineManager) Quarantine(target string, duration time.Duration, reason string, autoRelease bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if duration <= 0 {
		duration = m.defaultDur
	}

	m.quarantined[target] = &QuarantineState{
		Target:      target,
		EnteredAt:   time.Now(),
		Duration:    duration,
		Reason:      reason,
		AutoRelease: autoRelease,
	}
}

// Release removes a component from quarantine.
func (m *QuarantineManager) Release(target string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.quarantined, target)
}

// IsQuarantined checks if a component is quarantined.
func (m *QuarantineManager) IsQuarantined(target string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.quarantined[target]
	return ok
}

// List returns all quarantined components.
func (m *QuarantineManager) List() []QuarantineState {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]QuarantineState, 0, len(m.quarantined))
	for _, state := range m.quarantined {
		result = append(result, *state)
	}
	return result
}

// OnRelease registers a callback for quarantine release events.
func (m *QuarantineManager) OnRelease(fn func(target string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onRelease = fn
}

// Start begins periodic quarantine expiry checking.
func (m *QuarantineManager) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.mu.RLock()
	interval := m.checkInterval
	m.mu.RUnlock()
	m.ticker = time.NewTicker(interval)

	go func() {
		for {
			select {
			case <-m.ticker.C:
				m.checkExpiry()
			case <-m.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop terminates the expiry checker.
func (m *QuarantineManager) Stop() {
	if m.ticker != nil {
		m.ticker.Stop()
	}
	if m.cancel != nil {
		m.cancel()
	}
	close(m.done)
}

func (m *QuarantineManager) checkExpiry() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	for target, state := range m.quarantined {
		if state.AutoRelease && now.Sub(state.EnteredAt) >= state.Duration {
			if m.onRelease != nil {
				m.onRelease(target)
			}
			delete(m.quarantined, target)
		}
	}
}

// ──────────────────────────────────────────────
// ModeAwareHealthMonitor
// ──────────────────────────────────────────────

// ModeAwareHealthMonitor wraps a healthMonitor with mode awareness.
// It adjusts probe intervals and thresholds based on the current system mode.
type ModeAwareHealthMonitor struct {
	monitor        *healthMonitor
	modeManager    *ModeManager
	safeInterval   time.Duration
	emergInterval  time.Duration
	normalInterval time.Duration
}

// NewModeAwareHealthMonitor creates a mode-aware health monitor.
func NewModeAwareHealthMonitor(
	monitor *healthMonitor,
	modeManager *ModeManager,
	normalInterval time.Duration,
	safeInterval time.Duration,
	emergInterval time.Duration,
) *ModeAwareHealthMonitor {
	if normalInterval <= 0 {
		normalInterval = 10 * time.Second
	}
	if safeInterval <= 0 {
		safeInterval = 5 * time.Second
	}
	if emergInterval <= 0 {
		emergInterval = 1 * time.Second
	}
	return &ModeAwareHealthMonitor{
		monitor:        monitor,
		modeManager:    modeManager,
		normalInterval: normalInterval,
		safeInterval:   safeInterval,
		emergInterval:  emergInterval,
	}
}

// UpdateInterval adjusts the health monitor interval based on current mode.
func (m *ModeAwareHealthMonitor) UpdateInterval() {
	switch m.modeManager.Mode() {
	case ModeNormal:
		m.monitor.mu.Lock()
		m.monitor.interval = m.normalInterval
		m.monitor.mu.Unlock()
	case ModeSafe:
		m.monitor.mu.Lock()
		m.monitor.interval = m.safeInterval
		m.monitor.mu.Unlock()
	case ModeEmergency, ModeRecovery:
		m.monitor.mu.Lock()
		m.monitor.interval = m.emergInterval
		m.monitor.mu.Unlock()
	}
}
