package router

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"time"
)

// FallbackConfig configures the fallback engine behavior.
type FallbackConfig struct {
	BaseBackoff       time.Duration
	MaxBackoff        time.Duration
	BackoffMultiplier float64
	JitterFraction    float64
	CooldownPeriod    time.Duration
	MaxRetries        int
}

// DefaultFallbackConfig returns sensible defaults.
func DefaultFallbackConfig() FallbackConfig {
	return FallbackConfig{
		BaseBackoff:       1 * time.Second,
		MaxBackoff:        60 * time.Second,
		BackoffMultiplier: 2.0,
		JitterFraction:    0.1, // ±10%
		CooldownPeriod:    30 * time.Second,
		MaxRetries:        5,
	}
}

// FallbackState tracks the failover state of a route.
type FallbackState struct {
	RouteID      RouteID
	Attempts     int
	LastAttempt  time.Time
	NextAttempt  time.Time
	IsBackingOff bool
	IsPermanent  bool
}

// FallbackEngine manages route failover with exponential backoff.
type FallbackEngine struct {
	mu       sync.RWMutex
	config   FallbackConfig
	states   map[RouteID]*FallbackState
	registry *RouteRegistry
	selEng   *RouteSelectionEngine
	traceFn  TraceCallback
}

// NewFallbackEngine creates a new fallback engine.
func NewFallbackEngine(config FallbackConfig, registry *RouteRegistry, selEng *RouteSelectionEngine) *FallbackEngine {
	return &FallbackEngine{
		config:   config,
		states:   make(map[RouteID]*FallbackState),
		registry: registry,
		selEng:   selEng,
	}
}

// SetTraceCallback sets the trace callback.
func (fe *FallbackEngine) SetTraceCallback(fn TraceCallback) {
	fe.mu.Lock()
	defer fe.mu.Unlock()
	fe.traceFn = fn
}

// SelectWithFallback selects a primary route and prepares fallback alternatives.
// Returns the selected route, a list of fallback routes (if primary fails), and any error.
func (fe *FallbackEngine) SelectWithFallback(ctx context.Context, req RouteRequirements) (*Route, []*Route, error) {
	// Get top routes from selection engine
	routes, err := fe.selEng.SelectN(ctx, req, 5)
	if err != nil {
		return nil, nil, err
	}

	if len(routes) == 0 {
		return nil, nil, ErrNoRouteAvailable
	}

	// Check if the top route is in backoff
	primary := routes[0]
	if fe.IsInBackoff(primary.ID) {
		// Try next available non-backoff route
		for i := 1; i < len(routes); i++ {
			if !fe.IsInBackoff(routes[i].ID) {
				primary = routes[i]
				// Promote this route and push original primary down
				routes[i], routes[0] = routes[0], routes[i]
				break
			}
		}
	}

	// Return the rest (up to 4) as fallbacks
	fallbacks := routes
	if len(fallbacks) > 4 {
		fallbacks = fallbacks[:4]
	}

	return primary, fallbacks, nil
}

// ReportFailure reports a route failure and manages backoff.
// Returns the next route to try (from selection engine) or nil if no fallback available.
func (fe *FallbackEngine) ReportFailure(ctx context.Context, id RouteID, err error, req RouteRequirements) (*Route, error) {
	fe.mu.Lock()

	state, exists := fe.states[id]
	if !exists {
		state = &FallbackState{RouteID: id}
		fe.states[id] = state
	}

	state.Attempts++
	state.LastAttempt = timeNow()

	if state.Attempts >= fe.config.MaxRetries {
		state.IsPermanent = true
		fe.mu.Unlock()

		// Mark route as failed in registry
		_ = fe.registry.UpdateRoute(id, func(r *Route) {
			r.State = RouteFailed
		})

		// Emit trace event
		fe.traceEvent(TraceEvent{
			Type:    "route_failover",
			RouteID: string(id),
			Reason:  "max retries exceeded, route marked failed",
		})
	} else {
		// Calculate backoff
		backoff := fe.config.BaseBackoff
		for i := 0; i < state.Attempts; i++ {
			backoff = time.Duration(float64(backoff) * fe.config.BackoffMultiplier)
		}
		if backoff > fe.config.MaxBackoff {
			backoff = fe.config.MaxBackoff
		}

		// Apply jitter
		jitter := time.Duration(float64(backoff) * fe.config.JitterFraction * (2*rand.Float64() - 1))
		backoff += jitter
		if backoff < 0 {
			backoff = 0
		}

		state.NextAttempt = timeNow().Add(backoff)
		state.IsBackingOff = true
		fe.mu.Unlock()

		// Emit trace event
		failReason := "failure"
		if err != nil {
			failReason = err.Error()
		}
		fe.traceEvent(TraceEvent{
			Type:    "route_failover",
			RouteID: string(id),
			Reason:  failReason,
			Details: map[string]string{
				"backoff":      backoff.String(),
				"attempt":      formatInt(state.Attempts),
				"max_attempts": formatInt(fe.config.MaxRetries),
			},
		})
	}

	// Try next available route
	primary, _, err := fe.SelectWithFallback(ctx, req)
	return primary, err
}

// IsInBackoff checks if a route is currently in backoff state.
func (fe *FallbackEngine) IsInBackoff(id RouteID) bool {
	fe.mu.RLock()
	defer fe.mu.RUnlock()

	state, exists := fe.states[id]
	if !exists {
		return false
	}
	if state.IsPermanent {
		return true
	}
	if state.IsBackingOff && timeNow().Before(state.NextAttempt) {
		return true
	}
	return false
}

// ResetBackoff clears the backoff state for a route, typically after recovery.
func (fe *FallbackEngine) ResetBackoff(id RouteID) {
	fe.mu.Lock()
	delete(fe.states, id)
	fe.mu.Unlock()

	// Restore route to active
	_ = fe.registry.UpdateRoute(id, func(r *Route) {
		r.State = RouteActive
	})

	fe.traceEvent(TraceEvent{
		Type:     "route_health_change",
		RouteID:  string(id),
		OldState: "failed",
		NewState: "active",
	})
}

// GetBackoffState returns the current backoff state for a route (for observability).
func (fe *FallbackEngine) GetBackoffState(id RouteID) (FallbackState, bool) {
	fe.mu.RLock()
	defer fe.mu.RUnlock()
	state, ok := fe.states[id]
	if !ok {
		return FallbackState{}, false
	}
	return *state, true
}

// BackoffCounts returns a map of route IDs to their current attempt counts.
func (fe *FallbackEngine) BackoffCounts() map[RouteID]int {
	fe.mu.RLock()
	defer fe.mu.RUnlock()
	result := make(map[RouteID]int, len(fe.states))
	for id, state := range fe.states {
		result[id] = state.Attempts
	}
	return result
}

func (fe *FallbackEngine) traceEvent(evt TraceEvent) {
	fe.mu.RLock()
	fn := fe.traceFn
	fe.mu.RUnlock()
	if fn != nil {
		evt.Timestamp = timeNow()
		fn(evt)
	}
}

// --- Relay Registry ---

// RelayRegistry stores and selects relays.
type RelayRegistry struct {
	mu     sync.RWMutex
	relays map[string]*Relay
}

// NewRelayRegistry creates a new relay registry.
func NewRelayRegistry() *RelayRegistry {
	return &RelayRegistry{
		relays: make(map[string]*Relay),
	}
}

// Register adds or updates a relay.
func (rr *RelayRegistry) Register(relay *Relay) {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	if relay.Tags == nil {
		relay.Tags = make(map[string]string)
	}
	rr.relays[relay.ID] = relay
}

// Unregister removes a relay.
func (rr *RelayRegistry) Unregister(id string) error {
	rr.mu.Lock()
	defer rr.mu.Unlock()
	if _, ok := rr.relays[id]; !ok {
		return ErrRelayNotFound
	}
	delete(rr.relays, id)
	return nil
}

// Lookup returns a relay by ID.
func (rr *RelayRegistry) Lookup(id string) (*Relay, bool) {
	rr.mu.RLock()
	defer rr.mu.RUnlock()
	r, ok := rr.relays[id]
	if !ok {
		return nil, false
	}
	cp := *r
	return &cp, true
}

// List returns all relays.
func (rr *RelayRegistry) List(filter *RelayFilter) []*Relay {
	rr.mu.RLock()
	defer rr.mu.RUnlock()

	var result []*Relay
	for _, r := range rr.relays {
		if filter != nil && !rr.matchFilter(r, filter) {
			continue
		}
		cp := *r
		result = append(result, &cp)
	}
	return result
}

// FindBest returns the best relay matching given capabilities, scored by:
// capability match (required), latency (lower better), priority (higher better).
func (rr *RelayRegistry) FindBest(requiredCaps []string) *Relay {
	rr.mu.RLock()
	defer rr.mu.RUnlock()

	var candidates []*Relay
	for _, r := range rr.relays {
		if !r.Health.Alive {
			continue
		}
		if len(requiredCaps) > 0 {
			hasAll := true
			for _, cap := range requiredCaps {
				found := false
				for _, rc := range r.Capabilities {
					if rc == cap {
						found = true
						break
					}
				}
				if !found {
					hasAll = false
					break
				}
			}
			if !hasAll {
				continue
			}
		}
		candidates = append(candidates, r)
	}

	if len(candidates) == 0 {
		return nil
	}

	// Score: priority normalized + latency normalized
	// Higher score = better
	maxPriority := 1
	maxLatency := float64(1 * time.Second)
	for _, r := range candidates {
		if r.Priority > maxPriority {
			maxPriority = r.Priority
		}
		if r.Latency > time.Duration(maxLatency) {
			maxLatency = float64(r.Latency)
		}
	}

	best := candidates[0]
	bestScore := 0.0
	for _, r := range candidates {
		pScore := float64(r.Priority) / float64(maxPriority)
		lScore := 1.0 - (float64(r.Latency) / maxLatency)
		score := 0.6*pScore + 0.4*math.Max(0, lScore)
		if score > bestScore {
			bestScore = score
			best = r
		}
	}

	cp := *best
	return &cp
}

func (rr *RelayRegistry) matchFilter(relay *Relay, filter *RelayFilter) bool {
	if filter.Capability != "" {
		has := false
		for _, c := range relay.Capabilities {
			if c == filter.Capability {
				has = true
				break
			}
		}
		if !has {
			return false
		}
	}
	if filter.MinLatency > 0 && relay.Latency < filter.MinLatency {
		return false
	}
	if filter.MaxLatency > 0 && relay.Latency > filter.MaxLatency {
		return false
	}
	if filter.MinHealth && !relay.Health.Alive {
		return false
	}
	return true
}

// formatInt is a helper to avoid strconv import.
func formatInt(n int) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		d := n % 10
		digits = string(rune('0'+d)) + digits
		n /= 10
	}
	return digits
}
