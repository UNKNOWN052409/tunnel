package router

import (
	"context"
	"math"
	"sort"
	"sync"
)

// ScoringWeights configures the relative importance of each routing factor.
type ScoringWeights struct {
	PriorityWeight    float64
	CostWeight        float64
	LatencyWeight     float64
	ReliabilityWeight float64
	SecurityWeight    float64
	HealthWeight      float64
}

// DefaultScoringWeights returns sensible defaults.
func DefaultScoringWeights() ScoringWeights {
	return ScoringWeights{
		PriorityWeight:    0.20,
		CostWeight:        0.15,
		LatencyWeight:     0.15,
		ReliabilityWeight: 0.25,
		SecurityWeight:    0.15,
		HealthWeight:      0.10,
	}
}

// SelectionStrategy defines how routes are scored and ranked.
type SelectionStrategy int8

const (
	StrategyBalanced     SelectionStrategy = 0
	StrategyLatencyFirst SelectionStrategy = 1
	StrategyCostFirst    SelectionStrategy = 2
	StrategyCapabilityMax SelectionStrategy = 3
	StrategySecureOnly   SelectionStrategy = 4
	StrategyFailoverOrder SelectionStrategy = 5
)

// RouteSelectionEngine selects routes based on requirements and policies.
type RouteSelectionEngine struct {
	mu        sync.RWMutex
	weights   ScoringWeights
	strategy  SelectionStrategy
	registry  *RouteRegistry
}

// NewRouteSelectionEngine creates a new selection engine.
func NewRouteSelectionEngine(registry *RouteRegistry) *RouteSelectionEngine {
	return &RouteSelectionEngine{
		weights:  DefaultScoringWeights(),
		strategy: StrategyBalanced,
		registry: registry,
	}
}

// SetWeights updates the scoring weights.
func (e *RouteSelectionEngine) SetWeights(w ScoringWeights) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.weights = w
}

// SetStrategy sets the selection strategy.
func (e *RouteSelectionEngine) SetStrategy(s SelectionStrategy) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.strategy = s
}

// Select returns the best route matching the requirements.
func (e *RouteSelectionEngine) Select(ctx context.Context, req RouteRequirements) (*Route, error) {
	routes, err := e.SelectN(ctx, req, 1)
	if err != nil {
		return nil, err
	}
	if len(routes) == 0 {
		return nil, ErrNoRouteAvailable
	}
	return routes[0], nil
}

// SelectN returns the top N routes matching the requirements.
func (e *RouteSelectionEngine) SelectN(ctx context.Context, req RouteRequirements, n int) ([]*Route, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	e.mu.RLock()
	weights := e.weights
	strategy := e.strategy
	e.mu.RUnlock()

	// Get all routes from registry
	allRoutes := e.registry.List(nil)
	if len(allRoutes) == 0 {
		return nil, ErrNoRouteAvailable
	}

	// Step 1: Filter by requirements
	var candidates []*Route
	for _, route := range allRoutes {
		if !e.meetsRequirements(route, req) {
			continue
		}
		candidates = append(candidates, route)
	}

	if len(candidates) == 0 {
		return nil, ErrNoRouteAvailable
	}

	// Step 2: Apply strategy-specific weights
	effectiveWeights := weights
	switch strategy {
	case StrategyLatencyFirst:
		effectiveWeights = ScoringWeights{
			LatencyWeight:     0.50,
			ReliabilityWeight: 0.20,
			PriorityWeight:    0.10,
			CostWeight:        0.10,
			SecurityWeight:    0.05,
			HealthWeight:      0.05,
		}
	case StrategyCostFirst:
		effectiveWeights = ScoringWeights{
			CostWeight:        0.50,
			ReliabilityWeight: 0.20,
			PriorityWeight:    0.10,
			LatencyWeight:     0.10,
			SecurityWeight:    0.05,
			HealthWeight:      0.05,
		}
	case StrategyCapabilityMax:
		effectiveWeights = ScoringWeights{
			ReliabilityWeight: 0.30,
			SecurityWeight:    0.25,
			PriorityWeight:    0.20,
			CostWeight:        0.10,
			LatencyWeight:     0.10,
			HealthWeight:      0.05,
		}
	case StrategySecureOnly:
		effectiveWeights = ScoringWeights{
			SecurityWeight:    0.40,
			ReliabilityWeight: 0.25,
			PriorityWeight:    0.15,
			CostWeight:        0.10,
			LatencyWeight:     0.05,
			HealthWeight:      0.05,
		}
	case StrategyFailoverOrder:
		effectiveWeights = ScoringWeights{
			PriorityWeight:    0.40,
			ReliabilityWeight: 0.25,
			HealthWeight:      0.20,
			CostWeight:        0.10,
			LatencyWeight:     0.05,
			SecurityWeight:    0.00,
		}
	}

	// Step 3: Score each candidate
	maxPriority := 1
	maxCost := 1.0
	maxLatency := 1.0
	maxSecurity := 1.0

	for _, route := range candidates {
		if route.Priority > maxPriority {
			maxPriority = route.Priority
		}
		if route.Cost > maxCost {
			maxCost = route.Cost
		}
		if float64(route.Latency) > maxLatency {
			maxLatency = float64(route.Latency)
		}
		if float64(route.SecurityLevel) > maxSecurity {
			maxSecurity = float64(route.SecurityLevel)
		}
	}

	if maxPriority <= 0 {
		maxPriority = 1
	}
	if maxCost <= 0 {
		maxCost = 1
	}
	if maxLatency <= 0 {
		maxLatency = 1
	}
	if maxSecurity <= 0 {
		maxSecurity = 1
	}

	for _, route := range candidates {
		score := 0.0

		// Normalized priority: higher is better
		pNorm := float64(route.Priority) / float64(maxPriority)
		score += effectiveWeights.PriorityWeight * pNorm

		// Normalized cost: lower is better
		cNorm := 1.0 - (route.Cost / maxCost)
		score += effectiveWeights.CostWeight * cNorm

		// Normalized latency: lower is better
		lNorm := 1.0 - (float64(route.Latency) / maxLatency)
		score += effectiveWeights.LatencyWeight * lNorm

		// Reliability: directly used (0.0–1.0)
		score += effectiveWeights.ReliabilityWeight * route.Reliability

		// Normalized security level
		sNorm := float64(route.SecurityLevel) / maxSecurity
		score += effectiveWeights.SecurityWeight * sNorm

		// Health: use state-based heuristic
		healthScore := 1.0
		if route.State == RouteFailed {
			healthScore = 0.0
		} else if route.State == RouteDraining {
			healthScore = 0.3
		} else if route.State == RouteInactive {
			healthScore = 0.1
		}
		score += effectiveWeights.HealthWeight * healthScore

		route.Score = math.Round(score*1000) / 1000
	}

	// Step 4: Sort by score descending
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Score > candidates[j].Score
	})

	// Step 5: Return top N
	if n > 0 && n < len(candidates) {
		candidates = candidates[:n]
	}

	return candidates, nil
}

// ValidateRequirements checks if the given requirements are valid.
func (e *RouteSelectionEngine) ValidateRequirements(req RouteRequirements) error {
	if req.MaxCost < 0 {
		return ErrInvalidRequirements
	}
	if len(req.RequiredCapabilities) == 0 && req.MinSecurityLevel == 0 && req.MaxCost == 0 {
		// No constraints means "any route" — valid
	}
	return nil
}

func (e *RouteSelectionEngine) meetsRequirements(route *Route, req RouteRequirements) bool {
	// Must be active
	if route.State != RouteActive {
		return false
	}

	// Required capabilities (all must match)
	if len(req.RequiredCapabilities) > 0 {
		if !route.HasAllCapabilities(req.RequiredCapabilities) {
			return false
		}
	}

	// Minimum security level
	if route.SecurityLevel < req.MinSecurityLevel {
		return false
	}

	// Maximum cost
	if req.MaxCost > 0 && route.Cost > req.MaxCost {
		return false
	}

	// Preferred transport (optional, non-binding)
	if req.PreferredTransport != "" && route.TransportHint != "" {
		if route.TransportHint != req.PreferredTransport {
			return false
		}
	}

	// Minimum priority
	if req.MinPriority > 0 && route.Priority < req.MinPriority {
		return false
	}

	// Maximum latency
	if req.MaxLatency > 0 && route.Latency > req.MaxLatency {
		return false
	}

	return true
}
