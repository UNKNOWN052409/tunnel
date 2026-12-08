package router

import (
	"context"
	"sync"
	"time"
)

// RoutingEngine is the top-level API for the Network Intelligence & Routing Layer.
// It wires together RouteRegistry, RouteSelectionEngine, PolicyEngine, FallbackEngine,
// and PathManager into a single coherent interface.
type RoutingEngine struct {
	mu          sync.RWMutex
	registry    *RouteRegistry
	selection   *RouteSelectionEngine
	policy      *PolicyEngine
	fallback    *FallbackEngine
	pathMgr     *PathManager
	relays      *RelayRegistry
	traceFn     TraceCallback
	decisionLog []TraceEvent
	maxLogSize  int
}

// NewRoutingEngine creates a new routing engine with all subsystems.
func NewRoutingEngine() *RoutingEngine {
	registry := NewRouteRegistry()
	selection := NewRouteSelectionEngine(registry)
	fallbackCfg := DefaultFallbackConfig()
	pathCfg := DefaultPathManagerConfig()

	re := &RoutingEngine{
		registry:   registry,
		selection:  selection,
		policy:     NewPolicyEngine(),
		relays:     NewRelayRegistry(),
		maxLogSize: 1000,
	}

	re.fallback = NewFallbackEngine(fallbackCfg, registry, selection)
	re.pathMgr = NewPathManager(pathCfg)

	// Wire trace callbacks
	re.policy.SetTraceCallback(re.trace)
	re.fallback.SetTraceCallback(re.trace)
	re.pathMgr.SetTraceCallback(re.trace)

	return re
}

// Route performs a one-shot routing decision: select the best route for the given
// requirements, passing it through the policy engine and fallback logic.
func (re *RoutingEngine) Route(ctx context.Context, req RouteRequirements) (*Route, *Path, error) {
	start := timeNow()

	// Validate requirements
	if err := re.selection.ValidateRequirements(req); err != nil {
		return nil, nil, err
	}

	// Select with fallback
	route, fallbacks, err := re.fallback.SelectWithFallback(ctx, req)
	if err != nil {
		re.trace(TraceEvent{
			Type:   "route_selected",
			Reason: err.Error(),
		})
		return nil, nil, err
	}

	decision, reasons, err := re.evaluateRoutePolicy(ctx, route)
	if err != nil {
		return nil, nil, err
	}

	// Apply prefer/avoid adjustments to score
	if decision == PolicyPrefer {
		route.Score += 0.3
	} else if decision == PolicyAvoid {
		route.Score -= 0.3
	}

	// Create a path for this route
	path := re.pathMgr.CreatePath(route.ID, "", "router", false)
	if err := re.pathMgr.SetActive(path.ID); err != nil {
		return nil, nil, err
	}

	decisionLatency := time.Since(start)
	re.trace(TraceEvent{
		Type:     "route_selected",
		RouteID:  string(route.ID),
		PathID:   string(path.ID),
		Score:    route.Score,
		Decision: decision.String(),
		Reason:   "routing decision completed",
		Latency:  decisionLatency,
		Details: map[string]string{
			"fallback_count": formatInt(len(fallbacks)),
			"policy_count":   formatInt(len(reasons)),
		},
	})

	return route, path, nil
}

// StartRoute creates a managed route with automatic failover.
// The returned path is monitored and will automatically fail over to
// alternate routes if the primary fails.
func (re *RoutingEngine) StartRoute(ctx context.Context, req RouteRequirements) (*Route, *Path, error) {
	route, path, err := re.Route(ctx, req)
	if err != nil {
		return nil, nil, err
	}

	// Mark the path as non-preemptible since it's managed
	path.Preemptible = false

	return route, path, nil
}

// RegisterRoute adds a route to the registry.
func (re *RoutingEngine) RegisterRoute(route *Route) error {
	return re.registry.Register(route)
}

// UnregisterRoute removes a route from the registry.
func (re *RoutingEngine) UnregisterRoute(id RouteID) error {
	return re.registry.Unregister(id)
}

// GetRoute looks up a route by ID.
func (re *RoutingEngine) GetRoute(id RouteID) (*Route, bool) {
	return re.registry.Lookup(id)
}

// ListRoutes returns all routes matching the filter.
func (re *RoutingEngine) ListRoutes(filter *RouteFilter) []*Route {
	return re.registry.List(filter)
}

// RegisterRelay adds a relay to the registry.
func (re *RoutingEngine) RegisterRelay(relay *Relay) {
	re.relays.Register(relay)
}

// UnregisterRelay removes a relay.
func (re *RoutingEngine) UnregisterRelay(id string) error {
	return re.relays.Unregister(id)
}

// GetRelay looks up a relay by ID.
func (re *RoutingEngine) GetRelay(id string) (*Relay, bool) {
	return re.relays.Lookup(id)
}

// FindBestRelay returns the best relay for given capabilities.
func (re *RoutingEngine) FindBestRelay(caps []string) *Relay {
	return re.relays.FindBest(caps)
}

// AddPolicy adds a routing policy.
func (re *RoutingEngine) AddPolicy(p RoutingPolicy) {
	re.policy.AddPolicy(p)
}

// RemovePolicy removes a policy by name.
func (re *RoutingEngine) RemovePolicy(name string) {
	re.policy.RemovePolicy(name)
}

// GetPolicies returns all registered policies.
func (re *RoutingEngine) Policies() []RoutingPolicy {
	return re.policy.Policies()
}

// evaluateRoutePolicy keeps initial selection and failover on the same policy gate.
func (re *RoutingEngine) evaluateRoutePolicy(ctx context.Context, route *Route) (PolicyDecision, []string, error) {
	denied, decision, reasons := re.policy.Evaluate(ctx, *route, PolicyContext{OperationType: "route"})
	if denied {
		re.trace(TraceEvent{
			Type:     "route_selected",
			RouteID:  string(route.ID),
			Decision: "denied",
			Reason:   "policy rejection",
		})
		return decision, reasons, ErrPolicyRejected
	}
	return decision, reasons, nil
}

// ReportRouteFailure reports a failure and activates a policy-allowed fallback.
func (re *RoutingEngine) ReportRouteFailure(ctx context.Context, id RouteID, err error, req RouteRequirements) (*Route, error) {
	if err2 := re.selection.ValidateRequirements(req); err2 != nil {
		return nil, err2
	}
	if err2 := ctx.Err(); err2 != nil {
		return nil, err2
	}
	route, err2 := re.fallback.ReportFailure(ctx, id, err, req)
	if err2 != nil {
		return nil, err2
	}

	if _, _, policyErr := re.evaluateRoutePolicy(ctx, route); policyErr != nil {
		return nil, policyErr
	}

	// Fail closed on a denied candidate; searching later candidates is separate.
	path := re.pathMgr.CreatePath(route.ID, "", "router", false)
	if err2 := re.pathMgr.SetActive(path.ID); err2 != nil {
		return nil, err2
	}

	return route, nil
}

// ResetRouteBackoff clears backoff state for a route.
func (re *RoutingEngine) ResetRouteBackoff(id RouteID) {
	re.fallback.ResetBackoff(id)
}

// ListPaths returns all active paths.
func (re *RoutingEngine) ListPaths(routeID RouteID) []*Path {
	return re.pathMgr.ListPaths(routeID)
}

// GetPath returns a path by ID.
func (re *RoutingEngine) GetPath(id PathID) (*Path, bool) {
	return re.pathMgr.GetPath(id)
}

// ClosePath closes an active path.
func (re *RoutingEngine) ClosePath(id PathID) error {
	return re.pathMgr.ClosePath(id)
}

// ActiveRouteCount returns the number of active paths.
func (re *RoutingEngine) ActiveRouteCount() int {
	return re.pathMgr.ActiveCount()
}

// SetSelectionStrategy changes the route selection strategy.
func (re *RoutingEngine) SetSelectionStrategy(s SelectionStrategy) {
	re.selection.SetStrategy(s)
}

// SetTraceCallback sets the global trace callback.
func (re *RoutingEngine) SetTraceCallback(fn TraceCallback) {
	re.mu.Lock()
	defer re.mu.Unlock()
	re.traceFn = fn
}

// RecentDecisions returns recent routing decisions for observability.
func (re *RoutingEngine) RecentDecisions() []TraceEvent {
	re.mu.RLock()
	defer re.mu.RUnlock()
	result := make([]TraceEvent, len(re.decisionLog))
	copy(result, re.decisionLog)
	return result
}

// Routes returns all registered routes.
func (re *RoutingEngine) Routes() []*Route {
	return re.registry.List(nil)
}

// SetRoutePriority updates the priority of a route.
func (re *RoutingEngine) SetRoutePriority(id string, priority int) error {
	return re.registry.UpdateRoute(RouteID(id), func(r *Route) {
		r.Priority = priority
	})
}

// BlockRoute marks a route as blocked.
func (re *RoutingEngine) BlockRoute(id string) error {
	return re.registry.UpdateRoute(RouteID(id), func(r *Route) {
		r.State = 1 // Inactive/blocked
	})
}

// Stop gracefully shuts down the routing engine.
func (re *RoutingEngine) Stop() {
	re.pathMgr.Stop()
}

// RouteRegistry returns the underlying route registry (for advanced use).
func (re *RoutingEngine) RouteRegistry() *RouteRegistry {
	return re.registry
}

// PathManager returns the underlying path manager.
func (re *RoutingEngine) PathManager() *PathManager {
	return re.pathMgr
}

// FallbackEngine returns the underlying fallback engine.
func (re *RoutingEngine) FallbackEngine() *FallbackEngine {
	return re.fallback
}

// RelayRegistry returns the relay registry.
func (re *RoutingEngine) RelayRegistry() *RelayRegistry {
	return re.relays
}

func (re *RoutingEngine) trace(evt TraceEvent) {
	re.mu.Lock()
	// Append to decision log, respecting max size
	re.decisionLog = append(re.decisionLog, evt)
	if len(re.decisionLog) > re.maxLogSize {
		re.decisionLog = re.decisionLog[len(re.decisionLog)-re.maxLogSize:]
	}
	fn := re.traceFn
	re.mu.Unlock()

	if fn != nil {
		fn(evt)
	}
}
