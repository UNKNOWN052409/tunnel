package router

import (
	"context"
	"fmt"
	"sync"
)

// PolicyDecisionWeight returns the numeric adjustment for a policy decision.
func PolicyDecisionWeight(d PolicyDecision) float64 {
	switch d {
	case PolicyDeny:
		return -1000.0 // route is eliminated
	case PolicyAllow:
		return 0.0 // no adjustment
	case PolicyPrefer:
		return 0.3 // score bonus
	case PolicyAvoid:
		return -0.3 // score penalty
	default:
		return 0.0
	}
}

// RoutingPolicy is the interface that all policies must implement.
type RoutingPolicy interface {
	// Name returns the policy name.
	Name() string
	// Evaluate checks a route against this policy and returns a decision.
	Evaluate(ctx context.Context, route Route, pc PolicyContext) (PolicyDecision, string)
}

// PolicyEngine manages a chain of routing policies and evaluates routes against them.
type PolicyEngine struct {
	mu       sync.RWMutex
	policies []RoutingPolicy
	traceFn  TraceCallback
}

// NewPolicyEngine creates a new policy engine.
func NewPolicyEngine() *PolicyEngine {
	return &PolicyEngine{}
}

// SetTraceCallback sets the trace callback for policy decisions.
func (pe *PolicyEngine) SetTraceCallback(fn TraceCallback) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.traceFn = fn
}

// AddPolicy appends a policy to the end of the chain.
func (pe *PolicyEngine) AddPolicy(p RoutingPolicy) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.policies = append(pe.policies, p)
}

// RemovePolicy removes the first policy with the given name.
func (pe *PolicyEngine) RemovePolicy(name string) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	for i, p := range pe.policies {
		if p.Name() == name {
			pe.policies = append(pe.policies[:i], pe.policies[i+1:]...)
			return
		}
	}
}

// ClearPolicies removes all policies.
func (pe *PolicyEngine) ClearPolicies() {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.policies = nil
}

// Policies returns a copy of the current policy list.
func (pe *PolicyEngine) Policies() []RoutingPolicy {
	pe.mu.RLock()
	defer pe.mu.RUnlock()
	result := make([]RoutingPolicy, len(pe.policies))
	copy(result, pe.policies)
	return result
}

// Evaluate runs all policies against the route. Returns:
//   - decisionDenied: true if any policy denies the route
//   - effectiveDecision: the final combined decision
//   - reasons: all policy reasons
func (pe *PolicyEngine) Evaluate(ctx context.Context, route Route, pc PolicyContext) (denied bool, effectiveDecision PolicyDecision, reasons []string) {
	pe.mu.RLock()
	policies := make([]RoutingPolicy, len(pe.policies))
	copy(policies, pe.policies)
	pe.mu.RUnlock()

	denied = false
	effectiveDecision = PolicyAllow

	for _, p := range policies {
		decision, reason := p.Evaluate(ctx, route, pc)

		// Emit trace event
		pe.traceEvent(TraceEvent{
			Type:     "policy_decision",
			RouteID:  string(route.ID),
			Decision: decision.String(),
			Reason:   reason,
		})

		reasons = append(reasons, fmt.Sprintf("%s: %s (%s)", p.Name(), decision.String(), reason))

		switch decision {
		case PolicyDeny:
			denied = true
			effectiveDecision = PolicyDeny
		case PolicyPrefer:
			if effectiveDecision == PolicyAllow {
				effectiveDecision = PolicyPrefer
			}
		case PolicyAvoid:
			if effectiveDecision != PolicyDeny {
				effectiveDecision = PolicyAvoid
			}
		}
	}

	return denied, effectiveDecision, reasons
}

func (pe *PolicyEngine) traceEvent(evt TraceEvent) {
	pe.mu.RLock()
	fn := pe.traceFn
	pe.mu.RUnlock()
	if fn != nil {
		evt.Timestamp = timeNow()
		fn(evt)
	}
}

// --- Built-in Policies ---

// StaticPolicy allows or denies specific routes by ID.
type StaticPolicy struct {
	name       string
	allowList  map[RouteID]bool
	denyList   map[RouteID]bool
	defaultDeny bool
}

// NewStaticPolicy creates a static policy.
// If defaultDeny is true, only explicitly allowed routes pass.
func NewStaticPolicy(name string, defaultDeny bool) *StaticPolicy {
	return &StaticPolicy{
		name:        name,
		allowList:   make(map[RouteID]bool),
		denyList:    make(map[RouteID]bool),
		defaultDeny: defaultDeny,
	}
}

// Allow adds a route ID to the allow list.
func (p *StaticPolicy) Allow(id RouteID) {
	p.allowList[id] = true
	delete(p.denyList, id)
}

// Deny adds a route ID to the deny list.
func (p *StaticPolicy) Deny(id RouteID) {
	p.denyList[id] = true
	delete(p.allowList, id)
}

func (p *StaticPolicy) Name() string { return p.name }

func (p *StaticPolicy) Evaluate(_ context.Context, route Route, _ PolicyContext) (PolicyDecision, string) {
	if p.denyList[route.ID] {
		return PolicyDeny, "route explicitly denied"
	}
	if p.allowList[route.ID] {
		return PolicyAllow, "route explicitly allowed"
	}
	if p.defaultDeny {
		return PolicyDeny, "route not in allow list (default deny)"
	}
	return PolicyAllow, "no matching static rule (default allow)"
}

// PriorityPolicy enforces a minimum priority floor.
type PriorityPolicy struct {
	name         string
	minPriority  int
}

// NewPriorityPolicy creates a priority policy with a minimum priority floor.
func NewPriorityPolicy(name string, minPriority int) *PriorityPolicy {
	return &PriorityPolicy{
		name:        name,
		minPriority: minPriority,
	}
}

func (p *PriorityPolicy) Name() string { return p.name }

func (p *PriorityPolicy) Evaluate(_ context.Context, route Route, _ PolicyContext) (PolicyDecision, string) {
	if route.Priority < p.minPriority {
		return PolicyDeny, fmt.Sprintf("priority %d below minimum %d", route.Priority, p.minPriority)
	}
	return PolicyAllow, fmt.Sprintf("priority %d meets minimum %d", route.Priority, p.minPriority)
}

// CapabilityPolicy requires specific capabilities.
type CapabilityPolicy struct {
	name         string
	requiredCaps []string
	matchAll     bool // true = all required caps must match; false = any
}

// NewCapabilityPolicy creates a capability policy.
func NewCapabilityPolicy(name string, requiredCaps []string, matchAll bool) *CapabilityPolicy {
	return &CapabilityPolicy{
		name:         name,
		requiredCaps: requiredCaps,
		matchAll:     matchAll,
	}
}

func (p *CapabilityPolicy) Name() string { return p.name }

func (p *CapabilityPolicy) Evaluate(_ context.Context, route Route, _ PolicyContext) (PolicyDecision, string) {
	if len(p.requiredCaps) == 0 {
		return PolicyAllow, "no capabilities required"
	}

	if p.matchAll {
		if route.HasAllCapabilities(p.requiredCaps) {
			return PolicyAllow, "route has all required capabilities"
		}
		return PolicyDeny, "route missing required capabilities"
	}

	if route.HasAnyCapability(p.requiredCaps) {
		return PolicyAllow, "route has at least one required capability"
	}
	return PolicyDeny, "route has none of the required capabilities"
}

// SecurityPolicy enforces a minimum security level.
type SecurityPolicy struct {
	name          string
	minLevel      SecurityLevel
}

// NewSecurityPolicy creates a security policy.
func NewSecurityPolicy(name string, minLevel SecurityLevel) *SecurityPolicy {
	return &SecurityPolicy{
		name:     name,
		minLevel: minLevel,
	}
}

func (p *SecurityPolicy) Name() string { return p.name }

func (p *SecurityPolicy) Evaluate(_ context.Context, route Route, _ PolicyContext) (PolicyDecision, string) {
	if route.SecurityLevel < p.minLevel {
		return PolicyDeny, fmt.Sprintf("security level %s below minimum %s", route.SecurityLevel, p.minLevel)
	}
	return PolicyAllow, fmt.Sprintf("security level %s meets minimum %s", route.SecurityLevel, p.minLevel)
}

// AdministrativePolicy supports maintenance mode, route draining, and tenant isolation.
type AdministrativePolicy struct {
	name            string
	drainingRoutes  map[RouteID]bool
	tenantAllowList map[string]map[RouteID]bool
}

// NewAdministrativePolicy creates an administrative policy.
func NewAdministrativePolicy(name string) *AdministrativePolicy {
	return &AdministrativePolicy{
		name:            name,
		drainingRoutes:  make(map[RouteID]bool),
		tenantAllowList: make(map[string]map[RouteID]bool),
	}
}

// Drain marks a route as draining (no new traffic).
func (p *AdministrativePolicy) Drain(id RouteID) {
	p.drainingRoutes[id] = true
}

// AllowTenantRoute grants a tenant access to a route.
func (p *AdministrativePolicy) AllowTenantRoute(tenant string, id RouteID) {
	if p.tenantAllowList[tenant] == nil {
		p.tenantAllowList[tenant] = make(map[RouteID]bool)
	}
	p.tenantAllowList[tenant][id] = true
}

func (p *AdministrativePolicy) Name() string { return p.name }

func (p *AdministrativePolicy) Evaluate(_ context.Context, route Route, pc PolicyContext) (PolicyDecision, string) {
	// Check maintenance/draining state
	if p.drainingRoutes[route.ID] {
		return PolicyDeny, "route is in maintenance mode (draining)"
	}

	// Check tenant isolation
	if pc.TenantID != "" {
		allowed, exists := p.tenantAllowList[pc.TenantID]
		if exists {
			if !allowed[route.ID] {
				return PolicyDeny, fmt.Sprintf("tenant %s not allowed on route %s", pc.TenantID, route.ID)
			}
			return PolicyAllow, fmt.Sprintf("tenant %s allowed on route %s", pc.TenantID, route.ID)
		}
	}

	return PolicyAllow, "no administrative restrictions apply"
}
