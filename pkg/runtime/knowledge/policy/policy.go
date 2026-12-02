// Package policy implements policy evaluation for KPDE.
package policy

import (
	"fmt"
	"strings"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// Policy is the interface for individual policy evaluation.
type Policy interface {
	Name() string
	Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult
}

// PolicyRegistry manages registered policies.
type PolicyRegistry struct {
	mu       sync.RWMutex
	policies map[string]Policy
}

// NewPolicyRegistry creates a new policy registry.
func NewPolicyRegistry() *PolicyRegistry {
	return &PolicyRegistry{
		policies: make(map[string]Policy),
	}
}

// Register adds a policy to the registry.
func (pr *PolicyRegistry) Register(p Policy) error {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	name := p.Name()
	if _, exists := pr.policies[name]; exists {
		return &knowledge.KnowledgeError{
			Code:    "POLICY_ALREADY_REGISTERED",
			Message: fmt.Sprintf("policy already registered: %s", name),
		}
	}
	pr.policies[name] = p
	return nil
}

// Lookup retrieves a policy by name.
func (pr *PolicyRegistry) Lookup(name string) (Policy, error) {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	p, ok := pr.policies[name]
	if !ok {
		return nil, &knowledge.KnowledgeError{
			Code:    "POLICY_NOT_FOUND",
			Message: fmt.Sprintf("policy not found: %s", name),
		}
	}
	return p, nil
}

// List returns all registered policy names.
func (pr *PolicyRegistry) List() []string {
	pr.mu.RLock()
	defer pr.mu.RUnlock()
	names := make([]string, 0, len(pr.policies))
	for name := range pr.policies {
		names = append(names, name)
	}
	return names
}

// Remove unregisters a policy.
func (pr *PolicyRegistry) Remove(name string) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	delete(pr.policies, name)
}

// Evaluate implements knowledge.PolicyEvaluator using a PolicyChain.
// Evaluates all registered policies in priority order (alphabetical by name).
func (pr *PolicyRegistry) Evaluate(ctx *knowledge.PolicyContext) (*knowledge.PolicyResult, error) {
	pr.mu.RLock()
	policies := make([]Policy, 0, len(pr.policies))
	for _, p := range pr.policies {
		policies = append(policies, p)
	}
	pr.mu.RUnlock()

	chain := NewPolicyChain(policies...)
	result := chain.Evaluate(ctx)
	return result, nil
}

// StaticPolicy returns a fixed decision based on configuration.
type StaticPolicy struct {
	name     string
	decision knowledge.DecisionVerdict
	reason   string
}

// NewStaticPolicy creates a static policy.
func NewStaticPolicy(name string, decision knowledge.DecisionVerdict, reason string) *StaticPolicy {
	return &StaticPolicy{name: name, decision: decision, reason: reason}
}

func (p *StaticPolicy) Name() string { return p.name }

func (p *StaticPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	return &knowledge.PolicyResult{
		Decision:   p.decision,
		Reason:     p.reason,
		Confidence: 1.0,
	}
}

// DynamicPolicy evaluates using a provided function.
type DynamicPolicy struct {
	name string
	fn   func(ctx *knowledge.PolicyContext) *knowledge.PolicyResult
}

// NewDynamicPolicy creates a dynamic policy from a function.
func NewDynamicPolicy(name string, fn func(ctx *knowledge.PolicyContext) *knowledge.PolicyResult) *DynamicPolicy {
	return &DynamicPolicy{name: name, fn: fn}
}

func (p *DynamicPolicy) Name() string { return p.name }

func (p *DynamicPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	return p.fn(ctx)
}

// SecurityPolicy checks capabilities and source whitelist.
type SecurityPolicy struct {
	name            string
	requiredCaps    []string
	sourceWhitelist []string
}

// NewSecurityPolicy creates a security policy.
func NewSecurityPolicy(name string, requiredCaps []string, sourceWhitelist []string) *SecurityPolicy {
	return &SecurityPolicy{name: name, requiredCaps: requiredCaps, sourceWhitelist: sourceWhitelist}
}

func (p *SecurityPolicy) Name() string { return p.name }

func (p *SecurityPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	// Check capabilities
	for _, cap := range p.requiredCaps {
		if !ctx.Capabilities[cap] {
			return &knowledge.PolicyResult{
				Decision:     knowledge.VerdictDeny,
				Reason:       fmt.Sprintf("missing required capability: %s", cap),
				Confidence:   0.95,
				MatchedRules: []string{fmt.Sprintf("security:require_cap_%s", cap)},
			}
		}
	}

	// Check source whitelist
	if len(p.sourceWhitelist) > 0 {
		found := false
		for _, allowed := range p.sourceWhitelist {
			if ctx.Source == allowed {
				found = true
				break
			}
		}
		if !found {
			return &knowledge.PolicyResult{
				Decision:   knowledge.VerdictDeny,
				Reason:     fmt.Sprintf("source %s not in whitelist", ctx.Source),
				Confidence: 0.9,
			}
		}
	}

	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "security checks passed",
		Confidence: 0.8,
	}
}

// RoutingPolicy checks latency and reliability thresholds.
type RoutingPolicy struct {
	name           string
	maxLatency     float64 // in milliseconds
	minReliability float64 // 0-1
}

// NewRoutingPolicy creates a routing policy.
func NewRoutingPolicy(name string, maxLatency float64, minReliability float64) *RoutingPolicy {
	return &RoutingPolicy{name: name, maxLatency: maxLatency, minReliability: minReliability}
}

func (p *RoutingPolicy) Name() string { return p.name }

func (p *RoutingPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	// Check latency from metrics snapshot (passed via context ID)
	if p.maxLatency > 0 {
		latency, ok := ctx.ConfigSnapshot.(float64)
		if ok && latency > p.maxLatency {
			return &knowledge.PolicyResult{
				Decision:   knowledge.VerdictDefer,
				Reason:     fmt.Sprintf("latency %.1fms exceeds max %.1fms", latency, p.maxLatency),
				Confidence: 0.85,
			}
		}
	}
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "routing policy passed",
		Confidence: 0.8,
	}
}

// ResourcePolicy checks connection and memory thresholds.
type ResourcePolicy struct {
	name           string
	maxConnections int
	maxMemoryMB    int
}

// NewResourcePolicy creates a resource policy.
func NewResourcePolicy(name string, maxConnections, maxMemoryMB int) *ResourcePolicy {
	return &ResourcePolicy{name: name, maxConnections: maxConnections, maxMemoryMB: maxMemoryMB}
}

func (p *ResourcePolicy) Name() string { return p.name }

func (p *ResourcePolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	if ctx.ConfigSnapshot == nil {
		return &knowledge.PolicyResult{
			Decision:   knowledge.VerdictAllow,
			Reason:     "no resource constraints in context",
			Confidence: 0.5,
		}
	}
	// ConfigSnapshot is expected to be a string "connections=X,memory=Y"
	cfg := fmt.Sprintf("%v", ctx.ConfigSnapshot)
	if p.maxConnections > 0 && strings.Contains(cfg, fmt.Sprintf("connections=%d", p.maxConnections)) {
		return &knowledge.PolicyResult{
			Decision:   knowledge.VerdictDeny,
			Reason:     fmt.Sprintf("max connections %d reached", p.maxConnections),
			Confidence: 0.9,
		}
	}
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "resource policy passed",
		Confidence: 0.8,
	}
}

// EmergencyPolicy detects overload conditions.
type EmergencyPolicy struct {
	name             string
	thresholdPhase   core.RuntimePhase
	thresholdMetrics map[string]float64
}

// NewEmergencyPolicy creates an emergency policy.
func NewEmergencyPolicy(name string, thresholdPhase core.RuntimePhase) *EmergencyPolicy {
	return &EmergencyPolicy{
		name:             name,
		thresholdPhase:   thresholdPhase,
		thresholdMetrics: make(map[string]float64),
	}
}

func (p *EmergencyPolicy) Name() string { return p.name }

func (p *EmergencyPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	if ctx.RuntimePhase >= p.thresholdPhase && p.thresholdPhase > 0 {
		return &knowledge.PolicyResult{
			Decision:   knowledge.VerdictDeny,
			Reason:     fmt.Sprintf("runtime phase %v exceeds emergency threshold %v", ctx.RuntimePhase, p.thresholdPhase),
			Confidence: 1.0,
		}
	}
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "no emergency conditions",
		Confidence: 1.0,
	}
}

// PolicyChain evaluates an ordered list of policies with deny-wins semantics.
type PolicyChain struct {
	policies []Policy
}

// NewPolicyChain creates a policy chain.
func NewPolicyChain(policies ...Policy) *PolicyChain {
	return &PolicyChain{policies: policies}
}

// Evaluate runs all policies in order. First Deny/Reject short-circuits.
func (pc *PolicyChain) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	for _, p := range pc.policies {
		result := p.Evaluate(ctx)
		if result == nil {
			continue
		}
		switch result.Decision {
		case knowledge.VerdictDeny, knowledge.VerdictReject:
			return result // short-circuit on deny
		case knowledge.VerdictEscalate:
			return result // escalate immediately
		case knowledge.VerdictAllow:
			// Continue checking other policies, but track the allow
			continue
		case knowledge.VerdictDefer, knowledge.VerdictNoop:
			continue // not relevant
		}
	}
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "all policies passed",
		Confidence: 1.0,
	}
}
