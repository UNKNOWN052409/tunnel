package policy

import (
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

func TestPolicyRegistryBasic(t *testing.T) {
	pr := NewPolicyRegistry()

	if err := pr.Register(NewStaticPolicy("allow_all", knowledge.VerdictAllow, "allow all")); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	p, err := pr.Lookup("allow_all")
	if err != nil {
		t.Fatalf("Lookup failed: %v", err)
	}
	if p.Name() != "allow_all" {
		t.Errorf("expected name 'allow_all', got '%s'", p.Name())
	}

	names := pr.List()
	if len(names) != 1 {
		t.Errorf("expected 1 policy, got %d", len(names))
	}
}

func TestPolicyRegistryDuplicate(t *testing.T) {
	pr := NewPolicyRegistry()
	_ = pr.Register(NewStaticPolicy("dup", knowledge.VerdictAllow, "first"))
	err := pr.Register(NewStaticPolicy("dup", knowledge.VerdictDeny, "second"))
	if err == nil {
		t.Error("expected error for duplicate registration")
	}
}

func TestStaticPolicy(t *testing.T) {
	p := NewStaticPolicy("static", knowledge.VerdictDeny, "denied by config")
	ctx := &knowledge.PolicyContext{RuntimePhase: core.PhaseRunning}
	result := p.Evaluate(ctx)
	if result.Decision != knowledge.VerdictDeny {
		t.Errorf("expected Deny, got %v", result.Decision)
	}
	if result.Reason != "denied by config" {
		t.Errorf("expected 'denied by config', got '%s'", result.Reason)
	}
}

func TestDynamicPolicy(t *testing.T) {
	p := NewDynamicPolicy("dynamic", func(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
		return &knowledge.PolicyResult{Decision: knowledge.VerdictAllow, Reason: "dynamic", Confidence: 1.0}
	})
	ctx := &knowledge.PolicyContext{}
	result := p.Evaluate(ctx)
	if result.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", result.Decision)
	}
}

func TestSecurityPolicy(t *testing.T) {
	p := NewSecurityPolicy("sec", []string{"auth"}, []string{"trusted"})

	// Missing capability
	ctx := &knowledge.PolicyContext{
		Capabilities: map[string]bool{},
		Source:       "trusted",
	}
	result := p.Evaluate(ctx)
	if result.Decision != knowledge.VerdictDeny {
		t.Errorf("expected Deny for missing cap, got %v", result.Decision)
	}

	// Wrong source
	ctx2 := &knowledge.PolicyContext{
		Capabilities: map[string]bool{"auth": true},
		Source:       "untrusted",
	}
	result2 := p.Evaluate(ctx2)
	if result2.Decision != knowledge.VerdictDeny {
		t.Errorf("expected Deny for untrusted source, got %v", result2.Decision)
	}

	// All good
	ctx3 := &knowledge.PolicyContext{
		Capabilities: map[string]bool{"auth": true},
		Source:       "trusted",
	}
	result3 := p.Evaluate(ctx3)
	if result3.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", result3.Decision)
	}
}

func TestPolicyChainDenyWins(t *testing.T) {
	chain := NewPolicyChain(
		NewStaticPolicy("allow1", knowledge.VerdictAllow, "first"),
		NewStaticPolicy("deny1", knowledge.VerdictDeny, "denied"),
		NewStaticPolicy("allow2", knowledge.VerdictAllow, "third"),
	)

	ctx := &knowledge.PolicyContext{RuntimePhase: core.PhaseRunning}
	result := chain.Evaluate(ctx)
	if result.Decision != knowledge.VerdictDeny {
		t.Errorf("expected Deny (first deny wins), got %v", result.Decision)
	}
	if result.Reason != "denied" {
		t.Errorf("expected 'denied', got '%s'", result.Reason)
	}
}

func TestPolicyChainAllAllow(t *testing.T) {
	chain := NewPolicyChain(
		NewStaticPolicy("a1", knowledge.VerdictAllow, "ok1"),
		NewStaticPolicy("a2", knowledge.VerdictAllow, "ok2"),
	)
	ctx := &knowledge.PolicyContext{}
	result := chain.Evaluate(ctx)
	if result.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", result.Decision)
	}
}

func TestPolicyChainEmptyReturnsAllow(t *testing.T) {
	chain := NewPolicyChain()
	ctx := &knowledge.PolicyContext{}
	result := chain.Evaluate(ctx)
	if result.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow for empty chain, got %v", result.Decision)
	}
}

func TestPolicyRegistryEvaluate(t *testing.T) {
	pr := NewPolicyRegistry()
	_ = pr.Register(NewStaticPolicy("allow", knowledge.VerdictAllow, "allow"))
	_ = pr.Register(NewStaticPolicy("deny", knowledge.VerdictDeny, "deny"))

	ctx := &knowledge.PolicyContext{RuntimePhase: core.PhaseRunning}
	result, err := pr.Evaluate(ctx)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	// Deny wins
	if result.Decision != knowledge.VerdictDeny {
		t.Errorf("expected Deny (deny-wins), got %v", result.Decision)
	}
}

func TestSecurityPolicyAllows(t *testing.T) {
	// Additional coverage for edge cases
	p := NewSecurityPolicy("sec2", nil, nil)
	ctx := &knowledge.PolicyContext{Capabilities: map[string]bool{}, Source: "any"}
	result := p.Evaluate(ctx)
	if result.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow with no constraints, got %v", result.Decision)
	}
}

func TestPolicyRegistryRemove(t *testing.T) {
	pr := NewPolicyRegistry()
	_ = pr.Register(NewStaticPolicy("test", knowledge.VerdictAllow, "test"))
	pr.Remove("test")
	_, err := pr.Lookup("test")
	if err == nil {
		t.Error("expected error after removal")
	}
}
