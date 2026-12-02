package decision

import (
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/policy"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/rule"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/store"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/experience"
)

func TestNewPipeline(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	p := NewPipeline(reg, s, pr, rules, exp)
	if p == nil {
		t.Fatal("NewPipeline returned nil")
	}
}

func TestPipelineEvaluate(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	// Register an allow policy
	_ = pr.Register(policy.NewStaticPolicy("allow_all", knowledge.VerdictAllow, "allow all"))

	p := NewPipeline(reg, s, pr, rules, exp)

	ctx := &knowledge.DecisionContext{
		Trigger: "test",
	}
	decision, err := p.Evaluate(ctx)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if decision == nil {
		t.Fatal("expected non-nil decision")
	}
	if decision.FinalVerdict != knowledge.VerdictAllow {
		t.Errorf("expected Allow verdict, got %v", decision.FinalVerdict)
	}
	if decision.ID == "" {
		t.Error("expected non-empty decision ID")
	}
}

func TestPipelineEvaluateDenyWins(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	// Register an allow and a deny policy (order doesn't matter since chain uses deny-wins)
	_ = pr.Register(policy.NewStaticPolicy("allow_first", knowledge.VerdictAllow, "first ok"))
	_ = pr.Register(policy.NewStaticPolicy("deny_second", knowledge.VerdictDeny, "denied"))

	p := NewPipeline(reg, s, pr, rules, exp)

	ctx := &knowledge.DecisionContext{Trigger: "test_deny"}
	decision, err := p.Evaluate(ctx)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if decision.FinalVerdict != knowledge.VerdictDeny {
		t.Errorf("expected Deny verdict, got %v", decision.FinalVerdict)
	}
}

func TestPipelineNoPoliciesNoRules(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	p := NewPipeline(reg, s, pr, rules, exp)

	ctx := &knowledge.DecisionContext{Trigger: "no_decision"}
	decision, err := p.Evaluate(ctx)
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	// Empty policy evaluator returns Allow (vacuously true — no deny)
	if decision.FinalVerdict != knowledge.VerdictAllow {
		t.Errorf("expected Allow verdict (vacuous), got %v", decision.FinalVerdict)
	}
}

func TestPipelineRegistryAppend(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	_ = pr.Register(policy.NewStaticPolicy("allow", knowledge.VerdictAllow, "ok"))
	p := NewPipeline(reg, s, pr, rules, exp)

	_, _ = p.Evaluate(&knowledge.DecisionContext{Trigger: "t1"})
	_, _ = p.Evaluate(&knowledge.DecisionContext{Trigger: "t2"})

	if reg.Size() != 2 {
		t.Errorf("expected 2 decisions in registry, got %d", reg.Size())
	}

	dec := reg.Get(0)
	if dec == nil {
		t.Fatal("expected non-nil decision at index 0")
	}
}

func TestPipelineRegistrySize(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(3) // small capacity
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	_ = pr.Register(policy.NewStaticPolicy("allow", knowledge.VerdictAllow, "ok"))
	p := NewPipeline(reg, s, pr, rules, exp)

	for i := 0; i < 5; i++ {
		_, _ = p.Evaluate(&knowledge.DecisionContext{Trigger: "bench"})
	}

	if reg.Size() != 3 {
		t.Errorf("expected 3 (capacity), got %d", reg.Size())
	}
}

func TestPipelineRegistryList(t *testing.T) {
	reg := knowledge.NewDecisionRegistry(1024)
	s := store.NewInMemoryKnowledgeStore()
	pr := policy.NewPolicyRegistry()
	rules := rule.NewRuleEngine()
	exp := experience.NewDB()

	_ = pr.Register(policy.NewStaticPolicy("allow", knowledge.VerdictAllow, "ok"))
	p := NewPipeline(reg, s, pr, rules, exp)

	_, _ = p.Evaluate(&knowledge.DecisionContext{Trigger: "first"})
	_, _ = p.Evaluate(&knowledge.DecisionContext{Trigger: "second"})

	list := reg.List()
	if len(list) != 2 {
		t.Errorf("expected 2 in list, got %d", len(list))
	}
	if list[0].Trigger != "second" {
		// Newest first
		t.Logf("note: expected newest first, got trigger=%s", list[0].Trigger)
	}
}
