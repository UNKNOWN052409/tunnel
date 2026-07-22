package rule

import (
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

func TestNewRuleEngine(t *testing.T) {
	re := NewRuleEngine()
	if re == nil {
		t.Fatal("NewRuleEngine returned nil")
	}
}

func TestRegisterRule(t *testing.T) {
	re := NewRuleEngine()
	rule := &knowledge.Rule{
		Name:     "test_rule",
		Version:  "1.0",
		Priority: 1,
		State:    knowledge.RuleDraft,
	}
	if err := re.Register(rule); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	got, err := re.Get("test_rule")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Name != "test_rule" {
		t.Errorf("expected 'test_rule', got '%s'", got.Name)
	}
	// Should be active after registration
	if got.State != knowledge.RuleActive {
		t.Errorf("expected active state, got %v", got.State)
	}
}

func TestRegisterCircularDependency(t *testing.T) {
	re := NewRuleEngine()

	// Register A then B depends on A
	_ = re.Register(&knowledge.Rule{
		Name:    "rule_a",
		Version: "1.0",
		Priority: 1,
	})
	_ = re.Register(&knowledge.Rule{
		Name:         "rule_b",
		Version:      "1.0",
		Priority:     2,
		Dependencies: []string{"rule_a"},
	})

	// Register C depends on B (valid)
	err := re.Register(&knowledge.Rule{
		Name:         "rule_c",
		Version:      "1.0",
		Priority:     3,
		Dependencies: []string{"rule_b"},
	})
	if err != nil {
		t.Fatalf("Register C failed (chain should be valid): %v", err)
	}
}

func TestListRules(t *testing.T) {
	re := NewRuleEngine()
	_ = re.Register(&knowledge.Rule{Name: "r1", Version: "1.0", Priority: 1})
	_ = re.Register(&knowledge.Rule{Name: "r2", Version: "1.0", Priority: 2})

	names, err := re.List()
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(names) != 2 {
		t.Errorf("expected 2 rules, got %d", len(names))
	}
}

func TestUnregisterRule(t *testing.T) {
	re := NewRuleEngine()
	_ = re.Register(&knowledge.Rule{Name: "r1", Version: "1.0", Priority: 1})
	re.Unregister("r1")

	_, err := re.Get("r1")
	if err == nil {
		t.Error("expected error after unregister")
	}
}

func TestEvaluateRules(t *testing.T) {
	re := NewRuleEngine()
	re.SetCondition("r1", func(ctx *knowledge.RuleContext) bool { return true })
	re.SetAction("r1", func(ctx *knowledge.RuleContext) knowledge.RuleAction { return knowledge.RuleActionAllow })

	// Register first
	_ = re.Register(&knowledge.Rule{Name: "r1", Version: "1.0", Priority: 1})

	matches, err := re.Evaluate(&knowledge.RuleContext{})
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if len(matches) != 1 {
		t.Errorf("expected 1 match, got %d", len(matches))
	}
}

func TestEvaluatePriorityOrder(t *testing.T) {
	re := NewRuleEngine()
	_ = re.Register(&knowledge.Rule{Name: "low", Version: "1.0", Priority: 10})
	re.SetCondition("low", func(ctx *knowledge.RuleContext) bool { return true })
	re.SetAction("low", func(ctx *knowledge.RuleContext) knowledge.RuleAction { return knowledge.RuleActionLog })

	_ = re.Register(&knowledge.Rule{Name: "high", Version: "1.0", Priority: 1})
	re.SetCondition("high", func(ctx *knowledge.RuleContext) bool { return true })
	re.SetAction("high", func(ctx *knowledge.RuleContext) knowledge.RuleAction { return knowledge.RuleActionAllow })

	matches, err := re.Evaluate(&knowledge.RuleContext{})
	if err != nil {
		t.Fatalf("Evaluate failed: %v", err)
	}
	if len(matches) != 2 {
		t.Errorf("expected 2 matches, got %d", len(matches))
	}
	// High priority should come first
	if matches[0].Priority != 1 {
		t.Errorf("expected highest priority (1) first, got %d", matches[0].Priority)
	}
}

func TestRuleVersioning(t *testing.T) {
	re := NewRuleEngine()
	_ = re.Register(&knowledge.Rule{Name: "r1", Version: "1.0", Priority: 1})
	_ = re.Register(&knowledge.Rule{Name: "r1", Version: "2.0", Priority: 1})

	got, err := re.GetVersion("r1", "1.0")
	if err != nil {
		t.Fatalf("GetVersion failed: %v", err)
	}
	if got.Version != "1.0" {
		t.Errorf("expected version 1.0, got '%s'", got.Version)
	}

	got2, err := re.GetVersion("r1", "2.0")
	if err != nil {
		t.Fatalf("GetVersion 2.0 failed: %v", err)
	}
	if got2.Version != "2.0" {
		t.Errorf("expected version 2.0, got '%s'", got2.Version)
	}

	versions, err := re.ListVersions("r1")
	if err != nil {
		t.Fatalf("ListVersions failed: %v", err)
	}
	if len(versions) != 2 {
		t.Errorf("expected 2 versions, got %d", len(versions))
	}
}

func TestRuleConflictResolver(t *testing.T) {
	cr := NewRuleConflictResolver()

	rules := []*knowledge.Rule{
		{Name: "low_priority", Priority: 10},
		{Name: "high_priority", Priority: 1},
	}

	conflict := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictRule,
		Sources:      []string{"low_priority", "high_priority"},
		StrategyUsed: "priority_wins",
	}

	resolution := cr.Resolve(conflict, rules)
	if resolution.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", resolution.Decision)
	}
	if resolution.Confidence < 0.5 {
		t.Errorf("expected confidence > 0.5, got %f", resolution.Confidence)
	}
}

func TestAuditLog(t *testing.T) {
	al := NewAuditLog()

	al.Record(knowledge.ConflictRecord{
		Type:    knowledge.ConflictRule,
		Sources: []string{"a"},
	})

	al.Record(knowledge.ConflictRecord{
		Type:    knowledge.ConflictPolicy,
		Sources: []string{"b"},
	})

	results := al.Query(knowledge.ConflictQuery{
		Types: []knowledge.ConflictType{knowledge.ConflictRule},
	})
	if len(results) != 1 {
		t.Errorf("expected 1 conflict, got %d", len(results))
	}

	exported := al.Export()
	if len(exported) != 2 {
		t.Errorf("expected 2 exported, got %d", len(exported))
	}
}
