package conflict

import (
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

func TestNewResolver(t *testing.T) {
	r := NewResolver()
	if r == nil {
		t.Fatal("NewResolver returned nil")
	}
}

func TestResolvePriorityWins(t *testing.T) {
	r := NewResolver()
	record := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictRule,
		Sources:      []string{"high_priority", "low_priority"},
		StrategyUsed: "priority_wins",
	}
	resolution, err := r.Resolve(record)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolution.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", resolution.Decision)
	}
	if resolution.Confidence < 0.5 {
		t.Errorf("expected confidence > 0.5, got %f", resolution.Confidence)
	}
}

func TestResolveSpecificityWins(t *testing.T) {
	r := NewResolver()
	record := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictRule,
		Sources:      []string{"specific_detailed_rule", "generic_rule"},
		StrategyUsed: "specificity_wins",
	}
	resolution, err := r.Resolve(record)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolution.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", resolution.Decision)
	}
}

func TestResolveConsensus(t *testing.T) {
	r := NewResolver()
	record := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictPolicy,
		Sources:      []string{"policy_a", "policy_b", "policy_a"},
		StrategyUsed: "consensus",
	}
	resolution, err := r.Resolve(record)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolution.Decision != knowledge.VerdictAllow {
		t.Errorf("expected Allow, got %v", resolution.Decision)
	}
	// policy_a should win (2 votes)
}

func TestResolveEscalate(t *testing.T) {
	r := NewResolver()
	record := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictConfiguration,
		Sources:      []string{"cfg_a", "cfg_b"},
		StrategyUsed: "escalate",
	}
	resolution, err := r.Resolve(record)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolution.Decision != knowledge.VerdictEscalate {
		t.Errorf("expected Escalate, got %v", resolution.Decision)
	}
}

func TestResolveUnknownStrategy(t *testing.T) {
	r := NewResolver()
	record := &knowledge.ConflictRecord{
		Type:         knowledge.ConflictPolicy,
		Sources:      []string{"a"},
		StrategyUsed: "unknown_strategy",
	}
	resolution, err := r.Resolve(record)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolution.Decision != knowledge.VerdictDefer {
		t.Errorf("expected Defer for unknown strategy, got %v", resolution.Decision)
	}
}

func TestConflictQuery(t *testing.T) {
	r := NewResolver()
	_, _ = r.Resolve(&knowledge.ConflictRecord{
		Type:         knowledge.ConflictRule,
		Sources:      []string{"a"},
		StrategyUsed: "priority_wins",
	})
	_, _ = r.Resolve(&knowledge.ConflictRecord{
		Type:         knowledge.ConflictPolicy,
		Sources:      []string{"b"},
		StrategyUsed: "consensus",
	})

	results, err := r.Query(knowledge.ConflictQuery{
		Types: []knowledge.ConflictType{knowledge.ConflictRule},
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Errorf("expected 1 result, got %d", len(results))
	}
}

func TestConflictQueryTimeRange(t *testing.T) {
	r := NewResolver()
	_, _ = r.Resolve(&knowledge.ConflictRecord{
		Type:         knowledge.ConflictPolicy,
		Sources:      []string{"a"},
		StrategyUsed: "priority_wins",
	})

	results, err := r.Query(knowledge.ConflictQuery{
		TimeRangeFrom: time.Now().Add(-1 * time.Hour),
		TimeRangeTo:   time.Now().Add(1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Errorf("expected 1 result in time range, got %d", len(results))
	}
}

func TestExport(t *testing.T) {
	r := NewResolver()
	_, _ = r.Resolve(&knowledge.ConflictRecord{
		Type:         knowledge.ConflictRule,
		Sources:      []string{"a"},
		StrategyUsed: "priority_wins",
	})

	exported := r.Export()
	if len(exported) != 1 {
		t.Errorf("expected 1 exported record, got %d", len(exported))
	}
}
