package experience

import (
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

func TestNewDB(t *testing.T) {
	db := NewDB()
	if db == nil {
		t.Fatal("NewDB returned nil")
	}
}

func TestRecordExperience(t *testing.T) {
	db := NewDB()
	record := &knowledge.ExperienceRecord{
		ProblemObserved: knowledge.ProblemObservation{
			Symptoms: []string{"high_latency"},
		},
		SolutionApplied: knowledge.SolutionApplication{
			Action: "increase_batch_size",
		},
		ResultObserved: knowledge.ResultObservation{
			Outcome: "success",
		},
		Repeatability: 1,
	}
	if err := db.Record(record); err != nil {
		t.Fatalf("Record failed: %v", err)
	}
}

func TestQueryExperience(t *testing.T) {
	db := NewDB()
	_ = db.Record(&knowledge.ExperienceRecord{
		ProblemObserved: knowledge.ProblemObservation{
			Symptoms: []string{"high_cpu"},
		},
		SolutionApplied: knowledge.SolutionApplication{Action: "throttle"},
		ResultObserved:  knowledge.ResultObservation{Outcome: "success"},
		Repeatability:   5,
	})
	_ = db.Record(&knowledge.ExperienceRecord{
		ProblemObserved: knowledge.ProblemObservation{
			Symptoms: []string{"oom"},
		},
		SolutionApplied: knowledge.SolutionApplication{Action: "gc_tune"},
		ResultObserved:  knowledge.ResultObservation{Outcome: "failure"},
		Repeatability:   1,
	})

	results, err := db.Query(knowledge.ExperienceQuery{
		SymptomPattern: "high_cpu",
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Errorf("expected 1 result, got %d", len(results))
	}

	results, err = db.Query(knowledge.ExperienceQuery{
		Outcome: "failure",
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Errorf("expected 1 failure result, got %d", len(results))
	}
}

func TestCalculateConfidence(t *testing.T) {
	// Test deterministic integer arithmetic
	now := time.Now()
	c1 := CalculateConfidence(5, 10, 8, 10, now)
	if c1 < 0 || c1 > 1000 {
		t.Errorf("confidence %d out of range [0,1000]", c1)
	}

	// Same inputs should produce same outputs
	c2 := CalculateConfidence(5, 10, 8, 10, now)
	if c1 != c2 {
		t.Errorf("determinism violation: %d != %d", c1, c2)
	}

	// Test extremes
	cLow := CalculateConfidence(0, 0, 0, 0, now.Add(-1000*time.Hour))
	if cLow < 0 {
		t.Errorf("low confidence %d should be >= 0", cLow)
	}

	cHigh := CalculateConfidence(100, 100, 100, 100, now)
	if cHigh > 1000 {
		t.Errorf("high confidence %d should be <= 1000", cHigh)
	}
}

func TestExplainConfidence(t *testing.T) {
	db := NewDB()
	record := &knowledge.ExperienceRecord{
		ProblemObserved: knowledge.ProblemObservation{
			Symptoms: []string{"timeout"},
		},
		SolutionApplied: knowledge.SolutionApplication{
			Action: "retry",
		},
		ResultObserved: knowledge.ResultObservation{
			Outcome: "success",
		},
		Confidence:     750,
		Repeatability: 5,
	}
	_ = db.Record(record)

	// We can't know the exact ID since it's auto-generated
	// Test the formatter directly instead
	explanation := FormatConfidenceExplanation(record)
	if explanation == "" {
		t.Error("expected non-empty explanation")
	}
}

func TestConfidenceRepeatability(t *testing.T) {
	now := time.Now()
	// More repeatability = higher confidence
	c1 := CalculateConfidence(1, 1, 1, 1, now)
	c2 := CalculateConfidence(1, 10, 1, 1, now)
	if c2 <= c1 {
		t.Errorf("expected higher confidence with more repeatability: %d vs %d", c2, c1)
	}
}

func TestConfidenceFreshness(t *testing.T) {
	now := time.Now()
	fresh := CalculateConfidence(1, 1, 1, 1, now)
	stale := CalculateConfidence(1, 1, 1, 1, now.Add(-30*24*time.Hour)) // 30 days ago
	if stale > fresh {
		t.Errorf("expected stale confidence <= fresh: %d vs %d", stale, fresh)
	}
}
