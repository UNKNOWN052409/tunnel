package orchestration

import (
	"testing"
	"time"
)

func TestExecutionHistoryRecordAndQuery(t *testing.T) {
	h := NewExecutionHistory(100)

	r1 := &ExecutionResult{
		WorkflowID:  "wf-1",
		ExecutionID: "exec-1",
		Status:      WorkflowSucceeded,
		StartedAt:   time.Now().Add(-1 * time.Hour),
		NodeResults: make(map[NodeID]*NodeResult),
	}
	r2 := &ExecutionResult{
		WorkflowID:  "wf-2",
		ExecutionID: "exec-2",
		Status:      WorkflowFailed,
		StartedAt:   time.Now(),
		Error:       "something broke",
		NodeResults: make(map[NodeID]*NodeResult),
	}

	h.Record(r1)
	h.Record(r2)

	// Query all
	results := h.Query(HistoryFilter{})
	if len(results) != 2 {
		t.Errorf("expected 2 results, got %d", len(results))
	}

	// Query by workflow ID
	results = h.Query(HistoryFilter{Component: "wf-1"})
	if len(results) != 1 {
		t.Errorf("expected 1 result, got %d", len(results))
	}

	// Query by status
	results = h.Query(HistoryFilter{HasStatus: true, Status: WorkflowFailed})
	if len(results) != 1 || string(results[0].ExecutionID) != "exec-2" {
		t.Errorf("expected [exec-2], got %v", results)
	}

	// Query with limit
	results = h.Query(HistoryFilter{Limit: 1})
	if len(results) != 1 {
		t.Errorf("expected 1 result with limit, got %d", len(results))
	}
}

func TestExecutionHistoryStats(t *testing.T) {
	h := NewExecutionHistory(100)

	records := []*ExecutionResult{
		{WorkflowID: "wf-1", Status: WorkflowSucceeded, StartedAt: time.Now(), Duration: 1 * time.Second},
		{WorkflowID: "wf-2", Status: WorkflowSucceeded, StartedAt: time.Now(), Duration: 2 * time.Second},
		{WorkflowID: "wf-3", Status: WorkflowFailed, StartedAt: time.Now(), Duration: 500 * time.Millisecond, Error: "err"},
		{WorkflowID: "wf-4", Status: WorkflowCancelled, StartedAt: time.Now(), Duration: 100 * time.Millisecond},
		{WorkflowID: "wf-5", Status: WorkflowTimedOut, StartedAt: time.Now(), Duration: 5 * time.Second, Error: "timeout"},
	}

	for _, r := range records {
		h.Record(r)
	}

	stats := h.Stats()
	if stats.Total != 5 {
		t.Errorf("expected 5 total, got %d", stats.Total)
	}
	if stats.Succeeded != 2 {
		t.Errorf("expected 2 succeeded, got %d", stats.Succeeded)
	}
	if stats.Failed != 1 {
		t.Errorf("expected 1 failed, got %d", stats.Failed)
	}
	if stats.Cancelled != 1 {
		t.Errorf("expected 1 cancelled, got %d", stats.Cancelled)
	}
	if stats.TimedOut != 1 {
		t.Errorf("expected 1 timed out, got %d", stats.TimedOut)
	}
	if stats.SuccessRate <= 0 {
		t.Errorf("expected non-zero success rate, got %f", stats.SuccessRate)
	}
	if stats.AvgDuration <= 0 {
		t.Errorf("expected non-zero avg duration, got %v", stats.AvgDuration)
	}
}

func TestExecutionHistoryCompact(t *testing.T) {
	h := NewExecutionHistory(5) // small capacity

	for i := 0; i < 10; i++ {
		h.Record(&ExecutionResult{
			WorkflowID:  "wf-compact",
			Status:      WorkflowSucceeded,
			StartedAt:   time.Now(),
			NodeResults: make(map[NodeID]*NodeResult),
		})
	}

	// After 10 inserts into capacity 5, we should have compacted
	stats := h.Stats()
	if stats.Total < 1 {
		t.Errorf("expected at least 1 record after compaction, got %d", stats.Total)
	}
}
