package orchestration

import (
	"testing"
	"time"
)

func TestRollbackManagerRegisterAndCheck(t *testing.T) {
	rm := NewRollbackManager(1000)

	action := CompensatingAction{
		NodeID: "node-a",
		Action: func(ctx ExecutionContext) error { return nil },
	}

	rm.RegisterCompensatingAction(action)
	if !rm.HasCompensatingAction("node-a") {
		t.Error("expected compensating action to be registered")
	}

	rm.UnregisterCompensatingAction("node-a")
	if rm.HasCompensatingAction("node-a") {
		t.Error("expected compensating action to be removed")
	}
}

func TestRollbackPlanCreation(t *testing.T) {
	rm := NewRollbackManager(1000)

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})

	rm.RegisterCompensatingAction(CompensatingAction{
		NodeID: "a",
		Action: func(ctx ExecutionContext) error { return nil },
	})
	rm.RegisterCompensatingAction(CompensatingAction{
		NodeID: "b",
		Action: func(ctx ExecutionContext) error { return nil },
	})

	plan, err := rm.CreateRollbackPlan("wf-1", "exec-1", []NodeID{"a", "b"}, g, "test failure")
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil {
		t.Fatal("expected non-nil plan")
	}
	if len(plan.Actions) != 2 {
		t.Errorf("expected 2 actions, got %d", len(plan.Actions))
	}
	// Verify reverse order: b first, then a
	if plan.Actions[0].NodeID != "b" || plan.Actions[1].NodeID != "a" {
		t.Errorf("expected reverse order [b, a], got [%s, %s]", plan.Actions[0].NodeID, plan.Actions[1].NodeID)
	}
}

func TestRollbackPlanNoActions(t *testing.T) {
	rm := NewRollbackManager(1000)
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})

	_, err := rm.CreateRollbackPlan("wf-2", "exec-2", []NodeID{"a"}, g, "test")
	if err != ErrNoCompensatingAction {
		t.Errorf("expected ErrNoCompensatingAction, got %v", err)
	}
}

func TestRollbackExecution(t *testing.T) {
	rm := NewRollbackManager(1000)
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})

	compensated := make(map[string]bool)
	rm.RegisterCompensatingAction(CompensatingAction{
		NodeID: "a",
		Action: func(ctx ExecutionContext) error { compensated["a"] = true; return nil },
	})
	rm.RegisterCompensatingAction(CompensatingAction{
		NodeID: "b",
		Action: func(ctx ExecutionContext) error { compensated["b"] = true; return nil },
	})

	execCtx := NewExecutionContext("exec-3", "wf-3", "user", 0, time.Now().Add(1*time.Hour))
	plan, _ := rm.CreateRollbackPlan("wf-3", "exec-3", []NodeID{"a", "b"}, g, "test")
	result := rm.ExecuteRollback(execCtx, plan)

	if !result.Success {
		t.Errorf("expected success, got error: %s", result.Error)
	}
	if !compensated["b"] || !compensated["a"] {
		t.Error("expected both compensating actions to be executed")
	}
}

func TestRollbackValidation(t *testing.T) {
	rm := NewRollbackManager(1000)

	// Successful rollback
	if err := rm.ValidateRollback(&RollbackResult{Success: true}); err != nil {
		t.Errorf("expected validation to pass, got %v", err)
	}

	// Failed rollback
	if err := rm.ValidateRollback(&RollbackResult{Success: false, Error: "something went wrong"}); err == nil {
		t.Error("expected validation to fail")
	}

	// Nil result
	if err := rm.ValidateRollback(nil); err == nil {
		t.Error("expected error for nil result")
	}
}

func TestRollbackHistory(t *testing.T) {
	rm := NewRollbackManager(1000)

	rm.recordRollback(RollbackRecord{
		WorkflowID:  "wf-1",
		ExecutionID: "exec-1",
		NodeID:      "a",
		Success:     true,
		Timestamp:   time.Now(),
	})
	rm.recordRollback(RollbackRecord{
		WorkflowID:  "wf-1",
		ExecutionID: "exec-2",
		NodeID:      "b",
		Success:     false,
		Error:       "oops",
		Timestamp:   time.Now(),
	})

	records := rm.GetRollbackHistory("wf-1", "")
	if len(records) != 2 {
		t.Errorf("expected 2 records, got %d", len(records))
	}

	recordsExec := rm.GetRollbackHistory("wf-1", "exec-1")
	if len(recordsExec) != 1 {
		t.Errorf("expected 1 record, got %d", len(recordsExec))
	}
	if recordsExec[0].NodeID != "a" {
		t.Errorf("expected node a, got %s", recordsExec[0].NodeID)
	}
}
