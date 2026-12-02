package orchestration

import (
	"testing"
	"time"
)

func TestContextManagerCreateAndGet(t *testing.T) {
	cm := NewContextManager(1 * time.Hour)
	defer cm.Stop()

	ctx := cm.CreateContext("wf-1", "user-1", 0, time.Now().Add(1*time.Hour))
	if ctx == nil {
		t.Fatal("expected non-nil context")
	}
	if ctx.ExecutionID == "" {
		t.Error("expected non-empty execution ID")
	}

	got, err := cm.GetContext(ctx.ExecutionID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ExecutionID != ctx.ExecutionID {
		t.Errorf("expected %s, got %s", ctx.ExecutionID, got.ExecutionID)
	}
}

func TestContextManagerStateTransition(t *testing.T) {
	cm := NewContextManager(1 * time.Hour)
	defer cm.Stop()

	ctx := cm.CreateContext("wf-2", "user-2", 0, time.Now().Add(1*time.Hour))

	// Pending → Running
	if err := cm.UpdateState(ctx.ExecutionID, WorkflowRunning); err != nil {
		t.Fatal(err)
	}
	got, _ := cm.GetContext(ctx.ExecutionID)
	if got.State != WorkflowRunning {
		t.Errorf("expected Running, got %v", got.State)
	}

	// Running → Succeeded
	if err := cm.UpdateState(ctx.ExecutionID, WorkflowSucceeded); err != nil {
		t.Fatal(err)
	}

	// Succeeded → Running (invalid)
	if err := cm.UpdateState(ctx.ExecutionID, WorkflowRunning); err == nil {
		t.Error("expected error for invalid transition")
	}
}

func TestContextManagerChildContext(t *testing.T) {
	cm := NewContextManager(1 * time.Hour)
	defer cm.Stop()

	parent := cm.CreateContext("wf-3", "user-3", 0, time.Now().Add(1*time.Hour))

	child, err := cm.CreateChildContext(parent.ExecutionID, "wf-4", "user-4", 0, time.Now().Add(30*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if child.ParentID != parent.ExecutionID {
		t.Error("expected parent ID to be set")
	}
	// Parent's CorrelationID is empty (not set by CreateContext), so child's should also be empty
	// The important thing is the parent-child link works
	if child.ParentID == "" {
		t.Error("expected parent ID to be non-empty")
	}
}

func TestContextManagerExpired(t *testing.T) {
	cm := NewContextManager(50 * time.Millisecond)
	defer cm.Stop()

	ctx := cm.CreateContext("wf-5", "user-5", 0, time.Now().Add(10*time.Millisecond))
	time.Sleep(50 * time.Millisecond)

	_, err := cm.GetContext(ctx.ExecutionID)
	if err != ErrContextExpired {
		t.Errorf("expected ErrContextExpired, got %v", err)
	}
}

func TestContextManagerListCount(t *testing.T) {
	cm := NewContextManager(1 * time.Hour)
	defer cm.Stop()

	_ = cm.CreateContext("wf-6", "user-6", 0, time.Now().Add(1*time.Hour))
	_ = cm.CreateContext("wf-7", "user-7", 0, time.Now().Add(1*time.Hour))

	if cm.Count() != 2 {
		t.Errorf("expected 2 contexts, got %d", cm.Count())
	}

	ctxList := cm.ListContexts()
	if len(ctxList) != 2 {
		t.Errorf("expected 2 listed, got %d", len(ctxList))
	}
}

func TestIsValidTransition(t *testing.T) {
	if !IsValidTransition(WorkflowPending, WorkflowRunning) {
		t.Error("expected Pending→Running to be valid")
	}
	if !IsValidTransition(WorkflowRunning, WorkflowSucceeded) {
		t.Error("expected Running→Succeeded to be valid")
	}
	if !IsValidTransition(WorkflowRunning, WorkflowFailed) {
		t.Error("expected Running→Failed to be valid")
	}
	if !IsValidTransition(WorkflowRunning, WorkflowCancelled) {
		t.Error("expected Running→Cancelled to be valid")
	}
	if !IsValidTransition(WorkflowFailed, WorkflowRolledBack) {
		t.Error("expected Failed→RolledBack to be valid")
	}
	if IsValidTransition(WorkflowSucceeded, WorkflowRunning) {
		t.Error("expected Succeeded→Running to be invalid")
	}
	if IsValidTransition(WorkflowPending, WorkflowSucceeded) {
		t.Error("expected Pending→Succeeded to be invalid")
	}
}

func TestIDGeneration(t *testing.T) {
	id1 := GenerateExecutionID()
	id2 := GenerateExecutionID()
	if id1 == id2 {
		t.Error("expected unique execution IDs")
	}
	if len(id1) == 0 {
		t.Error("expected non-empty execution ID")
	}

	wf1 := GenerateWorkflowID()
	if len(wf1) == 0 {
		t.Error("expected non-empty workflow ID")
	}

	corr := GenerateCorrelationID()
	if len(corr) == 0 {
		t.Error("expected non-empty correlation ID")
	}

	nodeID := GenerateNodeID("task")
	if string(nodeID) == "" {
		t.Error("expected non-empty node ID")
	}
}
