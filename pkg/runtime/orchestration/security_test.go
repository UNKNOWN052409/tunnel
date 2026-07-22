package orchestration

import (
	"testing"
	"time"
)

func TestSecurityManagerConfig(t *testing.T) {
	cfg := DefaultSecurityConfig()
	sm := NewSecurityManager(cfg)
	if !sm.Config().Enabled {
		t.Error("expected security to be enabled by default")
	}
}

func TestExecutionGuardInvocation(t *testing.T) {
	cfg := SecurityConfig{
		Enabled:              true,
		VerifyExecutions:     true,
		MaxInvocationsPerCaller: 3,
		InvocationWindow:        1 * time.Minute,
	}
	guard := NewExecutionGuard(cfg)

	// First 3 should succeed
	if err := guard.CheckInvocation("caller-a"); err != nil {
		t.Fatal(err)
	}
	if err := guard.CheckInvocation("caller-a"); err != nil {
		t.Fatal(err)
	}
	if err := guard.CheckInvocation("caller-a"); err != nil {
		t.Fatal(err)
	}
	// 4th should fail
	if err := guard.CheckInvocation("caller-a"); err == nil {
		t.Error("expected 4th invocation to be rejected")
	}

	// Different caller should succeed
	if err := guard.CheckInvocation("caller-b"); err != nil {
		t.Error("expected caller-b to be allowed")
	}
}

func TestExecutionGuardRollback(t *testing.T) {
	cfg := SecurityConfig{
		Enabled:               true,
		MaxRollbacksPerWorkflow: 2,
		RollbackRateWindow:      1 * time.Minute,
	}
	guard := NewExecutionGuard(cfg)

	// First 2 should succeed
	if err := guard.RecordRollback("wf-1", "caller-a"); err != nil {
		t.Fatal(err)
	}
	if err := guard.RecordRollback("wf-1", "caller-a"); err != nil {
		t.Fatal(err)
	}
	// 3rd should fail
	if err := guard.RecordRollback("wf-1", "caller-a"); err == nil {
		t.Error("expected 3rd rollback to be rejected")
	}
}

func TestGraphMutationDetector(t *testing.T) {
	d := NewGraphMutationDetector(true)

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})

	d.Snapshot("exec-1", g)

	// No mutation — should pass
	if err := d.DetectMutation("exec-1", g); err != nil {
		t.Errorf("expected no mutation, got %v", err)
	}

	// Mutate by adding a node
	_ = g.AddNode(&Node{ID: "c"})
	if err := d.DetectMutation("exec-1", g); err == nil {
		t.Error("expected mutation to be detected")
	}

	d.Delete("exec-1")
}

func TestSecurityManagerCheckAll(t *testing.T) {
	sm := NewSecurityManager(SecurityConfig{
		Enabled:              true,
		VerifyExecutions:     true,
		PreventGraphMutation: true,
		MaxInvocationsPerCaller: 5,
		InvocationWindow:        1 * time.Minute,
	})

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})

	if err := sm.CheckAll("exec-2", "wf-1", "caller", g, 0); err != nil {
		t.Errorf("expected CheckAll to pass, got %v", err)
	}
}
