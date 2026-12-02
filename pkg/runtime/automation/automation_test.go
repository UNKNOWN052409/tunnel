package automation

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewAutomationEngine(t *testing.T) {
	ae := NewAutomationEngine(nil)
	if ae == nil {
		t.Fatal("expected non-nil engine")
	}
	if ae.Running() {
		t.Fatal("expected engine to not be running initially")
	}
}

func TestRegisterAndExecuteTask(t *testing.T) {
	ae := NewAutomationEngine(nil)
	var called atomic.Bool

	err := ae.RegisterTask(&AutomationTask{
		Name: "test-task",
		Action: func(ctx context.Context) error {
			called.Store(true)
			return nil
		},
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("register failed: %v", err)
	}

	err = ae.ExecuteTask(context.Background(), "test-task")
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	if !called.Load() {
		t.Fatal("task was not executed")
	}
}

func TestRegisterDuplicateTask(t *testing.T) {
	ae := NewAutomationEngine(nil)
	task := &AutomationTask{
		Name: "dup",
		Action: func(ctx context.Context) error {
			return nil
		},
	}

	if err := ae.RegisterTask(task); err != nil {
		t.Fatalf("first register failed: %v", err)
	}
	if err := ae.RegisterTask(task); err == nil {
		t.Fatal("expected error for duplicate registration")
	}
}

func TestUnregisterTask(t *testing.T) {
	ae := NewAutomationEngine(nil)
	task := &AutomationTask{
		Name: "remove-me",
		Action: func(ctx context.Context) error {
			return nil
		},
	}

	if err := ae.RegisterTask(task); err != nil {
		t.Fatalf("register failed: %v", err)
	}
	if err := ae.UnregisterTask("remove-me"); err != nil {
		t.Fatalf("unregister failed: %v", err)
	}
	if err := ae.UnregisterTask("remove-me"); err == nil {
		t.Fatal("expected error for unregistering non-existent task")
	}
}

func TestExecuteNonexistentTask(t *testing.T) {
	ae := NewAutomationEngine(nil)
	err := ae.ExecuteTask(context.Background(), "does-not-exist")
	if err == nil {
		t.Fatal("expected error for nonexistent task")
	}
}

func TestRegisterAndExecuteWorkflow(t *testing.T) {
	ae := NewAutomationEngine(nil)
	var step1, step2, rollback1, rollback2 atomic.Bool

	wf := &AutomationWorkflow{
		Name: "test-workflow",
		Steps: []*WorkflowStep{
			{
				Name: "step1",
				Action: func(ctx context.Context) error {
					step1.Store(true)
					return nil
				},
				Rollback: func(ctx context.Context) error {
					rollback1.Store(true)
					return nil
				},
				Timeout: 5 * time.Second,
			},
			{
				Name: "step2",
				Action: func(ctx context.Context) error {
					step2.Store(true)
					return nil
				},
				Rollback: func(ctx context.Context) error {
					rollback2.Store(true)
					return nil
				},
				Timeout: 5 * time.Second,
			},
		},
		DryRun: func(ctx context.Context) error {
			return nil
		},
	}

	if err := ae.RegisterWorkflow(wf); err != nil {
		t.Fatalf("register failed: %v", err)
	}

	if err := ae.ExecuteWorkflow(context.Background(), "test-workflow", false); err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	if !step1.Load() {
		t.Fatal("step1 was not executed")
	}
	if !step2.Load() {
		t.Fatal("step2 was not executed")
	}
	if rollback1.Load() {
		t.Fatal("rollback1 should not have been called")
	}
}

func TestWorkflowDryRun(t *testing.T) {
	ae := NewAutomationEngine(nil)
	var actionCalled atomic.Bool
	var dryRunCalled atomic.Bool

	wf := &AutomationWorkflow{
		Name: "dry-run-test",
		Steps: []*WorkflowStep{
			{
				Name: "step1",
				Action: func(ctx context.Context) error {
					actionCalled.Store(true)
					return nil
				},
			},
		},
		DryRun: func(ctx context.Context) error {
			dryRunCalled.Store(true)
			return nil
		},
	}

	ae.RegisterWorkflow(wf)
	ae.ExecuteWorkflow(context.Background(), "dry-run-test", true)

	if dryRunCalled.Load() != true {
		t.Fatal("dry run was not called")
	}
	if actionCalled.Load() {
		t.Fatal("action should NOT have been called during dry run")
	}
}

func TestWorkflowRollbackOnFailure(t *testing.T) {
	ae := NewAutomationEngine(nil)
	var step1Executed, step1RolledBack atomic.Bool

	wf := &AutomationWorkflow{
		Name: "rollback-test",
		Steps: []*WorkflowStep{
			{
				Name: "step1",
				Action: func(ctx context.Context) error {
					step1Executed.Store(true)
					return nil
				},
				Rollback: func(ctx context.Context) error {
					step1RolledBack.Store(true)
					return nil
				},
				Timeout: 5 * time.Second,
			},
			{
				Name: "step2",
				Action: func(ctx context.Context) error {
					return context.DeadlineExceeded // force failure
				},
				Timeout: 1 * time.Millisecond,
			},
		},
	}

	ae.RegisterWorkflow(wf)
	err := ae.ExecuteWorkflow(context.Background(), "rollback-test", false)
	if err == nil {
		t.Fatal("expected workflow to fail")
	}

	if !step1Executed.Load() {
		t.Fatal("step1 should have been executed")
	}
	if !step1RolledBack.Load() {
		t.Fatal("step1 should have been rolled back")
	}
}

func TestListTasks(t *testing.T) {
	ae := NewAutomationEngine(nil)
	task := &AutomationTask{
		Name: "list-me",
		Action: func(ctx context.Context) error {
			return nil
		},
	}
	ae.RegisterTask(task)

	tasks := ae.ListTasks()
	if len(tasks) != 1 || tasks[0] != "list-me" {
		t.Fatalf("expected [list-me], got %v", tasks)
	}
}

func TestListWorkflows(t *testing.T) {
	ae := NewAutomationEngine(nil)
	ae.RegisterWorkflow(&AutomationWorkflow{
		Name: "wf1",
		Steps: []*WorkflowStep{
			{Name: "step1", Action: func(ctx context.Context) error { return nil }},
		},
	})
	ae.RegisterWorkflow(&AutomationWorkflow{
		Name: "wf2",
		Steps: []*WorkflowStep{
			{Name: "step1", Action: func(ctx context.Context) error { return nil }},
		},
	})

	wfs := ae.ListWorkflows()
	if len(wfs) != 2 {
		t.Fatalf("expected 2 workflows, got %d", len(wfs))
	}
}

func TestEngineStartStop(t *testing.T) {
	ae := NewAutomationEngine(nil)
	ae.Start()
	if !ae.Running() {
		t.Fatal("expected engine to be running after start")
	}
	ae.Stop()
	if ae.Running() {
		t.Fatal("expected engine to be stopped")
	}
}

func TestCronScheduler_AddRemove(t *testing.T) {
	cs := NewCronScheduler()
	var count atomic.Int32

	cs.Add("test", "@every 10ms", func() {
		count.Add(1)
	})

	cs.Start()
	time.Sleep(25 * time.Millisecond)
	cs.Stop()

	v := count.Load()
	if v < 1 {
		t.Fatalf("expected at least 1 tick, got %d", v)
	}
}

func TestCronScheduler_ParseSchedule(t *testing.T) {
	tests := []struct {
		schedule string
		wantErr  bool
	}{
		{"@every 5s", false},
		{"@daily", false},
		{"@hourly", false},
		{"5s", false},
		{"1m", false},
		{"", true},
		{"@every", true},
		{"invalid", false}, // gets parsed as duration
	}

	for _, tt := range tests {
		_, err := parseSchedule(tt.schedule)
		if tt.wantErr && err == nil {
			t.Errorf("expected error for %s", tt.schedule)
		}
	}
}

func TestConfirmationPolicy(t *testing.T) {
	policy := DefaultConfirmationPolicy()

	if !policy.RequiresConfirmation("emergency-shutdown") {
		t.Fatal("expected emergency-shutdown to require confirmation")
	}
	if policy.RequiresConfirmation("list") {
		t.Fatal("expected list to NOT require confirmation")
	}

	// Disabled
	policy.RequireConfirm = false
	if policy.RequiresConfirmation("emergency-shutdown") {
		t.Fatal("expected no confirmation when policy disabled")
	}
}
