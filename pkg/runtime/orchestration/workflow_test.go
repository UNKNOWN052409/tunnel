package orchestration

import (
	"testing"
	"time"
)

// For the workflow tests, we use a nil scheduler which falls back to direct execution.
// Integration with the real scheduler is tested via the api package tests.

func TestWorkflowEngineRegistration(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	defer e.Stop()
	e.Start()

	def := &WorkflowDefinition{
		ID:      "test-wf",
		Name:    "Test Workflow",
		Version: "1.0.0",
		Graph:   NewExecutionGraph(),
	}
	_ = def.Graph.AddNode(&Node{ID: "n1", Name: "task-1", Type: NodeTask})

	if err := e.RegisterWorkflow(def); err != nil {
		t.Fatal(err)
	}

	// Duplicate registration
	if err := e.RegisterWorkflow(def); err != ErrWorkflowAlreadyExists {
		t.Errorf("expected ErrWorkflowAlreadyExists, got %v", err)
	}

	// List
	workflows := e.ListWorkflows()
	if len(workflows) != 1 || workflows[0] != "test-wf" {
		t.Errorf("expected [test-wf], got %v", workflows)
	}

	// Get
	got, err := e.GetWorkflow("test-wf")
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "test-wf" {
		t.Errorf("expected test-wf, got %s", got.ID)
	}

	// Unregister
	if err := e.UnregisterWorkflow("test-wf"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.GetWorkflow("test-wf"); err != ErrWorkflowNotRegistered {
		t.Errorf("expected ErrWorkflowNotRegistered, got %v", err)
	}
}

func TestWorkflowEngineRegistrationNoGraph(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	e.Start()
	defer e.Stop()

	def := &WorkflowDefinition{
		ID:   "no-graph-wf",
		Name: "No Graph",
	}
	if err := e.RegisterWorkflow(def); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowEngineExecuteBasic(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	e.Start()
	defer e.Stop()

	g := NewExecutionGraph()
	executed := make(chan struct{}, 10)
	_ = g.AddNode(&Node{
		ID:   "n1",
		Name: "task-1",
		Type: NodeTask,
		Fn: func(ctx ExecutionContext) error {
			executed <- struct{}{}
			return nil
		},
	})

	def := &WorkflowDefinition{
		ID:      "basic-wf",
		Name:    "Basic",
		Version: "1.0.0",
		Graph:   g,
	}
	_ = e.RegisterWorkflow(def)

	result, err := e.ExecuteWorkflow("basic-wf", "tester", nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != WorkflowSucceeded {
		t.Errorf("expected Succeeded, got %v", result.Status)
	}

	select {
	case <-executed:
		// OK
	default:
		t.Error("expected node function to be executed")
	}
}

func TestWorkflowEngineSequentialExecution(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	e.Start()
	defer e.Stop()

	g := NewExecutionGraph()
	order := make([]string, 0, 2)
	_ = g.AddNode(&Node{
		ID:   "step-1",
		Name: "Step 1",
		Type: NodeTask,
		Fn: func(ctx ExecutionContext) error {
			order = append(order, "step-1")
			return nil
		},
	})
	_ = g.AddNode(&Node{
		ID:   "step-2",
		Name: "Step 2",
		Type: NodeTask,
		Fn: func(ctx ExecutionContext) error {
			order = append(order, "step-2")
			return nil
		},
	})
	_ = g.AddEdge(Edge{From: "step-1", To: "step-2", Type: EdgeDependency})

	def := &WorkflowDefinition{ID: "seq-wf", Name: "Sequential", Graph: g}
	_ = e.RegisterWorkflow(def)

	result, err := e.ExecuteWorkflow("seq-wf", "tester", nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != WorkflowSucceeded {
		t.Errorf("expected Succeeded, got %v", result.Status)
	}
	if len(order) != 2 || order[0] != "step-1" || order[1] != "step-2" {
		t.Errorf("expected [step-1, step-2], got %v", order)
	}
}

func TestWorkflowEngineExecutionHistory(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	e.Start()
	defer e.Stop()

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "n1", Name: "task-1", Type: NodeTask})
	def := &WorkflowDefinition{ID: "hist-wf", Name: "History", Graph: g}
	_ = e.RegisterWorkflow(def)

	_, err := e.ExecuteWorkflow("hist-wf", "tester", nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	stats := e.GetHistory().Stats()
	if stats.Total != 1 {
		t.Errorf("expected 1 execution, got %d", stats.Total)
	}
	if stats.Succeeded != 1 {
		t.Errorf("expected 1 succeeded, got %d", stats.Succeeded)
	}
}

func TestWorkflowEngineCancel(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)
	e.Start()
	defer e.Stop()

	g := NewExecutionGraph()
	wait := make(chan struct{})
	blocked := make(chan struct{})

	_ = g.AddNode(&Node{
		ID:   "block",
		Name: "Blocking",
		Type: NodeTask,
		Fn: func(ctx ExecutionContext) error {
			close(blocked)
			<-wait // blocked until test unblocks
			return nil
		},
	})

	def := &WorkflowDefinition{ID: "cancel-wf", Name: "Cancel", Graph: g}
	_ = e.RegisterWorkflow(def)

	go func() {
		_, _ = e.ExecuteWorkflow("cancel-wf", "tester", nil, 5*time.Second)
	}()

	<-blocked
	// Cancel the execution
	execs := e.active
	var execID ExecutionID
	for id := range execs {
		execID = id
		break
	}

	if execID != "" {
		_ = e.CancelWorkflow(execID)
	}
	close(wait)
}

func TestWorkflowEngineConcurrentLimit(t *testing.T) {
	cfg := DefaultWorkflowConfig()
	cfg.MaxConcurrentWorkflows = 2
	e := NewWorkflowEngine(cfg, nil)
	e.Start()
	defer e.Stop()

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "n1", Name: "slow", Type: NodeTask,
		Fn: func(ctx ExecutionContext) error {
			time.Sleep(50 * time.Millisecond)
			return nil
		},
	})
	def := &WorkflowDefinition{ID: "conc-wf", Name: "Concurrent", Graph: g}
	_ = e.RegisterWorkflow(def)

	// Execute 2 workflows — should both start
	done1 := make(chan struct{})
	done2 := make(chan struct{})
	go func() {
		_, _ = e.ExecuteWorkflow("conc-wf", "tester", nil, 5*time.Second)
		close(done1)
	}()
	time.Sleep(10 * time.Millisecond)
	go func() {
		_, _ = e.ExecuteWorkflow("conc-wf", "tester", nil, 5*time.Second)
		close(done2)
	}()

	<-done1
	<-done2

	if e.GetActiveCount() != 0 {
		t.Errorf("expected 0 active, got %d", e.GetActiveCount())
	}
}

func TestWorkflowEngineNotRunning(t *testing.T) {
	e := NewWorkflowEngine(DefaultWorkflowConfig(), nil)

	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "n1", Name: "task", Type: NodeTask})
	def := &WorkflowDefinition{ID: "not-running", Name: "Not Running", Graph: g}
	_ = e.RegisterWorkflow(def)

	_, err := e.ExecuteWorkflow("not-running", "tester", nil, 5*time.Second)
	if err == nil {
		t.Error("expected error when engine is not running")
	}
}
