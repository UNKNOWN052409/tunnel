package orchestration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
)

const workflowExecutionPropertyBound = 3 * time.Second

func newWorkflowExecutionPropertyEngine(t *testing.T, workers int) *WorkflowEngine {
	t.Helper()
	var sched *scheduler.Scheduler
	if workers > 0 {
		sched = scheduler.New(scheduler.Config{
			WorkerCount: workers, LocalQueueSize: 64, GlobalQueueSize: 64,
			MaxInflight: 128, TaskTimeout: workflowExecutionPropertyBound,
		}, nil)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(func() {
			cancel()
			stopped := make(chan error, 1)
			go func() { stopped <- sched.Stop(context.Background()) }()
			select {
			case err := <-stopped:
				if err != nil {
					t.Errorf("stop property scheduler: %v", err)
				}
			case <-time.After(workflowExecutionPropertyBound):
				t.Error("property scheduler did not stop within the cleanup bound")
			}
		})
		if err := sched.Start(ctx); err != nil {
			t.Fatalf("start property scheduler: %v", err)
		}
	}
	cfg := DefaultWorkflowConfig()
	cfg.EnableRecovery = false
	cfg.DefaultNodeTimeout = workflowExecutionPropertyBound
	cfg.DefaultWorkflowTimeout = workflowExecutionPropertyBound
	e := NewWorkflowEngine(cfg, sched)
	e.Start()
	t.Cleanup(e.Stop)
	return e
}

func registerWorkflowExecutionPropertyNode(t *testing.T, e *WorkflowEngine, node *Node) (*ExecutionContext, *activeExecution) {
	t.Helper()
	graph := NewExecutionGraph()
	if err := graph.AddNode(node); err != nil {
		t.Fatalf("add property node: %v", err)
	}
	workflowID := WorkflowID(node.ID)
	if err := e.RegisterWorkflow(&WorkflowDefinition{ID: workflowID, Graph: graph}); err != nil {
		t.Fatalf("register property workflow: %v", err)
	}
	return &ExecutionContext{WorkflowID: workflowID}, &activeExecution{
		workflowID: workflowID, graph: graph, results: make(map[NodeID]*NodeResult),
	}
}

// FCTR-062: every error mask and both release orders must preserve the join
// boundary, including concurrent successful and failing scheduler callbacks.
func TestWorkflowExecutionFCTR062SchedulerJoinProperties(t *testing.T) {
	for _, width := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", width), func(t *testing.T) {
			e := newWorkflowExecutionPropertyEngine(t, width)
			var recoveries atomic.Int32
			e.RecoveryFn = func(NodeID, error, ExecutionContext) error {
				recoveries.Add(1)
				return nil
			}
			for mask := 0; mask < 1<<uint(width); mask++ {
				for _, reverse := range []bool{false, true} {
					t.Run(fmt.Sprintf("errors=%d/reverse=%t", mask, reverse), func(t *testing.T) {
						guard, cancel := context.WithTimeout(context.Background(), workflowExecutionPropertyBound)
						t.Cleanup(cancel)
						entered := make(chan int, width)
						gates := make([]chan struct{}, width)
						var completed atomic.Int32
						graph := NewExecutionGraph()
						workflowID := WorkflowID(fmt.Sprintf("fctr062-%d-%d-%t", width, mask, reverse))
						for index := 0; index < width; index++ {
							index := index
							gates[index] = make(chan struct{})
							node := &Node{
								ID: NodeID(fmt.Sprintf("%s-%d", workflowID, index)), Type: NodeTask,
								Priority: core.PriorityNormal, Timeout: workflowExecutionPropertyBound,
								Fn: func(ExecutionContext) error {
									defer completed.Add(1)
									entered <- index
									select {
									case <-gates[index]:
										if mask&(1<<uint(index)) != 0 {
											return fmt.Errorf("FCTR-062 task %d failed", index)
										}
										return nil
									case <-guard.Done():
										return guard.Err()
									}
								},
							}
							if err := graph.AddNode(node); err != nil {
								t.Fatal(err)
							}
						}
						if err := e.RegisterWorkflow(&WorkflowDefinition{ID: workflowID, Graph: graph}); err != nil {
							t.Fatal(err)
						}
						type observation struct {
							result *ExecutionResult
							err    error
							joined bool
						}
						done := make(chan observation, 1)
						go func() {
							result, err := e.ExecuteWorkflowAndWait(workflowID, "property-test", nil, workflowExecutionPropertyBound)
							done <- observation{result: result, err: err, joined: completed.Load() == int32(width)}
						}()
						for count := 0; count < width; count++ {
							select {
							case <-entered:
							case got := <-done:
								t.Fatalf("workflow returned with all gates closed: %+v", got)
							case <-guard.Done():
								t.Fatal("scheduler did not enter every gated callback")
							}
						}
						for step := 0; step < width; step++ {
							select {
							case got := <-done:
								t.Fatalf("workflow returned with %d gates still closed: %+v", width-step, got)
							default:
							}
							index := step
							if reverse {
								index = width - 1 - step
							}
							close(gates[index])
						}
						select {
						case got := <-done:
							if got.err != nil || got.result == nil {
								t.Fatalf("execute workflow: result=%v error=%v", got.result, got.err)
							}
							if !got.joined {
								t.Error("workflow returned before every task callback completed")
							}
							wantStatus := WorkflowSucceeded
							if mask != 0 {
								wantStatus = WorkflowFailed
							}
							if got.result.Status != wantStatus || len(got.result.NodeResults) != width {
								t.Errorf("status=%v nodes=%d, want status=%v nodes=%d", got.result.Status, len(got.result.NodeResults), wantStatus, width)
							}
							for index := 0; index < width; index++ {
								id := NodeID(fmt.Sprintf("%s-%d", workflowID, index))
								nr := got.result.NodeResults[id]
								if nr == nil {
									t.Errorf("missing task result %s", id)
									continue
								}
								if mask&(1<<uint(index)) != 0 {
									if nr.State != NodeFailed || !strings.Contains(nr.Error, fmt.Sprintf("FCTR-062 task %d failed", index)) {
										t.Errorf("scheduler lost task error: %+v", nr)
									}
								} else if nr.State != NodeSucceeded || nr.Error != "" {
									t.Errorf("successful callback produced %+v", nr)
								}
								if nr.RecoveryAttempted || nr.Retries != 0 {
									t.Errorf("unexpected recovery or retry: %+v", nr)
								}
							}
						case <-guard.Done():
							t.Fatal("workflow did not join released callbacks within the bound")
						}
						if recoveries.Load() != 0 {
							t.Error("recovery hook ran despite EnableRecovery=false")
						}
					})
				}
			}
		})
	}
}

// A zero timeout must use the same configured default with or without a scheduler.
func TestWorkflowExecutionFCTR062DefaultTimeoutRegression(t *testing.T) {
	e := newWorkflowExecutionPropertyEngine(t, 1)
	guard, cancel := context.WithTimeout(context.Background(), workflowExecutionPropertyBound)
	t.Cleanup(cancel)
	entered := make(chan struct{})
	release := make(chan struct{})
	node := &Node{
		ID: "fctr062-default-timeout", Type: NodeTask, Priority: core.PriorityNormal,
		Fn: func(ExecutionContext) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-guard.Done():
				return guard.Err()
			}
		},
	}
	execCtx, active := registerWorkflowExecutionPropertyNode(t, e, node)
	done := make(chan *NodeResult, 1)
	go func() { done <- e.executeNode(guard, execCtx, active, node.ID) }()
	select {
	case <-entered:
	case nr := <-done:
		t.Fatalf("zero timeout must inherit the configured default, not finish before its gated task: %+v", nr)
	case <-guard.Done():
		t.Fatal("default-timeout callback did not start")
	}
	close(release)
	select {
	case nr := <-done:
		if nr.State != NodeSucceeded || nr.Error != "" {
			t.Fatalf("zero timeout must inherit DefaultNodeTimeout; got %+v", nr)
		}
	case <-guard.Done():
		t.Fatal("default-timeout node did not finish after gate release")
	}
}

// FCTR-063: the formula counts invocations, not retries after the first call.
// All 40 bounded inputs per executor run concurrently, so the largest real
// backoff is 200ms + 400ms for the entire grid, not for each individual case.
func TestWorkflowExecutionFCTR063RetryBudgetProperties(t *testing.T) {
	for _, workers := range []int{0, 4} {
		t.Run(fmt.Sprintf("scheduler_workers=%d", workers), func(t *testing.T) {
			e := newWorkflowExecutionPropertyEngine(t, workers)
			ctx, cancel := context.WithTimeout(context.Background(), workflowExecutionPropertyBound)
			t.Cleanup(cancel)
			failure := errors.New("FCTR-063 generated failure prefix")
			type observation struct {
				name                   string
				attempts, wantAttempts int
				succeeds               bool
				result                 *NodeResult
			}
			const cases = 2 * 4 * 5
			done := make(chan observation, cases)
			launch := func(kind NodeType, prefix, limit int) {
				name := fmt.Sprintf("kind=%d/failures=%d/limit=%d", kind, prefix, limit)
				calls := new(atomic.Int32)
				node := &Node{
					ID: NodeID(name), Type: kind, Priority: core.PriorityNormal,
					Timeout: workflowExecutionPropertyBound, MaxRetries: limit,
					Fn: func(ExecutionContext) error {
						if int(calls.Add(1)) <= prefix {
							return failure
						}
						return nil
					},
				}
				execCtx, active := registerWorkflowExecutionPropertyNode(t, e, node)
				budget := limit
				if budget < 0 {
					budget = 0
				}
				budget++
				wantAttempts := prefix + 1
				if wantAttempts > budget {
					wantAttempts = budget
				}
				go func() {
					nr := e.executeNode(ctx, execCtx, active, node.ID)
					done <- observation{
						name: name, attempts: int(calls.Load()), wantAttempts: wantAttempts,
						succeeds: prefix < budget, result: nr,
					}
				}()
			}
			for _, kind := range []NodeType{NodeTask, NodeSubgraph} {
				for prefix := 0; prefix <= 3; prefix++ {
					for _, limit := range []int{-7, -1, 0, 1, 2} {
						launch(kind, prefix, limit)
					}
				}
			}
			for count := 0; count < cases; count++ {
				select {
				case got := <-done:
					if got.attempts != got.wantAttempts || got.result.Retries != got.wantAttempts-1 {
						t.Errorf("%s: calls=%d retries=%d, want calls=%d retries=%d", got.name, got.attempts, got.result.Retries, got.wantAttempts, got.wantAttempts-1)
					}
					if got.succeeds {
						if got.result.State != NodeSucceeded || got.result.Error != "" {
							t.Errorf("%s: eventual success produced %+v", got.name, got.result)
						}
					} else if got.result.State != NodeFailed || !strings.Contains(got.result.Error, failure.Error()) {
						t.Errorf("%s: exhausted budget lost final error: %+v", got.name, got.result)
					}
				case <-ctx.Done():
					t.Fatalf("retry grid exceeded its bound after %d/%d results", count, cases)
				}
			}
		})
	}
}

func TestWorkflowExecutionFCTR063CancellationProperties(t *testing.T) {
	for _, workers := range []int{0, 2} {
		t.Run(fmt.Sprintf("scheduler_workers=%d", workers), func(t *testing.T) {
			e := newWorkflowExecutionPropertyEngine(t, workers)
			for _, kind := range []NodeType{NodeTask, NodeSubgraph} {
				for _, limit := range []int{1, 3} {
					for _, blocked := range []bool{true, false} {
						name := fmt.Sprintf("kind=%d/limit=%d/blocked=%t", kind, limit, blocked)
						t.Run(name, func(t *testing.T) {
							guard, stop := context.WithTimeout(context.Background(), workflowExecutionPropertyBound)
							t.Cleanup(stop)
							ctx, cancel := context.WithCancel(guard)
							t.Cleanup(cancel)
							entered := make(chan struct{})
							release := make(chan struct{})
							var releaseOnce sync.Once
							unblock := func() { releaseOnce.Do(func() { close(release) }) }
							t.Cleanup(unblock)
							var calls atomic.Int32
							node := &Node{
								ID: NodeID(name), Type: kind, Priority: core.PriorityNormal,
								Timeout: workflowExecutionPropertyBound, MaxRetries: limit,
								Fn: func(ExecutionContext) error {
									if calls.Add(1) == 1 {
										if !blocked {
											// Timed cancellation is the input, not a sleep used
											// to assume that a worker has reached a checkpoint.
											// It precedes the first 200ms retry backoff.
											time.AfterFunc(20*time.Millisecond, cancel)
										}
										close(entered)
										if blocked {
											<-release
										}
									}
									return errors.New("FCTR-063 cancellation prefix")
								},
							}
							execCtx, active := registerWorkflowExecutionPropertyNode(t, e, node)
							done := make(chan *NodeResult, 1)
							go func() { done <- e.executeNode(ctx, execCtx, active, node.ID) }()
							select {
							case <-entered:
							case nr := <-done:
								t.Fatalf("node returned before its first callback entered: %+v", nr)
							case <-guard.Done():
								t.Fatal("first callback did not enter")
							}
							if blocked {
								cancel()
								unblock()
							}
							select {
							case nr := <-done:
								if ctx.Err() != context.Canceled || nr.State != NodeFailed || !strings.Contains(nr.Error, context.Canceled.Error()) {
									t.Errorf("cancellation was not preserved: context=%v result=%+v", ctx.Err(), nr)
								}
								if got := calls.Load(); got != 1 {
									t.Errorf("cancellation admitted another attempt: calls=%d, want 1", got)
								}
							case <-guard.Done():
								t.Fatal("cancellation did not terminate the retry wait")
							}
						})
					}
				}
			}
		})
	}
}
