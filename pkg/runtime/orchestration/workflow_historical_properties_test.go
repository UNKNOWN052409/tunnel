package orchestration

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
)

// FCTR-068: configured policy, rather than graph registration or a prior
// caller's grant, decides admission for every workflow/owner/metadata tuple.
// Both allowed and denied tuples are necessary: rejecting every execution is
// not a policy implementation. These are real node side effects, not mocks.
func TestHistoricalWorkflowPolicyAdmissionMatrix(t *testing.T) {
	for _, grants := range []uint16{0, 255, 1, 2, 4, 8, 16, 32, 64, 128, 85, 170, 15, 240, 51, 204} {
		t.Run(fmt.Sprintf("grants=%02x", grants), func(t *testing.T) {
			cfg := DefaultWorkflowConfig()
			cfg.EnableRecovery = false
			e := NewWorkflowEngine(cfg, nil)
			e.Start()
			t.Cleanup(e.Stop)
			var checks, effects [8]atomic.Int32
			e.PolicyCheckFn = func(workflow WorkflowID, owner string, metadata map[string]string) error {
				index, ok := historicalPolicyTuple(workflow, owner, metadata)
				if !ok || metadata["correlation"] != "preserve" {
					return errors.New("unknown policy input")
				}
				checks[index].Add(1)
				if grants&(1<<uint(index)) == 0 {
					return errors.New("configured policy denies this tuple")
				}
				return nil
			}
			for workflow := 0; workflow < 2; workflow++ {
				id := WorkflowID(fmt.Sprintf("historical-policy-%d", workflow))
				graph := NewExecutionGraph()
				for node := 0; node < 2; node++ {
					nodeID := NodeID(fmt.Sprintf("%s-node-%d", id, node))
					if err := graph.AddNode(&Node{
						ID: nodeID, Type: NodeTask, Timeout: time.Second,
						Fn: func(ctx ExecutionContext) error {
							index, ok := historicalPolicyTuple(ctx.WorkflowID, ctx.Owner, ctx.Metadata)
							if !ok || ctx.Metadata["correlation"] != "preserve" {
								return errors.New("node received altered authorization inputs")
							}
							effects[index].Add(1)
							if checks[index].Load() == 0 {
								return errors.New("node ran before policy was checked")
							}
							return nil
						},
					}); err != nil {
						t.Fatal(err)
					}
				}
				if err := graph.AddEdge(Edge{
					From: NodeID(fmt.Sprintf("%s-node-0", id)),
					To:   NodeID(fmt.Sprintf("%s-node-1", id)), Type: EdgeDependency,
				}); err != nil {
					t.Fatal(err)
				}
				if err := e.RegisterWorkflow(&WorkflowDefinition{ID: id, Graph: graph}); err != nil {
					t.Fatal(err)
				}
			}
			accepted := 0
			for index := 0; index < 8; index++ {
				workflow := WorkflowID(fmt.Sprintf("historical-policy-%d", index/4))
				owner := fmt.Sprintf("caller-%d", (index/2)%2)
				scope := []string{"read", "execute"}[index%2]
				beforeContexts := e.GetContextManager().Count()
				result, err := e.ExecuteWorkflow(workflow, owner, map[string]string{
					"scope": scope, "correlation": "preserve",
				}, 2*time.Second)
				if checks[index].Load() == 0 {
					t.Fatalf("tuple %d bypassed the policy hook", index)
				}
				if grants&(1<<uint(index)) == 0 {
					if !errors.Is(err, ErrExecutionNotPermitted) || result != nil {
						t.Fatalf("denied tuple %d: result=%+v error=%v", index, result, err)
					}
					if effects[index].Load() != 0 || e.GetContextManager().Count() != beforeContexts {
						t.Fatalf("denied tuple %d caused node effects or allocated an execution context", index)
					}
				} else {
					if err != nil || result == nil || result.Status != WorkflowSucceeded {
						t.Fatalf("allowed tuple %d did not complete: result=%+v error=%v", index, result, err)
					}
					if effects[index].Load() != 2 || len(result.NodeResults) != 2 {
						t.Fatalf("allowed tuple %d: effects=%d results=%d want=2 each", index, effects[index].Load(), len(result.NodeResults))
					}
					for node, outcome := range result.NodeResults {
						if outcome == nil || outcome.State != NodeSucceeded {
							t.Fatalf("allowed tuple %d node %s did not succeed: %+v", index, node, outcome)
						}
					}
					accepted++
				}
				if e.GetActiveCount() != 0 || e.GetHistory().Stats().Total != accepted {
					t.Fatalf("tuple %d: admission leaked an active execution or recorded a denied execution", index)
				}
			}
		})
	}
}

// A real but deliberately unstarted scheduler makes leaked submissions
// observable without letting unauthorized tasks execute. The direct-execution
// matrix above independently proves the node side-effect boundary.
func TestHistoricalWorkflowPolicyDenialPrecedesSchedulerSubmission(t *testing.T) {
	for _, nodes := range []int{1, 3, 8} {
		t.Run(fmt.Sprintf("nodes=%d", nodes), func(t *testing.T) {
			sched := scheduler.New(scheduler.Config{
				WorkerCount: 1, LocalQueueSize: 16, GlobalQueueSize: 16,
				MaxInflight: 32, TaskTimeout: 200 * time.Millisecond,
			}, nil)
			t.Cleanup(func() {
				if err := sched.Stop(context.Background()); err != nil {
					t.Errorf("stop unused scheduler: %v", err)
				}
			})
			e := NewWorkflowEngine(DefaultWorkflowConfig(), sched)
			e.Start()
			t.Cleanup(e.Stop)
			var checked, inputsMatched atomic.Bool
			var effects atomic.Int32
			e.PolicyCheckFn = func(workflow WorkflowID, owner string, metadata map[string]string) error {
				checked.Store(true)
				inputsMatched.Store(workflow == "denied" && owner == "unprivileged" && len(metadata) == 0)
				return errors.New("deny all unprivileged management workflows")
			}
			graph := NewExecutionGraph()
			for node := 0; node < nodes; node++ {
				if err := graph.AddNode(&Node{
					ID: NodeID(fmt.Sprintf("effect-%d", node)), Type: NodeTask,
					Timeout: 200 * time.Millisecond,
					Fn:      func(ExecutionContext) error { effects.Add(1); return nil },
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.RegisterWorkflow(&WorkflowDefinition{ID: "denied", Graph: graph}); err != nil {
				t.Fatal(err)
			}
			result, err := e.ExecuteWorkflow("denied", "unprivileged", nil, time.Second)
			if !checked.Load() || !inputsMatched.Load() || !errors.Is(err, ErrExecutionNotPermitted) || result != nil {
				t.Errorf("denial boundary: checked=%v inputs=%v result=%+v error=%v", checked.Load(), inputsMatched.Load(), result, err)
			}
			if got := sched.Metrics()["tasks_submitted"]; got != 0 {
				t.Errorf("policy denial submitted %d unauthorized scheduler tasks", got)
			}
			if effects.Load() != 0 || e.GetContextManager().Count() != 0 || e.GetActiveCount() != 0 || e.GetHistory().Stats().Total != 0 {
				t.Error("denied workflow produced an execution side effect")
			}
		})
	}
}

func historicalPolicyTuple(workflow WorkflowID, owner string, metadata map[string]string) (int, bool) {
	var workflowIndex, ownerIndex, scopeIndex int
	switch workflow {
	case "historical-policy-0":
		workflowIndex = 0
	case "historical-policy-1":
		workflowIndex = 1
	default:
		return 0, false
	}
	switch owner {
	case "caller-0":
		ownerIndex = 0
	case "caller-1":
		ownerIndex = 1
	default:
		return 0, false
	}
	switch metadata["scope"] {
	case "read":
		scopeIndex = 0
	case "execute":
		scopeIndex = 1
	default:
		return 0, false
	}
	return 4*workflowIndex + 2*ownerIndex + scopeIndex, true
}
