package orchestration

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// RollbackManager
// ──────────────────────────────────────────────

// RollbackManager handles compensating actions and rollback execution.
type RollbackManager struct {
	mu          sync.RWMutex
	compActions map[NodeID]CompensatingAction // registered compensating actions
	history     []RollbackRecord
	historyCap  int
}

// NewRollbackManager creates a rollback manager.
func NewRollbackManager(historyCapacity int) *RollbackManager {
	if historyCapacity <= 0 {
		historyCapacity = 10000
	}
	return &RollbackManager{
		compActions: make(map[NodeID]CompensatingAction),
		history:     make([]RollbackRecord, 0, historyCapacity),
		historyCap:  historyCapacity,
	}
}

// RegisterCompensatingAction registers an undo function for a node.
func (rm *RollbackManager) RegisterCompensatingAction(action CompensatingAction) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.compActions[action.NodeID] = action
}

// UnregisterCompensatingAction removes a compensating action.
func (rm *RollbackManager) UnregisterCompensatingAction(nodeID NodeID) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	delete(rm.compActions, nodeID)
}

// HasCompensatingAction returns whether a compensating action is registered.
func (rm *RollbackManager) HasCompensatingAction(nodeID NodeID) bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	_, ok := rm.compActions[nodeID]
	return ok
}

// ──────────────────────────────────────────────
// Rollback Plan
// ──────────────────────────────────────────────

// RollbackPlan defines a set of compensating actions to execute.
type RollbackPlan struct {
	WorkflowID  WorkflowID           `json:"workflow_id"`
	ExecutionID ExecutionID          `json:"execution_id"`
	Actions     []CompensatingAction `json:"actions"`
	Reason      string               `json:"reason"`
}

// CreateRollbackPlan creates a rollback plan for a set of completed nodes.
// Nodes are rolled back in reverse topological order.
func (rm *RollbackManager) CreateRollbackPlan(workflowID WorkflowID, executionID ExecutionID, completedNodes []NodeID, graph *ExecutionGraph, reason string) (*RollbackPlan, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	if len(completedNodes) == 0 {
		return nil, fmt.Errorf("orchestration: no nodes to roll back")
	}

	// Get topological order and reverse it for rollback
	order, err := graph.TopologicalSort()
	if err != nil {
		return nil, fmt.Errorf("orchestration: cannot create rollback plan: %w", err)
	}

	// Build set of completed nodes
	completed := make(map[NodeID]bool)
	for _, id := range completedNodes {
		completed[id] = true
	}

	// Select compensating actions in reverse order
	actions := make([]CompensatingAction, 0, len(completedNodes))
	for i := len(order) - 1; i >= 0; i-- {
		id := order[i]
		if !completed[id] {
			continue
		}
		if action, ok := rm.compActions[id]; ok {
			actions = append(actions, action)
		}
	}

	if len(actions) == 0 {
		return nil, ErrNoCompensatingAction
	}

	return &RollbackPlan{
		WorkflowID:  workflowID,
		ExecutionID: executionID,
		Actions:     actions,
		Reason:      reason,
	}, nil
}

// ──────────────────────────────────────────────
// Rollback Execution
// ──────────────────────────────────────────────

// RollbackResult captures the outcome of a rollback operation.
type RollbackResult struct {
	Plan        *RollbackPlan        `json:"plan"`
	Success     bool                 `json:"success"`
	Results     []RollbackStepResult `json:"results"`
	StartedAt   time.Time            `json:"started_at"`
	CompletedAt time.Time            `json:"completed_at"`
	Error       string               `json:"error,omitempty"`
}

// RollbackStepResult captures the outcome of a single compensating action.
type RollbackStepResult struct {
	NodeID   NodeID        `json:"node_id"`
	Success  bool          `json:"success"`
	Error    string        `json:"error,omitempty"`
	Duration time.Duration `json:"duration"`
}

// ExecuteRollback executes a rollback plan.
func (rm *RollbackManager) ExecuteRollback(ctx ExecutionContext, plan *RollbackPlan) *RollbackResult {
	result := &RollbackResult{
		Plan:      plan,
		Success:   true,
		StartedAt: time.Now(),
		Results:   make([]RollbackStepResult, 0, len(plan.Actions)),
	}

	for i, action := range plan.Actions {
		stepStart := time.Now()
		stepResult := RollbackStepResult{
			NodeID: action.NodeID,
		}

		// Execute compensating action
		err := action.Action(ctx)
		if err != nil {
			stepResult.Success = false
			stepResult.Error = err.Error()
			result.Success = false
		} else {
			stepResult.Success = true
		}

		stepResult.Duration = time.Since(stepStart)
		result.Results = append(result.Results, stepResult)

		// Record in history
		rm.recordRollback(RollbackRecord{
			WorkflowID:  plan.WorkflowID,
			ExecutionID: plan.ExecutionID,
			NodeID:      action.NodeID,
			Action:      fmt.Sprintf("compensate-node-%d", i),
			Success:     stepResult.Success,
			Error:       stepResult.Error,
			Timestamp:   time.Now(),
		})
	}

	result.CompletedAt = time.Now()
	return result
}

// PartialRollback rolls back only specified nodes.
func (rm *RollbackManager) PartialRollback(ctx ExecutionContext, plan *RollbackPlan, nodeIDs []NodeID) *RollbackResult {
	targetSet := make(map[NodeID]bool)
	for _, id := range nodeIDs {
		targetSet[id] = true
	}

	filteredActions := make([]CompensatingAction, 0, len(nodeIDs))
	for _, action := range plan.Actions {
		if targetSet[action.NodeID] {
			filteredActions = append(filteredActions, action)
		}
	}

	filteredPlan := &RollbackPlan{
		WorkflowID:  plan.WorkflowID,
		ExecutionID: plan.ExecutionID,
		Actions:     filteredActions,
		Reason:      plan.Reason,
	}

	return rm.ExecuteRollback(ctx, filteredPlan)
}

// FullRollback rolls back all nodes in reverse topological order.
func (rm *RollbackManager) FullRollback(execCtx ExecutionContext, workflowID WorkflowID, executionID ExecutionID, completedNodes []NodeID, graph *ExecutionGraph, reason string) *RollbackResult {
	plan, err := rm.CreateRollbackPlan(workflowID, executionID, completedNodes, graph, reason)
	if err != nil {
		return &RollbackResult{
			Success: false,
			Error:   err.Error(),
		}
	}
	return rm.ExecuteRollback(execCtx, plan)
}

// ──────────────────────────────────────────────
// Rollback Validation
// ──────────────────────────────────────────────

// ValidateRollback verifies that all compensating actions succeeded.
func (rm *RollbackManager) ValidateRollback(result *RollbackResult) error {
	if result == nil {
		return fmt.Errorf("orchestration: nil rollback result")
	}
	if !result.Success {
		return fmt.Errorf("%w: rollback had failures", ErrRollbackFailed)
	}
	for _, sr := range result.Results {
		if !sr.Success {
			return fmt.Errorf("%w: node %s: %s", ErrRollbackFailed, sr.NodeID, sr.Error)
		}
	}
	return nil
}

// ──────────────────────────────────────────────
// History
// ──────────────────────────────────────────────

// recordRollback appends a rollback record to history.
func (rm *RollbackManager) recordRollback(record RollbackRecord) {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	if len(rm.history) >= rm.historyCap {
		keep := rm.historyCap * 3 / 4
		if keep < 1 {
			keep = 1
		}
		copy(rm.history, rm.history[len(rm.history)-keep:])
		rm.history = rm.history[:keep]
	}

	rm.history = append(rm.history, record)
}

// GetRollbackHistory returns rollback history for a workflow or execution.
func (rm *RollbackManager) GetRollbackHistory(workflowID WorkflowID, executionID ExecutionID) []RollbackRecord {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	var records []RollbackRecord
	for _, r := range rm.history {
		if workflowID != "" && r.WorkflowID != workflowID {
			continue
		}
		if executionID != "" && r.ExecutionID != executionID {
			continue
		}
		records = append(records, r)
	}

	// Sort by timestamp descending
	sort.Slice(records, func(i, j int) bool {
		return records[i].Timestamp.After(records[j].Timestamp)
	})

	return records
}
