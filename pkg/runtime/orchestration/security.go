package orchestration

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// SecurityConfig
// ──────────────────────────────────────────────

// SecurityConfig configures EOE security mitigations.
type SecurityConfig struct {
	Enabled                 bool
	MaxRollbacksPerWorkflow int           // max rollback operations per workflow lifetime
	MaxRollbacksPerCaller   int           // max rollback operations per caller lifetime
	RollbackRateWindow      time.Duration // window for rollback rate limiting
	MaxInvocationsPerCaller int           // max workflow invocations per caller per window
	InvocationWindow        time.Duration // window for invocation rate limiting
	VerifyExecutions        bool          // verify execution authorization
	PreventGraphMutation    bool          // detect graph changes during execution
	RequirePrivilege        bool          // require privilege level for execution
}

// DefaultSecurityConfig returns sensible defaults.
func DefaultSecurityConfig() SecurityConfig {
	return SecurityConfig{
		Enabled:                 true,
		MaxRollbacksPerWorkflow: 3,
		MaxRollbacksPerCaller:   10,
		RollbackRateWindow:      5 * time.Minute,
		MaxInvocationsPerCaller: 100,
		InvocationWindow:        1 * time.Minute,
		VerifyExecutions:        true,
		PreventGraphMutation:    true,
		RequirePrivilege:        false,
	}
}

// ──────────────────────────────────────────────
// ExecutionGuard
// ──────────────────────────────────────────────

// ExecutionGuard validates that callers are authorized to perform operations.
type ExecutionGuard struct {
	cfg SecurityConfig
	mu  sync.RWMutex

	// Per-caller invocation tracking
	invocations map[string]*callerTracker

	// Per-workflow rollback tracking
	rollbacks map[WorkflowID]*workflowRollbackTracker

	// Per-caller rollback tracking (added for F6 security fix)
	callerRollbacks map[string]*callerRollbackTracker
}

type callerTracker struct {
	count   int
	resetAt time.Time
}

type workflowRollbackTracker struct {
	count   int
	resetAt time.Time
}

type callerRollbackTracker struct {
	count   int
	resetAt time.Time
}

// NewExecutionGuard creates an execution guard.
func NewExecutionGuard(cfg SecurityConfig) *ExecutionGuard {
	return &ExecutionGuard{
		cfg:             cfg,
		invocations:     make(map[string]*callerTracker),
		rollbacks:       make(map[WorkflowID]*workflowRollbackTracker),
		callerRollbacks: make(map[string]*callerRollbackTracker),
	}
}

// CheckInvocation checks if a caller is allowed to invoke a workflow.
func (g *ExecutionGuard) CheckInvocation(caller string) error {
	if !g.cfg.Enabled || !g.cfg.VerifyExecutions {
		return nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	tracker, ok := g.invocations[caller]
	now := time.Now()

	if !ok || now.After(tracker.resetAt) {
		g.invocations[caller] = &callerTracker{
			count:   1,
			resetAt: now.Add(g.cfg.InvocationWindow),
		}
		return nil
	}

	tracker.count++
	if tracker.count > g.cfg.MaxInvocationsPerCaller {
		return fmt.Errorf("%w: caller %s exceeded invocation limit (%d per %v)",
			ErrExecutionNotPermitted, caller, g.cfg.MaxInvocationsPerCaller, g.cfg.InvocationWindow)
	}

	return nil
}

// RecordRollback records a rollback for rate limiting.
func (g *ExecutionGuard) RecordRollback(workflowID WorkflowID, caller string) error {
	if !g.cfg.Enabled {
		return nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()

	// Validate both budgets before committing either debit or window reset.
	tracker, ok := g.rollbacks[workflowID]
	if !ok || now.After(tracker.resetAt) {
		tracker = &workflowRollbackTracker{
			resetAt: now.Add(g.cfg.RollbackRateWindow),
		}
	} else if tracker.count >= g.cfg.MaxRollbacksPerWorkflow {
		return fmt.Errorf("%w: workflow %s exceeded rollback limit (%d per %v)",
			ErrExecutionNotPermitted, workflowID, g.cfg.MaxRollbacksPerWorkflow, g.cfg.RollbackRateWindow)
	}

	var ct *callerRollbackTracker
	if caller != "" && g.cfg.MaxRollbacksPerCaller > 0 {
		ct, ok = g.callerRollbacks[caller]
		if !ok || now.After(ct.resetAt) {
			ct = &callerRollbackTracker{
				resetAt: now.Add(g.cfg.RollbackRateWindow),
			}
		} else if ct.count >= g.cfg.MaxRollbacksPerCaller {
			return fmt.Errorf("%w: caller %s exceeded global rollback limit (%d per %v)",
				ErrExecutionNotPermitted, caller, g.cfg.MaxRollbacksPerCaller, g.cfg.RollbackRateWindow)
		}
	}

	tracker.count++
	g.rollbacks[workflowID] = tracker
	if ct != nil {
		ct.count++
		g.callerRollbacks[caller] = ct
	}

	return nil
}

// ──────────────────────────────────────────────
// GraphMutationDetector
// ──────────────────────────────────────────────

// GraphMutationDetector detects if a graph has been modified during execution.
type GraphMutationDetector struct {
	mu        sync.RWMutex
	snapshots map[ExecutionID]*graphSnapshot
	enabled   bool
}

type graphSnapshot struct {
	nodeChecksums map[NodeID]uint64
	edgeCount     int
}

// NewGraphMutationDetector creates a mutation detector.
func NewGraphMutationDetector(enabled bool) *GraphMutationDetector {
	return &GraphMutationDetector{
		snapshots: make(map[ExecutionID]*graphSnapshot),
		enabled:   enabled,
	}
}

// Snapshot records a graph's state for later comparison.
func (d *GraphMutationDetector) Snapshot(executionID ExecutionID, graph *ExecutionGraph) {
	nodes := graph.Nodes()
	checksums := make(map[NodeID]uint64)
	for _, n := range nodes {
		// Use a simple hash based on node properties
		checksums[n.ID] = hashNode(n)
	}

	d.mu.Lock()
	d.snapshots[executionID] = &graphSnapshot{
		nodeChecksums: checksums,
		edgeCount:     graph.EdgeCount(),
	}
	d.mu.Unlock()
}

// DetectMutation compares the current graph state against the snapshot.
func (d *GraphMutationDetector) DetectMutation(executionID ExecutionID, graph *ExecutionGraph) error {
	if !d.enabled {
		return nil
	}

	if !d.enabled {
		return nil
	}

	d.mu.RLock()
	base := d.snapshots[executionID]
	d.mu.RUnlock()

	if base == nil {
		return nil // no snapshot to compare against
	}

	if graph.EdgeCount() != base.edgeCount {
		return ErrGraphModified
	}

	nodes := graph.Nodes()
	if len(nodes) != len(base.nodeChecksums) {
		return ErrGraphModified
	}

	for _, n := range nodes {
		expected, ok := base.nodeChecksums[n.ID]
		if !ok {
			return ErrGraphModified
		}
		if hashNode(n) != expected {
			return ErrGraphModified
		}
	}

	return nil
}

// Delete removes the snapshot for an execution.
func (d *GraphMutationDetector) Delete(executionID ExecutionID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.snapshots, executionID)
}

// hashNode creates a simple hash from node properties.
func hashNode(n *Node) uint64 {
	h := uint64(0)
	for _, c := range n.ID {
		h = h*31 + uint64(c)
	}
	h = h*7 + uint64(n.Type)
	h = h*13 + uint64(n.State)
	return h
}

// ──────────────────────────────────────────────
// SecurityManager
// ──────────────────────────────────────────────

// SecurityManager coordinates all EOE security checks.
type SecurityManager struct {
	cfg              SecurityConfig
	guard            *ExecutionGuard
	mutationDetector *GraphMutationDetector
}

// NewSecurityManager creates a security manager.
func NewSecurityManager(cfg SecurityConfig) *SecurityManager {
	return &SecurityManager{
		cfg:              cfg,
		guard:            NewExecutionGuard(cfg),
		mutationDetector: NewGraphMutationDetector(cfg.PreventGraphMutation),
	}
}

// Config returns the security configuration.
func (sm *SecurityManager) Config() SecurityConfig { return sm.cfg }

// Guard returns the execution guard.
func (sm *SecurityManager) Guard() *ExecutionGuard { return sm.guard }

// MutationDetector returns the mutation detector.
func (sm *SecurityManager) MutationDetector() *GraphMutationDetector { return sm.mutationDetector }

// CheckAll runs all security checks for a workflow execution.
func (sm *SecurityManager) CheckAll(executionID ExecutionID, workflowID WorkflowID, caller string, graph *ExecutionGraph, privilegeLevel int) error {
	if !sm.cfg.Enabled {
		return nil
	}

	// 1. Check caller invocation rate
	if err := sm.guard.CheckInvocation(caller); err != nil {
		return err
	}

	// 2. Check privilege level
	if sm.cfg.RequirePrivilege && privilegeLevel < 1 {
		return fmt.Errorf("%w: insufficient privilege level %d for execution", ErrExecutionNotPermitted, privilegeLevel)
	}

	// 3. Snapshot graph for mutation detection
	if sm.cfg.PreventGraphMutation {
		sm.mutationDetector.Snapshot(executionID, graph)
	}

	return nil
}

// ──────────────────────────────────────────────
// Tracked atomic counters
// ──────────────────────────────────────────────

type atomicCounter struct {
	val atomic.Int64
}

func (ac *atomicCounter) Inc() int64  { return ac.val.Add(1) }
func (ac *atomicCounter) Dec() int64  { return ac.val.Add(-1) }
func (ac *atomicCounter) Load() int64 { return ac.val.Load() }
func (ac *atomicCounter) Reset()      { ac.val.Store(0) }
