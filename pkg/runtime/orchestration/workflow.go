package orchestration

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
)

// ──────────────────────────────────────────────
// NodeExecutionFn — the function type executed for a task node
// ──────────────────────────────────────────────

// NodeExecutionFn is the signature for a task node execution function.
// It receives the execution context with metadata, node results, and
// deadline information, and returns an optional output map and error.
type NodeExecutionFn func(ctx ExecutionContext) (map[string]string, error)

// ──────────────────────────────────────────────
// WorkflowConfig
// ──────────────────────────────────────────────

// WorkflowConfig configures the workflow engine.
type WorkflowConfig struct {
	MaxConcurrentWorkflows int           // max workflows running simultaneously
	DefaultNodeTimeout     time.Duration // default per-node timeout
	DefaultWorkflowTimeout time.Duration // default per-workflow timeout
	EnableRecovery         bool          // attempt recovery on failure
	EnableResourceTracking bool          // track resource usage
}

// DefaultWorkflowConfig returns sensible defaults.
func DefaultWorkflowConfig() WorkflowConfig {
	return WorkflowConfig{
		MaxConcurrentWorkflows: 64,
		DefaultNodeTimeout:     5 * time.Minute,
		DefaultWorkflowTimeout: 30 * time.Minute,
		EnableRecovery:         true,
		EnableResourceTracking: true,
	}
}

// ──────────────────────────────────────────────
// WorkflowEngine
// ──────────────────────────────────────────────

// WorkflowEngine is the central orchestrator. It manages workflow registration,
// execution, lifecycle, and provides integration with the scheduler.
type WorkflowEngine struct {
	cfg       WorkflowConfig
	scheduler *scheduler.Scheduler

	definitions map[WorkflowID]*WorkflowDefinition
	defMu       sync.RWMutex

	running atomic.Bool
	started atomic.Bool
	baseCtx context.Context
	cancel  context.CancelFunc
	done    chan struct{}

	ctxMgr  *ContextManager
	history *ExecutionHistory

	// Active executions
	activeMu    sync.RWMutex
	active      map[ExecutionID]*activeExecution
	activeCount atomic.Int64
	maxActive   int64

	// Graceful shutdown
	shutdownMu sync.Mutex
	shutdownFn func()

	// Recovery hook (set externally to avoid circular import with resilience)
	RecoveryFn func(nodeID NodeID, err error, execCtx ExecutionContext) error

	// Policy check hook (set externally to avoid circular import with KPDE)
	PolicyCheckFn func(workflowID WorkflowID, owner string, metadata map[string]string) error

	// Task injection protection — tracks registered node IDs with functions
	trustedNodesMu sync.RWMutex
	trustedNodes   map[NodeID]bool

	// Events
	eventSubs   []chan WorkflowEvent
	eventSubsMu sync.RWMutex
}

type activeExecution struct {
	workflowID  WorkflowID
	executionID ExecutionID
	graph       *ExecutionGraph
	results     map[NodeID]*NodeResult
	resultsMu   sync.Mutex
	cancel      context.CancelFunc
	completed   chan struct{}
	startedAt   time.Time
}

// NewWorkflowEngine creates a workflow engine.
func NewWorkflowEngine(cfg WorkflowConfig, sched *scheduler.Scheduler) *WorkflowEngine {
	if cfg.MaxConcurrentWorkflows <= 0 {
		cfg.MaxConcurrentWorkflows = 64
	}
	if cfg.DefaultNodeTimeout <= 0 {
		cfg.DefaultNodeTimeout = 5 * time.Minute
	}
	if cfg.DefaultWorkflowTimeout <= 0 {
		cfg.DefaultWorkflowTimeout = 30 * time.Minute
	}

	return &WorkflowEngine{
		cfg:          cfg,
		scheduler:    sched,
		definitions:  make(map[WorkflowID]*WorkflowDefinition),
		ctxMgr:       NewContextManager(24 * time.Hour),
		history:      NewExecutionHistory(10000),
		active:       make(map[ExecutionID]*activeExecution),
		maxActive:    int64(cfg.MaxConcurrentWorkflows),
		trustedNodes: make(map[NodeID]bool),
		done:         make(chan struct{}),
	}
}

// Start begins the engine lifecycle.
func (e *WorkflowEngine) Start() {
	if !e.started.CompareAndSwap(false, true) {
		return
	}
	e.baseCtx, e.cancel = context.WithCancel(context.Background())
	e.running.Store(true)
}

// Stop gracefully shuts down the engine.
func (e *WorkflowEngine) Stop() {
	if !e.started.CompareAndSwap(true, false) {
		return
	}

	e.running.Store(false)

	// Cancel the base context to propagate shutdown to all derived contexts
	if e.cancel != nil {
		e.cancel()
	}

	// Cancel all active executions
	e.activeMu.Lock()
	for id, active := range e.active {
		if active.cancel != nil {
			active.cancel()
		}
		delete(e.active, id)
	}
	e.activeMu.Unlock()

	// Close all event subscriber channels
	e.eventSubsMu.Lock()
	for _, ch := range e.eventSubs {
		close(ch)
	}
	e.eventSubs = nil
	e.eventSubsMu.Unlock()

	e.ctxMgr.Stop()
	close(e.done)
}

// ──────────────────────────────────────────────
// Workflow Registration
// ──────────────────────────────────────────────

// RegisterWorkflow registers a workflow definition.
func (e *WorkflowEngine) RegisterWorkflow(def *WorkflowDefinition) error {
	if def == nil {
		return fmt.Errorf("orchestration: nil workflow definition")
	}
	if def.ID == "" {
		return fmt.Errorf("orchestration: workflow ID must not be empty")
	}

	// Validate graph
	if def.Graph != nil {
		if err := def.Graph.Validate(); err != nil {
			return fmt.Errorf("orchestration: workflow %s graph validation failed: %w", def.ID, err)
		}
	}

	e.defMu.Lock()
	defer e.defMu.Unlock()

	if _, exists := e.definitions[def.ID]; exists {
		return ErrWorkflowAlreadyExists
	}

	e.definitions[def.ID] = def

	// Register trusted nodes for task injection protection
	if def.Graph != nil {
		e.trustedNodesMu.Lock()
		for _, node := range def.Graph.Nodes() {
			if node.Fn != nil {
				e.trustedNodes[node.ID] = true
			}
		}
		e.trustedNodesMu.Unlock()
	}

	return nil
}

// UnregisterWorkflow removes a workflow definition.
func (e *WorkflowEngine) UnregisterWorkflow(id WorkflowID) error {
	e.defMu.Lock()
	defer e.defMu.Unlock()

	def, exists := e.definitions[id]
	if !exists {
		return ErrWorkflowNotRegistered
	}

	// Remove trusted nodes for this workflow
	if def.Graph != nil {
		e.trustedNodesMu.Lock()
		for _, node := range def.Graph.Nodes() {
			delete(e.trustedNodes, node.ID)
		}
		e.trustedNodesMu.Unlock()
	}

	delete(e.definitions, id)
	return nil
}

// GetWorkflow returns a workflow definition by ID.
func (e *WorkflowEngine) GetWorkflow(id WorkflowID) (*WorkflowDefinition, error) {
	e.defMu.RLock()
	defer e.defMu.RUnlock()

	def, ok := e.definitions[id]
	if !ok {
		return nil, ErrWorkflowNotRegistered
	}
	return def, nil
}

// ListWorkflows returns all registered workflow IDs.
func (e *WorkflowEngine) ListWorkflows() []WorkflowID {
	e.defMu.RLock()
	defer e.defMu.RUnlock()

	ids := make([]WorkflowID, 0, len(e.definitions))
	for id := range e.definitions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// ──────────────────────────────────────────────
// Workflow Execution
// ──────────────────────────────────────────────

// ExecuteWorkflow executes a workflow by ID with the given options.
func (e *WorkflowEngine) ExecuteWorkflow(workflowID WorkflowID, owner string, metadata map[string]string, timeout time.Duration) (*ExecutionResult, error) {
	e.defMu.RLock()
	def, ok := e.definitions[workflowID]
	e.defMu.RUnlock()

	if !ok {
		return nil, ErrWorkflowNotRegistered
	}
	if def.Graph == nil {
		return nil, fmt.Errorf("orchestration: workflow %s has no graph", workflowID)
	}

	if !e.running.Load() {
		return nil, fmt.Errorf("orchestration: engine is not running")
	}

	// Enforce max concurrent workflows
	if e.activeCount.Load() >= e.maxActive {
		return nil, fmt.Errorf("orchestration: max concurrent workflows reached (%d)", e.maxActive)
	}

	// Policy verification hook
	if e.PolicyCheckFn != nil {
		if err := e.PolicyCheckFn(workflowID, owner, metadata); err != nil {
			return nil, fmt.Errorf("%w: policy check failed for workflow %s: %v", ErrExecutionNotPermitted, workflowID, err)
		}
	}

	if timeout <= 0 {
		if def.Timeout > 0 {
			timeout = def.Timeout
		} else {
			timeout = e.cfg.DefaultWorkflowTimeout
		}
	}

	// Create execution context
	deadline := time.Now().Add(timeout)
	ctx := e.ctxMgr.CreateContext(workflowID, owner, core.PriorityNormal, deadline)
	if metadata != nil {
		for k, v := range metadata {
			SetMetadata(ctx, k, v)
		}
	}

	// Clone the graph to prevent mutation during execution
	graph := def.Graph.Clone()

	execCtx, cancel := context.WithDeadline(e.baseCtx, deadline)

	active := &activeExecution{
		workflowID:  workflowID,
		executionID: ctx.ExecutionID,
		graph:       graph,
		results:     make(map[NodeID]*NodeResult),
		cancel:      cancel,
		completed:   make(chan struct{}),
		startedAt:   time.Now(),
	}

	e.activeMu.Lock()
	e.active[ctx.ExecutionID] = active
	e.activeCount.Add(1)
	e.activeMu.Unlock()

	// Execute asynchronously
	go func() {
		defer func() {
			e.activeMu.Lock()
			delete(e.active, ctx.ExecutionID)
			e.activeCount.Add(-1)
			e.activeMu.Unlock()
			close(active.completed)
		}()

		result := e.executeGraph(execCtx, ctx, active)
		_ = e.ctxMgr.UpdateState(ctx.ExecutionID, result.Status)
		e.history.Record(result)
	}()

	// Wait for completion
	select {
	case <-active.completed:
	case <-execCtx.Done():
	}

	e.activeMu.RLock()
	finalResult := e.buildResult(active)
	e.activeMu.RUnlock()

	return finalResult, nil
}

// ExecuteWorkflowAndWait executes a workflow and blocks until completion.
func (e *WorkflowEngine) ExecuteWorkflowAndWait(workflowID WorkflowID, owner string, metadata map[string]string, timeout time.Duration) (*ExecutionResult, error) {
	result, err := e.ExecuteWorkflow(workflowID, owner, metadata, timeout)
	if err != nil {
		return nil, err
	}

	// The async goroutine already completed since ExecuteWorkflow waits
	return result, nil
}

// ──────────────────────────────────────────────
// Graph Execution Core
// ──────────────────────────────────────────────

var workflowStatusToEventKind = map[WorkflowStatus]WorkflowEventKind{
	WorkflowSucceeded: WorkflowSucceededEvent,
	WorkflowFailed:    WorkflowFailedEvent,
	WorkflowCancelled: WorkflowCancelledEvent,
	WorkflowTimedOut:  WorkflowTimedOutEvent,
}

func (e *WorkflowEngine) executeGraph(ctx context.Context, execCtx *ExecutionContext, active *activeExecution) *ExecutionResult {
	result := &ExecutionResult{
		WorkflowID:  execCtx.WorkflowID,
		ExecutionID: execCtx.ExecutionID,
		Status:      WorkflowRunning,
		StartedAt:   active.startedAt,
		NodeResults: make(map[NodeID]*NodeResult),
	}

	e.emitEvent(WorkflowEvent{Kind: WorkflowStartedEvent, WorkflowID: execCtx.WorkflowID, ExecutionID: execCtx.ExecutionID})
	_ = e.ctxMgr.UpdateState(execCtx.ExecutionID, WorkflowRunning)

	// Topological sort to determine execution order
	order, err := active.graph.TopologicalSort()
	if err != nil {
		result.Status = WorkflowFailed
		result.Error = err.Error()
		result.CompletedAt = time.Now()
		result.Duration = result.CompletedAt.Sub(result.StartedAt)
		e.emitEvent(WorkflowEvent{Kind: WorkflowFailedEvent, WorkflowID: execCtx.WorkflowID, ExecutionID: execCtx.ExecutionID, Error: err.Error()})
		return result
	}

	// Compute parallel sets for execution
	sets, err := active.graph.ParallelSets()
	if err != nil {
		// Fall back to sequential if parallel computation fails
		sets = [][]NodeID{order}
	}

	for _, set := range sets {
		// Check if workflow was cancelled
		select {
		case <-ctx.Done():
			result.Status = WorkflowCancelled
			if ctx.Err() == context.DeadlineExceeded {
				result.Status = WorkflowTimedOut
			}
			result.Error = ctx.Err().Error()
			result.CompletedAt = time.Now()
			result.Duration = result.CompletedAt.Sub(result.StartedAt)
			eventKind := workflowStatusToEventKind[result.Status]
			if eventKind == 0 {
				eventKind = WorkflowCancelledEvent
			}
			e.emitEvent(WorkflowEvent{Kind: eventKind, WorkflowID: execCtx.WorkflowID, ExecutionID: execCtx.ExecutionID, Error: result.Error})
			return result
		default:
		}

		// Execute nodes in this set in parallel
		results := e.executeParallelSet(ctx, execCtx, active, set)

		// Check for failures
		for _, nr := range results {
			result.NodeResults[nr.NodeID] = nr
			active.resultsMu.Lock()
			active.results[nr.NodeID] = nr
			active.resultsMu.Unlock()

			if nr.State == NodeFailed && e.cfg.EnableRecovery && e.RecoveryFn != nil {
				// Attempt recovery via external hook
				node, _ := active.graph.Node(nr.NodeID)
				if node != nil {
					recErr := e.RecoveryFn(nr.NodeID, fmt.Errorf("%s", nr.Error), *execCtx)
					if recErr == nil {
						// Recovery succeeded — treat as recovered
						nr.State = NodeSucceeded
						nr.RecoveryAttempted = true
						nr.Error = ""
					}
				}
			}

			if nr.State == NodeFailed {
				// Record failure and optionally stop the workflow
				result.Status = WorkflowFailed
				result.Error = fmt.Sprintf("node %s failed: %s", nr.NodeID, nr.Error)
			}
		}

		// If any node failed, cancel remaining sets
		if result.Status == WorkflowFailed {
			break
		}
	}

	if result.Status == WorkflowRunning {
		result.Status = WorkflowSucceeded
	}

	result.CompletedAt = time.Now()
	result.Duration = result.CompletedAt.Sub(result.StartedAt)
	eventKind := workflowStatusToEventKind[result.Status]
	if eventKind != 0 {
		e.emitEvent(WorkflowEvent{Kind: eventKind, WorkflowID: execCtx.WorkflowID, ExecutionID: execCtx.ExecutionID, Error: result.Error})
	}
	return result
}

func (e *WorkflowEngine) executeParallelSet(ctx context.Context, execCtx *ExecutionContext, active *activeExecution, nodeIDs []NodeID) []*NodeResult {
	var wg sync.WaitGroup
	results := make([]*NodeResult, len(nodeIDs))
	resultMu := sync.Mutex{}

	for i, nodeID := range nodeIDs {
		wg.Add(1)
		go func(idx int, id NodeID) {
			defer wg.Done()
			nr := e.executeNode(ctx, execCtx, active, id)
			resultMu.Lock()
			results[idx] = nr
			resultMu.Unlock()
		}(i, nodeID)
	}

	wg.Wait()
	return results
}

func (e *WorkflowEngine) executeNode(ctx context.Context, execCtx *ExecutionContext, active *activeExecution, nodeID NodeID) *NodeResult {
	nr := &NodeResult{
		NodeID: nodeID,
		State:  NodePending,
	}

	node, err := active.graph.Node(nodeID)
	if err != nil {
		nr.State = NodeFailed
		nr.Error = err.Error()
		return nr
	}

	_ = active.graph.UpdateNodeState(nodeID, NodeRunning)
	nr.State = NodeRunning

	nodeTimeout := node.Timeout
	if nodeTimeout <= 0 {
		nodeTimeout = e.cfg.DefaultNodeTimeout
	}

	nodeCtx, nodeCancel := context.WithTimeout(ctx, nodeTimeout)
	defer nodeCancel()

	start := time.Now()

	switch node.Type {
	case NodeTask:
		if node.Fn != nil {
			// Task injection protection: verify this node is from a registered definition
			e.trustedNodesMu.RLock()
			_, trusted := e.trustedNodes[node.ID]
			e.trustedNodesMu.RUnlock()
			if !trusted {
				nr.State = NodeFailed
				nr.Error = fmt.Sprintf("task injection detected: node %s is not from a registered workflow", node.ID)
				break
			}
			maxRetries := node.MaxRetries
			if maxRetries < 0 {
				maxRetries = 0
			}
			var lastErr error
			for attempt := 0; attempt <= maxRetries; attempt++ {
				if attempt > 0 {
					nr.Retries++
					backoff := time.Duration(100*(1<<uint(attempt))) * time.Millisecond
					if backoff > 5*time.Second {
						backoff = 5 * time.Second
					}
					timer := time.NewTimer(backoff)
					select {
					case <-nodeCtx.Done():
						timer.Stop()
						lastErr = nodeCtx.Err()
						goto taskDone
					case <-timer.C:
					}
				}
				lastErr = e.executeTaskFn(nodeCtx, execCtx, node, active, nr)
				if lastErr == nil {
					nr.State = NodeSucceeded
					goto taskDone
				}
			}
		taskDone:
			if lastErr != nil {
				nr.State = NodeFailed
				nr.Error = lastErr.Error()
			}
		} else {
			nr.State = NodeSucceeded
		}

	case NodeSequence:
		children := active.graph.Successors(nodeID)
		seqResult := e.executeParallelSet(nodeCtx, execCtx, active, children)
		nr.State = NodeSucceeded
		for _, cr := range seqResult {
			if cr.State == NodeFailed {
				nr.State = NodeFailed
				nr.Error = fmt.Sprintf("sequence node %s failed", cr.NodeID)
				break
			}
		}

	case NodeParallel:
		children := active.graph.Successors(nodeID)
		parResult := e.executeParallelSet(nodeCtx, execCtx, active, children)
		nr.State = NodeSucceeded
		for _, cr := range parResult {
			if cr.State == NodeFailed {
				nr.State = NodeFailed
				nr.Error = fmt.Sprintf("parallel node %s failed", cr.NodeID)
				break
			}
		}

	case NodeConditional:
		predecessors := active.graph.Predecessors(nodeID)
		if len(predecessors) > 0 {
			prevID := predecessors[len(predecessors)-1]
			active.resultsMu.Lock()
			prevResult, ok := active.results[prevID]
			active.resultsMu.Unlock()

			if ok && prevResult.State == NodeSucceeded {
				children := active.graph.Successors(nodeID)
				condResult := e.executeParallelSet(nodeCtx, execCtx, active, children)
				nr.State = NodeSucceeded
				for _, cr := range condResult {
					if cr.State == NodeFailed {
						nr.State = NodeFailed
						break
					}
				}
			} else {
				nr.State = NodeSkipped
				for _, child := range active.graph.Successors(nodeID) {
					active.resultsMu.Lock()
					active.results[child] = &NodeResult{NodeID: child, State: NodeSkipped}
					active.resultsMu.Unlock()
				}
			}
		} else {
			nr.State = NodeSkipped
		}

	case NodeSubgraph:
		if node.Fn != nil {
			// Task injection protection
			e.trustedNodesMu.RLock()
			_, trusted := e.trustedNodes[node.ID]
			e.trustedNodesMu.RUnlock()
			if !trusted {
				nr.State = NodeFailed
				nr.Error = fmt.Sprintf("task injection detected: node %s is not from a registered workflow", node.ID)
				break
			}
			maxRetries := node.MaxRetries
			if maxRetries < 0 {
				maxRetries = 0
			}
			var lastErr error
			for attempt := 0; attempt <= maxRetries; attempt++ {
				if attempt > 0 {
					nr.Retries++
					backoff := time.Duration(100*(1<<uint(attempt))) * time.Millisecond
					if backoff > 5*time.Second {
						backoff = 5 * time.Second
					}
					timer := time.NewTimer(backoff)
					select {
					case <-nodeCtx.Done():
						timer.Stop()
						lastErr = nodeCtx.Err()
						goto subDone
					case <-timer.C:
					}
				}
				lastErr = e.executeTaskFn(nodeCtx, execCtx, node, active, nr)
				if lastErr == nil {
					nr.State = NodeSucceeded
					goto subDone
				}
			}
		subDone:
			if lastErr != nil {
				nr.State = NodeFailed
				nr.Error = lastErr.Error()
			}
		} else {
			nr.State = NodeSucceeded
		}

	default:
		nr.State = NodeSucceeded
	}

	nr.Duration = time.Since(start)
	_ = active.graph.UpdateNodeState(nodeID, nr.State)
	e.emitEvent(WorkflowEvent{Kind: nodeToEventKind(nr.State), WorkflowID: execCtx.WorkflowID, ExecutionID: execCtx.ExecutionID, NodeID: nodeID, Error: nr.Error})

	return nr
}

func (e *WorkflowEngine) executeTaskFn(ctx context.Context, execCtx *ExecutionContext, node *Node, active *activeExecution, nr *NodeResult) error {
	// Create an execution context scoped to this node
	nodeExecCtx := *execCtx
	nodeExecCtx.NodeResults = make(map[NodeID]*NodeResult)

	// Copy node results from active execution
	active.resultsMu.Lock()
	for id, r := range active.results {
		nodeExecCtx.NodeResults[id] = r
	}
	active.resultsMu.Unlock()

	// Use the scheduler for execution
	if e.scheduler != nil {
		taskCtx, taskCancel := context.WithTimeout(ctx, node.Timeout)
		defer taskCancel()

		// Use SubmitAndWait to block until the scheduler completes execution.
		// This is critical: Submit() is async and returns immediately, which would
		// cause executeNode to report success before the function actually runs.
		err := e.scheduler.SubmitAndWait(taskCtx, node.Priority, func(schedCtx context.Context) error {
			return node.Fn(nodeExecCtx)
		})
		if err != nil {
			return fmt.Errorf("task execution failed: %w", err)
		}
		return nil
	}

	// Fallback: execute directly (no scheduler)
	return node.Fn(nodeExecCtx)
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func (e *WorkflowEngine) buildResult(active *activeExecution) *ExecutionResult {
	// Build from the active execution state
	r := &ExecutionResult{
		WorkflowID:  active.workflowID,
		ExecutionID: active.executionID,
		NodeResults: make(map[NodeID]*NodeResult),
	}

	active.resultsMu.Lock()
	for id, nr := range active.results {
		r.NodeResults[id] = nr
	}
	active.resultsMu.Unlock()

	r.CompletedAt = time.Now()
	r.Duration = r.CompletedAt.Sub(active.startedAt)

	// Determine status from node results
	hasFailed := false
	for _, nr := range r.NodeResults {
		if nr.State == NodeFailed {
			hasFailed = true
			break
		}
	}
	if hasFailed {
		r.Status = WorkflowFailed
	} else if len(r.NodeResults) > 0 {
		r.Status = WorkflowSucceeded
	} else {
		r.Status = WorkflowPending
	}

	return r
}

// CancelWorkflow cancels a running workflow execution.
func (e *WorkflowEngine) CancelWorkflow(executionID ExecutionID) error {
	e.activeMu.Lock()
	defer e.activeMu.Unlock()

	active, ok := e.active[executionID]
	if !ok {
		return fmt.Errorf("orchestration: execution %s not found or already completed", executionID)
	}

	if active.cancel != nil {
		active.cancel()
	}
	return nil
}

// GetActiveCount returns the number of currently running workflows.
func (e *WorkflowEngine) GetActiveCount() int {
	return int(e.activeCount.Load())
}

// GetHistory returns execution history.
func (e *WorkflowEngine) GetHistory() *ExecutionHistory {
	return e.history
}

// GetContextManager returns the context manager.
func (e *WorkflowEngine) GetContextManager() *ContextManager {
	return e.ctxMgr
}

// IsRunning returns whether the engine is running.
func (e *WorkflowEngine) IsRunning() bool {
	return e.running.Load()
}

// ──────────────────────────────────────────────
// Event System
// ──────────────────────────────────────────────

// WorkflowEventKind classifies a workflow lifecycle event.
type WorkflowEventKind int32

const (
	WorkflowStartedEvent WorkflowEventKind = iota + 1
	WorkflowSucceededEvent
	WorkflowFailedEvent
	WorkflowCancelledEvent
	WorkflowTimedOutEvent
	NodeStartedEvent
	NodeCompletedEvent
)

// WorkflowEvent carries lifecycle event data.
type WorkflowEvent struct {
	Kind        WorkflowEventKind `json:"kind"`
	WorkflowID  WorkflowID        `json:"workflow_id"`
	ExecutionID ExecutionID       `json:"execution_id"`
	NodeID      NodeID            `json:"node_id,omitempty"`
	Error       string            `json:"error,omitempty"`
	Timestamp   time.Time         `json:"timestamp"`
}

// Subscribe returns a channel that receives workflow lifecycle events.
// Use WithWorkflowID to filter events for a specific workflow.
func (e *WorkflowEngine) Subscribe() <-chan WorkflowEvent {
	ch := make(chan WorkflowEvent, 256)
	e.eventSubsMu.Lock()
	e.eventSubs = append(e.eventSubs, ch)
	e.eventSubsMu.Unlock()
	return ch
}

func (e *WorkflowEngine) emitEvent(evt WorkflowEvent) {
	evt.Timestamp = time.Now()
	e.eventSubsMu.RLock()
	for _, ch := range e.eventSubs {
		select {
		case ch <- evt:
		default:
			// Non-blocking send — drop if buffer full
		}
	}
	e.eventSubsMu.RUnlock()
}

func nodeToEventKind(state NodeState) WorkflowEventKind {
	switch state {
	case NodeRunning:
		return NodeStartedEvent
	case NodeSucceeded:
		return NodeCompletedEvent
	case NodeFailed:
		return WorkflowFailedEvent
	case NodeCancelled:
		return WorkflowCancelledEvent
	case NodeSkipped:
		return NodeCompletedEvent
	case NodePending:
		return NodeStartedEvent
	default:
		return NodeCompletedEvent
	}
}
