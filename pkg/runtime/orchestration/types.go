// Package orchestration implements the Execution & Orchestration Engine (EOE)
// for the Fabric Cognitive Transport Runtime. It provides deterministic graph-based
// workflow execution with dependency management, rollback, resource coordination,
// and security — all with zero external dependencies.
//
// The EOE does NOT replace the scheduler. It uses the scheduler for task execution.
// The EOE does NOT perform networking. It coordinates execution.
package orchestration

import (
	"errors"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Enums
// ──────────────────────────────────────────────

// NodeType classifies the execution behaviour of a graph node.
type NodeType int32

const (
	NodeTask        NodeType = iota // A single executable task
	NodeParallel                    // Fan-out to all children, wait for all
	NodeSequence                    // Execute children in dependency order
	NodeConditional                 // Branch based on result of previous node
	NodeSubgraph                    // Nested execution graph
)

func (nt NodeType) String() string {
	switch nt {
	case NodeTask:
		return "TASK"
	case NodeParallel:
		return "PARALLEL"
	case NodeSequence:
		return "SEQUENCE"
	case NodeConditional:
		return "CONDITIONAL"
	case NodeSubgraph:
		return "SUBGRAPH"
	default:
		return "UNKNOWN"
	}
}

// EdgeType classifies the relationship between two nodes.
type EdgeType int32

const (
	EdgeDependency EdgeType = iota // B depends on A completing first
	EdgeDataFlow                   // Data flows from A to B
	EdgeOrdering                   // A must execute before B but has no hard dependency
)

func (et EdgeType) String() string {
	switch et {
	case EdgeDependency:
		return "DEPENDENCY"
	case EdgeDataFlow:
		return "DATA_FLOW"
	case EdgeOrdering:
		return "ORDERING"
	default:
		return "UNKNOWN"
	}
}

// NodeState represents the execution state of a graph node.
type NodeState int32

const (
	NodePending   NodeState = iota // Not yet started
	NodeReady                      // Dependencies satisfied, ready to execute
	NodeRunning                    // Currently executing
	NodeSucceeded                  // Completed successfully
	NodeFailed                     // Completed with error
	NodeCancelled                  // Cancelled before or during execution
	NodeSkipped                    // Skipped (conditional branch not taken)
)

func (ns NodeState) String() string {
	switch ns {
	case NodePending:
		return "PENDING"
	case NodeReady:
		return "READY"
	case NodeRunning:
		return "RUNNING"
	case NodeSucceeded:
		return "SUCCEEDED"
	case NodeFailed:
		return "FAILED"
	case NodeCancelled:
		return "CANCELLED"
	case NodeSkipped:
		return "SKIPPED"
	default:
		return "UNKNOWN"
	}
}

// WorkflowStatus represents the overall status of a workflow execution.
type WorkflowStatus int32

const (
	WorkflowPending    WorkflowStatus = iota // Created, not yet started
	WorkflowRunning                          // Execution in progress
	WorkflowSucceeded                        // All nodes completed successfully
	WorkflowFailed                           // One or more nodes failed
	WorkflowCancelled                        // Cancelled by operator
	WorkflowTimedOut                         // Exceeded deadline
	WorkflowRolledBack                       // Rolled back after failure
)

func (ws WorkflowStatus) String() string {
	switch ws {
	case WorkflowPending:
		return "PENDING"
	case WorkflowRunning:
		return "RUNNING"
	case WorkflowSucceeded:
		return "SUCCEEDED"
	case WorkflowFailed:
		return "FAILED"
	case WorkflowCancelled:
		return "CANCELLED"
	case WorkflowTimedOut:
		return "TIMED_OUT"
	case WorkflowRolledBack:
		return "ROLLED_BACK"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Error sentinels
// ──────────────────────────────────────────────

var (
	ErrNodeNotFound          = errors.New("orchestration: node not found")
	ErrEdgeNotFound          = errors.New("orchestration: edge not found")
	ErrCircularDependency    = errors.New("orchestration: circular dependency detected")
	ErrGraphNotValid         = errors.New("orchestration: graph is not valid")
	ErrDanglingEdge          = errors.New("orchestration: edge references non-existent node")
	ErrNodeAlreadyExists     = errors.New("orchestration: node already exists")
	ErrEdgeAlreadyExists     = errors.New("orchestration: edge already exists")
	ErrInvalidNodeState      = errors.New("orchestration: invalid node state transition")
	ErrWorkflowNotRegistered = errors.New("orchestration: workflow not registered")
	ErrWorkflowAlreadyExists = errors.New("orchestration: workflow already registered")
	ErrWorkflowRunning       = errors.New("orchestration: workflow is already running")
	ErrResourceExhausted     = errors.New("orchestration: resource limit exhausted")
	ErrResourceTimeout       = errors.New("orchestration: resource acquisition timed out")
	ErrRollbackFailed        = errors.New("orchestration: rollback failed")
	ErrNoCompensatingAction  = errors.New("orchestration: no compensating action registered")
	ErrExecutionNotPermitted = errors.New("orchestration: execution not permitted")
	ErrGraphModified         = errors.New("orchestration: graph was modified during execution")
	ErrContextNotFound       = errors.New("orchestration: execution context not found")
	ErrContextExpired        = errors.New("orchestration: execution context has expired")
	ErrDependencyUnsatisfied = errors.New("orchestration: dependency unsatisfied")
	ErrVersionMismatch       = errors.New("orchestration: version mismatch")
)

// ──────────────────────────────────────────────
// Core types
// ──────────────────────────────────────────────

// NodeID is a unique identifier for a graph node.
type NodeID string

// EdgeID is a unique identifier for a graph edge.
type EdgeID string

// WorkflowID is a unique identifier for a workflow.
type WorkflowID string

// ExecutionID is a unique identifier for a single execution of a workflow.
type ExecutionID string

// CorrelationID links related executions across subsystems.
type CorrelationID string

// Node represents a single node in an execution graph.
type Node struct {
	ID         NodeID                           `json:"id"`
	Name       string                           `json:"name"`
	Type       NodeType                         `json:"type"`
	State      NodeState                        `json:"state"`
	Priority   core.Priority                    `json:"priority"`
	Timeout    time.Duration                    `json:"timeout"`
	MaxRetries int                              `json:"max_retries"`
	Fn         func(ctx ExecutionContext) error `json:"-"` // the actual task function
	Metadata   map[string]string                `json:"metadata,omitempty"`
	Error      string                           `json:"error,omitempty"`
}

// Edge represents a directed edge between two nodes.
type Edge struct {
	ID    EdgeID   `json:"id"`
	From  NodeID   `json:"from"`
	To    NodeID   `json:"to"`
	Type  EdgeType `json:"type"`
	Label string   `json:"label,omitempty"`
}

// WorkflowDefinition defines a reusable workflow template.
type WorkflowDefinition struct {
	ID       WorkflowID        `json:"id"`
	Name     string            `json:"name"`
	Version  string            `json:"version"`
	Graph    *ExecutionGraph   `json:"graph"`
	Timeout  time.Duration     `json:"timeout"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// NodeResult captures the outcome of a single node execution.
type NodeResult struct {
	NodeID            NodeID            `json:"node_id"`
	State             NodeState         `json:"state"`
	Error             string            `json:"error,omitempty"`
	Duration          time.Duration     `json:"duration"`
	Retries           int               `json:"retries"`
	RecoveryAttempted bool              `json:"recovery_attempted"`
	Output            map[string]string `json:"output,omitempty"`
}

// ExecutionPlan is the output of the execution planner for a single run.
type ExecutionPlan struct {
	WorkflowID   WorkflowID  `json:"workflow_id"`
	ExecutionID  ExecutionID `json:"execution_id"`
	OrderedNodes []NodeID    `json:"ordered_nodes"` // topological order
	ParallelSets [][]NodeID  `json:"parallel_sets"` // groups that can run in parallel
	TotalNodes   int         `json:"total_nodes"`
}

// ExecutionResult captures the full outcome of a workflow execution.
type ExecutionResult struct {
	WorkflowID  WorkflowID             `json:"workflow_id"`
	ExecutionID ExecutionID            `json:"execution_id"`
	Status      WorkflowStatus         `json:"status"`
	StartedAt   time.Time              `json:"started_at"`
	CompletedAt time.Time              `json:"completed_at"`
	Duration    time.Duration          `json:"duration"`
	NodeResults map[NodeID]*NodeResult `json:"node_results"`
	Error       string                 `json:"error,omitempty"`
}

// ExecutionContext carries runtime state for a single execution.
// This is passed to each Node.Fn to provide execution-scoped information.
type ExecutionContext struct {
	ExecutionID   ExecutionID            `json:"execution_id"`
	WorkflowID    WorkflowID             `json:"workflow_id"`
	CorrelationID CorrelationID          `json:"correlation_id"`
	ParentID      ExecutionID            `json:"parent_id,omitempty"`
	Owner         string                 `json:"owner"`
	Priority      core.Priority          `json:"priority"`
	Privilege     int                    `json:"privilege"` // privilege level (0=normal, 10=admin)
	Metadata      map[string]string      `json:"metadata,omitempty"`
	NodeResults   map[NodeID]*NodeResult `json:"node_results,omitempty"`
	CreatedAt     time.Time              `json:"created_at"`
	Deadline      time.Time              `json:"deadline"`
	State         WorkflowStatus         `json:"state"`
}

// NewExecutionContext creates a basic execution context.
func NewExecutionContext(execID ExecutionID, workflowID WorkflowID, owner string, priority core.Priority, deadline time.Time) ExecutionContext {
	return ExecutionContext{
		ExecutionID: execID,
		WorkflowID:  workflowID,
		Owner:       owner,
		Priority:    priority,
		Privilege:   0,
		Metadata:    make(map[string]string),
		NodeResults: make(map[NodeID]*NodeResult),
		CreatedAt:   time.Now(),
		Deadline:    deadline,
		State:       WorkflowPending,
	}
}

// DependencyType classifies the strength of a dependency.
type DependencyType int32

const (
	DependencyHard     DependencyType = iota // Must be satisfied — failure blocks execution
	DependencySoft                           // Should be satisfied — warning on failure, execution continues
	DependencyOptional                       // Nice to have — no effect if missing
)

func (dt DependencyType) String() string {
	switch dt {
	case DependencyHard:
		return "HARD"
	case DependencySoft:
		return "SOFT"
	case DependencyOptional:
		return "OPTIONAL"
	default:
		return "UNKNOWN"
	}
}

// DependencySpec defines a single dependency requirement for a node.
type DependencySpec struct {
	Component   string         `json:"component"`
	Type        DependencyType `json:"type"`
	MinVersion  string         `json:"min_version,omitempty"`
	MaxVersion  string         `json:"max_version,omitempty"`
	Capability  string         `json:"capability,omitempty"`
	Description string         `json:"description,omitempty"`
}

// CompensatingAction is a function that undoes a node's work during rollback.
type CompensatingAction struct {
	NodeID  NodeID                           `json:"node_id"`
	Action  func(ctx ExecutionContext) error `json:"-"` // the undo function
	Timeout time.Duration                    `json:"timeout"`
}

// RollbackRecord captures a single rollback operation.
type RollbackRecord struct {
	WorkflowID  WorkflowID  `json:"workflow_id"`
	ExecutionID ExecutionID `json:"execution_id"`
	NodeID      NodeID      `json:"node_id"`
	Action      string      `json:"action"`
	Success     bool        `json:"success"`
	Error       string      `json:"error,omitempty"`
	Timestamp   time.Time   `json:"timestamp"`
}

// Ensure core import is used.
