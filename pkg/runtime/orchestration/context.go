package orchestration

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// ID Generation
// ──────────────────────────────────────────────

// generateID creates a unique ID using crypto/rand.
func generateID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%x-%d", prefix, b, time.Now().UnixNano())
}

// GenerateExecutionID creates a unique execution ID.
func GenerateExecutionID() ExecutionID {
	return ExecutionID(generateID("exec"))
}

// GenerateWorkflowID creates a unique workflow ID.
func GenerateWorkflowID() WorkflowID {
	return WorkflowID(generateID("wf"))
}

// GenerateCorrelationID creates a unique correlation ID.
func GenerateCorrelationID() CorrelationID {
	return CorrelationID(generateID("corr"))
}

// GenerateNodeID creates a unique node ID with an optional name hint.
func GenerateNodeID(hint string) NodeID {
	if hint != "" {
		return NodeID(fmt.Sprintf("%s-%s", hint, generateID("n")))
	}
	return NodeID(generateID("n"))
}

// ──────────────────────────────────────────────
// ExecutionContext State Machine
// ──────────────────────────────────────────────

// Valid state transitions for WorkflowStatus.
var validTransitions = map[WorkflowStatus][]WorkflowStatus{
	WorkflowPending:    {WorkflowRunning},
	WorkflowRunning:    {WorkflowSucceeded, WorkflowFailed, WorkflowCancelled, WorkflowTimedOut, WorkflowRolledBack},
	WorkflowSucceeded:  {}, // terminal
	WorkflowFailed:     {WorkflowRolledBack},
	WorkflowCancelled:  {WorkflowRolledBack},
	WorkflowTimedOut:   {WorkflowRolledBack},
	WorkflowRolledBack: {}, // terminal
}

// IsValidTransition checks if a state transition is allowed.
func IsValidTransition(from, to WorkflowStatus) bool {
	allowed, ok := validTransitions[from]
	if !ok {
		return false
	}
	for _, a := range allowed {
		if a == to {
			return true
		}
	}
	return false
}

// ──────────────────────────────────────────────
// ContextManager
// ──────────────────────────────────────────────

// ContextManager manages execution contexts with scoping, TTL, and cleanup.
type ContextManager struct {
	mu       sync.RWMutex
	contexts map[ExecutionID]*ExecutionContext
	ttl      time.Duration
	done     chan struct{}
}

// NewContextManager creates a context manager with the given TTL.
// After TTL, contexts are eligible for cleanup.
func NewContextManager(ttl time.Duration) *ContextManager {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	cm := &ContextManager{
		contexts: make(map[ExecutionID]*ExecutionContext),
		ttl:      ttl,
		done:     make(chan struct{}),
	}
	go cm.cleanupLoop()
	return cm
}

// Stop terminates the cleanup loop.
func (cm *ContextManager) Stop() {
	select {
	case <-cm.done:
	default:
		close(cm.done)
	}
}

func (cm *ContextManager) cleanupLoop() {
	ticker := time.NewTicker(cm.ttl / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			cm.purgeExpired()
		case <-cm.done:
			return
		}
	}
}

func (cm *ContextManager) purgeExpired() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	now := time.Now()
	for id, ctx := range cm.contexts {
		if now.After(ctx.Deadline) {
			// Only purge terminal-state contexts past deadline
			switch ctx.State {
			case WorkflowSucceeded, WorkflowFailed, WorkflowCancelled, WorkflowTimedOut, WorkflowRolledBack:
				delete(cm.contexts, id)
			}
		}
	}
}

// CreateContext creates and stores a new execution context.
func (cm *ContextManager) CreateContext(workflowID WorkflowID, owner string, priority core.Priority, deadline time.Time) *ExecutionContext {
	execID := GenerateExecutionID()
	ctx := NewExecutionContext(execID, workflowID, owner, priority, deadline)

	cm.mu.Lock()
	cm.contexts[execID] = &ctx
	cm.mu.Unlock()

	return &ctx
}

// CreateChildContext creates a child context linked to a parent via CorrelationID.
func (cm *ContextManager) CreateChildContext(parentID ExecutionID, workflowID WorkflowID, owner string, priority core.Priority, deadline time.Time) (*ExecutionContext, error) {
	cm.mu.RLock()
	parent, ok := cm.contexts[parentID]
	cm.mu.RUnlock()
	if !ok {
		return nil, ErrContextNotFound
	}

	if time.Now().After(parent.Deadline) {
		return nil, ErrContextExpired
	}

	child := cm.CreateContext(workflowID, owner, priority, deadline)
	child.ParentID = parentID
	child.CorrelationID = parent.CorrelationID

	return child, nil
}

// GetContext returns a context by ID.
func (cm *ContextManager) GetContext(id ExecutionID) (*ExecutionContext, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	ctx, ok := cm.contexts[id]
	if !ok {
		return nil, ErrContextNotFound
	}
	if time.Now().After(ctx.Deadline) {
		return nil, ErrContextExpired
	}
	return ctx, nil
}

// UpdateState transitions a context to a new state, validating the transition.
func (cm *ContextManager) UpdateState(id ExecutionID, newState WorkflowStatus) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	ctx, ok := cm.contexts[id]
	if !ok {
		return ErrContextNotFound
	}

	if !IsValidTransition(ctx.State, newState) {
		return fmt.Errorf("%w: cannot transition from %s to %s",
			ErrInvalidNodeState, ctx.State, newState)
	}

	ctx.State = newState
	return nil
}

// DeleteContext removes a context from the manager.
func (cm *ContextManager) DeleteContext(id ExecutionID) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	delete(cm.contexts, id)
}

// ListContexts returns all non-expired contexts.
func (cm *ContextManager) ListContexts() []*ExecutionContext {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	now := time.Now()
	result := make([]*ExecutionContext, 0, len(cm.contexts))
	for _, ctx := range cm.contexts {
		if !now.After(ctx.Deadline) {
			cp := *ctx
			result = append(result, &cp)
		}
	}
	return result
}

// Count returns the number of active (non-expired) contexts.
func (cm *ContextManager) Count() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	now := time.Now()
	count := 0
	for _, ctx := range cm.contexts {
		if !now.After(ctx.Deadline) {
			count++
		}
	}
	return count
}

// ──────────────────────────────────────────────
// Context-scoped utilities
// ──────────────────────────────────────────────

// ContextWithDeadline returns a context.Context derived from parent with the
// execution's deadline. Parent cancellation propagates to the returned context.
func ContextWithDeadline(parent context.Context, execCtx ExecutionContext) (context.Context, context.CancelFunc) {
	return context.WithDeadline(parent, execCtx.Deadline)
}

// SetMetadata sets a key-value pair on the execution context.
func SetMetadata(ctx *ExecutionContext, key, value string) {
	if ctx.Metadata == nil {
		ctx.Metadata = make(map[string]string)
	}
	ctx.Metadata[key] = value
}

// GetMetadata retrieves a value from the execution context.
func GetMetadata(ctx *ExecutionContext, key string) (string, bool) {
	if ctx.Metadata == nil {
		return "", false
	}
	v, ok := ctx.Metadata[key]
	return v, ok
}

// Ensure unused import silence.
