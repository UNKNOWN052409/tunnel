package orchestration

import (
	"sync"
	"sync/atomic"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// ResourceType — local alias to core type for convenience
// ──────────────────────────────────────────────

// ResourceLimits defines caps for various resource types.
type ResourceLimits struct {
	MaxMemory      uint64 // bytes
	MaxConnections int
	MaxSessions    int
	MaxWorkers     int
	MaxConcurrency int // max goroutines across all executions
	MaxRoutes      int
	MaxBuffers     int
	MaxQueues      int
}

// DefaultResourceLimits returns sensible default limits.
func DefaultResourceLimits() ResourceLimits {
	return ResourceLimits{
		MaxMemory:      512 * 1024 * 1024, // 512 MB
		MaxConnections: 1000,
		MaxSessions:    500,
		MaxWorkers:     100,
		MaxConcurrency: 1000,
		MaxRoutes:      100,
		MaxBuffers:     500,
		MaxQueues:      50,
	}
}

// ──────────────────────────────────────────────
// ResourceTracker
// ──────────────────────────────────────────────

// ResourceTracker tracks resource usage for a single execution.
type ResourceTracker struct {
	mu          sync.Mutex
	executionID ExecutionID
	memory      uint64 // current bytes allocated
	connections int
	sessions    int
	workers     int
	concurrency atomic.Int32 // atomic for fast path
	routes      int
	buffers     int
	queues      int
}

// NewResourceTracker creates a resource tracker for an execution.
func NewResourceTracker(executionID ExecutionID) *ResourceTracker {
	return &ResourceTracker{
		executionID: executionID,
	}
}

// AcquireMemory attempts to acquire memory. Returns false if limit would be exceeded.
func (rt *ResourceTracker) AcquireMemory(bytes uint64, limit uint64) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.memory+bytes > limit {
		return false
	}
	rt.memory += bytes
	return true
}

// ReleaseMemory releases memory.
func (rt *ResourceTracker) ReleaseMemory(bytes uint64) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if bytes > rt.memory {
		rt.memory = 0
	} else {
		rt.memory -= bytes
	}
}

// AcquireConnection attempts to acquire a connection slot.
func (rt *ResourceTracker) AcquireConnection(limit int) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.connections >= limit {
		return false
	}
	rt.connections++
	return true
}

// ReleaseConnection releases a connection slot.
func (rt *ResourceTracker) ReleaseConnection() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.connections > 0 {
		rt.connections--
	}
}

// AcquireConcurrency attempts to acquire a concurrency slot (goroutine).
func (rt *ResourceTracker) AcquireConcurrency(limit int32) bool {
	cur := rt.concurrency.Load()
	if cur >= limit {
		return false
	}
	rt.concurrency.Add(1)
	return true
}

// ReleaseConcurrency releases a concurrency slot.
func (rt *ResourceTracker) ReleaseConcurrency() {
	rt.concurrency.Add(-1)
}

// AcquireRoute attempts to acquire a route slot.
func (rt *ResourceTracker) AcquireRoute(limit int) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.routes >= limit {
		return false
	}
	rt.routes++
	return true
}

// ReleaseRoute releases a route slot.
func (rt *ResourceTracker) ReleaseRoute() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.routes > 0 {
		rt.routes--
	}
}

// AcquireBuffer attempts to acquire a buffer slot.
func (rt *ResourceTracker) AcquireBuffer(limit int) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.buffers >= limit {
		return false
	}
	rt.buffers++
	return true
}

// ReleaseBuffer releases a buffer slot.
func (rt *ResourceTracker) ReleaseBuffer() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.buffers > 0 {
		rt.buffers--
	}
}

// AcquireQueue attempts to acquire a queue slot.
func (rt *ResourceTracker) AcquireQueue(limit int) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.queues >= limit {
		return false
	}
	rt.queues++
	return true
}

// ReleaseQueue releases a queue slot.
func (rt *ResourceTracker) ReleaseQueue() {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.queues > 0 {
		rt.queues--
	}
}

// Snapshot returns a snapshot of current resource usage.
func (rt *ResourceTracker) Snapshot() ResourceSnapshot {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return ResourceSnapshot{
		Memory:      rt.memory,
		Connections: rt.connections,
		Sessions:    rt.sessions,
		Workers:     rt.workers,
		Concurrency: rt.concurrency.Load(),
		Routes:      rt.routes,
		Buffers:     rt.buffers,
		Queues:      rt.queues,
	}
}

// ResourceSnapshot captures current resource usage at a point in time.
type ResourceSnapshot struct {
	Memory      uint64 `json:"memory"`
	Connections int    `json:"connections"`
	Sessions    int    `json:"sessions"`
	Workers     int    `json:"workers"`
	Concurrency int32  `json:"concurrency"`
	Routes      int    `json:"routes"`
	Buffers     int    `json:"buffers"`
	Queues      int    `json:"queues"`
}

// ──────────────────────────────────────────────
// ResourceCoordinator
// ──────────────────────────────────────────────

// ResourceCoordinator manages global resource budgets and per-execution tracking.
type ResourceCoordinator struct {
	mu     sync.RWMutex
	limits ResourceLimits
	trackers map[ExecutionID]*ResourceTracker

	// Global usage
	globalMemory      atomic.Uint64
	globalConnections atomic.Int64
	globalSessions    atomic.Int64
	globalWorkers     atomic.Int64
	globalConcurrency atomic.Int64
}

// NewResourceCoordinator creates a resource coordinator.
func NewResourceCoordinator(limits ResourceLimits) *ResourceCoordinator {
	return &ResourceCoordinator{
		limits:   limits,
		trackers: make(map[ExecutionID]*ResourceTracker),
	}
}

// CreateTracker creates a resource tracker for an execution.
func (rc *ResourceCoordinator) CreateTracker(executionID ExecutionID) *ResourceTracker {
	rt := NewResourceTracker(executionID)
	rc.mu.Lock()
	rc.trackers[executionID] = rt
	rc.mu.Unlock()
	return rt
}

// DeleteTracker removes a resource tracker.
func (rc *ResourceCoordinator) DeleteTracker(executionID ExecutionID) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	delete(rc.trackers, executionID)
}

// GetTracker returns a resource tracker by execution ID.
func (rc *ResourceCoordinator) GetTracker(executionID ExecutionID) (*ResourceTracker, bool) {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	rt, ok := rc.trackers[executionID]
	return rt, ok
}

// AcquireGlobalMemory attempts to acquire memory from the global budget.
func (rc *ResourceCoordinator) AcquireGlobalMemory(bytes uint64) bool {
	cur := rc.globalMemory.Load()
	if cur+bytes > rc.limits.MaxMemory {
		return false
	}
	rc.globalMemory.Add(bytes)
	return true
}

// ReleaseGlobalMemory releases memory from the global budget.
func (rc *ResourceCoordinator) ReleaseGlobalMemory(bytes uint64) {
	cur := rc.globalMemory.Load()
	if bytes > cur {
		rc.globalMemory.Store(0)
	} else {
		rc.globalMemory.Add(^(bytes - 1)) // subtract using two's complement
	}
}

// AcquireGlobalConcurrency attempts to acquire a concurrency slot.
func (rc *ResourceCoordinator) AcquireGlobalConcurrency() bool {
	cur := rc.globalConcurrency.Load()
	if cur >= int64(rc.limits.MaxConcurrency) {
		return false
	}
	rc.globalConcurrency.Add(1)
	return true
}

// ReleaseGlobalConcurrency releases a concurrency slot.
func (rc *ResourceCoordinator) ReleaseGlobalConcurrency() {
	rc.globalConcurrency.Add(-1)
}

// GlobalUsage returns a snapshot of global resource usage.
func (rc *ResourceCoordinator) GlobalUsage() ResourceSnapshot {
	return ResourceSnapshot{
		Memory:      rc.globalMemory.Load(),
		Connections: int(rc.globalConnections.Load()),
		Sessions:    int(rc.globalSessions.Load()),
		Workers:     int(rc.globalWorkers.Load()),
		Concurrency: int32(rc.globalConcurrency.Load()),
	}
}

// Limits returns the current resource limits.
func (rc *ResourceCoordinator) Limits() ResourceLimits {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return rc.limits
}

// SetLimits updates resource limits.
func (rc *ResourceCoordinator) SetLimits(limits ResourceLimits) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.limits = limits
}

// ──────────────────────────────────────────────
// Resource Budget helpers
// ──────────────────────────────────────────────

// ResourceBudget manages a per-workflow resource budget.
type ResourceBudget struct {
	mu     sync.Mutex
	limits ResourceLimits
	used   ResourceSnapshot
}

// NewResourceBudget creates a resource budget with given limits.
func NewResourceBudget(limits ResourceLimits) *ResourceBudget {
	return &ResourceBudget{
		limits: limits,
	}
}

// CanAllocate checks if resources can be allocated without exceeding limits.
func (rb *ResourceBudget) CanAllocate(memory uint64, connections, workers, routes, buffers, queues int) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.used.Memory+memory > rb.limits.MaxMemory {
		return false
	}
	if rb.used.Connections+connections > rb.limits.MaxConnections {
		return false
	}
	if rb.used.Workers+workers > rb.limits.MaxWorkers {
		return false
	}
	if rb.used.Routes+routes > rb.limits.MaxRoutes {
		return false
	}
	if rb.used.Buffers+buffers > rb.limits.MaxBuffers {
		return false
	}
	if rb.used.Queues+queues > rb.limits.MaxQueues {
		return false
	}
	return true
}

// Allocate reserves resources.
func (rb *ResourceBudget) Allocate(memory uint64, connections, workers, routes, buffers, queues int) bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.used.Memory+memory > rb.limits.MaxMemory {
		return false
	}
	if rb.used.Connections+connections > rb.limits.MaxConnections {
		return false
	}
	if rb.used.Workers+workers > rb.limits.MaxWorkers {
		return false
	}
	if rb.used.Routes+routes > rb.limits.MaxRoutes {
		return false
	}
	if rb.used.Buffers+buffers > rb.limits.MaxBuffers {
		return false
	}
	if rb.used.Queues+queues > rb.limits.MaxQueues {
		return false
	}

	rb.used.Memory += memory
	rb.used.Connections += connections
	rb.used.Workers += workers
	rb.used.Routes += routes
	rb.used.Buffers += buffers
	rb.used.Queues += queues
	return true
}

// Release frees resources.
func (rb *ResourceBudget) Release(memory uint64, connections, workers, routes, buffers, queues int) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if memory > rb.used.Memory {
		rb.used.Memory = 0
	} else {
		rb.used.Memory -= memory
	}

	if connections > rb.used.Connections {
		rb.used.Connections = 0
	} else {
		rb.used.Connections -= connections
	}

	if workers > rb.used.Workers {
		rb.used.Workers = 0
	} else {
		rb.used.Workers -= workers
	}

	if routes > rb.used.Routes {
		rb.used.Routes = 0
	} else {
		rb.used.Routes -= routes
	}

	if buffers > rb.used.Buffers {
		rb.used.Buffers = 0
	} else {
		rb.used.Buffers -= buffers
	}

	if queues > rb.used.Queues {
		rb.used.Queues = 0
	} else {
		rb.used.Queues -= queues
	}
}

// Usage returns current usage.
func (rb *ResourceBudget) Usage() ResourceSnapshot {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.used
}

// Remaining returns the remaining budget.
func (rb *ResourceBudget) Remaining() ResourceSnapshot {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return ResourceSnapshot{
		Memory:      maxInt64(0, rb.limits.MaxMemory-rb.used.Memory),
		Connections: maxInt(0, rb.limits.MaxConnections-rb.used.Connections),
		Workers:     maxInt(0, rb.limits.MaxWorkers-rb.used.Workers),
		Concurrency: maxInt32(0, int32(rb.limits.MaxConcurrency)-rb.used.Concurrency),
	}
}

func maxInt64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func maxInt32(a, b int32) int32 {
	if a > b {
		return a
	}
	return b
}

// Ensure core import is used.
var _ = core.ResourceMemory
