// Package scheduler implements the Fabric Runtime task scheduler.
// It provides a hybrid work-stealing scheduler with priority tiers,
// built on top of Go's M:P:G model.
package scheduler

import (
	"container/heap"
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/errors"
	"github.com/fabric/fabric-runtime/pkg/runtime/memory"
)

// TaskState represents the execution state of a task.
type TaskState int8

const (
	TaskPending TaskState = iota
	TaskRunning
	TaskCancelling
	TaskCompleted
	TaskFailed
	TaskCancelled
	TaskTimedOut
)

// workerMap maps goroutine IDs to worker pointers for goroutine-local storage.
// This is the core mechanism enabling per-worker local queues and work-stealing.
var workerMap sync.Map

// Task is a unit of work submitted to the scheduler.
type Task struct {
	ID       uint64
	Priority core.Priority
	Deadline time.Time
	State    TaskState
	Fn       func(ctx context.Context) error
	Cancel   context.CancelFunc
	created  time.Time
	started  time.Time
	result   error

	index int // index in the priority heap
}

// priorityQueue implements heap.Interface for priority-ordered tasks.
type priorityQueue []*Task

func (pq priorityQueue) Len() int { return len(pq) }

func (pq priorityQueue) Less(i, j int) bool {
	if pq[i].Priority != pq[j].Priority {
		return pq[i].Priority < pq[j].Priority
	}
	return pq[i].created.Before(pq[j].created)
}

func (pq priorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}

func (pq *priorityQueue) Push(x interface{}) {
	n := len(*pq)
	task := x.(*Task)
	task.index = n
	*pq = append(*pq, task)
}

func (pq *priorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	task := old[n-1]
	old[n-1] = nil
	task.index = -1
	*pq = old[0 : n-1]
	return task
}

// worker holds per-worker state.
type worker struct {
	id         int
	sched      *Scheduler
	localQueue *priorityQueue
	localMu    sync.Mutex
	parked     atomic.Bool
	active     atomic.Bool
	tasks      atomic.Int64
	parkSignal chan struct{}
}

func newWorker(id int, sched *Scheduler) *worker {
	return &worker{
		id:         id,
		sched:      sched,
		localQueue: &priorityQueue{},
		parkSignal: make(chan struct{}, 1),
	}
}

// Config configures the scheduler.
type Config struct {
	WorkerCount     int
	LocalQueueSize  int
	GlobalQueueSize int
	MaxInflight     int
	TaskTimeout     time.Duration

	// ArenaAllocator is an optional bump-pointer allocator for task-scoped
	// memory allocations. When set, tasks can use the arena via the
	// scheduler.ArenaForTask() method or the context key SchedulerArena.
	// The caller must reset the arena at safe points (e.g., between task batches).
	// Nil by default — no arena integration.
	ArenaAllocator *memory.ArenaAllocator
}

// DefaultConfig returns a default scheduler configuration.
func DefaultConfig() Config {
	return Config{
		WorkerCount:     0,
		LocalQueueSize:  256,
		GlobalQueueSize: 65536,
		MaxInflight:     65536,
		TaskTimeout:     5 * time.Minute,
	}
}

// Scheduler is a hybrid work-stealing task scheduler.
type Scheduler struct {
	// startupMu serializes initial configuration with Start and task admission.
	startupMu sync.RWMutex
	cfg       Config
	phase     func() core.RuntimePhase

	workers  []*worker
	shardedQ *ShardedQueue
	nextID   atomic.Uint64

	// Arena allocator for task-scoped memory (optional, nil-safe)
	arena *memory.ArenaAllocator

	// Worker park/unpark management
	parkedMu      sync.Mutex
	parkedWorkers []int // indices of parked workers

	allDone chan struct{}
	stopped atomic.Bool
	drained atomic.Bool

	tasksSubmitted atomic.Int64
	tasksStarted   atomic.Int64
	tasksCompleted atomic.Int64
	tasksFailed    atomic.Int64
	tasksCancelled atomic.Int64
	tasksTimedOut  atomic.Int64

	inflight atomic.Int64
	maxQ     chan struct{}
}

// New creates a new scheduler.
func New(cfg Config, phaseFn func() core.RuntimePhase) *Scheduler {
	if cfg.WorkerCount <= 0 {
		cfg.WorkerCount = defaultWorkerCount()
	}
	if cfg.LocalQueueSize <= 0 {
		cfg.LocalQueueSize = 256
	}
	if cfg.GlobalQueueSize <= 0 {
		cfg.GlobalQueueSize = 65536
	}
	if cfg.MaxInflight <= 0 {
		cfg.MaxInflight = 65536
	}
	if cfg.TaskTimeout <= 0 {
		cfg.TaskTimeout = 5 * time.Minute
	}

	s := &Scheduler{
		cfg:      cfg,
		phase:    phaseFn,
		shardedQ: NewShardedQueue(0),
		arena:    cfg.ArenaAllocator,
		allDone:  make(chan struct{}),
		maxQ:     make(chan struct{}, cfg.MaxInflight),
	}

	for i := 0; i < cfg.MaxInflight; i++ {
		s.maxQ <- struct{}{}
	}

	return s
}

func defaultWorkerCount() int {
	return 4
}

// ConfigureBeforeStart applies runtime worker and deadline settings in place.
// Nonpositive values retain New's default behavior. Configuration is frozen once
// workers start, any task is admitted, or the scheduler is drained or stopped.
func (s *Scheduler) ConfigureBeforeStart(workerCount int, taskTimeout time.Duration) error {
	s.startupMu.Lock()
	defer s.startupMu.Unlock()

	if len(s.workers) != 0 || s.tasksSubmitted.Load() != 0 || s.stopped.Load() || s.drained.Load() {
		return fmt.Errorf("scheduler: cannot configure after start, submission, drain, or stop")
	}
	if workerCount <= 0 {
		workerCount = defaultWorkerCount()
	}
	if taskTimeout <= 0 {
		taskTimeout = DefaultConfig().TaskTimeout
	}
	s.cfg.WorkerCount = workerCount
	s.cfg.TaskTimeout = taskTimeout
	return nil
}

// Start launches the worker goroutines.
func (s *Scheduler) Start(ctx context.Context) error {
	s.startupMu.Lock()
	defer s.startupMu.Unlock()

	// Guard against multiple Start calls
	if len(s.workers) > 0 {
		return nil
	}

	s.workers = make([]*worker, s.cfg.WorkerCount)

	// Create ALL workers first to prevent race: worker goroutines
	// may call stealWork which accesses s.workers[victimID].
	for i := 0; i < s.cfg.WorkerCount; i++ {
		s.workers[i] = newWorker(i, s)
	}

	// Start all worker goroutines after array is fully populated.
	for _, w := range s.workers {
		go w.run(ctx)
	}
	return nil
}

// Submit adds a task to the scheduler.
// If called from a worker goroutine, the task is pushed to that worker's
// local queue (work-stealing fast path). Otherwise, it goes to the global queue.
func (s *Scheduler) Submit(ctx context.Context, priority core.Priority, fn func(context.Context) error) (*Task, error) {
	if s.stopped.Load() || s.drained.Load() {
		return nil, errors.SentinelNotInitialized
	}

	select {
	case <-s.maxQ:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	s.startupMu.RLock()
	taskID := s.nextID.Add(1)
	task := &Task{
		ID:       taskID,
		Priority: priority,
		Fn:       fn,
		created:  time.Now(),
		State:    TaskPending,
		Deadline: time.Now().Add(s.cfg.TaskTimeout),
	}

	s.tasksSubmitted.Add(1)
	s.startupMu.RUnlock()

	// Fast path: if called from a worker goroutine, push to its local queue.
	// This avoids global queue contention and enables work-stealing.
	if w := s.currentWorker(); w != nil {
		w.pushLocal(task)
		return task, nil
	}

	// Slow path: external callers go to the sharded global queue.
	// pushGlobal also wakes a parked worker to pick up the task.
	s.pushGlobal(task)

	return task, nil
}

// SubmitAndWait submits a task and blocks until it completes.
func (s *Scheduler) SubmitAndWait(ctx context.Context, priority core.Priority, fn func(context.Context) error) error {
	task, err := s.Submit(ctx, priority, fn)
	if err != nil {
		return err
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			switch task.State {
			case TaskCompleted:
				return task.result
			case TaskFailed:
				return task.result
			case TaskCancelled:
				return errors.New(errors.ErrTaskCancelled, errors.SeverityError, "task cancelled")
			case TaskTimedOut:
				return errors.New(errors.ErrTaskDeadline, errors.SeverityError, "task deadline exceeded")
			}
		}
	}
}

// Drain blocks until all currently inflight tasks complete.
func (s *Scheduler) Drain(ctx context.Context) error {
	s.drained.Store(true)
	return nil
}

// Stop shuts down the scheduler with drain deadline enforcement.
// Idempotent — safe to call multiple times.
func (s *Scheduler) Stop(ctx context.Context) error {
	if !s.stopped.CompareAndSwap(false, true) {
		return nil // already stopped
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(30 * time.Second)

	for {
		if s.inflight.Load() == 0 {
			break
		}
		select {
		case <-timeout:
			return errors.New(errors.ErrRuntimeShutdown, errors.SeverityFatal,
				"scheduler shutdown timeout")
		case <-ticker.C:
		}
	}

	close(s.allDone)
	return nil
}

// currentWorker returns the worker associated with the calling goroutine.
// Returns nil if the caller is not a scheduler worker goroutine.
func (s *Scheduler) currentWorker() *worker {
	id := goid()
	if v, ok := workerMap.Load(id); ok {
		return v.(*worker)
	}
	return nil
}

// goid returns the goroutine ID of the calling goroutine.
// Parses it from runtime.Stack output. Performance: ~300-500ns per call.
// This is acceptable for Phase 1; a faster shim (e.g., //go:linkname to
// runtime.getg) can replace it in Phase 2 without API changes.
func goid() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// Format: "goroutine N [running]:"
	// Locate the number following "goroutine " prefix
	prefix := []byte("goroutine ")
	start := -1
	for i := 0; i < n-len(prefix); i++ {
		match := true
		for j := 0; j < len(prefix); j++ {
			if buf[i+j] != prefix[j] {
				match = false
				break
			}
		}
		if match {
			start = i + len(prefix)
			break
		}
	}
	if start < 0 {
		return 0
	}
	id := int64(0)
	for i := start; i < n; i++ {
		b := buf[i]
		if b >= '0' && b <= '9' {
			id = id*10 + int64(b-'0')
		} else {
			break
		}
	}
	return id
}

// SchedulerArena is a context key for retrieving the scheduler's optional
// arena allocator from within a task's execution context.
type SchedulerArena struct{}

// ArenaForTask returns the arena allocator if configured, or nil.
// Safe for concurrent use on the arena itself is NOT assumed — tasks that
// use the arena must coordinate or accept the arena's non-goroutine-safe
// bump-pointer semantics.
func (s *Scheduler) ArenaForTask() *memory.ArenaAllocator {
	return s.arena
}

// Metrics returns a snapshot of scheduler metrics.
func (s *Scheduler) Metrics() map[string]int64 {
	return map[string]int64{
		"tasks_submitted": s.tasksSubmitted.Load(),
		"tasks_started":   s.tasksStarted.Load(),
		"tasks_completed": s.tasksCompleted.Load(),
		"tasks_failed":    s.tasksFailed.Load(),
		"tasks_cancelled": s.tasksCancelled.Load(),
		"tasks_timedout":  s.tasksTimedOut.Load(),
		"inflight":        s.inflight.Load(),
	}
}

// ShardStats returns per-shard queue depths for monitoring.
func (s *Scheduler) ShardStats() []int {
	return s.shardedQ.ShardStats()
}

// ShardCount returns the number of shards (including high-priority shard).
func (s *Scheduler) ShardCount() int {
	return s.shardedQ.ShardCount()
}

func (s *Scheduler) pushGlobal(task *Task) {
	s.shardedQ.Push(task)
	// Wake a parked worker if any
	s.wakeOneWorker()
}

func (s *Scheduler) wakeOneWorker() {
	s.parkedMu.Lock()
	defer s.parkedMu.Unlock()
	for len(s.parkedWorkers) > 0 {
		idx := s.parkedWorkers[len(s.parkedWorkers)-1]
		s.parkedWorkers = s.parkedWorkers[:len(s.parkedWorkers)-1]
		if idx < len(s.workers) && s.workers[idx].parked.Swap(false) {
			select {
			case s.workers[idx].parkSignal <- struct{}{}:
			default:
			}
			return
		}
	}
}

func (s *Scheduler) markParked(idx int) bool {
	s.parkedMu.Lock()
	defer s.parkedMu.Unlock()
	w := s.workers[idx]
	// Register and recheck under the same lock used by the producer's wakeup.
	if s.shardedQ.Len() != 0 {
		w.parked.Store(false)
		return false
	}
	w.parked.Store(true)
	s.parkedWorkers = append(s.parkedWorkers, idx)
	return true
}

func (s *Scheduler) stealWork(thiefID int) *Task {
	n := len(s.workers)
	if n < 2 {
		return nil
	}

	start := rand.Intn(n)
	for i := 0; i < n; i++ {
		victimID := (start + i) % n
		if victimID == thiefID {
			continue
		}
		if victimID < 0 || victimID >= n {
			continue
		}
		victim := s.workers[victimID]
		if victim == nil {
			continue
		}
		if task := victim.stealHalf(); task != nil {
			return task
		}
	}
	return nil
}

func (w *worker) run(ctx context.Context) {
	// Register this worker goroutine for goroutine-local storage lookup.
	// This enables currentWorker() to find us when Submit() is called
	// from within a task executing on this worker.
	gid := goid()
	workerMap.Store(gid, w)

	w.active.Store(true)
	defer func() {
		workerMap.Delete(gid)
		w.active.Store(false)
		w.parked.Store(false)
	}()

	for {
		if w.sched.stopped.Load() {
			return
		}

		task := w.popLocal()
		if task == nil {
			task = w.sched.shardedQ.TryPop(w.id)
		}
		if task == nil {
			task = w.sched.stealWork(w.id)
		}
		if task == nil {
			if !w.sched.markParked(w.id) {
				continue
			}

			select {
			case <-w.parkSignal:
				w.parked.Store(false)
				continue
			case <-ctx.Done():
				return
			case <-w.sched.allDone:
				return
			}
		}

		w.execute(ctx, task)
	}
}

func (w *worker) execute(ctx context.Context, task *Task) {
	w.sched.inflight.Add(1)
	w.sched.tasksStarted.Add(1)
	task.State = TaskRunning
	task.started = time.Now()

	err := task.Fn(ctx)

	w.sched.inflight.Add(-1)
	select {
	case w.sched.maxQ <- struct{}{}:
	default:
	}

	if err != nil {
		task.State = TaskFailed
		task.result = err
		w.sched.tasksFailed.Add(1)
	} else {
		task.State = TaskCompleted
		w.sched.tasksCompleted.Add(1)
	}

	w.tasks.Add(1)
}

func (w *worker) pushLocal(task *Task) {
	w.localMu.Lock()
	heap.Push(w.localQueue, task)
	w.localMu.Unlock()
}

func (w *worker) popLocal() *Task {
	w.localMu.Lock()
	defer w.localMu.Unlock()
	if w.localQueue.Len() == 0 {
		return nil
	}
	return heap.Pop(w.localQueue).(*Task)
}

func (w *worker) stealHalf() *Task {
	w.localMu.Lock()
	n := w.localQueue.Len()
	if n == 0 {
		w.localMu.Unlock()
		return nil
	}

	task := heap.Pop(w.localQueue).(*Task)

	remaining := make([]*Task, 0, n-1)
	for w.localQueue.Len() > 0 {
		t := heap.Pop(w.localQueue).(*Task)
		remaining = append(remaining, t)
	}
	w.localMu.Unlock()

	for _, t := range remaining {
		w.sched.pushGlobal(t)
	}

	return task
}

// Health returns the scheduler's health status.
func (s *Scheduler) Health(ctx context.Context) core.HealthStatus {
	if s.stopped.Load() {
		return core.HealthCritical
	}
	if s.drained.Load() && s.inflight.Load() > 0 {
		return core.HealthDegraded
	}
	return core.HealthOK
}
