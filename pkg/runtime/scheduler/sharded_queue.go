package scheduler

import (
	"container/heap"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// shard holds a priority queue with its own lock.
type shard struct {
	mu    sync.Mutex
	queue priorityQueue
}

// ShardedQueue replaces the single-mutex global priority queue with N shards,
// each with an independent lock. Tasks are assigned to shards by hashing
// their task ID (consistent mapping), which minimizes lock contention at
// high concurrency. A dedicated high-priority shard (shard 0) exists so that
// high-priority tasks never wait behind bulk work.
type ShardedQueue struct {
	shards    []*shard
	hpShard   *shard // dedicated shard for high-priority tasks
	mask      uint32 // shardCount-1 (must be power of 2)
	shardBits uint32 // number of bits for shard index
}

// Each shard initially reserves space for 64 tasks; cap constructor allocations.
const maxShardedQueueShards = 256

// NewShardedQueue creates a queue with a dedicated high-priority shard and
// at least one regular shard. Nonpositive counts use runtime.NumCPU. The total
// count is clamped to [2, 256], then rounded up to a power of two.
func NewShardedQueue(shardCount int) *ShardedQueue {
	if shardCount <= 0 {
		shardCount = runtime.NumCPU()
	}
	if shardCount < 2 {
		shardCount = 2
	}
	if shardCount > maxShardedQueueShards {
		shardCount = maxShardedQueueShards
	}
	// Bound before rounding so shifts and allocations cannot overflow.
	p := 2
	for p < shardCount {
		p <<= 1
	}
	shardCount = p

	sq := &ShardedQueue{
		shards:    make([]*shard, shardCount-1), // one shard reserved for high-priority
		mask:      uint32(p - 1),
		shardBits: 0,
	}

	// Compute how many bits are needed for the mask
	m := uint32(p - 1)
	for m > 0 {
		sq.shardBits++
		m >>= 1
	}

	// Create regular shards
	for i := range sq.shards {
		sq.shards[i] = &shard{queue: make(priorityQueue, 0, 64)}
	}

	// High-priority shard (always present)
	sq.hpShard = &shard{queue: make(priorityQueue, 0, 64)}

	return sq
}

// shardFor returns the shard for a given task ID and priority.
// High-priority tasks go to the dedicated hpShard; others are
// hashed to a regular shard.
func (sq *ShardedQueue) shardFor(taskID uint64, priority core.Priority) *shard {
	if priority <= core.PriorityHigh || priority == core.PriorityCritical {
		return sq.hpShard
	}
	// Fast hash: use the low bits of taskID modulo shard count (mask)
	idx := uint32(taskID) & sq.mask
	// hpShard is reserved — skip index 0 for regular tasks
	if idx == 0 {
		idx = 1
	}
	shardIdx := int(idx) % len(sq.shards)
	if shardIdx >= len(sq.shards) {
		shardIdx = len(sq.shards) - 1
	}
	return sq.shards[shardIdx]
}

// Push adds a task to the appropriate shard.
func (sq *ShardedQueue) Push(task *Task) {
	s := sq.shardFor(task.ID, task.Priority)
	s.mu.Lock()
	heap.Push(&s.queue, task)
	s.mu.Unlock()
}

// TryPop attempts to pop the highest-priority task from any shard.
// It checks the high-priority shard first, then iterates regular shards
// in round-robin-like fashion using the given hint.
func (sq *ShardedQueue) TryPop(hint int) *Task {
	// Always check high-priority shard first
	if task := sq.tryPopShard(sq.hpShard); task != nil {
		return task
	}

	// Iterate regular shards starting from hint
	n := len(sq.shards)
	idx := hint % n
	if idx < 0 {
		idx += n
	}
	for i := 0; i < n; i++ {
		if task := sq.tryPopShard(sq.shards[idx]); task != nil {
			return task
		}
		idx++
		if idx == n {
			idx = 0
		}
	}
	return nil
}

// tryPopShard attempts to pop from a single shard. Returns nil if empty.
func (sq *ShardedQueue) tryPopShard(s *shard) *Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queue.Len() == 0 {
		return nil
	}
	return heap.Pop(&s.queue).(*Task)
}

// Len returns the total number of tasks across all shards (approximate).
func (sq *ShardedQueue) Len() int {
	total := 0
	for _, s := range sq.shards {
		s.mu.Lock()
		total += s.queue.Len()
		s.mu.Unlock()
	}
	sq.hpShard.mu.Lock()
	total += sq.hpShard.queue.Len()
	sq.hpShard.mu.Unlock()
	return total
}

// HighPriorityShard returns the dedicated high-priority shard (for stats).
func (sq *ShardedQueue) HighPriorityShard() *shard { return sq.hpShard }

// ShardCount returns the total number of shards (including hp shard).
func (sq *ShardedQueue) ShardCount() int { return len(sq.shards) + 1 }

// ShardStats returns per-shard depths for monitoring.
func (sq *ShardedQueue) ShardStats() []int {
	stats := make([]int, sq.ShardCount())
	for i, s := range sq.shards {
		s.mu.Lock()
		stats[i] = s.queue.Len()
		s.mu.Unlock()
	}
	sq.hpShard.mu.Lock()
	stats[len(sq.shards)] = sq.hpShard.queue.Len()
	sq.hpShard.mu.Unlock()
	return stats
}

// ShardingBits returns the number of bits used for the shard index.
func (sq *ShardedQueue) ShardingBits() uint32 { return sq.shardBits }

// Ensure atomic is used.
var _ atomic.Uint64
