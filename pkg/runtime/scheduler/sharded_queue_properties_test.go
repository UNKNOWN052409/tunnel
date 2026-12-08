package scheduler

import (
	"fmt"
	"math/bits"
	"runtime"
	"sync"
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestShardedQueueConstructorBounds(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	minInt := -maxInt - 1
	defaultCount := runtime.NumCPU()
	if defaultCount < 2 {
		defaultCount = 2
	}
	if defaultCount > 256 {
		defaultCount = 256
	}
	defaultCount = 1 << bits.Len(uint(defaultCount-1))

	cases := []struct {
		requested int
		want      int
	}{
		{minInt, defaultCount}, {-1, defaultCount}, {0, defaultCount},
		{1, 2}, {2, 2}, {3, 4}, {4, 4}, {7, 8}, {8, 8}, {9, 16},
		{15, 16}, {16, 16}, {17, 32}, {127, 128}, {128, 128},
		{129, 256}, {255, 256}, {256, 256}, {257, 256},
		{1024, 256}, {65535, 256}, {maxInt, 256},
	}
	if bits.UintSize == 64 {
		for _, requested := range []int64{1 << 31, (1 << 31) + 1, (1 << 32) - 1, 1 << 32, (1 << 32) + 1} {
			cases = append(cases, struct {
				requested int
				want      int
			}{int(requested), 256})
		}
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("requested=%d", tc.requested), func(t *testing.T) {
			q := NewShardedQueue(tc.requested)
			assertShardedQueueShape(t, q)
			if got := q.ShardCount(); got != tc.want {
				t.Fatalf("ShardCount() = %d, want %d", got, tc.want)
			}
			assertShardedQueueDepths(t, q, 0, 0)
		})
	}
}

func TestShardedQueueConservationMatrix(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	minInt := -maxInt - 1
	operations := make([]byte, 256)
	for i := range operations {
		operations[i] = byte(i % 5)
		if i%4 == 3 {
			operations[i] |= 0x80
		}
	}
	for _, requested := range []int{-1, 0, 1, 2, 3, 7, 16, 256, 257, maxInt} {
		for _, hint := range []int{minInt, -1, 0, 1, maxInt} {
			t.Run(fmt.Sprintf("shards=%d/hint=%d", requested, hint), func(t *testing.T) {
				exerciseShardedQueueOperations(t, requested, hint, operations)
			})
		}
	}
}

func TestShardedQueueConcurrentConservation(t *testing.T) {
	const workers, perWorker = 4, 64
	const total = workers * perWorker
	maxInt := int(^uint(0) >> 1)
	minInt := -maxInt - 1
	hints := []int{minInt, -1, maxInt, 0}
	for _, requested := range []int{0, 1, 2, 3, 16, 257} {
		t.Run(fmt.Sprintf("shards=%d", requested), func(t *testing.T) {
			q := NewShardedQueue(requested)
			assertShardedQueueShape(t, q)
			tasks := make([]*Task, total)
			for i := range tasks {
				tasks[i] = &Task{ID: uint64(i + 1), Priority: core.Priority(i%5 - 2)}
			}
			// Buffer every possible pop so duplicate results cannot block a worker.
			popped := make(chan *Task, 2*total)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for worker := 0; worker < workers; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					<-start
					for i := worker * perWorker; i < (worker+1)*perWorker; i++ {
						q.Push(tasks[i])
						if task := q.TryPop(hints[worker]); task != nil {
							popped <- task
						}
						runtime.Gosched()
					}
				}(worker)
			}
			close(start)
			wg.Wait()
			for i := 0; i < total; i++ {
				task := q.TryPop(hints[i%len(hints)])
				if task == nil {
					break
				}
				popped <- task
			}
			close(popped)
			seen := make(map[uint64]bool, total)
			for task := range popped {
				if task.ID == 0 || task.ID > uint64(total) || tasks[int(task.ID)-1] != task {
					t.Fatalf("popped an unsubmitted task: %p (ID %d)", task, task.ID)
				}
				if seen[task.ID] {
					t.Fatalf("task %d was popped more than once", task.ID)
				}
				seen[task.ID] = true
			}
			if len(seen) != total {
				t.Fatalf("popped %d unique tasks, want %d", len(seen), total)
			}
			assertShardedQueueDepths(t, q, 0, 0)
			for _, hint := range hints {
				if task := q.TryPop(hint); task != nil {
					t.Fatalf("empty queue returned task %d with hint %d", task.ID, hint)
				}
			}
		})
	}
}

func FuzzShardedQueueConservesTasks(f *testing.F) {
	maxInt := int(^uint(0) >> 1)
	minInt := -maxInt - 1
	f.Add(int64(0), int64(-1), []byte{0, 1, 2, 3, 4, 128, 129, 130})
	f.Add(int64(1), int64(0), []byte{0, 128, 128})
	f.Add(int64(3), int64(maxInt), []byte{0, 4, 128, 129})
	f.Add(int64(7), int64(minInt), []byte{2, 128, 4, 128})
	f.Add(int64(maxInt), int64(-1), []byte{1, 0, 128, 128})
	f.Add(int64(minInt), int64(maxInt), []byte{})
	if bits.UintSize == 64 {
		f.Add(int64(1<<32), int64(-1), []byte{0, 128})
	}
	f.Fuzz(func(t *testing.T, requested int64, hint int64, operations []byte) {
		if len(operations) > 128 {
			operations = operations[:128]
		}
		exerciseShardedQueueOperations(t, int(requested), int(hint), operations)
	})
}

func assertShardedQueueShape(t *testing.T, q *ShardedQueue) {
	t.Helper()
	if q == nil {
		t.Fatal("constructor returned nil")
	}
	count := q.ShardCount()
	if count < 2 || count > 256 || count&(count-1) != 0 {
		t.Fatalf("total shard count %d must be a power of two in [2, 256]", count)
	}
	if len(q.shards) != count-1 || q.hpShard == nil {
		t.Fatal("queue must contain a high-priority shard and regular shards")
	}
	if q.mask != uint32(count-1) || q.ShardingBits() != uint32(bits.Len(uint(count-1))) {
		t.Fatalf("inconsistent shard metadata: count=%d mask=%d bits=%d", count, q.mask, q.ShardingBits())
	}
	seen := map[*shard]bool{q.hpShard: true}
	initialCapacity := cap(q.hpShard.queue)
	for i, s := range q.shards {
		if s == nil || seen[s] {
			t.Fatalf("regular shard %d is nil or aliases another shard", i)
		}
		seen[s] = true
		initialCapacity += cap(s.queue)
	}
	if initialCapacity > 256*64 {
		t.Fatalf("initial task storage capacity %d exceeds constructor bound %d", initialCapacity, 256*64)
	}
}

func assertShardedQueueDepths(t *testing.T, q *ShardedQueue, want, wantHigh int) {
	t.Helper()
	if got := q.Len(); got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
	stats := q.ShardStats()
	if len(stats) != q.ShardCount() {
		t.Fatalf("got %d shard stats, want %d", len(stats), q.ShardCount())
	}
	total := 0
	for _, depth := range stats {
		if depth < 0 {
			t.Fatalf("negative shard depth: %d", depth)
		}
		total += depth
	}
	if total != want || stats[len(stats)-1] != wantHigh {
		t.Fatalf("shard depths total=%d high=%d, want total=%d high=%d", total, stats[len(stats)-1], want, wantHigh)
	}
}

func exerciseShardedQueueOperations(t *testing.T, requested, hint int, operations []byte) {
	t.Helper()
	q := NewShardedQueue(requested)
	assertShardedQueueShape(t, q)
	pending := make(map[uint64]*Task)
	nextID := uint64(0)
	push := func(priority core.Priority) {
		id := nextID | nextID<<32
		nextID++
		task := &Task{ID: id, Priority: priority}
		q.Push(task)
		pending[id] = task
	}
	pop := func() {
		bestHigh := core.PriorityNormal
		for _, task := range pending {
			if task.Priority < bestHigh {
				bestHigh = task.Priority
			}
		}
		task := q.TryPop(hint)
		if len(pending) == 0 {
			if task != nil {
				t.Fatalf("empty queue returned task %d", task.ID)
			}
			return
		}
		if task == nil {
			t.Fatalf("TryPop(%d) lost access to %d pending tasks", hint, len(pending))
		}
		if expected, exists := pending[task.ID]; !exists || expected != task {
			t.Fatalf("popped unsubmitted or duplicate task: %p (ID %d)", task, task.ID)
		}
		if bestHigh <= core.PriorityHigh && task.Priority != bestHigh {
			t.Fatalf("popped priority %d while priority %d was pending", task.Priority, bestHigh)
		}
		delete(pending, task.ID)
	}
	checkDepths := func() {
		high := 0
		for _, task := range pending {
			if task.Priority <= core.PriorityHigh {
				high++
			}
		}
		assertShardedQueueDepths(t, q, len(pending), high)
	}
	checkDepths()
	for _, priority := range []core.Priority{core.PriorityNormal, core.PriorityHigh, core.PriorityLow, core.PriorityCritical, core.PriorityBackground} {
		push(priority)
		checkDepths()
	}
	for _, op := range operations {
		if op&0x80 == 0 {
			push(core.Priority(int(op%5) - 2))
		} else {
			pop()
		}
		checkDepths()
	}
	for remaining := len(pending); remaining > 0; remaining-- {
		pop()
		checkDepths()
	}
	maxInt := int(^uint(0) >> 1)
	for _, emptyHint := range []int{hint, -maxInt - 1, -1, 0, 1, maxInt} {
		if task := q.TryPop(emptyHint); task != nil {
			t.Fatalf("empty queue returned task %d with hint %d", task.ID, emptyHint)
		}
	}
	checkDepths()
}
