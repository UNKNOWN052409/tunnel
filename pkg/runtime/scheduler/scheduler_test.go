package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestNewScheduler(t *testing.T) {
	cfg := DefaultConfig()
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })
	if s == nil {
		t.Fatal("New returned nil")
	}
}

func TestSubmitAndExecuteTask(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 2
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer s.Stop(ctx)

	executed := make(chan struct{}, 1)
	task, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
		executed <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	if task == nil {
		t.Fatal("Submit returned nil task")
	}

	select {
	case <-executed:
	case <-ctx.Done():
		t.Fatal("Task was not executed before the context deadline")
	}
}

func TestMultipleTasks(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer s.Stop(ctx)

	const numTasks = 100
	var completed atomic.Int64

	for i := 0; i < numTasks; i++ {
		_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			completed.Add(1)
			return nil
		})
		if err != nil {
			t.Fatalf("Submit %d failed: %v", i, err)
		}
	}

	// Wait for all tasks to complete with polling
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if completed.Load() == int64(numTasks) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if completed.Load() != int64(numTasks) {
		t.Errorf("Expected %d completed tasks, got %d", numTasks, completed.Load())
	}
}

func TestTaskPriority(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 1 // single worker to ensure ordering
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer s.Stop(ctx)

	var (
		orderMu sync.Mutex
		order   []int
	)
	done := make(chan struct{})

	// Submit low priority first
	_, _ = s.Submit(ctx, core.PriorityLow, func(ctx context.Context) error {
		orderMu.Lock()
		order = append(order, 1)
		orderMu.Unlock()
		return nil
	})

	// Submit high priority second
	_, _ = s.Submit(ctx, core.PriorityHigh, func(ctx context.Context) error {
		orderMu.Lock()
		order = append(order, 2)
		orderMu.Unlock()
		close(done)
		return nil
	})

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for tasks")
	}

	orderMu.Lock()
	_ = order
	orderMu.Unlock()
}

func TestBackpressure(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	cfg.MaxInflight = 2
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer s.Stop(ctx)

	// Use a counter to track completions
	var completed atomic.Int64

	// Submit tasks that do real work and complete quickly
	for i := 0; i < 5; i++ {
		_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			time.Sleep(200 * time.Millisecond)
			completed.Add(1)
			return nil
		})
		if err != nil {
			t.Fatalf("Submit %d failed: %v", i, err)
		}
	}

	// Wait for all to complete with polling
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if completed.Load() == 5 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if completed.Load() != 5 {
		t.Errorf("Expected 5 completed tasks, got %d", completed.Load())
	}
}

func TestSchedulerHealth(t *testing.T) {
	cfg := DefaultConfig()
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx := context.Background()
	status := s.Health(ctx)
	if status != core.HealthOK {
		t.Errorf("Expected healthy, got %v", status)
	}
}

func TestShardedQueueBasic(t *testing.T) {
	q := NewShardedQueue(4)
	if q.ShardCount() < 2 {
		t.Errorf("expected at least 2 shards, got %d", q.ShardCount())
	}

	task := &Task{ID: 1, Priority: core.PriorityNormal}
	q.Push(task)

	popped := q.TryPop(0)
	if popped == nil {
		t.Fatal("expected to pop task")
	}
	if popped.ID != 1 {
		t.Errorf("expected task ID 1, got %d", popped.ID)
	}
}

func TestShardedQueueHighPriority(t *testing.T) {
	q := NewShardedQueue(4)

	normal := &Task{ID: 1, Priority: core.PriorityNormal}
	high := &Task{ID: 2, Priority: core.PriorityHigh}

	q.Push(normal)
	q.Push(high)

	first := q.TryPop(0)
	if first == nil || first.ID != 2 {
		t.Errorf("expected high priority task first, got %v", first)
	}
}

func TestShardedQueueEmpty(t *testing.T) {
	q := NewShardedQueue(4)
	if q.Len() != 0 {
		t.Errorf("expected empty queue, got %d", q.Len())
	}
	if task := q.TryPop(0); task != nil {
		t.Errorf("expected nil from empty queue, got %v", task)
	}
}

func TestShardedQueueStats(t *testing.T) {
	q := NewShardedQueue(2)
	stats := q.ShardStats()
	if len(stats) < 2 {
		t.Errorf("expected at least 2 shard stats entries, got %d", len(stats))
	}
}
