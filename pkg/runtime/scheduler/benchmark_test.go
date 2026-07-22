package scheduler

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/memory"
)

// ---------------------------------------------------------------------------
// Benchmark: submission throughput (serial)
// ---------------------------------------------------------------------------

func BenchmarkSchedulerSubmit(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b.ResetTimer()
	b.ReportAllocs()

	var submitted int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			task, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
				return nil
			})
			if err != nil {
				b.Fatalf("submit failed: %v", err)
			}
			if task != nil {
				atomic.AddInt64(&submitted, 1)
			}
		}
	})

	b.ReportMetric(float64(submitted), "submitted")
}

// ---------------------------------------------------------------------------
// Benchmark: task execution throughput
// ---------------------------------------------------------------------------

func BenchmarkSchedulerExecute(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var completed atomic.Int64
	done := make(chan struct{}, b.N)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			completed.Add(1)
			done <- struct{}{}
			return nil
		})
		if err != nil {
			b.Fatalf("submit failed: %v", err)
		}
	}

	// Wait for all tasks to complete
	for i := 0; i < b.N; i++ {
		<-done
	}

	b.ReportMetric(float64(b.N), "executed")
}

// ---------------------------------------------------------------------------
// Benchmark: work-stealing across multiple workers
// ---------------------------------------------------------------------------

func BenchmarkSchedulerWorkStealing(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 8 // more workers increases stealing pressure
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Submit tasks in two phases: first batch creates imbalance by submitting
	// from the same goroutine (hits one worker's local queue), second batch
	// forces remote workers to steal.

	b.ResetTimer()
	b.ReportAllocs()

	type result struct {
		workerID int
		ok       bool
	}
	results := make(chan result, b.N)

	// Phase 1: submit from a single goroutine to create local-queue imbalance
	for i := 0; i < b.N/2; i++ {
		_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			results <- result{ok: true}
			return nil
		})
		if err != nil {
			b.Fatalf("phase1 submit failed: %v", err)
		}
	}

	// Phase 2: interleave submits across goroutines to maximize stealing
	for i := 0; i < b.N/2; i++ {
		_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			results <- result{ok: true}
			return nil
		})
		if err != nil {
			b.Fatalf("phase2 submit failed: %v", err)
		}
	}

	// Drain results
	remaining := b.N
	for remaining > 0 {
		<-results
		remaining--
	}
}

// ---------------------------------------------------------------------------
// Benchmark: arena vs heap allocation for task payloads
// ---------------------------------------------------------------------------

func BenchmarkSchedulerArenaVsHeap(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	allocationSizes := []int{64, 256, 1024, 4096}

	for _, size := range allocationSizes {
		name := fmt.Sprintf("heap_%d", size)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var completed atomic.Int64
			done := make(chan struct{}, b.N)

			for i := 0; i < b.N; i++ {
				_, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
					// Heap-allocate a buffer inside the task
					buf := make([]byte, size)
					buf[0] = byte(size)
					_ = buf
					completed.Add(1)
					done <- struct{}{}
					return nil
				})
				if err != nil {
					b.Fatalf("submit failed: %v", err)
				}
			}

			for i := 0; i < b.N; i++ {
				<-done
			}
		})

		// Arena variant: tasks use the arena for allocation instead of heap
		b.Run(fmt.Sprintf("arena_%d", size), func(b *testing.B) {
			// Create a fresh scheduler with arena for each size run to avoid
			// cross-run interference. Each new arena is distinct per run.
			arena := memory.NewArenaAllocator(65536)
			arenaCfg := DefaultConfig()
			arenaCfg.WorkerCount = 4
			arenaCfg.ArenaAllocator = arena
			var arenaPhase core.RuntimePhase = core.PhaseRunning
			arenaSched := New(arenaCfg, func() core.RuntimePhase { return arenaPhase })

			arenaCtx, arenaCancel := context.WithCancel(context.Background())
			defer arenaCancel()

			b.ResetTimer()
			b.ReportAllocs()

			var completed atomic.Int64
			done := make(chan struct{}, b.N)

			for i := 0; i < b.N; i++ {
				_, err := arenaSched.Submit(arenaCtx, core.PriorityNormal, func(ctx context.Context) error {
					// Use arena allocator for internal memory
					if a := arenaSched.ArenaForTask(); a != nil {
						p := a.Alloc(size)
						*(*byte)(p) = byte(size)
					}
					completed.Add(1)
					done <- struct{}{}
					return nil
				})
				if err != nil {
					b.Fatalf("arena submit failed: %v", err)
				}
			}

			for i := 0; i < b.N; i++ {
				<-done
			}

			_ = arenaCtx
		})
	}
}

// ---------------------------------------------------------------------------
// Benchmark: priority ordering overhead
// ---------------------------------------------------------------------------

func BenchmarkSchedulerPriorityMix(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	priorities := []core.Priority{core.PriorityLow, core.PriorityNormal, core.PriorityHigh, core.PriorityCritical}

	b.ResetTimer()
	b.ReportAllocs()

	var completed atomic.Int64
	done := make(chan struct{}, b.N)

	for i := 0; i < b.N; i++ {
		p := priorities[i%len(priorities)]
		_, err := s.Submit(ctx, p, func(ctx context.Context) error {
			completed.Add(1)
			done <- struct{}{}
			return nil
		})
		if err != nil {
			b.Fatalf("submit failed: %v", err)
		}
	}

	for i := 0; i < b.N; i++ {
		<-done
	}

	b.ReportMetric(float64(b.N), "tasks")
}

// ---------------------------------------------------------------------------
// Benchmark: cancellation overhead
// ---------------------------------------------------------------------------

func BenchmarkSchedulerCancel(b *testing.B) {
	cfg := DefaultConfig()
	cfg.WorkerCount = 4
	var phase core.RuntimePhase = core.PhaseRunning
	s := New(cfg, func() core.RuntimePhase { return phase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		task, err := s.Submit(ctx, core.PriorityNormal, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil {
			b.Fatalf("submit failed: %v", err)
		}
		task.Cancel()
	}
}
