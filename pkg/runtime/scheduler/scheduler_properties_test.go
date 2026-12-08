package scheduler

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestQueuedWorkCannotLoseWakeupBeforePark(t *testing.T) {
	for _, shards := range []int{2, 4, 8} {
		for priority := core.PriorityCritical; priority <= core.PriorityBackground; priority++ {
			for id := uint64(1); id <= 16; id++ {
				t.Run(fmt.Sprintf("shards%d/priority%d/id%d", shards, priority, id), func(t *testing.T) {
					s := New(DefaultConfig(), func() core.RuntimePhase { return core.PhaseRunning })
					s.shardedQ = NewShardedQueue(shards)
					w := newWorker(0, s)
					s.workers = []*worker{w}
					if s.shardedQ.TryPop(0) != nil {
						t.Fatal("initial queue is not empty")
					}
					// Force the producer into the interval between the empty check and park registration.
					s.pushGlobal(&Task{ID: id, Priority: priority})
					w.parked.Store(true)
					s.markParked(0)
					if w.parked.Load() && len(w.parkSignal) == 0 {
						t.Fatal("queued work left the only worker parked without a wake signal")
					}
				})
			}
		}
	}
}

func FuzzSchedulerAcceptedTasksExecute(f *testing.F) {
	f.Add(uint8(1), uint8(1), uint8(1))
	f.Add(uint8(4), uint8(8), uint8(4))
	f.Fuzz(func(t *testing.T, workerSeed, batchSeed, roundSeed uint8) {
		cfg := DefaultConfig()
		cfg.WorkerCount = 1 + int(workerSeed%4)
		cfg.MaxInflight = 32
		s := New(cfg, func() core.RuntimePhase { return core.PhaseRunning })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s.Stop(ctx); err != nil {
				t.Error(err)
			}
		}()
		batch, rounds := 1+int(batchSeed%16), 1+int(roundSeed%8)
		done := make(chan int, batch)
		for round := 0; round < rounds; round++ {
			for i := 0; i < batch; i++ {
				id := round*batch + i
				if _, err := s.Submit(ctx, core.Priority(id%5-2), func(context.Context) error { done <- id; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			seen := make(map[int]bool, batch)
			for i := 0; i < batch; i++ {
				select {
				case id := <-done:
					if id < round*batch || id >= (round+1)*batch || seen[id] {
						t.Fatalf("duplicate or unexpected task %d", id)
					}
					seen[id] = true
				case <-ctx.Done():
					t.Fatalf("accepted tasks stalled: round %d completed %d/%d", round, len(seen), batch)
				}
			}
			runtime.Gosched()
		}
	})
}

// FCTR-002: external completion alone cannot prove nested tasks use local queues.
func TestHistoricalNestedLocalPublicationConservesTasks(t *testing.T) {
	for _, workerCount := range []int{2, 4} {
		for _, childCount := range []int{1, 17, 65} {
			t.Run(fmt.Sprintf("workers%d/children%d", workerCount, childCount), func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.WorkerCount, cfg.MaxInflight = workerCount, workerCount+childCount
				s := New(cfg, func() core.RuntimePhase { return core.PhaseRunning })
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				publish, releasePeers, releaseOwner := make(chan struct{}), make(chan struct{}), make(chan struct{})
				release := func(gate chan struct{}) {
					select {
					case <-gate:
					default:
						close(gate)
					}
				}
				t.Cleanup(func() {
					release(publish)
					release(releasePeers)
					release(releaseOwner)
					cancel()
					stopped := make(chan error, 1)
					go func() { stopped <- s.Stop(context.Background()) }()
					select {
					case err := <-stopped:
						if err != nil {
							t.Error(err)
						}
					case <-time.After(2 * time.Second):
						t.Error("scheduler cleanup did not stop within two seconds")
						return
					}
					deadline := time.Now().Add(2 * time.Second)
					for _, w := range s.workers {
						for w.active.Load() {
							if time.Now().After(deadline) {
								t.Error("scheduler worker remained active after Stop")
								return
							}
							runtime.Gosched()
						}
					}
				})
				type startup struct {
					worker    *worker
					published bool
				}
				type publication struct {
					owner *worker
					tasks []*Task
					err   error
				}
				type execution struct {
					slot    int
					payload uint64
					worker  *worker
				}
				ready := make(chan startup, workerCount)
				published := make(chan publication, 1)
				executed := make(chan execution, 2*childCount)
				counts := make([]atomic.Int32, childCount)
				priorities := []core.Priority{core.PriorityCritical, core.PriorityHigh, core.PriorityNormal, core.PriorityLow, core.PriorityBackground}
				// Prequeue exactly one blocking task per worker. The first callbacks
				// inspect publication even if Start has not yet returned.
				for initial := 0; initial < workerCount; initial++ {
					initial := initial
					if _, err := s.Submit(ctx, core.PriorityNormal, func(context.Context) error {
						w := s.currentWorker()
						complete := len(s.workers) == workerCount
						for id, candidate := range s.workers {
							complete = complete && candidate != nil && candidate.id == id && candidate.sched == s && candidate.localQueue != nil
						}
						ready <- startup{w, complete}
						if initial != 0 {
							select {
							case <-releasePeers:
								return nil
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						select {
						case <-publish:
						case <-ctx.Done():
							return ctx.Err()
						}
						batch := publication{owner: w}
						for slot := 0; slot < childCount; slot++ {
							slot, payload := slot, uint64(slot)*7919+17
							task, err := s.Submit(ctx, priorities[slot%len(priorities)], func(context.Context) error {
								counts[slot].Add(1)
								select {
								case executed <- execution{slot, payload, s.currentWorker()}:
									return nil
								case <-ctx.Done():
									return ctx.Err()
								}
							})
							if err != nil {
								batch.err = err
								break
							}
							batch.tasks = append(batch.tasks, task)
						}
						published <- batch
						select {
						case <-releaseOwner:
							return batch.err
						case <-ctx.Done():
							return ctx.Err()
						}
					}); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.Start(ctx); err != nil {
					t.Fatal(err)
				}
				workers := make(map[*worker]bool, workerCount)
				for i := 0; i < workerCount; i++ {
					select {
					case observation := <-ready:
						w := observation.worker
						if !observation.published || w == nil || w.sched != s || workers[w] {
							t.Fatal("initial callback observed incomplete publication or an invalid/reused current worker")
						}
						workers[w] = true
					case <-ctx.Done():
						t.Fatalf("only %d/%d real workers entered the startup barrier", len(workers), workerCount)
					}
				}
				release(publish)
				var batch publication
				select {
				case batch = <-published:
				case <-ctx.Done():
					t.Fatal("nested publication stalled")
				}
				if batch.err != nil || len(batch.tasks) != childCount || !workers[batch.owner] {
					t.Fatalf("nested admission: accepted=%d/%d error=%v", len(batch.tasks), childCount, batch.err)
				}
				batch.owner.localMu.Lock()
				queued := append([]*Task(nil), (*batch.owner.localQueue)...)
				batch.owner.localMu.Unlock()
				if len(queued) != childCount || s.shardedQ.Len() != 0 {
					t.Fatalf("nested tasks bypassed local publication: local=%d global=%d want=%d", len(queued), s.shardedQ.Len(), childCount)
				}
				pending, ids := make(map[*Task]bool, childCount), make(map[uint64]bool, childCount)
				for _, task := range batch.tasks {
					if task == nil || pending[task] || ids[task.ID] {
						t.Fatal("accepted task pointer or ID was nil/duplicated")
					}
					pending[task], ids[task.ID] = true, true
				}
				for _, task := range queued {
					if !pending[task] {
						t.Fatal("local publication substituted or duplicated an accepted task")
					}
					delete(pending, task)
				}
				if len(pending) != 0 {
					t.Fatal("local publication lost accepted tasks")
				}
				// The owner stays inside its callback. Every child must therefore
				// leave its local queue through a real peer's stealing path.
				release(releasePeers)
				seen := make([]bool, childCount)
				for i := 0; i < childCount; i++ {
					select {
					case observation := <-executed:
						id := observation.slot
						if id < 0 || id >= childCount || seen[id] || observation.payload != uint64(id)*7919+17 ||
							!workers[observation.worker] || observation.worker == batch.owner {
							t.Fatalf("invalid, duplicated, partially published or owner-executed child: %+v", observation)
						}
						seen[id] = true
					case <-ctx.Done():
						t.Fatalf("peer stealing completed only %d/%d children while their owner was blocked", i, childCount)
					}
				}
				await := func(stage string, complete func() bool) {
					t.Helper()
					for !complete() {
						select {
						case <-ctx.Done():
							t.Fatalf("%s stalled: %v", stage, s.Metrics())
						default:
							runtime.Gosched()
						}
					}
				}
				total := int64(workerCount + childCount)
				await("peer completion", func() bool { return s.tasksCompleted.Load() >= total-1 })
				if s.inflight.Load() != 1 || s.tasksCompleted.Load() != total-1 {
					t.Fatalf("blocked owner did not conserve executing/completed work: %v", s.Metrics())
				}
				release(releaseOwner)
				await("all worker completion", func() bool {
					var completed int64
					for _, w := range s.workers {
						completed += w.tasks.Load()
					}
					return completed >= total
				})
				for id := range counts {
					if got := counts[id].Load(); got != 1 {
						t.Errorf("child %d executed %d times; want exactly one", id, got)
					}
				}
				if s.tasksSubmitted.Load() != total || s.tasksStarted.Load() != total || s.tasksCompleted.Load() != total ||
					s.inflight.Load() != 0 || s.tasksFailed.Load() != 0 || len(s.maxQ) != cfg.MaxInflight || s.shardedQ.Len() != 0 {
					t.Errorf("accepted/executed/completed/capacity conservation failed: %v", s.Metrics())
				}
				for _, w := range s.workers {
					w.localMu.Lock()
					remaining := w.localQueue.Len()
					w.localMu.Unlock()
					if remaining != 0 {
						t.Errorf("worker %d retained %d tasks after conservation", w.id, remaining)
					}
				}
			})
		}
	}
}
