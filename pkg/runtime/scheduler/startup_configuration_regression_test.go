package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func startupConfigurationScheduler(t *testing.T) (*Scheduler, context.Context) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.WorkerCount = 1
	cfg.MaxInflight = 8
	s := New(cfg, func() core.RuntimePhase { return core.PhaseCreated })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		if err := s.Stop(context.Background()); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	return s, ctx
}

func TestConfigureBeforeStartAppliesOnlyWorkerAndDeadlineSettings(t *testing.T) {
	s, ctx := startupConfigurationScheduler(t)
	queue, permits, done, arena := s.shardedQ, s.maxQ, s.allDone, s.arena
	if err := s.ConfigureBeforeStart(3, 37*time.Second); err != nil {
		t.Fatal(err)
	}
	if s.shardedQ != queue || s.maxQ != permits || s.allDone != done || s.arena != arena {
		t.Fatal("configuration replaced scheduler-owned resources")
	}
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(s.workers); got != 3 {
		t.Fatalf("started workers = %d, want 3", got)
	}
	before := time.Now()
	task, err := s.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil })
	after := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	if task.Deadline.Before(before.Add(37*time.Second)) || task.Deadline.After(after.Add(37*time.Second)) {
		t.Fatalf("configured task deadline offset = %v, want 37s", task.Deadline.Sub(before))
	}
}

func TestConfigureBeforeStartPreservesNonpositiveDefaults(t *testing.T) {
	for _, value := range []int{0, -1} {
		s, ctx := startupConfigurationScheduler(t)
		if err := s.ConfigureBeforeStart(value, time.Duration(value)); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if got := len(s.workers); got != defaultWorkerCount() {
			t.Fatalf("default workers = %d, want %d", got, defaultWorkerCount())
		}
		before := time.Now()
		task, err := s.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil })
		after := time.Now()
		if err != nil {
			t.Fatal(err)
		}
		want := DefaultConfig().TaskTimeout
		if task.Deadline.Before(before.Add(want)) || task.Deadline.After(after.Add(want)) {
			t.Fatalf("default task deadline offset = %v, want %v", task.Deadline.Sub(before), want)
		}
	}
}

func TestConfigureBeforeStartRejectsUsedScheduler(t *testing.T) {
	for _, state := range []string{"started", "submitted", "drained", "stopped"} {
		t.Run(state, func(t *testing.T) {
			s, ctx := startupConfigurationScheduler(t)
			var err error
			switch state {
			case "started":
				err = s.Start(ctx)
			case "submitted":
				_, err = s.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil })
			case "drained":
				err = s.Drain(ctx)
			case "stopped":
				err = s.Stop(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			beforeWorkers, beforeTimeout := s.cfg.WorkerCount, s.cfg.TaskTimeout
			if err := s.ConfigureBeforeStart(3, 37*time.Second); err == nil {
				t.Fatal("configuration succeeded after scheduler use")
			}
			if s.cfg.WorkerCount != beforeWorkers || s.cfg.TaskTimeout != beforeTimeout {
				t.Fatal("rejected configuration changed scheduler settings")
			}
		})
	}
}

func TestConfigureBeforeStartConcurrentStartAndSubmit(t *testing.T) {
	for attempt := 0; attempt < 16; attempt++ {
		s, ctx := startupConfigurationScheduler(t)
		gate := make(chan struct{})
		var wg sync.WaitGroup
		var configureErr, startErr, submitErr error
		var task *Task
		var before, after time.Time
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-gate
			configureErr = s.ConfigureBeforeStart(3, 37*time.Second)
		}()
		go func() {
			defer wg.Done()
			<-gate
			startErr = s.Start(ctx)
		}()
		go func() {
			defer wg.Done()
			<-gate
			before = time.Now()
			task, submitErr = s.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil })
			after = time.Now()
		}()
		close(gate)
		wg.Wait()
		if startErr != nil || submitErr != nil {
			t.Fatalf("attempt %d: start=%v submit=%v", attempt, startErr, submitErr)
		}
		workers, timeout := 1, DefaultConfig().TaskTimeout
		if configureErr == nil {
			workers, timeout = 3, 37*time.Second
		}
		if got := len(s.workers); got != workers {
			t.Fatalf("attempt %d: workers=%d, want %d (configure=%v)", attempt, got, workers, configureErr)
		}
		if task.Deadline.Before(before.Add(timeout)) || task.Deadline.After(after.Add(timeout)) {
			t.Fatalf("attempt %d: deadline offset=%v, want %v (configure=%v)", attempt, task.Deadline.Sub(before), timeout, configureErr)
		}
	}
}
