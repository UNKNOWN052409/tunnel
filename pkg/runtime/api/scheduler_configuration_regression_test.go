package api

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Red baseline: copy this test alone onto unchanged final11 sources.
// api/runtime.go: a6ece6ad5605352b8734e42d3106846fa5ee6daeb6eb8ca89fcde31a4202e3ef
// scheduler/scheduler.go: d45cebdbc3d38b7e788b516ac9e8ad92c8db8c4549209ab1faac7fe69d747b5a
// The flat-file deadline case expects 37s; the old scheduler assigns 5m.
func schedulerConfigurationRuntime(t *testing.T, text string) (*FabricRuntime, string) {
	t.Helper()
	for _, key := range []string{"FABRIC_RUNTIME_SCHEDULER_WORKERS", "FABRIC_RUNTIME_TASK_DEADLINE"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "fabric.toml")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	rt, err := NewRuntimeBuilder(t.Name()).WithConfig(path).
		WithOrchestration(true).WithDigitalTwin(true).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	if got := rt.Config().Version(); got != 0 {
		t.Fatalf("Build loaded configuration: version = %d", got)
	}
	return rt, path
}

func TestRuntimeSchedulerDeadlineUsesLoadedConfig(t *testing.T) {
	const flat = "runtime.scheduler.workers = 6\nruntime.task.deadline = \"37s\"\n"
	for _, name := range []string{"flat", "sectioned", "changed_before_init", "environment"} {
		t.Run(name, func(t *testing.T) {
			text := flat
			if name == "sectioned" {
				text = "[runtime]\nscheduler.workers = 6\ntask.deadline = \"37s\"\n"
			}
			if name == "changed_before_init" || name == "environment" {
				text = "runtime.scheduler.workers = 1\nruntime.task.deadline = \"11s\"\n"
			}
			rt, path := schedulerConfigurationRuntime(t, text)
			captured := rt.Scheduler()
			if name == "changed_before_init" {
				if err := os.WriteFile(path, []byte(flat), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if name == "environment" {
				t.Setenv("FABRIC_RUNTIME_SCHEDULER_WORKERS", "6")
				t.Setenv("FABRIC_RUNTIME_TASK_DEADLINE", "37s")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := rt.Init(ctx); err != nil {
				t.Fatal(err)
			}
			if rt.Scheduler() != captured {
				t.Fatal("Init replaced the scheduler captured during Build")
			}
			if got := rt.Config().Version(); got != 1 {
				t.Fatalf("Init configuration loads = %d, want 1", got)
			}
			before := time.Now()
			task, err := captured.Submit(ctx, core.PriorityNormal, func(context.Context) error { return nil })
			after := time.Now()
			if err != nil {
				t.Fatal(err)
			}
			if task.Deadline.Before(before.Add(37*time.Second)) || task.Deadline.After(after.Add(37*time.Second)) {
				t.Fatalf("task deadline offset = %v, want loaded 37s (old source assigns 5m)", task.Deadline.Sub(before))
			}
		})
	}
}

func TestRuntimeSchedulerWorkersUseLoadedConfig(t *testing.T) {
	rt, _ := schedulerConfigurationRuntime(t, "runtime.scheduler.workers = 6\nruntime.task.deadline = \"37s\"\n")
	captured := rt.Scheduler()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if rt.Scheduler() != captured {
		t.Fatal("Init replaced the scheduler captured during Build")
	}
	started := make(chan struct{}, 6)
	release := make(chan struct{})
	// Cleanup releases every task before the helper shuts down the runtime.
	t.Cleanup(func() { close(release) })
	for i := 0; i < cap(started); i++ {
		if _, err := captured.Submit(ctx, core.PriorityNormal, func(workerCtx context.Context) error {
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-workerCtx.Done():
				return workerCtx.Err()
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < cap(started); i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatalf("only %d of 6 workers reached the held-task barrier: %v", i, ctx.Err())
		}
	}
}
