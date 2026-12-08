package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestInitializeRuntimeLeavesSchedulerAlive(t *testing.T) {
	rt, err := api.NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	if err := initializeRuntime(context.Background(), rt); err != nil {
		t.Fatal(err)
	}
	// initializeRuntime has returned and canceled its ten-second startup context.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	completed := make(chan error, 1)
	_, err = rt.Scheduler().Submit(ctx, core.PriorityNormal, func(workerCtx context.Context) error {
		result := workerCtx.Err()
		if _, ok := workerCtx.Deadline(); ok && result == nil {
			result = errors.New("daemon worker retained the startup deadline")
		}
		completed <- result
		return result
	})
	if err != nil {
		t.Fatalf("submit after daemon initialization: %v", err)
	}
	select {
	case err := <-completed:
		if err != nil {
			t.Fatalf("daemon worker stopped with startup context: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("daemon worker did not run after startup: %v", ctx.Err())
	}
}

func TestInitializeRuntimeHonorsCanceledStartup(t *testing.T) {
	rt, err := api.NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := rt.Shutdown(cleanupCtx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := initializeRuntime(ctx, rt); !errors.Is(err, context.Canceled) {
		t.Fatalf("initializeRuntime = %v, want context.Canceled", err)
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cleanupCancel()
	if err := rt.Shutdown(cleanupCtx); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Scheduler().Submit(cleanupCtx, core.PriorityNormal, func(context.Context) error { return nil }); err == nil {
		t.Fatal("canceled daemon startup left scheduler work enabled")
	}
}
