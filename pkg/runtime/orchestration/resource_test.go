package orchestration

import (
	"testing"
)

func TestResourceTrackerMemory(t *testing.T) {
	rt := NewResourceTracker("exec-1")
	if !rt.AcquireMemory(1024, 4096) {
		t.Error("expected memory acquire to succeed")
	}
	if rt.AcquireMemory(5000, 4096) {
		t.Error("expected memory acquire to fail (exceeds limit)")
	}
	rt.ReleaseMemory(1024)
	// Should succeed again
	if !rt.AcquireMemory(1024, 4096) {
		t.Error("expected memory acquire to succeed after release")
	}
}

func TestResourceTrackerConcurrency(t *testing.T) {
	rt := NewResourceTracker("exec-2")
	if !rt.AcquireConcurrency(5) {
		t.Error("expected concurrency acquire to succeed")
	}
	rt.ReleaseConcurrency()
	if !rt.AcquireConcurrency(5) {
		t.Error("expected concurrency acquire to succeed after release")
	}
}

func TestResourceCoordinatorTrackerLifecycle(t *testing.T) {
	rc := NewResourceCoordinator(DefaultResourceLimits())
	rt := rc.CreateTracker("exec-3")
	if rt == nil {
		t.Fatal("expected non-nil tracker")
	}

	got, ok := rc.GetTracker("exec-3")
	if !ok {
		t.Error("expected tracker to be found")
	}
	if got == nil {
		t.Fatal("expected non-nil tracker from Get")
	}

	rc.DeleteTracker("exec-3")
	_, ok = rc.GetTracker("exec-3")
	if ok {
		t.Error("expected tracker to be deleted")
	}
}

func TestResourceCoordinatorGlobalMemory(t *testing.T) {
	rc := NewResourceCoordinator(ResourceLimits{MaxMemory: 1024})

	if !rc.AcquireGlobalMemory(500) {
		t.Error("expected global memory acquire to succeed")
	}
	if !rc.AcquireGlobalMemory(524) {
		t.Error("expected global memory acquire to succeed")
	}
	if rc.AcquireGlobalMemory(1) {
		t.Error("expected global memory acquire to fail (exceeds limit)")
	}

	rc.ReleaseGlobalMemory(500)
	if !rc.AcquireGlobalMemory(1) {
		t.Error("expected global memory acquire to succeed after release")
	}
}

func TestResourceBudget(t *testing.T) {
	budget := NewResourceBudget(ResourceLimits{
		MaxMemory:      1024,
		MaxConnections: 10,
		MaxWorkers:     5,
		MaxRoutes:      10,
		MaxBuffers:     10,
		MaxQueues:      10,
	})

	if !budget.Allocate(512, 3, 2, 1, 0, 0) {
		t.Error("expected allocation to succeed")
	}
	if budget.Allocate(600, 0, 0, 0, 0, 0) {
		t.Error("expected allocation to fail (memory exceeded)")
	}
	if budget.Allocate(0, 8, 0, 0, 0, 0) {
		t.Error("expected allocation to fail (connections exceeded)")
	}

	remaining := budget.Remaining()
	if remaining.Memory != 512 {
		t.Errorf("expected 512 remaining memory, got %d", remaining.Memory)
	}

	budget.Release(512, 3, 2, 1, 0, 0)
	remaining2 := budget.Remaining()
	if remaining2.Memory != 1024 {
		t.Errorf("expected 1024 remaining memory, got %d", remaining2.Memory)
	}
}

func TestResourceCoordinatorGlobalConcurrency(t *testing.T) {
	rc := NewResourceCoordinator(ResourceLimits{MaxConcurrency: 3})

	if !rc.AcquireGlobalConcurrency() {
		t.Error("expected concurrency acquire to succeed")
	}
	if !rc.AcquireGlobalConcurrency() {
		t.Error("expected concurrency acquire to succeed")
	}
	if !rc.AcquireGlobalConcurrency() {
		t.Error("expected concurrency acquire to succeed")
	}
	if rc.AcquireGlobalConcurrency() {
		t.Error("expected concurrency acquire to fail (limit reached)")
	}

	rc.ReleaseGlobalConcurrency()
	if !rc.AcquireGlobalConcurrency() {
		t.Error("expected concurrency acquire to succeed after release")
	}
}
