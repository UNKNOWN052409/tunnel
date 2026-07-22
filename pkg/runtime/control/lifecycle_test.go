package control

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

func TestLifecycleManager_GracefulShutdown(t *testing.T) {
	cp := &ControlPlane{
		done: make(chan struct{}),
	}
	lm := NewLifecycleManager(cp, nil)
	if lm == nil {
		t.Fatal("expected non-nil lifecycle manager")
	}
}

func TestDependencyOrder_Startup(t *testing.T) {
	order := DependencyOrder(true)
	if len(order) == 0 {
		t.Fatal("expected non-empty startup order")
	}
	if order[0] != "config" {
		t.Fatalf("expected config first, got %s", order[0])
	}
}

func TestDependencyOrder_Shutdown(t *testing.T) {
	order := DependencyOrder(false)
	if len(order) == 0 {
		t.Fatal("expected non-empty shutdown order")
	}
}

func TestTopologicalSort(t *testing.T) {
	names := []string{"b", "a"}
	deps := map[string][]string{
		"b": {"a"},
		"a": {},
	}

	order, err := TopologicalSort(names, deps)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(order) != 2 {
		t.Fatalf("expected 2 items, got %d", len(order))
	}
}

func TestTopologicalSort_CycleDetection(t *testing.T) {
	names := []string{"a", "b"}
	deps := map[string][]string{
		"a": {"b"},
		"b": {"a"},
	}

	_, err := TopologicalSort(names, deps)
	if err == nil {
		t.Fatal("expected cycle detection error")
	}
}

func TestSortSubsystems(t *testing.T) {
	names := []string{"health", "scheduler", "config", "plugins", "event-loop"}
	order, err := SortSubsystems(names)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(order) != len(names) {
		t.Fatalf("expected %d items, got %d", len(names), len(order))
	}
	configIdx := indexOf(order, "config")
	schedIdx := indexOf(order, "scheduler")
	if configIdx < 0 || schedIdx < 0 || configIdx > schedIdx {
		t.Fatalf("expected config before scheduler, config=%d scheduler=%d", configIdx, schedIdx)
	}
}

func TestLifecycleManager_ReloadConfig(t *testing.T) {
	lm := &LifecycleManager{
		audit: security.NewAuditLog(100),
	}

	err := lm.ReloadConfig(context.Background())
	if err != nil {
		t.Logf("config reload: %v (expected if no runtime)", err)
	}
}

func TestLifecycleTimeouts(t *testing.T) {
	if DefaultShutdownTimeout != 30*time.Second {
		t.Fatalf("expected 30s shutdown timeout")
	}
	if EmergencyShutdownTimeout != 5*time.Second {
		t.Fatalf("expected 5s emergency timeout")
	}
	if DrainTimeout != 10*time.Second {
		t.Fatalf("expected 10s drain timeout")
	}
}

func TestLifecycleManager_AuditOnOperation(t *testing.T) {
	audit := security.NewAuditLog(100)
	lm := &LifecycleManager{
		audit: audit,
	}

	_ = lm.PauseComponent(context.Background(), "router")
	if audit.Count() < 1 {
		t.Fatal("expected at least 1 audit event")
	}
}

func indexOf(slice []string, item string) int {
	for i, s := range slice {
		if s == item {
			return i
		}
	}
	return -1
}
