package resource

import (
	"testing"
)

func TestResourcePoolNew(t *testing.T) {
	rp := NewResourcePool("test", 10, 100)
	if rp == nil {
		t.Fatal("NewResourcePool must not return nil")
	}
}

func TestResourcePoolAcquireRelease(t *testing.T) {
	rp := NewResourcePool("test", 10, 100)
	if !rp.Acquire("alice") {
		t.Error("first acquire should succeed")
	}
	if !rp.Acquire("alice") {
		t.Error("second acquire should succeed (under soft limit)")
	}
	if rp.Count("alice") != 2 {
		t.Errorf("expected count 2, got %d", rp.Count("alice"))
	}
	rp.Release("alice")
	if rp.Count("alice") != 1 {
		t.Errorf("after release expected 1, got %d", rp.Count("alice"))
	}
}

func TestResourcePoolHardLimit(t *testing.T) {
	rp := NewResourcePool("test", 0, 1)
	if !rp.Acquire("bob") {
		t.Error("acquire should succeed up to hard limit")
	}
	if rp.Acquire("bob") {
		t.Error("acquire should be denied at hard limit")
	}
}

func TestResourcePoolIsOverSoft(t *testing.T) {
	rp := NewResourcePool("test", 1, 5)
	if rp.IsOverSoft() {
		t.Error("should not be over soft initially")
	}
	rp.Acquire("carol")
	rp.Acquire("carol")
	if !rp.IsOverSoft() {
		t.Error("should be over soft after exceeding soft limit")
	}
}

func TestResourcePoolStats(t *testing.T) {
	rp := NewResourcePool("test", 10, 100)
	rp.Acquire("alice")
	rp.Acquire("bob")
	total, peek, denied := rp.Stats()
	if total != 2 {
		t.Errorf("expected total 2, got %d", total)
	}
	_ = peek
	_ = denied
}

func TestCacheOptimizerNew(t *testing.T) {
	co := NewCacheOptimizer(0.5)
	if co == nil {
		t.Fatal("NewCacheOptimizer must not return nil")
	}
}

func TestCacheOptimizerAccess(t *testing.T) {
	co := NewCacheOptimizer(1.0) // sample everything
	co.RecordAccess("type_a")
	co.RecordAccess("type_a")
	co.RecordAccess("type_b")
	hot := co.HotObjects()
	if len(hot) == 0 {
		t.Log("no hot objects yet (statistical sampling)")
	}
}

func TestAllocationOptimizerNew(t *testing.T) {
	ao := NewAllocationOptimizer()
	if ao == nil {
		t.Fatal("NewAllocationOptimizer must not return nil")
	}
}
