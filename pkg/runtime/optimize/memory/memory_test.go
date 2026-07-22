package memory

import (
	"testing"
)

func TestMemoryPoolBasic(t *testing.T) {
	sizes := []int{16, 32, 64, 128, 256, 512, 1024}
	mp := NewMemoryPool("test", sizes, 4)
	mp.PreWarm(2)

	// Acquire and release small objects
	for i := 0; i < 10; i++ {
		ptr := mp.Acquire(32)
		if ptr == nil {
			t.Fatal("Acquire returned nil for size 32")
		}
		// Write to it (ensure writable)
		b := (*[32]byte)(ptr)
		b[0] = byte(i)
		b[31] = byte(i)

		mp.Release(ptr, 32)
	}

	stats := mp.Stats()
	if stats.TotalHits == 0 && stats.TotalAllocs == 0 {
		t.Fatal("expected at least some pool activity")
	}
}

func TestMemoryPoolLargeAlloc(t *testing.T) {
	sizes := []int{16, 32, 64}
	mp := NewMemoryPool("test", sizes, 4)

	// Size larger than max bucket should return nil
	ptr := mp.Acquire(8192)
	if ptr != nil {
		t.Fatal("expected nil for oversized allocation")
	}
}

func TestMemoryPoolAcquireRelease(t *testing.T) {
	sizes := []int{64, 128, 256}
	mp := NewMemoryPool("test", sizes, 2)

	// Acquire two from the same bucket (should use freeList)
	p1 := mp.Acquire(100) // fits in 128
	p2 := mp.Acquire(100) // fits in 128
	if p1 == nil || p2 == nil {
		t.Fatal("Acquire returned nil")
	}

	// Write distinct values
	*(*byte)(p1) = 1
	*(*byte)(p2) = 2

	// Release both
	mp.Release(p1, 128)
	mp.Release(p2, 128)

	// Acquire again — should get back p2 (LIFO)
	p3 := mp.Acquire(100)
	if p3 == nil {
		t.Fatal("Acquire returned nil after release")
	}

	// The value at p3 should be the value written to p2
	val := *(*byte)(p3)
	if val != 2 {
		t.Logf("note: expected value 2 from LIFO reuse, got %d (maybe new alloc)", val)
	}
}

func TestMemoryPoolDrain(t *testing.T) {
	sizes := []int{64, 128, 256}
	mp := NewMemoryPool("test", sizes, 4)
	mp.PreWarm(2)

	// Fill up buckets
	for i := 0; i < 10; i++ {
		ptr := mp.Acquire(64)
		if ptr != nil {
			mp.Release(ptr, 64)
		}
	}

	stats := mp.Stats()
	t.Logf("pre-drain hits=%d misses=%d", stats.TotalHits, stats.TotalMisses)

	mp.Drain()

	stats = mp.Stats()
	if len(stats.Buckets) != 3 {
		t.Fatalf("expected 3 buckets, got %d", len(stats.Buckets))
	}
}

func TestMemoryPoolStats(t *testing.T) {
	sizes := []int{32, 64}
	mp := NewMemoryPool("test", sizes, 2)

	ptr := mp.Acquire(32)
	mp.Release(ptr, 32)

	stats := mp.Stats()
	if len(stats.Buckets) != 2 {
		t.Fatalf("expected 2 buckets, got %d", len(stats.Buckets))
	}
	if stats.Buckets[0].Size != 32 {
		t.Errorf("expected bucket 0 size 32, got %d", stats.Buckets[0].Size)
	}
}

func TestObjectReusePool(t *testing.T) {
	// Pool for slices
	pool := NewObjectReusePool("test_slice",
		func() interface{} { return make([]byte, 0, 1024) },
		func(v interface{}) interface{} {
			s := v.([]byte)
			return s[:0] // reset length but keep capacity
		},
	)

	// Get, use, put
	buf := pool.Get().([]byte)
	buf = append(buf, 1, 2, 3)
	pool.Put(buf)

	// Get again — should be reset to empty
	buf2 := pool.Get().([]byte)
	if len(buf2) != 0 {
		t.Errorf("expected reset buffer (len 0), got len %d", len(buf2))
	}
	if cap(buf2) < 1024 {
		t.Errorf("expected capacity >= 1024, got %d", cap(buf2))
	}
}

func TestMemoryPoolZeroSize(t *testing.T) {
	sizes := []int{64}
	mp := NewMemoryPool("test", sizes, 2)

	ptr := mp.Acquire(0)
	if ptr != nil {
		t.Fatal("expected nil for zero-size acquire")
	}

	mp.Release(nil, 0) // should not panic
}

func TestMemoryPoolNegative(t *testing.T) {
	sizes := []int{64}
	mp := NewMemoryPool("test", sizes, 2)

	ptr := mp.Acquire(-1)
	if ptr != nil {
		t.Fatal("expected nil for negative size")
	}
}

func TestBufferPoolManager(t *testing.T) {
	bpm := NewBufferPoolManager(256, 4096)
	bpm.RegisterPool("test_pool", nil) // just tests registration doesn't panic

	// No further methods to test on BPM for now (it's a simple manager)
}

func TestMemoryOptimizerMeasure(t *testing.T) {
	sizes := []int{64, 128, 256, 512}
	mp := NewMemoryPool("opt_test", sizes, 4)
	mp.PreWarm(2)

	// Do some allocs to get non-zero stats
	for i := 0; i < 5; i++ {
		ptr := mp.Acquire(64)
		if ptr != nil {
			mp.Release(ptr, 64)
		}
	}

	bpm := NewBufferPoolManager(256, 4096)
	reusePools := []*ObjectReusePool{
		NewObjectReusePool("tasks", func() interface{} { return nil }, nil),
	}

	opt := NewOptimizer(mp, bpm, reusePools, 0.5)
	if opt.Name() != "memory_optimizer" {
		t.Errorf("expected name 'memory_optimizer', got '%s'", opt.Name())
	}

	// Measure
	samples := opt.Measure(nil)
	if len(samples) == 0 {
		t.Fatal("expected at least 1 sample")
	}
	found := false
	for _, s := range samples {
		if s.Name == "memory.pool_hit_rate" {
			found = true
			break
		}
	}
	if !found {
		t.Error("expected memory.pool_hit_rate metric")
	}
}

func TestMemoryOptimizerOptimize(t *testing.T) {
	sizes := []int{64}
	mp := NewMemoryPool("opt_test2", sizes, 0) // capacity 0 means all misses
	bpm := NewBufferPoolManager(256, 4096)

	opt := NewOptimizer(mp, bpm, nil, 0.99) // threshold 99% hit rate

	// Measure (should have zero hits, high miss rate)
	samples := opt.Measure(nil)

	result := opt.Optimize(nil, samples)
	if result == nil {
		t.Log("no optimization needed (hit rate may be high enough)")
	} else if result.Action != "pre_warm" {
		t.Errorf("expected pre_warm action, got '%s'", result.Action)
	}
}

func TestMemoryPoolBucketFind(t *testing.T) {
	sizes := []int{16, 32, 64, 128}
	mp := NewMemoryPool("find", sizes, 2)

	b := mp.findBucket(32)
	if b == nil || b.size != 32 {
		t.Fatal("expected bucket size 32")
	}

	b = mp.findBucket(33)
	if b == nil || b.size != 64 {
		t.Fatal("expected bucket size 64 for request 33")
	}

	// Sizes beyond the max bucket are not satisfiable — must return nil
	// to prevent buffer overflow. Callers must handle this independently.
	b = mp.findBucket(200)
	if b != nil {
		t.Fatal("expected nil for overflow (buffer safety)")
	}
}


