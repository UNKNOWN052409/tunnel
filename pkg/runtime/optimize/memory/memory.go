// Package memory implements the Memory & Buffer Optimizer for PROE.
// Provides MemoryPool, BufferPoolManager, and ObjectReusePool.
package memory

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// PoolBucketStats contains statistics for a single size bucket.
type PoolBucketStats struct {
	Size        int
	Capacity    int
	AllocCount  int64
	FreeCount   int64
	HitCount    int64
	MissCount   int64
	Utilization float64
}

// PoolStats contains statistics for the entire memory pool.
type PoolStats struct {
	Buckets     []PoolBucketStats
	TotalAllocs int64
	TotalFrees  int64
	TotalHits   int64
	TotalMisses int64
}

// MemoryPool is a generic typed pool with slab-class-inspired size buckets.
// Each bucket pre-allocates elements and tracks usage statistics.
type MemoryPool struct {
	name    string
	buckets []*poolBucket
	minSize int
	maxSize int
	mu      sync.RWMutex
}

// poolBucket manages elements of a specific size class.
type poolBucket struct {
	size     int
	capacity int
	freeList []unsafe.Pointer
	mu       sync.Mutex
	allocCnt atomic.Int64
	freeCnt  atomic.Int64
	hitCnt   atomic.Int64
	missCnt  atomic.Int64
}

// NewMemoryPool creates a memory pool with the given size classes.
// sizes defines the byte sizes for each bucket (must be sorted ascending).
// capacity is the per-bucket pre-allocation count.
func NewMemoryPool(name string, sizes []int, capacity int) *MemoryPool {
	mp := &MemoryPool{
		name:    name,
		buckets: make([]*poolBucket, len(sizes)),
		minSize: sizes[0],
		maxSize: sizes[len(sizes)-1],
	}
	for i, s := range sizes {
		mp.buckets[i] = &poolBucket{
			size:     s,
			capacity: capacity,
			freeList: make([]unsafe.Pointer, 0, capacity),
		}
	}
	return mp
}

// PreWarm pre-allocates n elements in each bucket.
func (mp *MemoryPool) PreWarm(n int) {
	for _, b := range mp.buckets {
		b.mu.Lock()
		for i := 0; i < n; i++ {
			ptr := unsafe.Pointer(&make([]byte, b.size)[0])
			b.freeList = append(b.freeList, ptr)
		}
		b.mu.Unlock()
	}
}

// Acquire gets a pointer to memory of at least size bytes from the pool.
// Returns nil if size exceeds the max bucket size.
func (mp *MemoryPool) Acquire(size int) unsafe.Pointer {
	b := mp.findBucket(size)
	if b == nil {
		return nil
	}

	b.mu.Lock()
	if len(b.freeList) > 0 {
		ptr := b.freeList[len(b.freeList)-1]
		b.freeList = b.freeList[:len(b.freeList)-1]
		b.hitCnt.Add(1)
		b.mu.Unlock()
		return ptr
	}
	b.mu.Unlock()

	b.missCnt.Add(1)
	b.allocCnt.Add(1)
	return unsafe.Pointer(&make([]byte, b.size)[0])
}

// Release returns a pointer to the pool. If the bucket is at capacity, the
// pointer is discarded (freed to GC).
func (mp *MemoryPool) Release(ptr unsafe.Pointer, size int) {
	b := mp.findBucket(size)
	if b == nil {
		return
	}

	b.mu.Lock()
	if len(b.freeList) < b.capacity {
		b.freeList = append(b.freeList, ptr)
		b.freeCnt.Add(1)
	} else {
		b.allocCnt.Add(-1) // was never pooled, adjust
	}
	b.mu.Unlock()
}

// Drain releases all pooled memory back to the GC.
func (mp *MemoryPool) Drain() {
	for _, b := range mp.buckets {
		b.mu.Lock()
		b.freeList = make([]unsafe.Pointer, 0, b.capacity)
		b.mu.Unlock()
	}
}

// Stats returns a snapshot of pool statistics.
func (mp *MemoryPool) Stats() PoolStats {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	stats := PoolStats{}
	for _, b := range mp.buckets {
		b.mu.Lock()
		hit := b.hitCnt.Load()
		miss := b.missCnt.Load()
		util := float64(len(b.freeList)) / float64(b.capacity)
		if util > 1 {
			util = 1
		}
		stats.Buckets = append(stats.Buckets, PoolBucketStats{
			Size:        b.size,
			Capacity:    b.capacity,
			AllocCount:  b.allocCnt.Load(),
			FreeCount:   b.freeCnt.Load(),
			HitCount:    hit,
			MissCount:   miss,
			Utilization: util,
		})
		stats.TotalAllocs += b.allocCnt.Load()
		stats.TotalFrees += b.freeCnt.Load()
		stats.TotalHits += hit
		stats.TotalMisses += miss
		b.mu.Unlock()
	}
	return stats
}

// Name returns the pool name.
func (mp *MemoryPool) Name() string { return mp.name }

func (mp *MemoryPool) findBucket(size int) *poolBucket {
	if size <= 0 {
		return nil
	}
	for _, b := range mp.buckets {
		if b.size >= size {
			return b
		}
	}
	return nil
}

// BufferPoolManager manages multiple BufferPool instances with adaptive sizing.
type BufferPoolManager struct {
	mu            sync.RWMutex
	pools         map[string]*bufferPoolEntry
	minBucketSize int
	maxBucketSize int
}

type bufferPoolEntry struct {
	minSize     int
	maxSize     int
	currentSize int
	pool        interface{} // reference to memory.BufferPool-like pool
}

// NewBufferPoolManager creates a new buffer pool manager.
func NewBufferPoolManager(minBucket, maxBucket int) *BufferPoolManager {
	return &BufferPoolManager{
		pools:         make(map[string]*bufferPoolEntry),
		minBucketSize: minBucket,
		maxBucketSize: maxBucket,
	}
}

// RegisterPool adds a buffer pool for adaptive management.
func (bpm *BufferPoolManager) RegisterPool(name string, pool interface{}) {
	bpm.mu.Lock()
	defer bpm.mu.Unlock()
	bpm.pools[name] = &bufferPoolEntry{
		minSize:     bpm.minBucketSize,
		maxSize:     bpm.maxBucketSize,
		currentSize: bpm.minBucketSize,
		pool:        pool,
	}
}

// ObjectReusePool provides zero-GC reuse of common objects.
// It is a sync.Pool-like pool backed by a MemoryPool for actual allocation.
type ObjectReusePool struct {
	name    string
	pool    sync.Pool
	resetFn func(interface{}) interface{}
}

// NewObjectReusePool creates a new object reuse pool.
// newFn creates a new object, resetFn resets an object to zero-value.
func NewObjectReusePool(name string, newFn func() interface{}, resetFn func(interface{}) interface{}) *ObjectReusePool {
	if resetFn == nil {
		resetFn = func(v interface{}) interface{} { return v }
	}
	return &ObjectReusePool{
		name:    name,
		pool:    sync.Pool{New: newFn},
		resetFn: resetFn,
	}
}

// Get acquires an object from the pool (or allocates new).
func (orp *ObjectReusePool) Get() interface{} {
	return orp.pool.Get()
}

// Put returns an object to the pool after resetting.
func (orp *ObjectReusePool) Put(obj interface{}) {
	orp.pool.Put(orp.resetFn(obj))
}

// Optimizer is the memory optimizer implementing optimize.Optimizer.
type Optimizer struct {
	memoryPool   *MemoryPool
	bufferMgr    *BufferPoolManager
	reusePools   []*ObjectReusePool
	hitThreshold float64 // if hit rate below this, suggest pre-warming
}

// NewOptimizer creates a new memory optimizer.
func NewOptimizer(mp *MemoryPool, bpm *BufferPoolManager, reusePools []*ObjectReusePool, hitThreshold float64) *Optimizer {
	return &Optimizer{
		memoryPool:   mp,
		bufferMgr:    bpm,
		reusePools:   reusePools,
		hitThreshold: hitThreshold,
	}
}

// Name returns "memory_optimizer".
func (o *Optimizer) Name() string { return "memory_optimizer" }

// Measure collects memory optimization metrics.
func (o *Optimizer) Measure(ctx context.Context) []optimize.MetricSample {
	stats := o.memoryPool.Stats()
	samples := make([]optimize.MetricSample, 0, 6)

	samples = append(samples, optimize.MetricSample{
		Name:      "memory.pool_hit_rate",
		Value:     poolHitRate(stats),
		Timestamp: time.Now(),
	})
	samples = append(samples, optimize.MetricSample{
		Name:      "memory.pool_miss_rate",
		Value:     poolMissRate(stats),
		Timestamp: time.Now(),
	})
	samples = append(samples, optimize.MetricSample{
		Name:      "memory.pool_utilization",
		Value:     poolUtilization(stats),
		Timestamp: time.Now(),
	})
	samples = append(samples, optimize.MetricSample{
		Name:      "memory.total_allocs",
		Value:     float64(stats.TotalAllocs),
		Timestamp: time.Now(),
	})

	return samples
}

// Optimize makes decisions based on metrics.
func (o *Optimizer) Optimize(ctx context.Context, metrics []optimize.MetricSample) *optimize.Optimization {
	var hitRate float64
	for _, m := range metrics {
		if m.Name == "memory.pool_hit_rate" {
			hitRate = m.Value
			break
		}
	}
	if hitRate < o.hitThreshold {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "pre_warm",
			Key:        "memory_pool",
			NewValue:   "increase_prewarm",
			Reason:     "hit rate below threshold",
			MetricName: "memory.pool_hit_rate",
		}
	}
	return nil
}

// Reset clears all pool state.
func (o *Optimizer) Reset() error {
	o.memoryPool.Drain()
	return nil
}

func poolHitRate(s PoolStats) float64 {
	total := s.TotalHits + s.TotalMisses
	if total == 0 {
		return 1.0
	}
	return float64(s.TotalHits) / float64(total)
}

func poolMissRate(s PoolStats) float64 {
	total := s.TotalHits + s.TotalMisses
	if total == 0 {
		return 0
	}
	return float64(s.TotalMisses) / float64(total)
}

func poolUtilization(s PoolStats) float64 {
	if len(s.Buckets) == 0 {
		return 0
	}
	var total float64
	for _, b := range s.Buckets {
		total += b.Utilization
	}
	return total / float64(len(s.Buckets))
}
