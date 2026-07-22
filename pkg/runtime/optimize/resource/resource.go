// Package resource implements the Resource, Cache, Allocation & Buffer Optimizers for PROE.
// Grouped because they share pool/lifecycle patterns.
package resource

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// ResourcePool manages lifecycle of bounded resources.
type ResourcePool struct {
	name     string
	maxSoft  int // warning threshold
	maxHard  int // blocking threshold
	mu       sync.Mutex
	active   map[string]int
	total    atomic.Int64
	peek     atomic.Int64
	denied   atomic.Int64
}

// NewResourcePool creates a new resource pool.
func NewResourcePool(name string, maxSoft, maxHard int) *ResourcePool {
	return &ResourcePool{
		name:    name,
		maxSoft: maxSoft,
		maxHard: maxHard,
		active:  make(map[string]int),
	}
}

// Acquire attempts to acquire a resource. Returns false if at hard limit.
func (rp *ResourcePool) Acquire(owner string) bool {
	rp.mu.Lock()
	defer rp.mu.Unlock()

	count := rp.active[owner]
	if count >= rp.maxHard {
		rp.denied.Add(1)
		return false
	}

	rp.active[owner] = count + 1
	rp.total.Add(1)

	total := rp.total.Load()
	for {
		peek := rp.peek.Load()
		if total <= peek {
			break
		}
		if rp.peek.CompareAndSwap(peek, total) {
			break
		}
	}

	return true
}

// Release releases a resource.
func (rp *ResourcePool) Release(owner string) {
	rp.mu.Lock()
	defer rp.mu.Unlock()

	count := rp.active[owner]
	if count > 0 {
		rp.active[owner] = count - 1
	}
}

// Count returns the current active count for an owner.
func (rp *ResourcePool) Count(owner string) int {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	return rp.active[owner]
}

// IsOverSoft returns true if any owner exceeds the soft limit.
func (rp *ResourcePool) IsOverSoft() bool {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	for _, count := range rp.active {
		if count > rp.maxSoft {
			return true
		}
	}
	return false
}

// Stats returns pool statistics.
func (rp *ResourcePool) Stats() (total, peek, denied int64) {
	return rp.total.Load(), rp.peek.Load(), rp.denied.Load()
}

// CacheOptimizer provides locality-aware object management.
type CacheOptimizer struct {
	mu            sync.Mutex
	frequency     map[string]int64 // object type → access count
	sampleRate    float64          // 0.0–1.0 sampling probability
	promoted      atomic.Int64
}

// NewCacheOptimizer creates a new cache optimizer with the given sample rate.
func NewCacheOptimizer(sampleRate float64) *CacheOptimizer {
	if sampleRate <= 0 {
		sampleRate = 0.01 // default 1% sampling
	}
	if sampleRate > 1 {
		sampleRate = 1
	}
	return &CacheOptimizer{
		frequency:  make(map[string]int64),
		sampleRate: sampleRate,
	}
}

// RecordAccess records an access to an object of the given type.
func (co *CacheOptimizer) RecordAccess(objType string) {
	co.mu.Lock()
	defer co.mu.Unlock()
	co.frequency[objType]++
	if co.frequency[objType] > 1000 {
		co.promoted.Add(1)
		co.frequency[objType] = 0 // reset counter after promotion hint
	}
}

// HotObjects returns the types of objects that have been accessed most frequently.
func (co *CacheOptimizer) HotObjects() []string {
	co.mu.Lock()
	defer co.mu.Unlock()

	if len(co.frequency) == 0 {
		return nil
	}

	// Find max frequency
	var maxFreq int64
	for _, f := range co.frequency {
		if f > maxFreq {
			maxFreq = f
		}
	}

	// Return all objects with frequency >= 80% of max
	threshold := maxFreq * 8 / 10
	var hot []string
	for name, f := range co.frequency {
		if f >= threshold {
			hot = append(hot, name)
		}
	}
	return hot
}

// Stats returns cache optimizer statistics.
func (co *CacheOptimizer) Stats() (promoted int64) {
	return co.promoted.Load()
}

// AllocationOptimizer tracks allocation hot paths and suggests pool sizes.
type AllocationOptimizer struct {
	mu       sync.Mutex
	hotPaths map[string]*allocPath
	promoted int64
}

type allocPath struct {
	Name      string
	AllocRate float64 // allocations per second
	TotalBytes int64
	MissRate  float64 // 0-1, how often pool misses
}

// NewAllocationOptimizer creates a new allocation optimizer.
func NewAllocationOptimizer() *AllocationOptimizer {
	return &AllocationOptimizer{
		hotPaths: make(map[string]*allocPath),
	}
}

// RecordAllocation records an allocation event.
func (ao *AllocationOptimizer) RecordAllocation(name string, size int, pooled bool) {
	ao.mu.Lock()
	defer ao.mu.Unlock()

	path, ok := ao.hotPaths[name]
	if !ok {
		path = &allocPath{Name: name}
		ao.hotPaths[name] = path
	}
	path.TotalBytes += int64(size)
	if !pooled {
		path.MissRate = path.MissRate*0.9 + 0.1 // exponential moving
	} else {
		path.MissRate = path.MissRate * 0.9
	}
}

// HighMissPaths returns allocation paths with high miss rates.
func (ao *AllocationOptimizer) HighMissPaths() []string {
	ao.mu.Lock()
	defer ao.mu.Unlock()

	var paths []string
	for name, path := range ao.hotPaths {
		if path.MissRate > 0.3 { // >30% miss rate
			paths = append(paths, name)
		}
	}
	return paths
}

// BufferStrategy represents the recommended buffer allocation strategy.
type BufferStrategy int

const (
	StrategyStatic  BufferStrategy = iota // Pre-allocated, no resizing
	StrategyDynamic                       // Grow on demand, with ceiling
	StrategyRing                          // Fixed-size ring, reuse entries
	StrategyShared                        // Reference-counted, zero-copy
)

// BufferStrategyOptimizer recommends buffer strategies based on traffic patterns.
type BufferStrategyOptimizer struct {
	mu           sync.Mutex
	pattern      string // "steady", "bursty", "small_messages", "large_payloads"
	strategy     BufferStrategy
	confidence   float64 // 0-1 confidence in current strategy
	sizeSamples  []int
	burstSamples []bool
	maxSamples   int
}

// NewBufferStrategyOptimizer creates a new buffer strategy optimizer.
func NewBufferStrategyOptimizer(maxSamples int) *BufferStrategyOptimizer {
	return &BufferStrategyOptimizer{
		pattern:      "steady",
		strategy:     StrategyDynamic,
		confidence:   0.5,
		sizeSamples:  make([]int, 0, maxSamples),
		burstSamples: make([]bool, 0, maxSamples),
		maxSamples:   maxSamples,
	}
}

// RecordTransfer records a buffer transfer event.
func (bso *BufferStrategyOptimizer) RecordTransfer(size int, isBurst bool) {
	bso.mu.Lock()
	defer bso.mu.Unlock()

	bso.sizeSamples = append(bso.sizeSamples, size)
	bso.burstSamples = append(bso.burstSamples, isBurst)
	if len(bso.sizeSamples) > bso.maxSamples {
		bso.sizeSamples = bso.sizeSamples[1:]
		bso.burstSamples = bso.burstSamples[1:]
	}

	bso.recommendStrategy()
}

func (bso *BufferStrategyOptimizer) recommendStrategy() {
	if len(bso.sizeSamples) < 10 {
		return // not enough data
	}

	// Check for burstiness
	var burstCount int
	for _, b := range bso.burstSamples {
		if b {
			burstCount++
		}
	}
	burstRatio := float64(burstCount) / float64(len(bso.burstSamples))

	// Check size variation
	var min, max int = bso.sizeSamples[0], bso.sizeSamples[0]
	for _, s := range bso.sizeSamples {
		if s < min {
			min = s
		}
		if s > max {
			max = s
		}
	}
	avg := (min + max) / 2
	variance := float64(max-min) / float64(avg+1)

	var recommended BufferStrategy
	var conf float64
	var pat string

	if burstRatio < 0.2 && variance < 0.5 {
		recommended = StrategyStatic
		pat = "steady"
		conf = 0.8
	} else if burstRatio > 0.5 && variance > 1.0 {
		recommended = StrategyDynamic
		pat = "bursty"
		conf = 0.7
	} else if avg < 256 {
		recommended = StrategyRing
		pat = "small_messages"
		conf = 0.6
	} else {
		recommended = StrategyShared
		pat = "large_payloads"
		conf = 0.5
	}

	if conf > bso.confidence {
		bso.strategy = recommended
		bso.pattern = pat
		bso.confidence = conf
	}
}

// Strategy returns the current recommended strategy.
func (bso *BufferStrategyOptimizer) Strategy() (BufferStrategy, string, float64) {
	bso.mu.Lock()
	defer bso.mu.Unlock()
	return bso.strategy, bso.pattern, bso.confidence
}

// Optimizer is the Resource, Cache, Allocation & Buffer optimizer.
// Implements optimize.Optimizer.
type Optimizer struct {
	resource  *ResourcePool
	cache     *CacheOptimizer
	alloc     *AllocationOptimizer
	buffer    *BufferStrategyOptimizer
}

// NewOptimizer creates a new resource optimizer.
func NewOptimizer(resource *ResourcePool, cache *CacheOptimizer, alloc *AllocationOptimizer, buffer *BufferStrategyOptimizer) *Optimizer {
	return &Optimizer{
		resource: resource,
		cache:    cache,
		alloc:    alloc,
		buffer:   buffer,
	}
}

// Name returns "resource_optimizer".
func (o *Optimizer) Name() string { return "resource_optimizer" }

// Measure collects resource optimization metrics.
func (o *Optimizer) Measure(ctx context.Context) []optimize.MetricSample {
	now := time.Now()
	total, peek, denied := o.resource.Stats()
	cachePromoted := o.cache.Stats()
	highMiss := o.alloc.HighMissPaths()
	strategy, pattern, conf := o.buffer.Strategy()

	return []optimize.MetricSample{
		{
			Name:      "resource.total",
			Value:     float64(total),
			Timestamp: now,
		},
		{
			Name:      "resource.peek",
			Value:     float64(peek),
			Timestamp: now,
		},
		{
			Name:      "resource.denied",
			Value:     float64(denied),
			Timestamp: now,
		},
		{
			Name:      "cache.promoted",
			Value:     float64(cachePromoted),
			Timestamp: now,
		},
		{
			Name:      "alloc.high_miss_paths",
			Value:     float64(len(highMiss)),
			Timestamp: now,
		},
		{
			Name:      "buffer.strategy_confidence",
			Value:     conf,
			Timestamp: now,
		},
		{
			Name:      "buffer.pattern",
			Value:     float64(strategy),
			Timestamp: now,
			Labels:    map[string]string{"pattern": pattern},
		},
	}
}

// Optimize makes decisions based on metrics.
// Analyzes resource exhaustion, allocation miss rates, cache promotion
// frequency, and buffer strategy confidence to emit optimization
// suggestions for resource provisioning and allocation tuning.
func (o *Optimizer) Optimize(ctx context.Context, metrics []optimize.MetricSample) *optimize.Optimization {
	var resourceDenied, allocHighMissPaths, cachePromoted, bufferConf float64
	for _, m := range metrics {
		switch m.Name {
		case "resource.denied":
			resourceDenied = m.Value
		case "alloc.high_miss_paths":
			allocHighMissPaths = m.Value
		case "cache.promoted":
			cachePromoted = m.Value
		case "buffer.strategy_confidence":
			bufferConf = m.Value
		}
	}

	// 1. Resource exhaustion: if requests are being denied, the hard
	//    limit is too low. Suggest increasing pool capacity.
	if resourceDenied > 0 {
		oldVal := fmt.Sprintf("%d", o.resource.maxHard)
		newVal := fmt.Sprintf("%d", o.resource.maxHard*2)
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "increase_pool_capacity",
			Key:        "resource_pool.max_hard",
			OldValue:   oldVal,
			NewValue:   newVal,
			MetricName: "resource.denied",
		}
	}

	// 2. Allocation miss paths: if high-miss allocation paths exist,
	//    suggest pre-warming pools for those paths.
	if allocHighMissPaths > 0 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "prewarm_pools",
			Key:        "allocator.miss_paths",
			OldValue:   fmt.Sprintf("%.0f", allocHighMissPaths),
			NewValue:   "0",
			MetricName: "alloc.high_miss_paths",
		}
	}

	// 3. Buffer strategy confidence: if confidence is low, suggest
	//    gathering more data before making strategy decisions.
	if bufferConf < 0.4 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "collect_more_samples",
			Key:        "buffer.strategy",
			OldValue:   fmt.Sprintf("%.2f", bufferConf),
			NewValue:   ">=0.5",
			MetricName: "buffer.strategy_confidence",
		}
	}

	// 4. Cache promotion rate: if many objects are being promoted,
	//    there may be frequent hot-object churn. Suggest increasing
	//    cache size to reduce turnover.
	if cachePromoted > 1000 {
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "expand_cache",
			Key:        "cache.size",
			OldValue:   fmt.Sprintf("%.0f", cachePromoted),
			NewValue:   fmt.Sprintf("%.0f", cachePromoted*0.5),
			MetricName: "cache.promoted",
		}
	}

	return nil
}

// Reset clears optimizer state.
func (o *Optimizer) Reset() error {
	return nil
}
