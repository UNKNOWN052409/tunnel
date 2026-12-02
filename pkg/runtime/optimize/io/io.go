// Package io implements the Connection & IO Optimizer for PROE.
// Provides connection pooling, idle management, and handshake caching.
package io

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// ConnPoolConfig configures the connection pool.
type ConnPoolConfig struct {
	MaxIdle       int
	MaxOpen       int
	IdleTimeout   time.Duration
	MaxLifetime   time.Duration
	ProbeInterval time.Duration
}

// DefaultConnPoolConfig returns sensible defaults.
func DefaultConnPoolConfig() ConnPoolConfig {
	return ConnPoolConfig{
		MaxIdle:       16,
		MaxOpen:       256,
		IdleTimeout:   60 * time.Second,
		MaxLifetime:   30 * time.Minute,
		ProbeInterval: 5 * time.Second,
	}
}

// connEntry holds a pooled connection with metadata.
type connEntry struct {
	conn       interface{} // transport.Conn
	endpoint   string
	createdAt  time.Time
	lastUsedAt time.Time
	closed     bool
}

// ConnFactory is a function that creates a new connection.
type ConnFactory func(ctx context.Context, endpoint string) (interface{}, error)

// ConnCloser is a function that closes a connection.
type ConnCloser func(conn interface{}) error

// ConnValidator is an optional function that checks if a connection is still healthy.
type ConnValidator func(conn interface{}) bool

// ConnPool is a generic connection pool for transport.Conn objects.
type ConnPool struct {
	cfg ConnPoolConfig

	factory   ConnFactory
	closer    ConnCloser
	validator ConnValidator

	mu        sync.Mutex
	idle      map[string]*list.List // endpoint → list of *connEntry
	active    map[interface{}]*connEntry
	openCount int32

	hits   atomic.Int64
	misses atomic.Int64
	evicts atomic.Int64
}

// NewConnPool creates a new connection pool.
func NewConnPool(cfg ConnPoolConfig, factory ConnFactory, closer ConnCloser, validator ConnValidator) *ConnPool {
	if validator == nil {
		validator = func(conn interface{}) bool { return true }
	}
	return &ConnPool{
		cfg:       cfg,
		factory:   factory,
		closer:    closer,
		validator: validator,
		idle:      make(map[string]*list.List),
		active:    make(map[interface{}]*connEntry),
	}
}

// Acquire gets a connection from the pool or creates a new one.
func (cp *ConnPool) Acquire(ctx context.Context, endpoint string) (interface{}, error) {
	// Try idle pool first
	cp.mu.Lock()
	if list, ok := cp.idle[endpoint]; ok && list.Len() > 0 {
		elem := list.Front()
		list.Remove(elem)
		entry := elem.Value.(*connEntry)

		if time.Since(entry.lastUsedAt) > cp.cfg.IdleTimeout ||
			time.Since(entry.createdAt) > cp.cfg.MaxLifetime {
			// Stale — close and discard
			cp.mu.Unlock()
			cp.closer(entry.conn)
			atomic.AddInt32(&cp.openCount, -1)
			cp.evicts.Add(1)
			// Fall through to create new
			cp.mu.Lock()
		} else if !cp.validator(entry.conn) {
			// Unhealthy — close and discard
			cp.mu.Unlock()
			cp.closer(entry.conn)
			atomic.AddInt32(&cp.openCount, -1)
			cp.evicts.Add(1)
			cp.mu.Lock()
		} else {
			// Healthy — return
			entry.lastUsedAt = time.Now()
			cp.active[entry.conn] = entry
			cp.mu.Unlock()
			cp.hits.Add(1)
			return entry.conn, nil
		}
	}
	cp.mu.Unlock()

	// Check max open
	if int(atomic.LoadInt32(&cp.openCount)) >= cp.cfg.MaxOpen {
		return nil, &PoolError{Message: "max open connections reached"}
	}

	// Create new connection
	conn, err := cp.factory(ctx, endpoint)
	if err != nil {
		return nil, err
	}

	entry := &connEntry{
		conn:       conn,
		endpoint:   endpoint,
		createdAt:  time.Now(),
		lastUsedAt: time.Now(),
	}

	cp.mu.Lock()
	cp.active[conn] = entry
	cp.mu.Unlock()
	atomic.AddInt32(&cp.openCount, 1)
	cp.misses.Add(1)

	return conn, nil
}

// Release returns a connection to the pool (or closes it if pool is full).
func (cp *ConnPool) Release(conn interface{}) {
	cp.mu.Lock()
	entry, ok := cp.active[conn]
	if !ok {
		cp.mu.Unlock()
		return
	}
	delete(cp.active, conn)
	entry.closed = true
	entry.lastUsedAt = time.Now()

	// Check if we can keep it idle
	if int(atomic.LoadInt32(&cp.openCount)) <= cp.cfg.MaxIdle {
		cp.addToIdle(entry)
		cp.mu.Unlock()
		return
	}
	cp.mu.Unlock()

	// Too many open connections overall — close
	cp.closer(conn)
	atomic.AddInt32(&cp.openCount, -1)
}

func (cp *ConnPool) addToIdle(entry *connEntry) {
	l, ok := cp.idle[entry.endpoint]
	if !ok {
		l = list.New()
		cp.idle[entry.endpoint] = l
	}
	l.PushBack(entry)
}

// Close drains the pool, closing all idle connections.
func (cp *ConnPool) Close() {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	for endpoint, l := range cp.idle {
		for e := l.Front(); e != nil; e = e.Next() {
			entry := e.Value.(*connEntry)
			cp.closer(entry.conn)
			atomic.AddInt32(&cp.openCount, -1)
		}
		delete(cp.idle, endpoint)
	}

	for _, entry := range cp.active {
		cp.closer(entry.conn)
		atomic.AddInt32(&cp.openCount, -1)
	}
	cp.active = make(map[interface{}]*connEntry)
}

// Stats returns pool statistics.
func (cp *ConnPool) Stats() (idle, active, open int, hits, misses, evicts int64) {
	cp.mu.Lock()
	defer cp.mu.Unlock()

	var totalIdle int
	for _, l := range cp.idle {
		totalIdle += l.Len()
	}

	return totalIdle, len(cp.active), int(atomic.LoadInt32(&cp.openCount)),
		cp.hits.Load(), cp.misses.Load(), cp.evicts.Load()
}

// PoolError indicates a pool capacity limit reached.
type PoolError struct {
	Message string
}

func (e *PoolError) Error() string { return e.Message }

// IdleManager manages keepalive and preemptive cleanup of idle connections.
type IdleManager struct {
	mu            sync.Mutex
	interval      time.Duration
	baseKeepalive time.Duration
	counts        map[string]*endpointState
}

type endpointState struct {
	endpoint      string
	keepalive     time.Duration
	failures      int
	lastSuccess   time.Time
	totalFailures int
}

// NewIdleManager creates a new idle manager.
func NewIdleManager(baseKeepalive time.Duration) *IdleManager {
	return &IdleManager{
		interval:      30 * time.Second,
		baseKeepalive: baseKeepalive,
		counts:        make(map[string]*endpointState),
	}
}

// RecordSuccess records a successful keepalive probe.
func (im *IdleManager) RecordSuccess(endpoint string) {
	im.mu.Lock()
	defer im.mu.Unlock()
	st, ok := im.counts[endpoint]
	if !ok {
		st = &endpointState{endpoint: endpoint, keepalive: im.baseKeepalive}
		im.counts[endpoint] = st
	}
	st.failures = 0
	st.lastSuccess = time.Now()
	// Increase keepalive interval (stable connection)
	if st.keepalive < im.baseKeepalive*4 {
		st.keepalive = time.Duration(float64(st.keepalive) * 1.5)
	}
}

// RecordFailure records a failed keepalive probe.
func (im *IdleManager) RecordFailure(endpoint string) {
	im.mu.Lock()
	defer im.mu.Unlock()
	st, ok := im.counts[endpoint]
	if !ok {
		st = &endpointState{endpoint: endpoint, keepalive: im.baseKeepalive}
		im.counts[endpoint] = st
	}
	st.failures++
	st.totalFailures++
	// Decrease keepalive interval (unstable connection)
	if st.keepalive > im.baseKeepalive/2 {
		st.keepalive = time.Duration(float64(st.keepalive) * 0.75)
	}
}

// GetKeepalive returns the current keepalive interval for an endpoint.
func (im *IdleManager) GetKeepalive(endpoint string) time.Duration {
	im.mu.Lock()
	defer im.mu.Unlock()
	st, ok := im.counts[endpoint]
	if !ok {
		return im.baseKeepalive
	}
	return st.keepalive
}

// HandshakeCache caches authentication results and TLS session tickets.
type HandshakeCache struct {
	mu      sync.Mutex
	entries map[string]*cacheEntry
	maxSize int
	ttl     time.Duration
}

type cacheEntry struct {
	key       string
	value     interface{}
	expiresAt time.Time
}

// NewHandshakeCache creates a new handshake cache (LRU bounded, TTL-based).
func NewHandshakeCache(maxSize int, ttl time.Duration) *HandshakeCache {
	return &HandshakeCache{
		entries: make(map[string]*cacheEntry),
		maxSize: maxSize,
		ttl:     ttl,
	}
}

// Get returns a cached value, or nil if not found or expired.
func (hc *HandshakeCache) Get(key string) interface{} {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	entry, ok := hc.entries[key]
	if !ok {
		return nil
	}
	if time.Now().After(entry.expiresAt) {
		delete(hc.entries, key)
		return nil
	}
	return entry.value
}

// Set caches a value.
func (hc *HandshakeCache) Set(key string, value interface{}) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	if len(hc.entries) >= hc.maxSize {
		// Evict oldest
		var oldestKey string
		var oldestTime time.Time
		for k, v := range hc.entries {
			if oldestKey == "" || v.expiresAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.expiresAt
			}
		}
		delete(hc.entries, oldestKey)
	}

	hc.entries[key] = &cacheEntry{
		key:       key,
		value:     value,
		expiresAt: time.Now().Add(hc.ttl),
	}
}

// Invalidate removes entries matching a predicate.
func (hc *HandshakeCache) Invalidate(pred func(key string) bool) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	for k := range hc.entries {
		if pred(k) {
			delete(hc.entries, k)
		}
	}
}

// Size returns the current number of cache entries.
func (hc *HandshakeCache) Size() int {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	return len(hc.entries)
}

// CacheKey generates a deterministic cache key for authentication credentials.
func CacheKey(peerID, credential string) string {
	h := sha256.Sum256([]byte(peerID + ":" + credential))
	return hex.EncodeToString(h[:16])
}

// Optimizer is the Connection & IO optimizer implementing optimize.Optimizer.
type Optimizer struct {
	pool      *ConnPool
	idleMgr   *IdleManager
	handshake *HandshakeCache
}

// NewOptimizer creates a new connection optimizer.
func NewOptimizer(pool *ConnPool, idleMgr *IdleManager, handshake *HandshakeCache) *Optimizer {
	return &Optimizer{
		pool:      pool,
		idleMgr:   idleMgr,
		handshake: handshake,
	}
}

// Name returns "connection_optimizer".
func (o *Optimizer) Name() string { return "connection_optimizer" }

// Measure collects connection optimization metrics.
func (o *Optimizer) Measure(ctx context.Context) []optimize.MetricSample {
	now := time.Now()
	idle, active, open, hits, misses, evicts := o.pool.Stats()

	return []optimize.MetricSample{
		{
			Name:      "conn.pool_hit_rate",
			Value:     connRate(hits, misses),
			Timestamp: now,
		},
		{
			Name:      "conn.pool_idle",
			Value:     float64(idle),
			Timestamp: now,
		},
		{
			Name:      "conn.pool_active",
			Value:     float64(active),
			Timestamp: now,
		},
		{
			Name:      "conn.pool_open",
			Value:     float64(open),
			Timestamp: now,
		},
		{
			Name:      "conn.evicts",
			Value:     float64(evicts),
			Timestamp: now,
		},
		{
			Name:      "conn.handshake_cache_size",
			Value:     float64(o.handshake.Size()),
			Timestamp: now,
		},
	}
}

// Optimize makes decisions based on metrics.
// Analyzes pool hit rate, eviction churn, and idle/active ratios
// to emit optimization suggestions for connection management.
func (o *Optimizer) Optimize(ctx context.Context, metrics []optimize.MetricSample) *optimize.Optimization {
	// Collect known metric values from the sample batch
	var poolHitRate, poolIdle, poolActive, evicts float64
	for _, m := range metrics {
		switch m.Name {
		case "conn.pool_hit_rate":
			poolHitRate = m.Value
		case "conn.pool_idle":
			poolIdle = m.Value
		case "conn.pool_active":
			poolActive = m.Value
		case "conn.evicts":
			evicts = m.Value
		}
	}

	// 1. Low pool hit rate: if hit rate is below 0.5, connections are
	//    being created too often. Suggest increasing max idle to keep
	//    more connections warm.
	if poolHitRate < 0.5 {
		cfg := o.pool.cfg
		oldVal := fmt.Sprintf("%d", cfg.MaxIdle)
		newVal := fmt.Sprintf("%d", cfg.MaxIdle*2)
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "increase_max_idle",
			Key:        "conn_pool.max_idle",
			OldValue:   oldVal,
			NewValue:   newVal,
			MetricName: "conn.pool_hit_rate",
		}
	}

	// 2. High eviction churn: if connections are being evicted faster
	//    than they're reused, suggest increasing idle timeout or pool
	//    size to reduce churn.
	if evicts > 100 {
		cfg := o.pool.cfg
		oldVal := cfg.IdleTimeout.String()
		newVal := (cfg.IdleTimeout * 2).String()
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "increase_idle_timeout",
			Key:        "conn_pool.idle_timeout",
			OldValue:   oldVal,
			NewValue:   newVal,
			MetricName: "conn.evicts",
		}
	}

	// 3. Idle-to-active imbalance: if idle connections significantly
	//    outnumber active ones, resources are being wasted. Suggest
	//    reducing max idle.
	if poolActive > 0 && poolIdle > poolActive*5 {
		cfg := o.pool.cfg
		oldVal := fmt.Sprintf("%d", cfg.MaxIdle)
		newVal := fmt.Sprintf("%d", cfg.MaxIdle/2)
		if newVal == "0" {
			newVal = "1" // minimum 1
		}
		return &optimize.Optimization{
			Optimizer:  o.Name(),
			Action:     "reduce_max_idle",
			Key:        "conn_pool.max_idle",
			OldValue:   oldVal,
			NewValue:   newVal,
			MetricName: "conn.pool_idle",
		}
	}

	return nil
}

// Reset clears optimizer state.
func (o *Optimizer) Reset() error {
	return nil
}

func connRate(hits, misses int64) float64 {
	total := hits + misses
	if total == 0 {
		return 1.0
	}
	return float64(hits) / float64(total)
}
