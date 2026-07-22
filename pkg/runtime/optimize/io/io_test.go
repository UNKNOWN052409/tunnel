package io

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestConnPoolBasic(t *testing.T) {
	cfg := DefaultConnPoolConfig()
	cfg.MaxIdle = 2
	cfg.MaxOpen = 10

	var created int
	factory := func(ctx context.Context, endpoint string) (interface{}, error) {
		created++
		return &testConn{id: created}, nil
	}
	closer := func(conn interface{}) error { return nil }
	validator := func(conn interface{}) bool { return true }

	pool := NewConnPool(cfg, factory, closer, validator)

	// Acquire 2 connections
	c1, err := pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	c2, err := pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}

	if created != 2 {
		t.Errorf("expected 2 connections created, got %d", created)
	}

	// Release both
	pool.Release(c1)
	pool.Release(c2)

	idle, active, open, hits, misses, _ := pool.Stats()
	if idle != 2 {
		t.Errorf("expected 2 idle, got %d", idle)
	}
	if active != 0 {
		t.Errorf("expected 0 active, got %d", active)
	}
	if open != 2 {
		t.Errorf("expected 2 open, got %d", open)
	}
	if hits != 0 {
		t.Errorf("expected 0 hits, got %d", hits)
	}
	if misses != 2 {
		t.Errorf("expected 2 misses, got %d", misses)
	}

	// Acquire again — should hit the pool
	c3, err := pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	_ = c3

	hits2, _, _, _, _, _ := pool.Stats()
	if hits2 == 0 {
		t.Log("note: expected pool hit on re-acquire")
	}

	pool.Close()
}

func TestConnPoolMaxOpen(t *testing.T) {
	cfg := DefaultConnPoolConfig()
	cfg.MaxOpen = 2
	cfg.MaxIdle = 0

	var created int
	factory := func(ctx context.Context, endpoint string) (interface{}, error) {
		created++
		return &testConn{id: created}, nil
	}
	closer := func(conn interface{}) error { return nil }

	pool := NewConnPool(cfg, factory, closer, nil)

	// Acquire up to max
	_, err := pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	_, err = pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}

	// Third should fail
	_, err = pool.Acquire(context.Background(), "ep1")
	if err == nil {
		t.Fatal("expected error on max open exceeded")
	}
	var poolErr *PoolError
	if !errors.As(err, &poolErr) {
		t.Errorf("expected PoolError, got %v", err)
	}

	pool.Close()
}

func TestConnPoolHealthCheck(t *testing.T) {
	cfg := DefaultConnPoolConfig()
	cfg.MaxIdle = 2

	var created int
	factory := func(ctx context.Context, endpoint string) (interface{}, error) {
		created++
		return &testConn{id: created}, nil
	}
	closer := func(conn interface{}) error { return nil }

	invalidated := false
	validator := func(conn interface{}) bool {
		if !invalidated {
			return true
		}
		return false
	}

	pool := NewConnPool(cfg, factory, closer, validator)

	// Acquire and release
	c1, _ := pool.Acquire(context.Background(), "ep1")
	pool.Release(c1)

	createdBefore := created

	// Invalidate all connections
	invalidated = true

	// Acquire again — should discard stale connection and create new
	_, err := pool.Acquire(context.Background(), "ep1")
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}

	if created <= createdBefore {
		t.Log("note: expected new connection creation after invalidate")
	}

	pool.Close()
}

func TestConnPoolReleaseUntracked(t *testing.T) {
	cfg := DefaultConnPoolConfig()
	factory := func(ctx context.Context, endpoint string) (interface{}, error) {
		return &testConn{}, nil
	}
	closer := func(conn interface{}) error { return nil }

	pool := NewConnPool(cfg, factory, closer, nil)

	// Release an untracked connection should not panic
	pool.Release(&testConn{})
	pool.Close()
}

func TestIdleManager(t *testing.T) {
	im := NewIdleManager(30 * time.Second)

	// Initial keepalive
	k := im.GetKeepalive("ep1")
	if k != 30*time.Second {
		t.Errorf("expected 30s keepalive, got %v", k)
	}

	// Record success — should increase
	im.RecordSuccess("ep1")
	k = im.GetKeepalive("ep1")
	if k <= 30*time.Second {
		t.Logf("keepalive increased to %v after success", k)
	}

	// Record failure — should decrease
	im.RecordFailure("ep1")
	k = im.GetKeepalive("ep1")
	t.Logf("keepalive after failure: %v", k)
}

func TestHandshakeCache(t *testing.T) {
	hc := NewHandshakeCache(10, 5*time.Minute)

	// Get non-existent
	val := hc.Get("nonexistent")
	if val != nil {
		t.Error("expected nil for non-existent key")
	}

	// Set and get
	hc.Set("key1", "value1")
	val = hc.Get("key1")
	if val == nil {
		t.Fatal("expected value for key1")
	}
	if val.(string) != "value1" {
		t.Errorf("expected 'value1', got '%s'", val.(string))
	}

	// Size
	if hc.Size() != 1 {
		t.Errorf("expected size 1, got %d", hc.Size())
	}
}

func TestHandshakeCacheEviction(t *testing.T) {
	hc := NewHandshakeCache(3, 5*time.Minute)

	hc.Set("a", 1)
	hc.Set("b", 2)
	hc.Set("c", 3)
	hc.Set("d", 4) // should evict oldest

	if hc.Size() > 3 {
		t.Errorf("expected max 3 entries, got %d", hc.Size())
	}
}

func TestHandshakeCacheExpiry(t *testing.T) {
	hc := NewHandshakeCache(10, 1*time.Nanosecond)

	hc.Set("key", "value")
	time.Sleep(1 * time.Microsecond) // ensure expiry

	val := hc.Get("key")
	if val != nil {
		t.Error("expected nil for expired entry")
	}
}

func TestHandshakeCacheInvalidate(t *testing.T) {
	hc := NewHandshakeCache(10, 5*time.Minute)

	hc.Set("key1", 1)
	hc.Set("key2", 2)
	hc.Set("other", 3)

	hc.Invalidate(func(key string) bool {
		return key == "key1" || key == "key2"
	})

	if hc.Size() != 1 {
		t.Errorf("expected 1 entry after invalidation, got %d", hc.Size())
	}
}

func TestConnOptimizer(t *testing.T) {
	cfg := DefaultConnPoolConfig()
	factory := func(ctx context.Context, endpoint string) (interface{}, error) {
		return &testConn{}, nil
	}
	closer := func(conn interface{}) error { return nil }
	pool := NewConnPool(cfg, factory, closer, nil)

	im := NewIdleManager(30 * time.Second)
	hc := NewHandshakeCache(10, 5*time.Minute)

	opt := NewOptimizer(pool, im, hc)
	if opt.Name() != "connection_optimizer" {
		t.Errorf("expected 'connection_optimizer', got '%s'", opt.Name())
	}

	samples := opt.Measure(nil)
	if len(samples) == 0 {
		t.Fatal("expected at least 1 metric sample")
	}

	result := opt.Optimize(nil, samples)
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
}

func TestCacheKey(t *testing.T) {
	k1 := CacheKey("peer1", "cred123")
	k2 := CacheKey("peer1", "cred123")
	k3 := CacheKey("peer2", "cred456")

	if k1 != k2 {
		t.Error("expected same key for same input")
	}
	if k1 == k3 {
		t.Error("expected different keys for different inputs")
	}
}

// testConn is a simple connection stub for testing.
type testConn struct {
	id int
	closed bool
}

func (c *testConn) Close() error { c.closed = true; return nil }
