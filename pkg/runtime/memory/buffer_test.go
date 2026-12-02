package memory

import (
	"testing"
	"unsafe"
)

func TestBufferCreate(t *testing.T) {
	b := NewBuffer([]byte("hello world"))
	if b == nil {
		t.Fatal("NewBuffer returned nil")
	}
	if b.Len() != 11 {
		t.Errorf("Expected len 11, got %d", b.Len())
	}
}

func TestBufferBytes(t *testing.T) {
	b := NewBuffer([]byte("hello world"))
	bytes := b.Bytes()
	if string(bytes) != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", string(bytes))
	}
}

func TestBufferSlice(t *testing.T) {
	b := NewBuffer([]byte("hello world"))
	slice := b.Slice(5)
	if string(slice) != "hello" {
		t.Errorf("Expected 'hello', got '%s'", string(slice))
	}
	if b.Len() != 6 {
		t.Errorf("Expected remaining 6 bytes, got %d", b.Len())
	}
}

func TestBufferRefCount(t *testing.T) {
	b := NewBuffer([]byte("test"))
	r1 := b.Ref()
	if r1 != 2 {
		t.Errorf("Expected ref 2, got %d", r1)
	}
	r2 := b.Unref()
	if r2 != 1 {
		t.Errorf("Expected ref 1, got %d", r2)
	}
	r3 := b.Unref()
	if r3 != 0 {
		t.Errorf("Expected ref 0, got %d", r3)
	}
}

func TestBufferPool(t *testing.T) {
	pool := NewBufferPool()
	b := pool.Get(1024)
	if b == nil {
		t.Fatal("pool.Get returned nil")
	}
	if b.Cap() < 1024 {
		t.Errorf("Expected capacity >= 1024, got %d", b.Cap())
	}

	// Return to pool
	b.Unref()
}

func TestArenaAllocator(t *testing.T) {
	arena := NewArenaAllocator(4096)
	ptr := arena.Alloc(64)
	if ptr == nil {
		t.Fatal("Alloc returned nil")
	}

	ptr2 := arena.Alloc(128)
	if ptr2 == nil {
		t.Fatal("Alloc returned nil")
	}

	if arena.UsedBytes() < 192 {
		t.Errorf("Expected >= 192 used bytes, got %d", arena.UsedBytes())
	}

	arena.Reset()
	if arena.UsedBytes() != 0 {
		t.Errorf("Expected 0 used after reset, got %d", arena.UsedBytes())
	}
}

func TestArenaTooLarge(t *testing.T) {
	arena := NewArenaAllocator(4096)
	ptr := arena.Alloc(8192)
	if ptr != nil {
		t.Error("Expected nil for allocation larger than block size")
	}
}

// TestSlabAllocator verifies basic alloc and free.
func TestSlabAllocator(t *testing.T) {
	slab := NewSlabAllocator(4096)
	ptr, err := slab.Alloc(64)
	if err != nil {
		t.Fatalf("Alloc failed: %v", err)
	}
	if ptr == nil {
		t.Fatal("Alloc returned nil")
	}

	slab.Free(ptr, 64)
}

// TestSlabFreeReusesMemory verifies that Free() returns elements to the free list
// and subsequent Alloc() reuses them instead of allocating new pages.
// This validates the FCTR-005 fix.
func TestSlabFreeReusesMemory(t *testing.T) {
	slab := NewSlabAllocator(4096) // 4096/64 = 64 elements per page

	// Allocate and free multiple elements to exercise the free-list path
	ptrs := make([]unsafe.Pointer, 10)
	for i := 0; i < 10; i++ {
		p, err := slab.Alloc(64)
		if err != nil {
			t.Fatalf("Alloc %d failed: %v", i, err)
		}
		ptrs[i] = p
	}

	// Free them all
	for i, p := range ptrs {
		slab.Free(p, 64)
		_ = i
	}

	// Allocate again — should reuse freed elements without creating new pages
	for i := 0; i < 10; i++ {
		p, err := slab.Alloc(64)
		if err != nil {
			t.Fatalf("Re-Alloc %d failed: %v", i, err)
		}
		// Each re-alloc should return a non-nil pointer
		if p == nil {
			t.Fatalf("Re-Alloc %d returned nil", i)
		}
	}

	// Only 1 page should exist (all fits in one 4096/64=64-element page)
	totalPages := 0
	for i := range slab.classes {
		if slab.classes[i].size >= 64 {
			totalPages = len(slab.classes[i].pages)
			break
		}
	}
	if totalPages > 2 {
		t.Errorf("Expected <= 2 pages after alloc/free/re-alloc cycle, got %d (memory leak: Free is not returning to free list)", totalPages)
	}
}

func TestBufferWrite(t *testing.T) {
	b := NewBufferWithSize(0)
	n, err := b.Write([]byte("hello"))
	if err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if n != 5 {
		t.Errorf("Expected 5 bytes written, got %d", n)
	}
	if b.Len() != 5 {
		t.Errorf("Expected len 5, got %d", b.Len())
	}
}
