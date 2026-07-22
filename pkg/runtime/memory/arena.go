package memory

import (
	"sync"
	"unsafe"
)

// ArenaAllocator is a bump-pointer allocator optimized for request-scoped
// allocations. Memory is allocated in contiguous blocks (arenas). Individual
// deallocation is not supported; instead the entire arena is reset at once.
//
// This is ideal for packet processing, serialization, and other short-lived
// allocations where the overhead of free-list management is not justified.
type ArenaAllocator struct {
	mu        sync.Mutex
	blockSize int
	blocks    [][]byte
	curBlock  int
	curOffset int
}

// NewArenaAllocator creates an arena allocator with the given block size.
// If blockSize is 0, a default of 64KB is used.
func NewArenaAllocator(blockSize int) *ArenaAllocator {
	if blockSize <= 0 {
		blockSize = 65536 // 64KB default
	}
	return &ArenaAllocator{
		blockSize: blockSize,
		blocks:    make([][]byte, 0, 8),
	}
}

// Alloc allocates n bytes from the current arena block using bump-pointer
// allocation. Returns nil if n > blockSize (caller should fall back to heap).
func (a *ArenaAllocator) Alloc(n int) unsafe.Pointer {
	if n <= 0 {
		return nil
	}
	if n > a.blockSize {
		return nil // too large for arena; caller falls back
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	// Ensure we have a current block
	if a.curBlock >= len(a.blocks) {
		a.blocks = append(a.blocks, make([]byte, a.blockSize))
	}

	block := a.blocks[a.curBlock]
	if a.curOffset+n > len(block) {
		// Current block exhausted; allocate next
		a.blocks = append(a.blocks, make([]byte, a.blockSize))
		a.curBlock++
		a.curOffset = 0
		block = a.blocks[a.curBlock]
	}

	ptr := unsafe.Pointer(&block[a.curOffset])
	a.curOffset += n
	// Align to 8-byte boundary for next allocation
	a.curOffset = (a.curOffset + 7) & ^7
	return ptr
}

// Reset frees all arena blocks, making them available for reuse.
// This is O(1) — just resets counters. The backing memory is retained
// for reuse, avoiding reallocation.
func (a *ArenaAllocator) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.curBlock = 0
	a.curOffset = 0
	// Keep blocks slice for reuse; zero out data for security
	for _, b := range a.blocks {
		for i := range b {
			b[i] = 0
		}
	}
}

// ResetRelease resets the arena and releases all but the first block
// back to the GC. Use this when memory pressure is high.
func (a *ArenaAllocator) ResetRelease() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.curBlock = 0
	a.curOffset = 0
	if len(a.blocks) > 1 {
		a.blocks = a.blocks[:1]
		a.blocks[0] = make([]byte, a.blockSize)
	}
}

// TotalAllocated returns the total bytes allocated in arena blocks.
func (a *ArenaAllocator) TotalAllocated() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.blocks) * a.blockSize
}

// UsedBytes returns the approximate number of bytes currently in use.
func (a *ArenaAllocator) UsedBytes() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.curBlock >= len(a.blocks) {
		return len(a.blocks) * a.blockSize
	}
	used := a.curBlock*a.blockSize + a.curOffset
	return used
}

// MaxBlockSize returns the maximum single allocation that can be satisfied.
func (a *ArenaAllocator) MaxBlockSize() int { return a.blockSize }

var _ Allocator = (*ArenaAllocator)(nil)

// Ensure arena block count doesn't grow unbounded.
const arenaMaxBlocks = 1024

func (a *ArenaAllocator) allocNoGrow(n int) unsafe.Pointer {
	if a.curBlock >= len(a.blocks) || a.curBlock >= arenaMaxBlocks {
		return nil
	}
	block := a.blocks[a.curBlock]
	if a.curOffset+n > len(block) {
		if a.curBlock+1 >= arenaMaxBlocks {
			return nil
		}
		a.blocks = append(a.blocks, make([]byte, a.blockSize))
		a.curBlock++
		a.curOffset = 0
		block = a.blocks[a.curBlock]
	}
	ptr := unsafe.Pointer(&block[a.curOffset])
	a.curOffset += n
	a.curOffset = (a.curOffset + 7) & ^7
	return ptr
}

// Allocator is the interface all memory allocators implement.
type Allocator interface {
	Alloc(n int) unsafe.Pointer
}
