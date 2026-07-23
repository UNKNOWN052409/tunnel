// Package memory provides allocation primitives for the Fabric Runtime.
// It implements slab allocation, arena bump-allocation, and pooled buffers.
package memory

import (
	"sync"
	"unsafe"

	"github.com/fabric/fabric-runtime/pkg/runtime/errors"
)

// Default slab size classes in bytes.
var slabSizes = []int{64, 128, 256, 512, 1024, 2048, 4096}

// slabClass manages fixed-size allocations for one size class.
type slabClass struct {
	size      int
	pageSize  int
	elemCount int

	mu       sync.Mutex
	pages    []*slabPage
	freeList []int // indices of free elements in the current slab
}

type slabPage struct {
	data  []byte
	base  unsafe.Pointer // pointer to data[0] for page-lookup in Free()
	arena []byte         // mmap'd backing (simulated with Go slice for portability)
}

// SlabAllocator provides lock-free-ish fixed-size allocation.
// It pre-allocates slabs of N objects per size class and hands them out
// from a free-list. When a slab is exhausted, a new slab is appended.
type SlabAllocator struct {
	classes []slabClass
	pageSz  int
}

// NewSlabAllocator creates a slab allocator with the given page size.
// If pageSize is 0, DefaultSlabPageSize (4096) is used.
func NewSlabAllocator(pageSize int) *SlabAllocator {
	if pageSize <= 0 {
		pageSize = 4096
	}
	sa := &SlabAllocator{pageSz: pageSize}
	for _, sz := range slabSizes {
		count := pageSize / sz
		if count < 2 {
			count = 2
		}
		sa.classes = append(sa.classes, slabClass{
			size:      sz,
			pageSize:  pageSize,
			elemCount: count,
		})
	}
	return sa
}

// Alloc returns a pointer to a fixed-size block from the closest size class
// that is >= the requested size. Returns error if size exceeds max slab class.
func (sa *SlabAllocator) Alloc(size int) (unsafe.Pointer, error) {
	if size <= 0 {
		size = slabSizes[0]
	}
	for i := range sa.classes {
		if sa.classes[i].size >= size {
			return sa.classes[i].allocate()
		}
	}
	return nil, errors.New(errors.ErrMemoryExhaustion, errors.SeverityError,
		"allocation exceeds max slab class size")
}

// Free returns a pointer to the originating slab class.
func (sa *SlabAllocator) Free(ptr unsafe.Pointer, size int) {
	for i := range sa.classes {
		if sa.classes[i].size >= size {
			sa.classes[i].free(ptr)
			return
		}
	}
}

func (sc *slabClass) allocate() (unsafe.Pointer, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// If we have free indices, reuse
	if len(sc.freeList) > 0 {
		idx := sc.freeList[len(sc.freeList)-1]
		sc.freeList = sc.freeList[:len(sc.freeList)-1]
		page := sc.pages[len(sc.pages)-1]
		offset := idx * sc.size
		return unsafe.Pointer(&page.data[offset]), nil
	}

	// Need a new slab page
	data := make([]byte, sc.pageSize)
	page := &slabPage{data: data, base: unsafe.Pointer(&data[0])}
	sc.pages = append(sc.pages, page)

	// Populate free list for the new page (all but first element)
	for i := 1; i < sc.elemCount; i++ {
		sc.freeList = append(sc.freeList, i)
	}
	return page.base, nil
}

func (sc *slabClass) free(ptr unsafe.Pointer) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// Linear scan of pages to find which page ptr falls within.
	// This is O(N) in the number of pages per size class, which is
	// acceptable for typical usage (few pages per class).
	// A trie or sorted-page index can replace this in Phase 2 if needed.
	for _, page := range sc.pages {
		pageAddr := uintptr(page.base)
		endAddr := pageAddr + uintptr(sc.pageSize)
		ptrAddr := uintptr(ptr)

		if ptrAddr >= pageAddr && ptrAddr < endAddr {
			offset := int(ptrAddr - pageAddr)
			idx := offset / sc.size
			if idx < sc.elemCount && offset%sc.size == 0 {
				sc.freeList = append(sc.freeList, idx)
			}
			return
		}
	}
}
