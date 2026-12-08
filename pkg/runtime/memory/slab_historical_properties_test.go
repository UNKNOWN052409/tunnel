package memory

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"
)

// FCTR-005: a no-op Free must fail even when an allocator can grow indefinitely.
// Every initial page is filled before any Free. Replacements must come from the
// exact set relinquished by this owner; live allocations must keep their bytes.
func TestHistoricalSlabFreeRecyclesExhaustedCapacity(t *testing.T) {
	for _, pageBytes := range []int{4096, 8192} {
		for _, request := range []struct{ size, class int }{
			{1, 64}, {64, 64}, {65, 128}, {128, 128},
			{129, 256}, {256, 256}, {257, 512}, {512, 512},
			{513, 1024}, {1024, 1024}, {1025, 2048}, {2048, 2048},
			{2049, 4096}, {4096, 4096},
		} {
			t.Run(fmt.Sprintf("page=%d/request=%d", pageBytes, request.size), func(t *testing.T) {
				historicalSlabRecycleProperty(t, pageBytes, request.size, request.class, 3)
			})
		}
	}
}

func FuzzHistoricalSlabFreeRecyclesExhaustedCapacity(f *testing.F) {
	f.Add(uint8(0), uint8(0), uint8(0))
	f.Add(uint8(3), uint8(1), uint8(1))
	f.Add(uint8(6), uint8(0), uint8(2))
	f.Fuzz(func(t *testing.T, classIndex, pageChoice, boundary uint8) {
		class := []int{64, 128, 256, 512, 1024, 2048, 4096}[int(classIndex)%7]
		size := class
		if boundary%2 != 0 {
			size = class/2 + 1
			if class == 64 {
				size = 1
			}
		}
		historicalSlabRecycleProperty(t, 4096*(1+int(pageChoice)%2), size, class, 2+int(boundary)%3)
	})
}

func historicalSlabRecycleProperty(t *testing.T, pageBytes, size, class, pageCount int) {
	t.Helper()
	a := NewSlabAllocator(pageBytes)
	// These are documented size classes and a deliberately integral page size.
	// No free-list, page list or allocation-order detail is used as an oracle.
	pointers := make([]unsafe.Pointer, pageCount*(pageBytes/class))
	live := make(map[unsafe.Pointer][]byte, len(pointers))
	stamp := func(p unsafe.Pointer, index, generation int) {
		want := bytes.Repeat([]byte{byte((index+29*generation)%251 + 1)}, size)
		copy(unsafe.Slice((*byte)(p), size), want)
		live[p] = want
	}
	checkLive := func() {
		for p, want := range live {
			if !bytes.Equal(unsafe.Slice((*byte)(p), size), want) {
				t.Fatalf("live allocation %p changed while another slot was recycled", p)
			}
		}
	}
	for i := range pointers {
		p, err := a.Alloc(size)
		if err != nil || p == nil {
			t.Fatalf("initial allocation %d: pointer=%p error=%v", i, p, err)
		}
		if _, exists := live[p]; exists {
			t.Fatalf("initial allocation %d aliases live slot %p", i, p)
		}
		pointers[i] = p
		stamp(p, i, 0)
	}
	checkLive()

	for generation, stride := range []int{2, 3, 5, 1} {
		freed := make(map[unsafe.Pointer]bool)
		var indices []int
		for i, p := range pointers {
			if i%stride == (generation%len(pointers))%stride {
				a.Free(p, size)
				freed[p] = true
				delete(live, p)
				indices = append(indices, i)
			}
		}
		if len(indices) == 0 {
			t.Fatal("property failed to exercise a Free")
		}
		checkLive()
		for _, i := range indices {
			p, err := a.Alloc(size)
			if err != nil || p == nil {
				t.Fatalf("replacement allocation: pointer=%p error=%v", p, err)
			}
			if _, exists := live[p]; exists {
				t.Fatalf("replacement aliases live slot %p", p)
			}
			if !freed[p] {
				t.Fatalf("replacement %p did not reuse exhausted capacity returned by Free", p)
			}
			delete(freed, p)
			pointers[i] = p
			stamp(p, i, generation+1)
		}
		if len(freed) != 0 || len(live) != len(pointers) {
			t.Fatalf("ownership conservation failed: unreused=%d live=%d want=%d", len(freed), len(live), len(pointers))
		}
		checkLive()
	}
}
