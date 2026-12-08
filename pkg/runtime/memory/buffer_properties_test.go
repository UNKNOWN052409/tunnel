package memory

import (
	"bytes"
	"testing"
	"unsafe"
)

func FuzzBufferCursor(f *testing.F) {
	for _, n := range []int{0, 1, -1, 100, int(^uint(0) >> 1), -int(^uint(0)>>1) - 1} {
		f.Add([]byte("unread payload"), n)
	}
	f.Fuzz(func(t *testing.T, data []byte, n int) {
		b := NewBuffer(bytes.Clone(data))
		b.Advance(len(data) / 2)
		before := bytes.Clone(b.Bytes())
		want := n
		if want < 0 {
			want = 0
		}
		if want > len(before) {
			want = len(before)
		}
		got := b.Slice(n)
		if !bytes.Equal(got, before[:want]) || !bytes.Equal(b.Bytes(), before[want:]) || b.Len() != len(before)-want {
			t.Fatal("Slice must consume exactly the clamped prefix")
		}
		b = NewBuffer(bytes.Clone(data))
		b.Advance(n)
		want = n
		if want < 0 {
			want = 0
		}
		if want > len(data) {
			want = len(data)
		}
		if !bytes.Equal(b.Bytes(), data[want:]) || b.Len() != len(data)-want {
			t.Fatal("Advance must preserve the unread suffix")
		}
	})
}

func FuzzBufferGrowPreservesData(f *testing.F) {
	f.Add([]byte("secret payload"), uint16(1), uint16(64))
	f.Add([]byte{}, uint16(0), uint16(1))
	f.Fuzz(func(t *testing.T, data []byte, cursor, extra uint16) {
		if len(data) > 65536 {
			t.Skip()
		}
		b := NewBuffer(bytes.Clone(data))
		b.Advance(int(cursor) % (len(data) + 1))
		before := bytes.Clone(b.Bytes())
		b.Grow(int(extra))
		if !bytes.Equal(before, b.Bytes()) || b.Len() != len(before) || b.Cap()-len(b.data) < int(extra) {
			t.Fatal("Grow lost unread bytes or failed to reserve additional capacity")
		}
	})
}

func FuzzBufferPoolCapacityAndReset(f *testing.F) {
	for _, n := range []uint32{0, 1, 512, 65536, 65537, 131072} {
		f.Add(n, []byte("previous owner's secret"))
	}
	f.Fuzz(func(t *testing.T, n uint32, payload []byte) {
		size := int(n % (1 << 20))
		p := NewBufferPool()
		b := p.Get(size)
		if b.Cap() < size || b.Len() != 0 {
			t.Fatal("Get must return an empty buffer with the requested capacity")
		}
		_, _ = b.Write(payload)
		b.Unref()
		b = p.Get(size)
		defer b.Unref()
		if b.Cap() < size || b.Len() != 0 || len(b.Bytes()) != 0 {
			t.Fatal("pool reuse exposed prior contents or insufficient capacity")
		}
	})
}

func BenchmarkBufferPoolMixedCapacities(b *testing.B) {
	p := NewBufferPool()
	// A full pool of small buffers used to make every large request scan 1024 entries.
	// Hold all small buffers before returning them so this actually fills the pool.
	small := make([]*Buffer, 1023)
	for i := range small {
		small[i] = p.Get(512)
	}
	for _, v := range small {
		v.Unref()
	}
	large := p.Get(65536)
	large.Unref()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v := p.Get(65536)
		v.Unref()
	}
}

func TestBufferCursorBoundedModel(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	for length := 0; length <= 64; length++ {
		for cursor := 0; cursor <= length; cursor++ {
			for operation := -66; operation <= 68; operation++ {
				n := operation
				if n == 67 {
					n = maxInt
				} else if n == 68 {
					n = -maxInt - 1
				}
				want := cursor
				if n > 0 {
					// Model avoids the implementation's min/add expression.
					for remaining := n; remaining > 0 && want < length; remaining-- {
						want++
					}
				}
				for _, useSlice := range []bool{false, true} {
					b := NewBuffer(make([]byte, length))
					b.Advance(cursor)
					if useSlice {
						b.Slice(n)
					} else {
						b.Advance(n)
					}
					if b.readPos != want || b.Len() != length-want {
						t.Fatalf("model mismatch length=%d cursor=%d n=%d", length, cursor, n)
					}
				}
			}
		}
	}
}

// FCTR-005 claimed freed slab elements were reusable. Exercise older pages too.
func FuzzSlabLiveAllocationsNeverAlias(f *testing.F) {
	f.Add(uint16(64), uint8(70), uint16(4096))
	f.Add(uint16(4096), uint8(5), uint16(1))
	f.Fuzz(func(t *testing.T, requested uint16, count uint8, pageSize uint16) {
		size := int(requested)%4096 + 1
		a := NewSlabAllocator(int(pageSize)%8192 + 1)
		live := map[unsafe.Pointer]bool{}
		pointers := make([]unsafe.Pointer, int(count)%80+2)
		for i := range pointers {
			p, err := a.Alloc(size)
			if err != nil || p == nil || live[p] {
				t.Fatal("new slab allocation aliases a live allocation")
			}
			live[p] = true
			pointers[i] = p
		}
		for i := 0; i < len(pointers); i += 2 {
			a.Free(pointers[i], size)
			delete(live, pointers[i])
		}
		for i := 0; i < len(pointers); i += 2 {
			p, err := a.Alloc(size)
			if err != nil || p == nil || live[p] {
				t.Fatal("reused slab allocation aliases a live allocation on another page")
			}
			live[p] = true
		}
	})
}
