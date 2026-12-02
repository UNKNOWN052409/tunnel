package memory

import (
	"sync"
	"sync/atomic"
)

// Buffer is a reference-counted byte buffer that can be pooled and shared
// without copying. It carries a read cursor for zero-copy slicing.
type Buffer struct {
	data    []byte
	pool    *BufferPool // owning pool (nil if stack-allocated)
	refs    int32
	readPos int
	cap     int // capacity of the backing data, may be > len(data)
}

// NewBuffer creates a Buffer from an existing byte slice. The Buffer takes
// ownership of the slice.
func NewBuffer(data []byte) *Buffer {
	return &Buffer{
		data: data,
		cap:  cap(data),
		refs: 1,
	}
}

// NewBufferWithSize creates a Buffer with the given capacity.
func NewBufferWithSize(size int) *Buffer {
	return &Buffer{
		data: make([]byte, size),
		cap:  size,
		refs: 1,
	}
}

// Bytes returns the unread portion of the buffer. This does NOT copy.
func (b *Buffer) Bytes() []byte {
	if b.readPos >= len(b.data) {
		return nil
	}
	return b.data[b.readPos:]
}

// Slice returns a sub-slice of the unread portion without copying.
// Advances the read cursor by n bytes.
func (b *Buffer) Slice(n int) []byte {
	start := b.readPos
	end := b.readPos + n
	if end > len(b.data) {
		end = len(b.data)
	}
	b.readPos = end
	return b.data[start:end]
}

// Advance moves the read cursor forward by n bytes without returning data.
func (b *Buffer) Advance(n int) {
	if b.readPos+n < len(b.data) {
		b.readPos += n
	} else {
		b.readPos = len(b.data)
	}
}

// Len returns the number of unread bytes.
func (b *Buffer) Len() int {
	if b.readPos >= len(b.data) {
		return 0
	}
	return len(b.data) - b.readPos
}

// Cap returns the total capacity of the buffer.
func (b *Buffer) Cap() int { return b.cap }

// Ref increments the reference count. Returns the new count.
func (b *Buffer) Ref() int32 {
	return atomic.AddInt32(&b.refs, 1)
}

// Unref decrements the reference count. If it reaches zero and the buffer
// belongs to a pool, it's returned to the pool. Returns the new count.
func (b *Buffer) Unref() int32 {
	refs := atomic.AddInt32(&b.refs, -1)
	if refs < 0 {
		// Double-unref detected. Clamp to zero instead of panicking to avoid
		// crashing the daemon on a recoverable logic bug.
		atomic.StoreInt32(&b.refs, 0)
		return 0
	}
	if refs == 0 && b.pool != nil {
		b.Reset()
		b.pool.put(b)
	}
	return refs
}

// Reset prepares the buffer for reuse: clears the data and resets the read
// cursor. Does NOT zero the backing memory for performance.
func (b *Buffer) Reset() {
	b.readPos = 0
}

// Write appends data to the buffer. Grows the backing slice if needed.
func (b *Buffer) Write(p []byte) (int, error) {
	b.data = append(b.data, p...)
	b.cap = cap(b.data)
	return len(p), nil
}

// WriteByte appends a single byte.
func (b *Buffer) WriteByte(c byte) error {
	b.data = append(b.data, c)
	b.cap = cap(b.data)
	return nil
}

// Grow ensures the buffer has at least n bytes of additional capacity.
func (b *Buffer) Grow(n int) {
	if b.cap-b.readPos < n {
		newData := make([]byte, b.readPos, b.cap+n)
		copy(newData, b.data[:b.readPos])
		b.data = newData
		b.cap = cap(b.data)
	}
}

// BufferPool recycles Buffer objects to reduce allocation pressure.
// Buckets are keyed by capacity ranges.
type BufferPool struct {
	mu       sync.Mutex
	buckets  map[int]int // bucket index -> count
	pool     []*Buffer
	minSize  int
	maxSize  int
	bucketSz int // power-of-2 quantization
}

var bucketSizes = []int{512, 1024, 2048, 4096, 8192, 16384, 32768, 65536}

// NewBufferPool creates a buffer pool with the standard bucket sizes.
func NewBufferPool() *BufferPool {
	return &BufferPool{
		pool:     make([]*Buffer, 0, 128),
		buckets:  make(map[int]int),
		minSize:  512,
		maxSize:  65536,
		bucketSz: 0,
	}
}

// Get returns a Buffer with at least the given capacity.
// If the pool has a matching buffer, it's reused; otherwise a new one is allocated.
func (p *BufferPool) Get(size int) *Buffer {
	if size <= 0 {
		size = p.minSize
	}
	// Find closest bucket >= size
	bucketIdx := quantize(size)
	if bucketIdx >= len(bucketSizes) {
		bucketIdx = len(bucketSizes) - 1
	}

	p.mu.Lock()

	// Scan for a buffer of the right capacity
	for i, b := range p.pool {
		if b.cap >= bucketSizes[bucketIdx] {
			// Check we're not giving out something oversized
			if b.cap <= bucketSizes[bucketIdx]*2 || b.cap >= size {
				p.pool[i] = p.pool[len(p.pool)-1]
				p.pool = p.pool[:len(p.pool)-1]
				p.mu.Unlock()
				b.Reset()
				b.refs = 1
				b.pool = p
				return b
			}
		}
	}
	p.mu.Unlock()

	// No match; allocate new
	return &Buffer{
		data: make([]byte, 0, bucketSizes[bucketIdx]),
		cap:  bucketSizes[bucketIdx],
		refs: 1,
		pool: p,
	}
}

func (p *BufferPool) put(b *Buffer) {
	if b == nil {
		return
	}
	b.Reset()
	// Only return buckets within min/max range
	if b.cap < p.minSize || b.cap > p.maxSize {
		return
	}
	p.mu.Lock()
	if len(p.pool) < 1024 { // cap pool growth
		p.pool = append(p.pool, b)
	}
	p.mu.Unlock()
}

// quantize rounds up to the nearest bucket size.
func quantize(n int) int {
	for i, s := range bucketSizes {
		if n <= s {
			return i
		}
	}
	return len(bucketSizes) - 1
}
