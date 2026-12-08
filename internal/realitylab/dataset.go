package realitylab

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"sync"
)

// Dataset retains one read-only regular file. No request supplies a filesystem path.
type Dataset struct {
	file     *os.File
	manifest Manifest
	initial  os.FileInfo
	mu       sync.RWMutex
	closed   bool
}

func OpenDataset(ctx context.Context, filename string, chunkSize, maxObject int64) (*Dataset, error) {
	if chunkSize == 0 {
		chunkSize = DefaultChunkSize
	}
	if maxObject == 0 {
		maxObject = DefaultMaxObject
	}
	info, err := os.Lstat(filename)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("dataset must be a regular file, not a symlink or device")
	}
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	opened, statErr := f.Stat()
	if statErr != nil {
		return nil, statErr
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return nil, errors.New("dataset changed while opening")
	}
	info = opened
	m := Manifest{Version: ProtocolVersion, Size: info.Size(), ChunkSize: chunkSize, ChunkSHA256: []string{}}
	// Validate all allocation bounds before allocating a chunk or reading the dataset.
	m.ObjectSHA256 = hex.EncodeToString(make([]byte, 32))
	m.ETag = "\"" + m.ObjectSHA256 + "\""
	if chunkSize < 4096 || chunkSize > 4<<20 || maxObject <= 0 || maxObject > HardMaxObject || info.Size() < 0 || info.Size() > maxObject || (info.Size()+chunkSize-1)/chunkSize > MaxChunks {
		return nil, errors.New("dataset exceeds configured object/chunk bounds")
	}
	h := sha256.New()
	buf := make([]byte, int(chunkSize))
	for offset := int64(0); offset < m.Size; offset += chunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := chunkSize
		if n > m.Size-offset {
			n = m.Size - offset
		}
		if _, err := f.ReadAt(buf[:int(n)], offset); err != nil {
			return nil, err
		}
		d := sha256.Sum256(buf[:int(n)])
		m.ChunkSHA256 = append(m.ChunkSHA256, hex.EncodeToString(d[:]))
		h.Write(buf[:int(n)])
	}
	m.ObjectSHA256 = hex.EncodeToString(h.Sum(nil))
	m.ETag = "\"" + m.ObjectSHA256 + "\""
	end, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !sameFileState(info, end) {
		return nil, errors.New("dataset changed while hashing")
	}
	if err := m.Validate(maxObject); err != nil {
		return nil, err
	}
	ok = true
	return &Dataset{file: f, manifest: m, initial: info}, nil
}

func sameFileState(a, b os.FileInfo) bool {
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

func (d *Dataset) Manifest() Manifest {
	d.mu.RLock()
	defer d.mu.RUnlock()
	m := d.manifest
	m.ChunkSHA256 = append([]string{}, m.ChunkSHA256...)
	return m
}

func (d *Dataset) check() error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return os.ErrClosed
	}
	s, err := d.file.Stat()
	if err != nil {
		return err
	}
	if !sameFileState(d.initial, s) {
		return errors.New("dataset changed; restart to establish a new object identity")
	}
	return nil
}

func (d *Dataset) readChunk(ctx context.Context, index int, buf []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := d.check(); err != nil {
		return nil, err
	}
	n := d.manifest.chunkLength(index)
	if n <= 0 || int64(len(buf)) < n {
		return nil, errors.New("invalid chunk index or buffer")
	}
	b := buf[:int(n)]
	if _, err := d.file.ReadAt(b, int64(index)*d.manifest.ChunkSize); err != nil {
		return nil, err
	}
	hash := sha256.Sum256(b)
	if hex.EncodeToString(hash[:]) != d.manifest.ChunkSHA256[index] {
		return nil, errors.New("dataset chunk changed")
	}
	return b, nil
}

func (d *Dataset) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return os.ErrClosed
	}
	d.closed = true
	return d.file.Close()
}

// verifiedDatasetReader rechecks each chunk before exposing any of its bytes.
type verifiedDatasetReader struct {
	ctx     context.Context
	dataset *Dataset
	buffer  []byte
	rest    []byte
	next    int
}

func (r *verifiedDatasetReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(r.rest) == 0 {
		if r.next >= len(r.dataset.manifest.ChunkSHA256) {
			return 0, io.EOF
		}
		b, err := r.dataset.readChunk(r.ctx, r.next, r.buffer)
		if err != nil {
			return 0, err
		}
		r.next++
		r.rest = b
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}
func (d *Dataset) reader(ctx context.Context) io.Reader {
	return &verifiedDatasetReader{ctx: ctx, dataset: d, buffer: make([]byte, int(d.manifest.ChunkSize))}
}
