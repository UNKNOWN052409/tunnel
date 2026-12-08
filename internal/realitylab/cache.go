package realitylab

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type resumeManifest struct {
	Version   int      `json:"version"`
	Object    Manifest `json:"object"`
	Completed []bool   `json:"completed"`
}

type chunkCache struct {
	dir    string
	lock   *os.File
	mu     sync.Mutex
	state  resumeManifest
	closed bool
}

func regularOpen(filename string) (*os.File, error) {
	before, err := os.Lstat(filename)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, errors.New("cache entry must be a regular file")
	}
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	after, err := f.Stat()
	if err != nil || !os.SameFile(before, after) {
		f.Close()
		return nil, errors.New("cache entry changed while opening")
	}
	return f, nil
}

func openCache(dir string, m Manifest, resume bool) (*chunkCache, error) {
	if dir == "" {
		return nil, errors.New("H2 requires an explicit private cache directory")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("cache must be a real directory")
	}
	lock, err := os.OpenFile(filepath.Join(abs, "writer.lock"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, errors.New("cache writer lock exists or cannot be created; use a distinct cache, or remove a stale lock only after its owner has stopped")
	}
	fmt.Fprintf(lock, "pid=%d\n", os.Getpid())
	lock.Sync()
	cache := &chunkCache{dir: abs, lock: lock, state: resumeManifest{Version: ProtocolVersion, Object: m, Completed: make([]bool, len(m.ChunkSHA256))}}
	ok := false
	defer func() {
		if !ok {
			cache.close()
		}
	}()
	old, err := regularOpen(filepath.Join(abs, "resume.json"))
	if err == nil {
		defer old.Close()
		if !resume {
			return nil, errors.New("existing cache requires explicit resume")
		}
		var state resumeManifest
		if err := decodeJSON(old, MaxJSONBytes, &state); err != nil {
			return nil, err
		}
		if state.Version != ProtocolVersion || !sameObject(state.Object, m) || len(state.Completed) != len(m.ChunkSHA256) {
			return nil, errors.New("resume manifest is fenced to a different object, ETag or chunk geometry")
		}
		cache.state = state
		// Windows cannot replace a file while the validated source handle is
		// still open. Close it before the first manifest publication.
		if err := old.Close(); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	} else if resume {
		return nil, errors.New("resume manifest does not exist")
	}
	// Every supposedly completed chunk is authenticated again before it is reused.
	for i, complete := range cache.state.Completed {
		if complete && !cache.validChunk(i) {
			cache.state.Completed[i] = false
		}
	}
	if err := cache.saveLocked(); err != nil {
		return nil, err
	}
	ok = true
	return cache, nil
}

func (c *chunkCache) chunkPath(i int) string {
	return filepath.Join(c.dir, fmt.Sprintf("chunk-%06d.bin", i))
}
func (c *chunkCache) validChunk(i int) bool {
	f, err := regularOpen(c.chunkPath(i))
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() != c.state.Object.chunkLength(i) {
		return false
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, c.state.Object.chunkLength(i)+1))
	return err == nil && n == c.state.Object.chunkLength(i) && hex.EncodeToString(h.Sum(nil)) == c.state.Object.ChunkSHA256[i]
}

func replaceJSON(filename string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := filename + ".tmp"
	// The caller owns the exclusive cache writer lock. Only fixed, internal names are used.
	if err := os.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		f.Close()
		if !ok {
			os.Remove(tmp)
		}
	}()
	if _, err = f.Write(b); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = replaceFile(tmp, filename); err != nil {
		return err
	}
	ok = true
	return nil
}

func (c *chunkCache) saveLocked() error {
	return replaceJSON(filepath.Join(c.dir, "resume.json"), c.state)
}
func (c *chunkCache) complete(i int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.Completed[i]
}
func (c *chunkCache) completedCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, v := range c.state.Completed {
		if v {
			n++
		}
	}
	return n
}
func (c *chunkCache) store(i int, b []byte) error {
	m := c.state.Object
	if int64(len(b)) != m.chunkLength(i) {
		return errors.New("chunk length mismatch")
	}
	sum := sha256.Sum256(b)
	if hex.EncodeToString(sum[:]) != m.ChunkSHA256[i] {
		return errors.New("chunk integrity mismatch")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return os.ErrClosed
	}
	if c.state.Completed[i] {
		return nil
	}
	dest := c.chunkPath(i)
	tmp := dest + ".tmp"
	if err := os.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		f.Close()
		if !ok {
			os.Remove(tmp)
		}
	}()
	if _, err = f.Write(b); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = replaceFile(tmp, dest); err != nil {
		return err
	}
	ok = true
	c.state.Completed[i] = true
	if err = c.saveLocked(); err != nil {
		c.state.Completed[i] = false
		return err
	}
	return nil
}
func (c *chunkCache) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	if c.lock != nil {
		c.lock.Close()
		os.Remove(filepath.Join(c.dir, "writer.lock"))
	}
}

// A reader verifies cached content again during final assembly, with constant memory.
type cacheReader struct {
	cache     *chunkCache
	next      int
	current   *os.File
	remaining int64
	hash      hash.Hash
}

func (c *chunkCache) reader() io.ReadCloser { return &cacheReader{cache: c} }
func (r *cacheReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if r.current == nil {
			if r.next >= len(r.cache.state.Object.ChunkSHA256) {
				return 0, io.EOF
			}
			f, err := regularOpen(r.cache.chunkPath(r.next))
			if err != nil {
				return 0, err
			}
			r.current = f
			r.remaining = r.cache.state.Object.chunkLength(r.next)
			r.hash = sha256.New()
		}
		if r.remaining == 0 {
			var extra [1]byte
			n, err := r.current.Read(extra[:])
			r.current.Close()
			r.current = nil
			if n != 0 || err != io.EOF || hex.EncodeToString(r.hash.Sum(nil)) != r.cache.state.Object.ChunkSHA256[r.next] {
				return 0, errors.New("cached chunk changed during final read")
			}
			r.next++
			continue
		}
		if int64(len(p)) > r.remaining {
			p = p[:int(r.remaining)]
		}
		n, err := r.current.Read(p)
		if n > 0 {
			r.hash.Write(p[:n])
			r.remaining -= int64(n)
		}
		if err == io.EOF {
			if r.remaining != 0 {
				return n, io.ErrUnexpectedEOF
			}
			return n, nil
		}
		if n == 0 && err == nil {
			return 0, io.ErrNoProgress
		}
		return n, err
	}
}
func (r *cacheReader) Close() error {
	if r.current != nil {
		return r.current.Close()
	}
	return nil
}
