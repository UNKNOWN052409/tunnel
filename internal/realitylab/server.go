package realitylab

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type Faults struct {
	DelayBeforeBody   time.Duration `json:"delay_before_body_ns"`
	DelayPerWrite     time.Duration `json:"delay_per_write_ns"`
	DropAfterBytes    int64         `json:"drop_after_bytes"`
	DropFirstRequests int64         `json:"drop_first_data_requests"`
	CorruptChunk      *int          `json:"corrupt_chunk,omitempty"`
}

type ServerConfig struct {
	SecretFile    string
	RequireMTLS   bool
	MaxConcurrent int
	Faults        Faults
}

type ServerStats struct {
	Scope                    string    `json:"scope"`
	StartedAt                time.Time `json:"started_at"`
	ObservedAt               time.Time `json:"observed_at"`
	Requests                 int64     `json:"requests"`
	ActiveRequests           int64     `json:"active_requests"`
	PeakActiveRequests       int64     `json:"peak_active_requests"`
	RequestBodyBytesRead     int64     `json:"request_body_bytes_read"`
	ResponseBodyBytesWritten int64     `json:"response_body_bytes_written"`
	DataRequests             int64     `json:"data_requests"`
}

type Server struct {
	dataset       *Dataset
	secret        []byte
	requireMTLS   bool
	slots         chan struct{}
	faults        Faults
	faultLabel    string
	started       time.Time
	requests      atomic.Int64
	active        atomic.Int64
	peak          atomic.Int64
	requestBytes  atomic.Int64
	responseBytes atomic.Int64
	dataRequests  atomic.Int64
}

func NewServer(dataset *Dataset, cfg ServerConfig) (*Server, error) {
	if dataset == nil {
		return nil, errors.New("dataset is required")
	}
	if err := dataset.check(); err != nil {
		return nil, err
	}
	if cfg.SecretFile == "" && !cfg.RequireMTLS {
		return nil, errors.New("a secret file or verified mTLS is required")
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = 8
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > MaxConcurrency {
		return nil, errors.New("invalid server concurrency")
	}
	f := cfg.Faults
	if f.CorruptChunk != nil {
		index := *f.CorruptChunk
		f.CorruptChunk = &index
	}
	if f.DelayBeforeBody < 0 || f.DelayPerWrite < 0 || f.DelayBeforeBody > time.Minute || f.DelayPerWrite > time.Minute || f.DropAfterBytes < 0 || f.DropFirstRequests < 0 || (f.DropFirstRequests > 0 && f.DropAfterBytes == 0) {
		return nil, errors.New("invalid controlled fault configuration")
	}
	if f.CorruptChunk != nil && (*f.CorruptChunk < 0 || *f.CorruptChunk >= len(dataset.manifest.ChunkSHA256)) {
		return nil, errors.New("corrupt chunk outside dataset")
	}
	secret := []byte(nil)
	var err error
	if cfg.SecretFile != "" {
		secret, err = LoadSecretFile(cfg.SecretFile)
		if err != nil {
			return nil, err
		}
	}
	label, _ := json.Marshal(f)
	return &Server{dataset: dataset, secret: secret, requireMTLS: cfg.RequireMTLS, slots: make(chan struct{}, cfg.MaxConcurrent), faults: f, faultLabel: string(label), started: time.Now().UTC()}, nil
}

func (s *Server) Stats() ServerStats {
	return ServerStats{Scope: "cumulative HTTP handler counters in this server process; not a per-run wire measurement", StartedAt: s.started, ObservedAt: time.Now().UTC(), Requests: s.requests.Load(), ActiveRequests: s.active.Load(), PeakActiveRequests: s.peak.Load(), RequestBodyBytesRead: s.requestBytes.Load(), ResponseBodyBytesWritten: s.responseBytes.Load(), DataRequests: s.dataRequests.Load()}
}

type measuredWriter struct {
	http.ResponseWriter
	bytes *atomic.Int64
}

func (w *measuredWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes.Add(int64(n))
	return n, err
}
func (w *measuredWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	mw := &measuredWriter{ResponseWriter: w, bytes: &s.responseBytes}
	w = mw
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Fabric-Lab-Mode", "prototype")
	w.Header().Set("X-Fabric-Lab-Controlled-Faults", s.faultLabel)
	w.Header().Set("X-Fabric-Lab-Request-Body-Bytes-Read", "0")
	if !authenticated(r, s.secret, s.requireMTLS) {
		http.Error(w, "authenticated TLS 1.3 is required", http.StatusUnauthorized)
		return
	}
	if r.URL.RawPath != "" || strings.Contains(r.URL.EscapedPath(), "%") || (r.URL.Path != "/v1/chunk" && r.URL.RawQuery != "") {
		http.Error(w, "invalid protocol path", http.StatusBadRequest)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		http.Error(w, "prototype request limit", http.StatusServiceUnavailable)
		return
	}
	active := s.active.Add(1)
	defer s.active.Add(-1)
	for old := s.peak.Load(); active > old && !s.peak.CompareAndSwap(old, active); old = s.peak.Load() {
	}
	if err := s.dataset.check(); err != nil {
		http.Error(w, "dataset is no longer immutable", http.StatusConflict)
		return
	}
	m := s.dataset.manifest
	w.Header().Set("ETag", m.ETag)
	w.Header().Set("X-Fabric-Lab-Object-SHA256", m.ObjectSHA256)
	switch r.URL.Path {
	case "/v1/manifest":
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		writeJSON(w, m)
	case "/v1/stats":
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		writeJSON(w, s.Stats())
	case "/v1/object":
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		if !s.fenced(w, r) {
			return
		}
		s.sendObject(w, r)
	case "/v1/chunk":
		if r.Method != http.MethodGet {
			methodError(w)
			return
		}
		if !s.fenced(w, r) {
			return
		}
		q, err := parseChunkIndex(r, len(m.ChunkSHA256))
		if err != nil {
			http.Error(w, "invalid chunk index", http.StatusBadRequest)
			return
		}
		b, err := s.dataset.readChunk(r.Context(), q, make([]byte, int(m.ChunkSize)))
		if err != nil {
			http.Error(w, "chunk integrity failure", http.StatusConflict)
			return
		}
		if s.faults.CorruptChunk != nil && q == *s.faults.CorruptChunk && len(b) > 0 {
			b[0] ^= 0x80
		}
		w.Header().Set("X-Fabric-Lab-Chunk-SHA256", m.ChunkSHA256[q])
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", int64(q)*m.ChunkSize, int64(q)*m.ChunkSize+int64(len(b))-1, m.Size))
		s.sendData(w, r, bytesReader(b), int64(len(b)))
	case "/v1/query":
		if r.Method != http.MethodPost {
			methodError(w)
			return
		}
		if !s.fenced(w, r) {
			return
		}
		body, err := readBounded(r.Body, 4096)
		s.requestBytes.Add(int64(len(body)))
		w.Header().Set("X-Fabric-Lab-Request-Body-Bytes-Read", strconv.Itoa(len(body)))
		if err != nil {
			http.Error(w, "plan body exceeds limit", http.StatusRequestEntityTooLarge)
			return
		}
		var plan Plan
		if err := decodeJSON(bytesReader(body), 4096, &plan); err != nil {
			http.Error(w, "invalid typed plan", http.StatusBadRequest)
			return
		}
		if err := plan.Validate(m); err != nil {
			http.Error(w, "plan object or operation rejected", http.StatusPreconditionFailed)
			return
		}
		if plan.Operation == "full" {
			s.sendObject(w, r)
			return
		}
		start := time.Now()
		result, err := Evaluate(r.Context(), s.dataset.reader(r.Context()), m, plan)
		if err != nil {
			http.Error(w, "query integrity failure", http.StatusConflict)
			return
		}
		w.Header().Set("X-Fabric-Lab-Server-Query-Nanoseconds", strconv.FormatInt(time.Since(start).Nanoseconds(), 10))
		writeJSON(w, result)
	default:
		http.NotFound(w, r)
	}
}

func parseChunkIndex(r *http.Request, count int) (int, error) {
	q, err := strings.CutPrefix(r.URL.RawQuery, "index=")
	if !err || strings.ContainsAny(q, "&;+- %") || q == "" {
		return 0, errors.New("invalid query")
	}
	i, e := strconv.Atoi(q)
	if e != nil || i < 0 || i >= count || strconv.Itoa(i) != q {
		return 0, errors.New("invalid index")
	}
	return i, nil
}
func methodError(w http.ResponseWriter) {
	http.Error(w, "method is not supported", http.StatusMethodNotAllowed)
}
func writeJSON(w http.ResponseWriter, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "encoding failure", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.Write(b)
}

func (s *Server) fenced(w http.ResponseWriter, r *http.Request) bool {
	if r.Header.Get("If-Match") != s.dataset.manifest.ETag || r.Header.Get("X-Fabric-Lab-Object-SHA256") != s.dataset.manifest.ObjectSHA256 {
		http.Error(w, "object fence is required or changed", http.StatusPreconditionFailed)
		return false
	}
	return true
}

func (s *Server) sendObject(w http.ResponseWriter, r *http.Request) {
	src := s.dataset.reader(r.Context())
	if s.faults.CorruptChunk != nil {
		src = &corruptReader{src: src, at: int64(*s.faults.CorruptChunk) * s.dataset.manifest.ChunkSize}
	}
	s.sendData(w, r, src, s.dataset.manifest.Size)
}

type corruptReader struct {
	src        io.Reader
	at, offset int64
}

func (c *corruptReader) Read(p []byte) (int, error) {
	n, err := c.src.Read(p)
	if c.at >= c.offset && c.at < c.offset+int64(n) {
		p[int(c.at-c.offset)] ^= 0x80
	}
	c.offset += int64(n)
	return n, err
}

func (s *Server) sendData(w http.ResponseWriter, r *http.Request, src io.Reader, size int64) {
	number := s.dataRequests.Add(1)
	drop := number <= s.faults.DropFirstRequests && s.faults.DropAfterBytes < size
	if err := waitContext(r.Context(), s.faults.DelayBeforeBody); err != nil {
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	limit := size
	if drop {
		limit = s.faults.DropAfterBytes
	}
	buf := make([]byte, 64<<10)
	remaining := limit
	for remaining > 0 {
		if err := waitContext(r.Context(), s.faults.DelayPerWrite); err != nil {
			return
		}
		n := int64(len(buf))
		if n > remaining {
			n = remaining
		}
		got, err := io.ReadFull(src, buf[:int(n)])
		if got > 0 {
			written, writeErr := w.Write(buf[:got])
			remaining -= int64(written)
			if writeErr != nil || written != got {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
	}
	if drop {
		panic(http.ErrAbortHandler)
	}
	if err := r.Context().Err(); err != nil {
		return
	}
	// Content-Length and the verified reader establish the exact object boundary.
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return b, err
	}
	if int64(len(b)) > limit {
		return b, errors.New("body exceeds limit")
	}
	return b, nil
}

func ServerHTTP(handler http.Handler, tlsConfig *tls.Config) *http.Server {
	return &http.Server{Handler: handler, TLSConfig: tlsConfig, TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){}, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 2 * time.Minute, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
}
