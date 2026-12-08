package realitylab

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type RunConfig struct {
	Hypothesis            string
	Workload              string
	ExpectedSHA256        string
	ExpectedQueryDigest   string
	Plan                  Plan
	OutputPath            string
	CacheDir              string
	Resume                bool
	CheckpointAfterChunks int
}

type Result struct {
	Mode                                  string               `json:"mode"`
	Hypothesis                            string               `json:"hypothesis"`
	Workload                              string               `json:"workload"`
	Correct                               bool                 `json:"correct"`
	Validation                            string               `json:"validation"`
	Error                                 string               `json:"error,omitempty"`
	StartedAt                             time.Time            `json:"started_at"`
	EndedAt                               time.Time            `json:"ended_at"`
	ElapsedNanoseconds                    int64                `json:"elapsed_ns"`
	ClientCPUSeconds                      *float64             `json:"client_process_cpu_seconds"`
	ServerCPUSeconds                      *float64             `json:"server_cpu_seconds"`
	CPUProvenance                         string               `json:"cpu_provenance"`
	Manifest                              *Manifest            `json:"manifest"`
	DataSHA256                            string               `json:"data_sha256,omitempty"`
	Query                                 *QueryResult         `json:"query,omitempty"`
	OutputPath                            string               `json:"output_path,omitempty"`
	Endpoints                             []EndpointCheck      `json:"endpoints"`
	Requests                              []RequestMeasurement `json:"requests"`
	Bytes                                 ByteMeasurement      `json:"bytes"`
	DataResponseBodyBytes                 int64                `json:"data_response_body_bytes"`
	Retries                               int                  `json:"retries"`
	HTTPTransportConnectionReacquisitions int                  `json:"http_transport_connection_reacquisitions"`
	RetryProvenance                       string               `json:"retry_provenance"`
	ResumedChunks                         int                  `json:"resumed_chunks"`
	NewlyVerifiedChunks                   int                  `json:"newly_verified_chunks"`
	PeakConcurrentChunkRequests           int64                `json:"peak_concurrent_chunk_requests"`
	ChunkBufferBudgetBytes                int64                `json:"chunk_buffer_budget_bytes"`
	PhysicalPathIndependence              string               `json:"physical_path_independence"`
	ConnectionProvenance                  string               `json:"connection_provenance"`
}

func (c *Client) Run(ctx context.Context, cfg RunConfig) (result Result, err error) {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	c.Close()
	defer c.Close()
	start := time.Now()
	cpuStart, cpuErr := processCPU()
	o := &observation{}
	result = Result{Mode: "prototype", Hypothesis: cfg.Hypothesis, Workload: cfg.Workload, StartedAt: start.UTC(), RetryProvenance: "retries counts explicit idempotent chunk attempts beyond the first; HTTP transport connection reacquisitions are separate; neither measures TCP retransmissions", Endpoints: []EndpointCheck{}, CPUProvenance: "process CPU delta when supported; includes all activity in this client process and is valid only for serial runs; server CPU unknown", PhysicalPathIndependence: "unknown: separate authenticated connections and endpoint addresses do not establish disjoint physical paths", ConnectionProvenance: "HTTP/1.1 TLS 1.3 pool per endpoint; idle pools cleared at each serial Run boundary; connections may be reused only within a run; reuse and socket addresses recorded per request"}
	defer func() {
		result.EndedAt = time.Now().UTC()
		result.ElapsedNanoseconds = time.Since(start).Nanoseconds()
		cpuEnd, e := processCPU()
		if cpuErr == nil && e == nil && cpuEnd >= cpuStart {
			x := cpuEnd - cpuStart
			result.ClientCPUSeconds = &x
		}
		result.Requests, result.Bytes = o.results()
		for _, r := range result.Requests {
			if r.ConnectionAcquisitions > 1 {
				result.HTTPTransportConnectionReacquisitions += r.ConnectionAcquisitions - 1
			}
			if r.Operation == "object" || r.Operation == "chunk" || (r.Operation == "query-full") {
				result.DataResponseBodyBytes += r.ResponseBodyBytesRead
			}
		}
		if err != nil {
			result.Correct = false
			result.Error = err.Error()
		}
	}()
	if cfg.Hypothesis != "H1" && cfg.Hypothesis != "H2" && cfg.Hypothesis != "H3" {
		return result, errors.New("hypothesis must be H1, H2 or H3")
	}
	if cfg.Workload != "full" && cfg.Workload != "query" {
		return result, errors.New("workload must be full or query")
	}
	if cfg.CheckpointAfterChunks < 0 || (cfg.CheckpointAfterChunks > 0 && cfg.Hypothesis != "H2") {
		return result, errors.New("checkpoint count is only supported by H2")
	}
	if cfg.ExpectedQueryDigest != "" && !validDigest(cfg.ExpectedQueryDigest) {
		return result, errors.New("invalid expected query digest")
	}
	m, eligible, checks, e := c.discover(ctx, o, cfg.ExpectedSHA256)
	result.Endpoints = checks
	if e != nil {
		return result, e
	}
	result.Manifest = &m
	plan := cfg.Plan
	plan.Version = ProtocolVersion
	plan.ObjectSHA256 = m.ObjectSHA256
	if cfg.Workload == "full" {
		plan.Operation = "full"
	} else {
		plan.Operation = "byte-stats"
	}
	if e := plan.Validate(m); e != nil {
		return result, e
	}
	switch cfg.Hypothesis {
	case "H1":
		err = c.sequential(ctx, o, cfg, m, eligible, plan, &result, false)
	case "H2":
		err = c.striped(ctx, o, cfg, m, eligible, plan, &result)
	case "H3":
		if cfg.Workload == "full" {
			err = c.sequential(ctx, o, cfg, m, eligible, plan, &result, true)
		} else {
			err = c.remoteQuery(ctx, o, cfg, m, eligible, plan, &result)
		}
	}
	if err != nil {
		return result, err
	}
	if cfg.Workload == "full" {
		result.Correct = result.DataSHA256 == m.ObjectSHA256
		result.Validation = "complete object SHA256 equals independently supplied object SHA256"
	} else {
		if result.Query == nil {
			return result, errors.New("query result is missing")
		}
		if err = result.Query.Validate(m, plan); err != nil {
			return result, err
		}
		if cfg.ExpectedQueryDigest == "" {
			if cfg.Hypothesis == "H3" {
				result.Correct = false
				result.Validation = "canonical result validated; independent local comparison is still required"
			} else {
				result.Correct = true
				result.Validation = "exact local query over fully SHA256-verified object; independent reference result not supplied"
			}
		} else {
			result.Correct = result.Query.Digest == cfg.ExpectedQueryDigest
			result.Validation = "canonical result digest compared with independently supplied exact local query digest"
			if !result.Correct {
				return result, errors.New("query differs from exact local reference")
			}
		}
	}
	return result, nil
}

func (c *Client) sequential(ctx context.Context, o *observation, cfg RunConfig, m Manifest, eligible []int, plan Plan, result *Result, remoteFull bool) error {
	ep := eligible[0]
	method, route, operation := http.MethodGet, "/v1/object", "object"
	body := []byte(nil)
	if remoteFull {
		method, route, operation = http.MethodPost, "/v1/query", "query-full"
		body, _ = json.Marshal(plan)
	}
	resp, rec, err := c.request(ctx, o, ep, method, route, operation, nil, 1, &m, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err = verifyResponse(resp, m); err == nil && resp.ContentLength != m.Size {
		err = errors.New("object Content-Length mismatch")
	}
	if err != nil {
		responseError(resp, rec, err)
		return err
	}
	if cfg.Workload == "query" {
		q, err := Evaluate(ctx, io.LimitReader(resp.Body, m.Size+1), m, plan)
		if err != nil {
			responseError(resp, rec, err)
			return err
		}
		result.Query = &q
		result.DataSHA256 = m.ObjectSHA256
		return nil
	}
	digest, output, err := writeObject(ctx, resp.Body, m, cfg.OutputPath)
	if err != nil {
		responseError(resp, rec, err)
		return err
	}
	result.DataSHA256 = digest
	result.OutputPath = output
	return nil
}

func (c *Client) remoteQuery(ctx context.Context, o *observation, cfg RunConfig, m Manifest, eligible []int, plan Plan, result *Result) error {
	body, _ := json.Marshal(plan)
	resp, rec, err := c.request(ctx, o, eligible[0], http.MethodPost, "/v1/query", "query", nil, 1, &m, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err = verifyResponse(resp, m); err != nil {
		responseError(resp, rec, err)
		return err
	}
	var q QueryResult
	if err = decodeJSON(resp.Body, 8192, &q); err != nil {
		responseError(resp, rec, err)
		return err
	}
	if err = q.Validate(m, plan); err != nil {
		responseError(resp, rec, err)
		return err
	}
	result.Query = &q
	result.DataSHA256 = m.ObjectSHA256
	return nil
}

func writeObject(ctx context.Context, src io.Reader, m Manifest, output string) (string, string, error) {
	var f *os.File
	var tmp string
	var err error
	if output != "" {
		abs, e := filepath.Abs(output)
		if e != nil {
			return "", "", e
		}
		output = abs
		if _, e = os.Lstat(output); e == nil || !os.IsNotExist(e) {
			return "", "", errors.New("output already exists or is inaccessible")
		}
		f, err = os.CreateTemp(filepath.Dir(output), ".fabric-lab-object-*")
		if err != nil {
			return "", "", err
		}
		tmp = f.Name()
		defer func() { f.Close(); os.Remove(tmp) }()
	}
	h := sha256.New()
	dst := io.Writer(h)
	if f != nil {
		dst = io.MultiWriter(h, f)
	}
	buf := make([]byte, 64<<10)
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return "", "", err
		}
		n, e := src.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > m.Size {
				return "", "", errors.New("object exceeds advertised size")
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				return "", "", err
			}
		}
		if e == io.EOF {
			break
		}
		if e != nil {
			return "", "", e
		}
		if n == 0 {
			return "", "", io.ErrNoProgress
		}
	}
	digest := hex.EncodeToString(h.Sum(nil))
	if total != m.Size || digest != m.ObjectSHA256 {
		return "", "", errors.New("final object SHA256 or size mismatch")
	}
	if f != nil {
		if err := f.Sync(); err != nil {
			return "", "", err
		}
		if err := f.Close(); err != nil {
			return "", "", err
		}
		// Linking publishes atomically without replacing an existing operator file.
		if err := os.Link(tmp, output); err != nil {
			return "", "", err
		}
	}
	return digest, output, nil
}

type stripeState struct {
	active       atomic.Int64
	peak         atomic.Int64
	retries      atomic.Int64
	completed    atomic.Int64
	pathFailures []atomic.Int64
}

func (c *Client) striped(ctx context.Context, o *observation, cfg RunConfig, m Manifest, eligible []int, plan Plan, result *Result) error {
	cache, err := openCache(cfg.CacheDir, m, cfg.Resume)
	if err != nil {
		return err
	}
	defer cache.close()
	result.ResumedChunks = cache.completedCount()
	workers := c.concurrency
	if workers > len(m.ChunkSHA256) {
		workers = len(m.ChunkSHA256)
	}
	if workers < 1 {
		workers = 1
	}
	// Each worker retains at most one verified chunk plus a 64 KiB hash/HTTP allowance.
	if int64(workers)*(m.ChunkSize+(64<<10)) > c.maxMemory {
		return errors.New("configured chunk workers exceed explicit memory budget")
	}
	result.ChunkBufferBudgetBytes = int64(workers) * (m.ChunkSize + (64 << 10))
	todo := make([]int, 0, len(m.ChunkSHA256))
	for i := range m.ChunkSHA256 {
		if !cache.complete(i) {
			todo = append(todo, i)
		}
	}
	checkpoint := false
	if cfg.CheckpointAfterChunks > 0 && len(todo) > cfg.CheckpointAfterChunks {
		todo = todo[:cfg.CheckpointAfterChunks]
		checkpoint = true
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	state := &stripeState{pathFailures: make([]atomic.Int64, len(eligible))}
	jobs := make(chan int)
	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-workCtx.Done():
					return
				case index, ok := <-jobs:
					if !ok {
						return
					}
					if err := c.fetchChunk(workCtx, o, m, eligible, index, cache, state); err != nil {
						errOnce.Do(func() { firstErr = err; cancel() })
						return
					}
					state.completed.Add(1)
				}
			}
		}()
	}
feed:
	for _, index := range todo {
		select {
		case <-workCtx.Done():
			break feed
		case jobs <- index:
		}
	}
	close(jobs)
	wg.Wait()
	result.Retries = int(state.retries.Load())
	result.NewlyVerifiedChunks = int(state.completed.Load())
	result.PeakConcurrentChunkRequests = state.peak.Load()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if checkpoint {
		return ErrCheckpoint
	}
	reader := cache.reader()
	defer reader.Close()
	if cfg.Workload == "query" {
		q, err := Evaluate(ctx, reader, m, plan)
		if err != nil {
			return err
		}
		result.Query = &q
		result.DataSHA256 = m.ObjectSHA256
		return nil
	}
	digest, output, err := writeObject(ctx, reader, m, cfg.OutputPath)
	if err != nil {
		return err
	}
	result.DataSHA256 = digest
	result.OutputPath = output
	return nil
}

func (c *Client) fetchChunk(ctx context.Context, o *observation, m Manifest, eligible []int, index int, cache *chunkCache, state *stripeState) error {
	start := index % len(eligible)
	previous := -1
	var last error
	for attempt := 0; attempt < c.attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		choice := start
		if previous >= 0 {
			choice = (previous + 1) % len(eligible)
		}
		// Prefer an endpoint that has not failed yet; retries always try another eligible origin when available.
		if attempt == 0 {
			best := choice
			for n := 1; n < len(eligible); n++ {
				candidate := (start + n) % len(eligible)
				if state.pathFailures[candidate].Load() < state.pathFailures[best].Load() {
					best = candidate
				}
			}
			choice = best
		}
		previous = choice
		if attempt > 0 {
			state.retries.Add(1)
		}
		ep := eligible[choice]
		active := state.active.Add(1)
		for old := state.peak.Load(); active > old && !state.peak.CompareAndSwap(old, active); old = state.peak.Load() {
		}
		err := c.oneChunk(ctx, o, m, ep, index, attempt+1, cache)
		state.active.Add(-1)
		if err == nil {
			return nil
		}
		last = err
		state.pathFailures[choice].Add(1)
	}
	return fmt.Errorf("chunk %d exhausted %d attempts: %w", index, c.attempts, last)
}

func (c *Client) oneChunk(ctx context.Context, o *observation, m Manifest, ep, index, attempt int, cache *chunkCache) error {
	n := index
	resp, rec, err := c.request(ctx, o, ep, http.MethodGet, "/v1/chunk?index="+strconv.Itoa(index), "chunk", &n, attempt, &m, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	length := m.chunkLength(index)
	wantRange := fmt.Sprintf("bytes %d-%d/%d", int64(index)*m.ChunkSize, int64(index)*m.ChunkSize+length-1, m.Size)
	if err = verifyResponse(resp, m); err == nil && (resp.ContentLength != length || resp.Header.Get("X-Fabric-Lab-Chunk-SHA256") != m.ChunkSHA256[index] || resp.Header.Get("Content-Range") != wantRange) {
		err = errors.New("chunk response identity, range or length mismatch")
	}
	if err != nil {
		responseError(resp, rec, err)
		return err
	}
	data := make([]byte, int(length))
	_, err = io.ReadFull(resp.Body, data)
	if err == nil {
		var extra [1]byte
		n, e := resp.Body.Read(extra[:])
		if n != 0 || e != io.EOF {
			err = errors.New("chunk body has trailing data or no final boundary")
		}
	}
	if err == nil {
		err = cache.store(index, data)
	}
	if err != nil {
		responseError(resp, rec, err)
	}
	return err
}
