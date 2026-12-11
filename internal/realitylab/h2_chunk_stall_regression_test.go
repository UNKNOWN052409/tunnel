package realitylab

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// Keep the real authenticated handler's identity, length and chunk-hash headers,
// but flush only one byte of its body before waiting for cancellation.
type h2ChunkStallWriter struct {
	http.ResponseWriter
	ctx     context.Context
	flushed chan<- struct{}
	release <-chan struct{}
}

func (w *h2ChunkStallWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n, err := w.ResponseWriter.Write(p[:1])
	if err != nil {
		return n, err
	}
	w.ResponseWriter.(http.Flusher).Flush()
	select {
	case w.flushed <- struct{}{}:
	default:
	}
	select {
	case <-w.ctx.Done():
		return n, w.ctx.Err()
	case <-w.release:
		return n, context.Canceled
	}
}

func h2ChunkStallServers(t *testing.T, f *labFixture) (*httptest.Server, *httptest.Server, <-chan struct{}) {
	t.Helper()
	origin, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile, MaxConcurrent: 8})
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan struct{}, 1)
	release := make(chan struct{})
	stalled := deadlineTLSServer(t, f, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chunk" {
			origin.ServeHTTP(&h2ChunkStallWriter{ResponseWriter: w, ctx: r.Context(), flushed: flushed, release: release}, r)
			return
		}
		origin.ServeHTTP(w, r)
	}), nil)
	healthy, _ := f.server(t, Faults{}, false, nil)
	// Registered last so even a failed assertion releases the handler before
	// httptest.Server.Close waits for its active connections.
	t.Cleanup(func() { close(release) })
	return stalled, healthy, flushed
}

func TestH2PartialBodyStallRetriesHealthyOrigin(t *testing.T) {
	for _, tc := range []struct {
		name  string
		chunk time.Duration
		body  time.Duration
	}{
		{"chunk-budget", 2 * time.Second, 30 * time.Second},
		{"earlier-body-budget", 30 * time.Second, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, 64<<10, 64<<10)
			stalled, healthy, flushed := h2ChunkStallServers(t, f)
			client := f.client(t, []string{stalled.URL, healthy.URL}, func(cfg *ClientConfig) {
				cfg.SetupTimeout = 8 * time.Second
				cfg.ChunkTimeout = tc.chunk
				cfg.BodyTimeout = tc.body
				cfg.Concurrency = 1
				cfg.Attempts = 2
			})
			cfg := f.runConfig(t, "H2", "full")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			result, err := client.Run(ctx, cfg)
			if ctx.Err() != nil {
				t.Fatalf("chunk recovery consumed the parent run budget: %v (run error %v)", ctx.Err(), err)
			}
			if err != nil || !result.Correct {
				t.Fatalf("partial chunk must fail over to the healthy origin: %v %+v", err, result)
			}
			select {
			case <-flushed:
			default:
				t.Fatal("first origin did not flush the controlled partial chunk")
			}
			if len(result.Endpoints) != 2 || !result.Endpoints[0].Eligible || !result.Endpoints[1].Eligible {
				t.Fatalf("both authenticated manifests must remain eligible: %+v", result.Endpoints)
			}
			var chunks []RequestMeasurement
			for _, request := range result.Requests {
				if request.Operation == "chunk" {
					chunks = append(chunks, request)
				}
			}
			if len(chunks) != 2 {
				t.Fatalf("want one failed attempt and one alternate-origin attempt, got %+v", chunks)
			}
			first, second := chunks[0], chunks[1]
			for _, request := range chunks {
				if request.Status != http.StatusOK || request.TLSVersion != tls.VersionTLS13 || !request.CertificateVerified || request.Chunk == nil || *request.Chunk != 0 {
					t.Fatalf("chunk attempt lacked the expected authenticated identity: %+v", request)
				}
			}
			if first.Endpoint != stalled.URL || first.Attempt != 1 || first.ResponseBodyBytesRead != 1 || !strings.Contains(first.Error, context.DeadlineExceeded.Error()) {
				t.Fatalf("first chunk must time out after its valid partial body: %+v", first)
			}
			if second.Endpoint != healthy.URL || second.Attempt != 2 || second.Error != "" || second.ResponseBodyBytesRead != int64(len(f.data)) {
				t.Fatalf("second attempt must fetch the whole chunk from the healthy origin: %+v", second)
			}
			if result.Retries != 1 || result.NewlyVerifiedChunks != 1 || result.ResumedChunks != 0 || result.PeakConcurrentChunkRequests != 1 {
				t.Fatalf("partial body must not count as a verified chunk: %+v", result)
			}
			want := sha256.Sum256(f.data)
			if result.DataSHA256 != hex.EncodeToString(want[:]) {
				t.Fatalf("published object digest = %s; want %x", result.DataSHA256, want)
			}
			output, err := os.ReadFile(cfg.OutputPath)
			if err != nil || !bytes.Equal(output, f.data) {
				t.Fatalf("published object differs from independent local bytes: %v", err)
			}
		})
	}
}

func TestH2PartialBodyStallCallerCancellation(t *testing.T) {
	f := newFixture(t, 64<<10, 64<<10)
	stalled, healthy, flushed := h2ChunkStallServers(t, f)
	client := f.client(t, []string{stalled.URL, healthy.URL}, func(cfg *ClientConfig) {
		cfg.SetupTimeout = 8 * time.Second
		cfg.ChunkTimeout = 30 * time.Second
		cfg.BodyTimeout = 30 * time.Second
		cfg.Concurrency = 1
		cfg.Attempts = 2
	})
	cfg := f.runConfig(t, "H2", "full")
	guard, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(guard)
	defer cancel()
	type outcome struct {
		result Result
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := client.Run(ctx, cfg)
		done <- outcome{result, err}
	}()
	select {
	case <-flushed:
	case got := <-done:
		t.Fatalf("run ended before the partial-body cancellation barrier: %v", got.err)
	case <-guard.Done():
		t.Fatal("first origin did not reach the partial-body barrier")
	}
	cancel()
	select {
	case got := <-done:
		if guard.Err() != nil || !errors.Is(got.err, context.Canceled) || got.result.Correct {
			t.Fatalf("caller cancellation must win while the watchdog is live: %v (guard %v)", got.err, guard.Err())
		}
		if got.result.NewlyVerifiedChunks != 0 || got.result.Retries != 0 {
			t.Fatalf("cancellation must not verify a partial chunk or start another attempt: %+v", got.result)
		}
		for _, request := range got.result.Requests {
			if request.Operation == "chunk" && (request.Endpoint != stalled.URL || request.Attempt != 1) {
				t.Fatalf("canceled caller triggered an alternate-origin chunk: %+v", request)
			}
		}
		if _, err := os.Stat(cfg.OutputPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("canceled partial chunk published an output: %v", err)
		}
	case <-guard.Done():
		t.Fatal("partial chunk ignored caller cancellation")
	}
}

func TestH2ChunkTimeoutDefaultsAndBounds(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	client := f.client(t, []string{"https://127.0.0.1"}, nil)
	ep := client.endpoints[0]
	if ep.chunkClient.Timeout != 15*time.Second || ep.client.Timeout != 3*time.Minute || ep.setupClient != ep.client {
		t.Fatal("default chunk bound must leave full-object and legacy discovery budgets intact")
	}
	for _, invalid := range []time.Duration{-time.Second, time.Nanosecond, 10*time.Minute + time.Nanosecond} {
		cfg := ClientConfig{Endpoints: []string{"https://127.0.0.1"}, CAFile: f.caFile, SecretFile: f.secretFile, ChunkTimeout: invalid}
		got, err := NewClient(cfg)
		if got != nil {
			got.Close()
		}
		if err == nil {
			t.Fatalf("invalid chunk deadline accepted: %v", invalid)
		}
	}
}
