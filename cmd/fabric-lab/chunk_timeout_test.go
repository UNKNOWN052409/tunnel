package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/internal/realitylab"
)

type cliChunkPartialBody struct {
	http.ResponseWriter
	ctx     context.Context
	flushed chan<- struct{}
	release <-chan struct{}
}

func (w *cliChunkPartialBody) Write(p []byte) (int, error) {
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

type cliChunkFixture struct {
	args          []string
	data          []byte
	output        string
	flushed       <-chan struct{}
	healthyChunks *atomic.Int64
}

func newCLIChunkFixture(t *testing.T) cliChunkFixture {
	t.Helper()
	dir := t.TempDir()
	data := make([]byte, 64<<10)
	for i := range data {
		data[i] = byte(i)
	}
	datasetPath := filepath.Join(dir, "dataset.bin")
	secretPath := filepath.Join(dir, "secret")
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(datasetPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretPath, []byte(strings.Repeat("c", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	dataset, err := realitylab.OpenDataset(context.Background(), datasetPath, int64(len(data)), realitylab.DefaultMaxObject)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dataset.Close() })
	origin, err := realitylab.NewServer(dataset, realitylab.ServerConfig{SecretFile: secretPath, MaxConcurrent: 8})
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan struct{}, 1)
	release := make(chan struct{})
	stalled := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chunk" {
			origin.ServeHTTP(&cliChunkPartialBody{ResponseWriter: w, ctx: r.Context(), flushed: flushed, release: release}, r)
			return
		}
		origin.ServeHTTP(w, r)
	}))
	stalled.TLS = &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}
	stalled.EnableHTTP2 = false
	stalled.StartTLS()
	t.Cleanup(stalled.Close)
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: stalled.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	healthyChunks := &atomic.Int64{}
	healthy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chunk" {
			healthyChunks.Add(1)
		}
		origin.ServeHTTP(w, r)
	}))
	healthy.TLS = stalled.TLS.Clone()
	healthy.EnableHTTP2 = false
	healthy.StartTLS()
	t.Cleanup(healthy.Close)
	// Unblock the deliberate fault before either server waits for handlers.
	t.Cleanup(func() { close(release) })
	outputDir := t.TempDir()
	want := sha256.Sum256(data)
	args := []string{
		"run", "--endpoints", stalled.URL + "," + healthy.URL,
		"--ca", caPath, "--secret-file", secretPath,
		"--hypothesis", "H2", "--workload", "full", "--reps", "1",
		"--expected-sha256", hex.EncodeToString(want[:]),
		"--request-timeout", "8s", "--setup-timeout", "8s", "--run-timeout", "10s",
		"--concurrency", "1", "--attempts", "2",
		"--cache-dir", filepath.Join(dir, "cache"), "--output-dir", outputDir,
	}
	return cliChunkFixture{args, data, filepath.Join(outputDir, "r001-H2.bin"), flushed, healthyChunks}
}

func TestRunChunkTimeoutFlagControlsPartialBodyFailover(t *testing.T) {
	fixture := newCLIChunkFixture(t)
	// A missing ClientConfig assignment leaves the 15s default in effect,
	// consumes the 10s run budget and fails instead of reaching the other origin.
	args := append(fixture.args, "--chunk-timeout", "2s")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := execute(ctx, args); err != nil {
		t.Fatalf("explicit CLI chunk budget must allow alternate-origin recovery: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatal("chunk failover exhausted the caller budget")
	}
	select {
	case <-fixture.flushed:
	default:
		t.Fatal("first origin never flushed its valid partial chunk")
	}
	if got := fixture.healthyChunks.Load(); got != 1 {
		t.Fatalf("healthy origin chunk requests = %d; want one complete retry", got)
	}
	output, err := os.ReadFile(fixture.output)
	if err != nil || !bytes.Equal(output, fixture.data) {
		t.Fatalf("CLI did not publish the exact independently supplied object: %v", err)
	}
	want := sha256.Sum256(fixture.data)
	if got := sha256.Sum256(output); got != want {
		t.Fatalf("CLI output SHA256 = %x; want %x", got, want)
	}
}

func TestRunChunkTimeoutFlagRejectsInvalidDuration(t *testing.T) {
	fixture := newCLIChunkFixture(t)
	for _, tc := range []struct {
		value string
		want  string
	}{
		{"not-a-duration", "invalid value"},
		{"-1s", "chunk timeout is outside bounds"},
		{"1ns", "chunk timeout is outside bounds"},
		{"10m0.000000001s", "chunk timeout is outside bounds"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			args := append(append([]string{}, fixture.args...), "--chunk-timeout", tc.value)
			// Validation must report the flag/config error before any request;
			// a canceled caller makes accidentally accepted input fail promptly.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := execute(ctx, args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("chunk-timeout=%q error = %v; want %q", tc.value, err, tc.want)
			}
		})
	}
	if fixture.healthyChunks.Load() != 0 {
		t.Fatal("invalid configuration issued a chunk request")
	}
	select {
	case <-fixture.flushed:
		t.Fatal("invalid configuration reached the stalled chunk handler")
	default:
	}
}
