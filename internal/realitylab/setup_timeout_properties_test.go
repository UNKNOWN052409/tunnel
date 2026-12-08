package realitylab

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestSetupTimeoutDiscoveryOutlivesDataBudget(t *testing.T) {
	for _, phase := range []string{"headers", "body"} {
		t.Run(phase, func(t *testing.T) {
			f := newFixture(t, 4096, 4096)
			origin, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile, MaxConcurrent: 8})
			if err != nil {
				t.Fatal(err)
			}
			metadataStarted := make(chan struct{}, 1)
			dataStarted := make(chan struct{}, 1)
			flushed := make(chan struct{}, 1)
			release := make(chan struct{})
			var once sync.Once
			releaseMetadata := func() { once.Do(func() { close(release) }) }
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/manifest" {
					metadataStarted <- struct{}{}
					select {
					case <-release:
						origin.ServeHTTP(w, r)
					case <-r.Context().Done():
					}
					return
				}
				dataStarted <- struct{}{}
				if phase == "headers" {
					<-r.Context().Done()
					return
				}
				origin.ServeHTTP(&deadlineDelayedBody{ResponseWriter: w, ctx: r.Context(), delay: 30 * time.Second, flushed: flushed}, r)
			})
			s := deadlineTLSServer(t, f, handler, nil)
			t.Cleanup(releaseMetadata)
			client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) {
				cfg.RequestTimeout = time.Second
				cfg.SetupTimeout = 8 * time.Second
				cfg.BodyTimeout = 8 * time.Second
				if phase == "body" {
					cfg.BodyTimeout = time.Second
				}
			})
			ep := client.endpoints[0]
			if ep.setupClient == ep.client || ep.setupClient.Timeout != 8*time.Second || ep.transport.ResponseHeaderTimeout != time.Second || ep.transport.TLSHandshakeTimeout != time.Second {
				t.Fatal("discovery and data transports must keep independent bounds")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			type discovered struct {
				manifest Manifest
				eligible []int
				checks   []EndpointCheck
				err      error
			}
			done := make(chan discovered, 1)
			manifest := f.dataset.Manifest()
			go func() {
				m, eligible, checks, err := client.discover(ctx, &observation{}, manifest.ObjectSHA256)
				done <- discovered{m, eligible, checks, err}
			}()
			select {
			case <-metadataStarted:
			case result := <-done:
				t.Fatalf("discovery failed before metadata arrived: %v", result.err)
			case <-ctx.Done():
				t.Fatal("metadata request did not arrive")
			}
			chunk := 0
			resp, _, err := client.request(ctx, &observation{}, 0, http.MethodGet, "/v1/chunk?index=0", "chunk", &chunk, 1, &manifest, nil)
			if resp != nil {
				if err == nil {
					_, err = io.ReadAll(resp.Body)
				}
				resp.Body.Close()
			}
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() || ctx.Err() != nil {
				t.Fatalf("data %s deadline must fire independently: %v (caller %v)", phase, err, ctx.Err())
			}
			select {
			case <-dataStarted:
			default:
				t.Fatal("data request timed out before reaching the controlled handler")
			}
			if phase == "body" {
				select {
				case <-flushed:
				default:
					t.Fatal("body timeout did not follow authenticated response headers")
				}
			}
			// The data timeout, rather than a sleep, releases healthy metadata.
			releaseMetadata()
			select {
			case result := <-done:
				if result.err != nil || result.manifest.ObjectSHA256 != manifest.ObjectSHA256 || len(result.eligible) != 1 || len(result.checks) != 1 || !result.checks[0].Eligible {
					t.Fatalf("healthy metadata must survive the shorter data budget: %+v", result)
				}
			case <-ctx.Done():
				t.Fatal("discovery exceeded its bounded caller deadline")
			}
		})
	}
}

func TestSetupTimeoutMetadataBodyRemainsBounded(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	origin, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile, MaxConcurrent: 8})
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin.ServeHTTP(&deadlineDelayedBody{ResponseWriter: w, ctx: r.Context(), delay: 30 * time.Second, flushed: flushed}, r)
	})
	s := deadlineTLSServer(t, f, handler, nil)
	client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) {
		cfg.RequestTimeout = 8 * time.Second
		cfg.SetupTimeout = time.Second
		cfg.BodyTimeout = 8 * time.Second
	})
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	_, err = client.manifest(ctx, &observation{}, 0)
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() || ctx.Err() != nil {
		t.Fatalf("metadata body must respect the explicit setup deadline: %v", err)
	}
	select {
	case <-flushed:
	default:
		t.Fatal("metadata deadline fired before the controlled body wait")
	}
}

func TestSetupTimeoutCallerCancellationWins(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	started := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-r.Context().Done()
	})
	s := deadlineTLSServer(t, f, handler, nil)
	client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) { cfg.SetupTimeout = 8 * time.Second })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.manifest(ctx, &observation{}, 0)
		done <- err
	}()
	guard, stop := context.WithTimeout(context.Background(), 12*time.Second)
	defer stop()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("metadata did not reach the cancellation barrier: %v", err)
	case <-guard.Done():
		t.Fatal("metadata handler was not reached")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("caller cancellation must win: %v", err)
		}
	case <-guard.Done():
		t.Fatal("discovery ignored caller cancellation")
	}
}

func TestSetupTimeoutLegacyInheritance(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	for _, request := range []time.Duration{0, 2 * time.Second} {
		t.Run(request.String(), func(t *testing.T) {
			client := f.client(t, []string{"https://127.0.0.1"}, func(cfg *ClientConfig) {
				cfg.RequestTimeout = request
				cfg.SetupTimeout = 0
			})
			effective := request
			if effective == 0 {
				effective = 15 * time.Second
			}
			ep := client.endpoints[0]
			if ep.setupClient != ep.client || ep.client.Timeout != 3*time.Minute || ep.transport.ResponseHeaderTimeout != effective || ep.transport.TLSHandshakeTimeout != effective {
				t.Fatal("zero setup timeout must preserve legacy transport reuse and deadlines")
			}
		})
	}
}

func TestSetupTimeoutBounds(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	for _, timeout := range []time.Duration{-time.Second, time.Nanosecond, 10*time.Minute + time.Nanosecond} {
		cfg := ClientConfig{Endpoints: []string{"https://127.0.0.1"}, CAFile: f.caFile, SecretFile: f.secretFile, SetupTimeout: timeout}
		client, err := NewClient(cfg)
		if client != nil {
			client.Close()
		}
		if err == nil {
			t.Fatalf("invalid setup timeout accepted: %v", timeout)
		}
	}
	for _, timeout := range []time.Duration{time.Millisecond, 10 * time.Minute} {
		client := f.client(t, []string{"https://127.0.0.1"}, func(cfg *ClientConfig) { cfg.SetupTimeout = timeout })
		setup, ok := client.endpoints[0].setupClient.Transport.(*http.Transport)
		if !ok || setup.TLSHandshakeTimeout != timeout || setup.ResponseHeaderTimeout != timeout || client.endpoints[0].setupClient.Timeout != timeout {
			t.Fatalf("explicit setup bound was not applied: %v", timeout)
		}
	}
}
