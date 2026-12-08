package realitylab

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type deadlineDelayedBody struct {
	http.ResponseWriter
	ctx     context.Context
	delay   time.Duration
	flushed chan<- struct{}
	started bool
}

func (w *deadlineDelayedBody) Write(p []byte) (int, error) {
	if !w.started {
		w.started = true
		w.ResponseWriter.(http.Flusher).Flush()
		select {
		case w.flushed <- struct{}{}:
		default:
		}
		if err := waitContext(w.ctx, w.delay); err != nil {
			return 0, err
		}
	}
	return w.ResponseWriter.Write(p)
}

func deadlineTLSServer(t *testing.T, f *labFixture, handler http.Handler, tlsConfig *tls.Config) *httptest.Server {
	t.Helper()
	s := httptest.NewUnstartedServer(handler)
	if tlsConfig == nil {
		tlsConfig = &tls.Config{}
	}
	tlsConfig.MinVersion = tls.VersionTLS13
	tlsConfig.Certificates = []tls.Certificate{f.serverCert}
	tlsConfig.NextProtos = []string{"http/1.1"}
	s.TLS = tlsConfig
	s.EnableHTTP2 = false
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func deadlineSlowBodyServer(t *testing.T, f *labFixture, delay time.Duration) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	origin, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile, MaxConcurrent: 8})
	if err != nil {
		t.Fatal(err)
	}
	flushed := make(chan struct{}, 16)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/manifest" {
			origin.ServeHTTP(w, r)
			return
		}
		origin.ServeHTTP(&deadlineDelayedBody{ResponseWriter: w, ctx: r.Context(), delay: delay, flushed: flushed}, r)
	})
	return deadlineTLSServer(t, f, handler, nil), flushed
}

func TestDeadlineStreamingAcrossHypotheses(t *testing.T) {
	f := newFixture(t, 64<<10, 64<<10)
	// Flush authenticated response headers first, then hold the real body past
	// the setup budget. This is a controlled fault, not a network measurement.
	s, _ := deadlineSlowBodyServer(t, f, 1250*time.Millisecond)
	for _, workload := range []string{"full", "query"} {
		for _, hypothesis := range []string{"H1", "H2", "H3"} {
			t.Run(hypothesis+"/"+workload, func(t *testing.T) {
				client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) {
					cfg.RequestTimeout = time.Second
					cfg.BodyTimeout = 8 * time.Second
				})
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				result, err := client.Run(ctx, f.runConfig(t, hypothesis, workload))
				if err != nil || !result.Correct {
					t.Fatalf("body must outlive setup budget with integrity intact: %v %+v", err, result)
				}
			})
		}
	}
}

func TestDeadlineResponseBodyOwnership(t *testing.T) {
	f := newFixture(t, 64<<10, 64<<10)
	for _, tc := range []struct {
		name               string
		body               time.Duration
		caller             time.Duration
		cancelAfterHeaders bool
		want               error
	}{
		{"whole-request-budget", time.Second, 4 * time.Second, false, context.DeadlineExceeded},
		{"earlier-caller-deadline", 4 * time.Second, time.Second, false, context.DeadlineExceeded},
		{"caller-cancellation", 4 * time.Second, 4 * time.Second, true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, flushed := deadlineSlowBodyServer(t, f, 6*time.Second)
			client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) {
				cfg.RequestTimeout = 2 * time.Second
				cfg.BodyTimeout = tc.body
			})
			ctx, cancel := context.WithTimeout(context.Background(), tc.caller)
			defer cancel()
			o := &observation{}
			manifest := f.dataset.Manifest()
			resp, _, err := client.request(ctx, o, 0, http.MethodGet, "/v1/object", "object", nil, 1, &manifest, nil)
			if err != nil {
				t.Fatalf("expected verified TLS headers before body deadline: %v", err)
			}
			defer resp.Body.Close()
			select {
			case <-flushed:
			case <-ctx.Done():
				t.Fatal("server did not flush headers before caller deadline")
			}
			if tc.cancelAfterHeaders {
				cancel()
			}
			_, err = io.ReadAll(resp.Body)
			if !errors.Is(err, tc.want) {
				t.Fatalf("body error = %v; want %v", err, tc.want)
			}
			if tc.name == "whole-request-budget" && ctx.Err() != nil {
				t.Fatal("whole-request limit incorrectly waited for caller deadline")
			}
		})
	}
}

func TestDeadlineSetupPhasesRemainBounded(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	for _, phase := range []string{"tls", "headers"} {
		t.Run(phase, func(t *testing.T) {
			config := &tls.Config{}
			if phase == "tls" {
				config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					return nil, waitContext(hello.Context(), 1500*time.Millisecond)
				}
			}
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if phase == "headers" {
					if waitContext(r.Context(), 1500*time.Millisecond) != nil {
						return
					}
				}
				w.Write([]byte("complete"))
			})
			s := deadlineTLSServer(t, f, handler, config)
			client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) {
				cfg.RequestTimeout = 500 * time.Millisecond
				cfg.BodyTimeout = 5 * time.Second
			})
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			resp, _, err := client.request(ctx, &observation{}, 0, http.MethodGet, "/", "deadline-probe", nil, 1, nil, nil)
			if resp != nil {
				resp.Body.Close()
			}
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() || errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
				t.Fatalf("%s setup must time out before the longer body/caller limits: %v", phase, err)
			}
		})
	}
}

func TestDeadlineBodyBudgetDefaultsAndBounds(t *testing.T) {
	f := newFixture(t, 4096, 4096)
	s, _ := f.server(t, Faults{}, false, nil)
	client := f.client(t, []string{s.URL}, func(cfg *ClientConfig) { cfg.RequestTimeout = 0 })
	if client.endpoints[0].client.Timeout != 3*time.Minute || client.endpoints[0].transport.ResponseHeaderTimeout != 15*time.Second || client.endpoints[0].transport.TLSHandshakeTimeout != 15*time.Second {
		t.Fatal("default setup and whole-request budgets must remain separate")
	}
	for _, invalid := range []time.Duration{-time.Second, time.Nanosecond, 10*time.Minute + time.Nanosecond} {
		cfg := ClientConfig{Endpoints: []string{s.URL}, CAFile: f.caFile, SecretFile: f.secretFile, BodyTimeout: invalid}
		got, err := NewClient(cfg)
		if got != nil {
			got.Close()
		}
		if err == nil {
			t.Fatalf("unbounded or invalid body budget accepted: %v", invalid)
		}
	}
}
