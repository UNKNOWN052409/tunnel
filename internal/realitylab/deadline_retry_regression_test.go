package realitylab

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestStripedRetriesRequestEOFOnAlternateEndpoint records the H2 invariant that
// a request-level connection abort on one origin is retried against another
// independently authenticated origin and cannot publish a partial result.
func TestStripedRetriesRequestEOFOnAlternateEndpoint(t *testing.T) {
	f := newFixture(t, 128<<10, 64<<10)
	badOrigin, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile})
	if err != nil {
		t.Fatal(err)
	}
	goodServer, _ := f.server(t, Faults{}, false, nil)

	badHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chunk" && r.URL.RawQuery == "index=0" {
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				http.Error(w, "HTTP/1.1 hijacking is unavailable", http.StatusInternalServerError)
				return
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				http.Error(w, "connection hijack failed", http.StatusInternalServerError)
				return
			}
			_ = conn.Close()
			return
		}
		badOrigin.ServeHTTP(w, r)
	})
	badServer := httptest.NewUnstartedServer(badHandler)
	badServer.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{f.serverCert}, NextProtos: []string{"http/1.1"}}
	badServer.EnableHTTP2 = false
	badServer.StartTLS()
	t.Cleanup(badServer.Close)

	client := f.client(t, []string{badServer.URL, goodServer.URL}, func(cfg *ClientConfig) {
		cfg.Concurrency = 1
		cfg.Attempts = 2
	})
	cfg := f.runConfig(t, "H2", "full")
	result, err := client.Run(t.Context(), cfg)
	if err != nil || !result.Correct {
		t.Fatalf("request-level EOF was not recovered: %v %+v", err, result)
	}
	if result.Retries != 1 {
		t.Fatalf("retries=%d, want exactly one alternate-origin retry", result.Retries)
	}

	var badAttemptFailed, goodAttemptSucceeded bool
	for _, request := range result.Requests {
		if request.Operation != "chunk" || request.Chunk == nil || *request.Chunk != 0 {
			continue
		}
		if request.Endpoint == badServer.URL && request.Attempt == 1 && request.Error != "" {
			badAttemptFailed = true
		}
		if request.Endpoint == goodServer.URL && request.Attempt == 2 && request.Error == "" {
			goodAttemptSucceeded = true
		}
	}
	if !badAttemptFailed || !goodAttemptSucceeded {
		t.Fatalf("missing failed first origin and successful alternate retry: %+v", result.Requests)
	}
}
