package control

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

func controlTestCertificate(t *testing.T, notBefore, notAfter time.Time, usage x509.ExtKeyUsage) (string, string, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "control.test"},
		DNSNames:              []string{"control.test"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{usage},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certificatePath := filepath.Join(dir, "server.pem")
	keyPath := filepath.Join(dir, "server-key.pem")
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(certificatePath, certificatePEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certificatePEM) {
		t.Fatal("could not load local server certificate")
	}
	return certificatePath, keyPath, roots
}

func stopControlTestServer(t *testing.T, server *APIServer) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Stop(ctx); err != nil {
			t.Errorf("stop API server: %v", err)
		}
	})
}

func TestControlPlaintextBindRequiresLiteralLoopback(t *testing.T) {
	for _, address := range []string{"", "0.0.0.0", "::", "192.0.2.10", "localhost", "loopback.example", "127.0.0.1.example", "::ffff:192.0.2.1", "127.0.0.1 ", "[::1]"} {
		t.Run(address, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.APIAddr = address
			cfg.APIPort = 0
			server := NewAPIServer(nil, cfg, nil, nil)
			if err := server.Start(); err == nil {
				_ = server.Stop(context.Background())
				t.Fatal("unsafe plaintext bind started")
			}
			if server.listener != nil || server.server != nil || server.started {
				t.Fatal("invalid bind opened a listener")
			}
		})
	}
	for _, address := range []string{"127.0.0.1", "127.0.0.2", "::1", "::ffff:127.0.0.1"} {
		cfg := DefaultConfig()
		cfg.APIAddr = address
		cfg.APIPort = 0
		if tlsConfig, err := controlTLSConfig(cfg); err != nil || tlsConfig != nil {
			t.Errorf("literal loopback %s rejected: %v", address, err)
		}
	}
	cfg := DefaultConfig()
	cfg.APIAddr = "::1"
	if got := NewAPIServer(nil, cfg, nil, nil).Addr(); got != "[::1]:8443" {
		t.Fatalf("invalid IPv6 address: %s", got)
	}
}

func TestControlInvalidTLSFailsBeforeListening(t *testing.T) {
	now := time.Now()
	certificate, key, _ := controlTestCertificate(t, now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageServerAuth)
	_, otherKey, _ := controlTestCertificate(t, now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageServerAuth)
	expired, expiredKey, _ := controlTestCertificate(t, now.Add(-2*time.Hour), now.Add(-time.Hour), x509.ExtKeyUsageServerAuth)
	future, futureKey, _ := controlTestCertificate(t, now.Add(time.Hour), now.Add(2*time.Hour), x509.ExtKeyUsageServerAuth)
	clientOnly, clientOnlyKey, _ := controlTestCertificate(t, now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageClientAuth)
	for _, test := range []struct {
		name             string
		enabled          bool
		certificate, key string
	}{
		{"missing certificate", true, "", key},
		{"missing key", true, certificate, ""},
		{"missing files", true, filepath.Join(t.TempDir(), "missing.pem"), key},
		{"mismatched key", true, certificate, otherKey},
		{"expired certificate", true, expired, expiredKey},
		{"future certificate", true, future, futureKey},
		{"client-only certificate", true, clientOnly, clientOnlyKey},
		{"TLS fields with TLS disabled", false, certificate, key},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.APIAddr = "0.0.0.0"
			cfg.APIPort = 0
			cfg.APITLSEnabled = test.enabled
			cfg.APITLSCert = test.certificate
			cfg.APITLSKey = test.key
			server := NewAPIServer(nil, cfg, nil, nil)
			if err := server.Start(); err == nil {
				_ = server.Stop(context.Background())
				t.Fatal("invalid TLS configuration started")
			}
			if server.listener != nil || server.server != nil || server.started {
				t.Fatal("invalid TLS configuration opened a listener")
			}
		})
	}
	for _, version := range []string{"", "..", "v1/../v2", "v1 {path}", "v1\n"} {
		cfg := DefaultConfig()
		cfg.APIVersion = version
		cfg.APIPort = 0
		server := NewAPIServer(nil, cfg, nil, nil)
		if err := server.Start(); err == nil {
			_ = server.Stop(context.Background())
			t.Errorf("invalid API version %q started", version)
		}
	}
}

func TestControlNonLoopbackTLSActuallyEncryptsAndVerifies(t *testing.T) {
	now := time.Now()
	certificate, key, roots := controlTestCertificate(t, now.Add(-time.Hour), now.Add(time.Hour), x509.ExtKeyUsageServerAuth)
	cfg := DefaultConfig()
	cfg.APIAddr = "0.0.0.0"
	cfg.APIPort = 0
	cfg.APITLSEnabled = true
	cfg.APITLSCert = certificate
	cfg.APITLSKey = key
	server := NewAPIServer(&ControlPlane{state: StateRunning}, cfg, nil, nil)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	stopControlTestServer(t, server)
	_, port, err := net.SplitHostPort(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort("127.0.0.1", port)
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	connection, err := tls.DialWithDialer(dialer, "tcp", address, &tls.Config{
		RootCAs: roots, ServerName: "control.test", MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("verified TLS connection: %v", err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if len(connection.ConnectionState().VerifiedChains) == 0 {
		t.Fatal("TLS connection did not verify the certificate")
	}
	if _, err := io.WriteString(connection, "GET /healthz HTTP/1.1\r\nHost: control.test\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("TLS health status: %d", response.StatusCode)
	}
	for _, configuration := range []*tls.Config{
		{RootCAs: roots, ServerName: "wrong.test", MinVersion: tls.VersionTLS12},
		{RootCAs: x509.NewCertPool(), ServerName: "control.test", MinVersion: tls.VersionTLS12},
	} {
		unexpected, err := tls.DialWithDialer(dialer, "tcp", address, configuration)
		if err == nil {
			unexpected.Close()
			t.Fatal("untrusted or wrong-name certificate verified")
		}
	}
	plain, err := dialer.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if err := plain.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(plain, "GET /healthz HTTP/1.1\r\nHost: control.test\r\nConnection: close\r\n\r\n")
	plainResponse, plainErr := http.ReadResponse(bufio.NewReader(plain), &http.Request{Method: http.MethodGet})
	if plainErr == nil {
		defer plainResponse.Body.Close()
		if plainResponse.StatusCode == http.StatusOK {
			t.Fatal("TLS listener served management traffic in plaintext")
		}
	}
}

func TestControlHTTPServerLimitsAndOversizedHeaders(t *testing.T) {
	cfg := DefaultConfig()
	cfg.APIPort = 0
	server := NewAPIServer(&ControlPlane{state: StateRunning}, cfg, nil, nil)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	stopControlTestServer(t, server)
	if server.server.ReadHeaderTimeout != controlReadHeaderTimeout || server.server.ReadTimeout != controlReadTimeout ||
		server.server.WriteTimeout != controlWriteTimeout || server.server.IdleTimeout != controlIdleTimeout ||
		server.server.MaxHeaderBytes != controlMaxHeaderBytes {
		t.Fatal("HTTP server limits were not applied")
	}
	connection, err := net.DialTimeout("tcp", server.Addr(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(connection, "GET /healthz HTTP/1.1\r\nHost: localhost\r\nX-Large: "+strings.Repeat("x", 2*controlMaxHeaderBytes)+"\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("oversized headers: %d, want 431", response.StatusCode)
	}
}

func TestControlBoundedJSONBodiesAndExactPayload(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionAdminister, Resource: "*"})
	for _, test := range []struct {
		name, body, contentType string
		unknownLength           bool
		status                  int
	}{
		{"declared oversize", `{"key":"` + strings.Repeat("x", controlMaxBodyBytes) + `"}`, "application/json", false, http.StatusRequestEntityTooLarge},
		{"chunked oversize", `{"key":"` + strings.Repeat("x", controlMaxBodyBytes) + `"}`, "application/json", true, http.StatusRequestEntityTooLarge},
		{"null", "null", "application/json", false, http.StatusBadRequest},
		{"array", "[]", "application/json", false, http.StatusBadRequest},
		{"empty", "", "application/json", false, http.StatusBadRequest},
		{"multiple values", `{} {"key":"x"}`, "application/json", false, http.StatusBadRequest},
		{"trailing invalid bytes", `{}oops`, "application/json", false, http.StatusBadRequest},
		{"wrong media type", `{}`, "text/plain", false, http.StatusUnsupportedMediaType},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/config", strings.NewReader(test.body))
			req.Header.Set("Authorization", "Bearer "+fixture.token)
			req.Header.Set("Content-Type", test.contentType)
			if test.unknownLength {
				req.ContentLength = -1
				req.TransferEncoding = []string{"chunked"}
			}
			response := httptest.NewRecorder()
			fixture.server.mux.ServeHTTP(response, req)
			if response.Code != test.status {
				t.Fatalf("status %d, want %d: %s", response.Code, test.status, response.Body.String())
			}
		})
	}
	if len(fixture.requests) != 0 {
		t.Fatal("invalid body reached a runtime handler")
	}
	boundaryBody := `{"value":"` + strings.Repeat("x", controlMaxBodyBytes-len(`{"value":""}`)) + `"}`
	if len(boundaryBody) != controlMaxBodyBytes {
		t.Fatal("invalid body-limit boundary fixture")
	}
	if response := fixture.request(http.MethodPost, "/api/v1/config", boundaryBody); response.Code != http.StatusOK {
		t.Fatalf("body exactly at limit rejected: %d %s", response.Code, response.Body.String())
	}
	if got := fixture.requests[0].Payload.(map[string]interface{})["value"].(string); len(got) != controlMaxBodyBytes-len(`{"value":""}`) {
		t.Fatal("body at limit was truncated")
	}
	for _, test := range []struct{ path, body, command string }{
		{"/api/v1/config", `{"key":"runtime.log.level","value":"trace"}`, "config.set"},
		{"/api/v1/config/preview", `{"runtime.log.level":"trace"}`, "config.preview"},
		{"/api/v1/config/rollback", `{"version":12}`, "config.rollback"},
	} {
		response := fixture.request(http.MethodPost, test.path, test.body)
		if response.Code != http.StatusOK {
			t.Fatalf("valid body rejected: %d %s", response.Code, response.Body.String())
		}
		last := fixture.requests[len(fixture.requests)-1]
		if last.Command != test.command || last.Payload == nil || last.Identity != string(fixture.identity.ID) {
			t.Fatalf("lost authorized payload or identity: %#v", last)
		}
	}
	if got := fixture.requests[len(fixture.requests)-1].Payload.(map[string]interface{})["version"]; got != float64(12) {
		t.Fatalf("rollback payload lost: %#v", got)
	}
	if response := fixture.request(http.MethodGet, "/api/v1/config", `{}`); response.Code != http.StatusBadRequest {
		t.Fatalf("read route accepted an ignored body: %d", response.Code)
	}
}

func TestControlRealHTTPChunkedBodyIsBounded(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionUpdate, Resource: "config"})
	server := httptest.NewServer(fixture.server.mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body := io.NopCloser(strings.NewReader(`{"value":"` + strings.Repeat("x", controlMaxBodyBytes) + `"}`))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/config", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+fixture.token)
	req.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked body status %d, want 413", response.StatusCode)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if len(fixture.requests) != 0 {
		t.Fatal("oversized HTTP body reached runtime handler")
	}
}

type controlCancelingBody struct {
	cancel context.CancelFunc
	read   bool
}

func (body *controlCancelingBody) Read(buffer []byte) (int, error) {
	if body.read {
		return 0, io.EOF
	}
	body.read = true
	body.cancel()
	return copy(buffer, []byte(`{"key":"x","value":"y"}`)), nil
}

func (*controlCancelingBody) Close() error { return nil }

type controlBlockingBody struct {
	started   chan struct{}
	closed    chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
}

func (body *controlBlockingBody) Read([]byte) (int, error) {
	body.startOnce.Do(func() { close(body.started) })
	<-body.closed
	return 0, io.ErrClosedPipe
}

func (body *controlBlockingBody) Close() error {
	body.closeOnce.Do(func() { close(body.closed) })
	return nil
}

func TestControlCancellationNeverDispatchesMutation(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionUpdate, Resource: "config"})
	for _, test := range []struct {
		name             string
		deadline         bool
		cancelDuringRead bool
		status           int
	}{
		{"already canceled", false, false, http.StatusRequestTimeout},
		{"expired deadline", true, false, http.StatusGatewayTimeout},
		{"canceled during body read", false, true, http.StatusRequestTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/config", strings.NewReader(`{}`))
			if test.deadline {
				var deadlineCancel context.CancelFunc
				ctx, deadlineCancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer deadlineCancel()
			} else if test.cancelDuringRead {
				req.Body = &controlCancelingBody{cancel: cancel}
				req.ContentLength = -1
			} else {
				cancel()
			}
			req = req.WithContext(ctx)
			req.Header.Set("Authorization", "Bearer "+fixture.token)
			response := httptest.NewRecorder()
			fixture.server.mux.ServeHTTP(response, req)
			if response.Code != test.status {
				t.Fatalf("status %d, want %d: %s", response.Code, test.status, response.Body.String())
			}
		})
	}
	if len(fixture.requests) != 0 {
		t.Fatal("canceled request reached mutation handler")
	}
}

func TestControlCancellationInterruptsBlockedBody(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionUpdate, Resource: "config"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := &controlBlockingBody{started: make(chan struct{}), closed: make(chan struct{})}
	defer body.Close()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/config", nil).WithContext(ctx)
	req.Body = body
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer "+fixture.token)
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fixture.server.mux.ServeHTTP(response, req)
	}()
	select {
	case <-body.started:
	case <-time.After(3 * time.Second):
		t.Fatal("body read never started")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation did not interrupt body read")
	}
	if response.Code != http.StatusRequestTimeout || len(fixture.requests) != 0 {
		t.Fatalf("canceled body: status %d, dispatched %d", response.Code, len(fixture.requests))
	}
}

func TestControlDispatcherHonorsCanceledContextsAndNilRequests(t *testing.T) {
	dispatcher := NewCommandDispatcher()
	called := false
	dispatcher.RegisterHandler("config.set", func(context.Context, *ManagementRequest) (*ManagementResponse, error) {
		called = true
		return nil, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := dispatcher.Dispatch(ctx, &ManagementRequest{Command: "config.set"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context: %v", err)
	}
	if _, err := dispatcher.Dispatch(context.Background(), nil); err == nil {
		t.Fatal("nil request accepted")
	}
	if _, err := dispatcher.Dispatch(nil, &ManagementRequest{Command: "config.set"}); err == nil {
		t.Fatal("nil context accepted")
	}
	if called {
		t.Fatal("invalid request dispatched")
	}
}

func TestControlRollbackRejectsInvalidVersionWithoutPanicking(t *testing.T) {
	cp := &ControlPlane{}
	for _, value := range []interface{}{nil, "1", -1.0, 0.0, 1.5, math.NaN(), math.Inf(1), float64(1 << 53)} {
		_, err := cp.handleConfigRollback(context.Background(), &ManagementRequest{Payload: map[string]interface{}{"version": value}})
		managementError, ok := err.(*ManagementError)
		if !ok || managementError.Code != ErrManagementValidation {
			t.Errorf("version %#v: expected validation error, got %v", value, err)
		}
	}
}
