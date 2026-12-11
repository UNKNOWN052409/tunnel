package forward

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testSecret = "forward-test-shared-secret-0123456789"

func testCertificates(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	caPublic, caPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "forward-test-CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, caPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0600); err != nil {
		t.Fatal(err)
	}
	issue := func(name string, serial int64, usage x509.ExtKeyUsage) TLSFiles {
		t.Helper()
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		der, err := x509.CreateCertificate(rand.Reader, template, ca, public, caPrivate)
		if err != nil {
			t.Fatal(err)
		}
		key, err := x509.MarshalPKCS8PrivateKey(private)
		if err != nil {
			t.Fatal(err)
		}
		files := TLSFiles{CA: caPath, Certificate: filepath.Join(dir, name+".pem"), Key: filepath.Join(dir, name+"-key.pem"), ServerName: "localhost"}
		if err := os.WriteFile(files.Certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(files.Key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
			t.Fatal(err)
		}
		return files
	}
	server, err := LoadServerTLS(issue("server", 2, x509.ExtKeyUsageServerAuth))
	if err != nil {
		t.Fatal(err)
	}
	client, err := LoadClientTLS(issue("client", 3, x509.ExtKeyUsageClientAuth))
	if err != nil {
		t.Fatal(err)
	}
	return server, client
}

func startService(t *testing.T, service Service) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service.Serve(ctx) }()
	select {
	case <-service.Ready():
	case err := <-done:
		cancel()
		t.Fatalf("service failed before readiness: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("service readiness timed out")
	}
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("service shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("service shutdown timed out")
		}
	})
}

func startUpstream(t *testing.T, handler func(*net.TCPConn)) string {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	active := make(map[*net.TCPConn]struct{})
	var tasks sync.WaitGroup
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			mu.Lock()
			active[conn] = struct{}{}
			mu.Unlock()
			tasks.Add(1)
			go func() {
				defer tasks.Done()
				defer conn.Close()
				defer func() { mu.Lock(); delete(active, conn); mu.Unlock() }()
				_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
				handler(conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-stopped
		mu.Lock()
		for conn := range active {
			_ = conn.Close()
		}
		mu.Unlock()
		finished := make(chan struct{})
		go func() { tasks.Wait(); close(finished) }()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Error("upstream handlers did not stop")
		}
	})
	return listener.Addr().String()
}

func newPair(t *testing.T, upstream string, limits Limits) (*Server, *Client) {
	t.Helper()
	serverTLS, clientTLS := testCertificates(t)
	server, err := NewServer(ServerConfig{Listen: "127.0.0.1:0", Upstream: upstream, Identity: "test-server", Secret: testSecret, TLSConfig: serverTLS, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	startService(t, server)
	client, err := NewClient(ClientConfig{Listen: "127.0.0.1:0", Server: server.Addr().String(), Identity: "test-client", Secret: testSecret, TLSConfig: clientTLS, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	startService(t, client)
	return server, client
}

func localConn(t *testing.T, client *Client) *net.TCPConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", client.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tcp := conn.(*net.TCPConn)
	_ = tcp.SetDeadline(time.Now().Add(15 * time.Second))
	t.Cleanup(func() { _ = tcp.Close() })
	return tcp
}

func awaitStats(t *testing.T, service Service, condition func(Snapshot) bool) Snapshot {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot := service.Stats()
		if condition(snapshot) {
			return snapshot
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("telemetry condition timed out: %+v", snapshot)
		}
	}
}

func TestTLSForwardMultiMiBAfterHalfClose(t *testing.T) {
	payload := bytes.Repeat([]byte("request-payload-"), 220000)
	response := bytes.Repeat([]byte("response-payload!"), 210000)
	expectedRequest := sha256.Sum256(payload)
	upstream := startUpstream(t, func(conn *net.TCPConn) {
		data, err := io.ReadAll(io.LimitReader(conn, int64(len(payload)+1)))
		if err != nil || len(data) != len(payload) || sha256.Sum256(data) != expectedRequest {
			t.Errorf("upstream request: bytes=%d err=%v", len(data), err)
			return
		}
		if err := writeAll(conn, response); err != nil {
			t.Errorf("upstream response: %v", err)
			return
		}
		if err := conn.CloseWrite(); err != nil {
			t.Errorf("upstream half close: %v", err)
		}
	})
	server, client := newPair(t, upstream, Limits{})
	conn := localConn(t, client)
	if err := writeAll(conn, payload); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	received, err := io.ReadAll(io.LimitReader(conn, int64(len(response)+1)))
	if err != nil {
		t.Fatal(err)
	}
	if len(received) != len(response) || sha256.Sum256(received) != sha256.Sum256(response) {
		t.Fatalf("response integrity: got=%d want=%d", len(received), len(response))
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.CompletedStreams == 1 })
		if snapshot.BytesToUpstream != uint64(len(payload)) || snapshot.BytesFromUpstream != uint64(len(response)) || snapshot.FailedStreams != 0 {
			t.Fatalf("incorrect payload counters: %+v", snapshot)
		}
		if snapshot.Timestamp.IsZero() || snapshot.Provenance == "" || snapshot.AuthenticatedSessions != 1 {
			t.Fatalf("missing actual provenance: %+v", snapshot)
		}
		encoded, err := json.Marshal(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		for _, forbidden := range []string{testSecret, "latency", "bandwidth"} {
			if bytes.Contains(encoded, []byte(forbidden)) {
				t.Fatalf("unexpected telemetry field/value %q", forbidden)
			}
		}
	}
}

func TestTLSForwardConcurrentStreamsWithAdmission(t *testing.T) {
	var active, peak atomic.Int64
	upstream := startUpstream(t, func(conn *net.TCPConn) {
		count := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); count > old; old = peak.Load() {
			if peak.CompareAndSwap(old, count) {
				break
			}
		}
		if _, err := io.Copy(conn, conn); err != nil {
			t.Errorf("echo: %v", err)
		}
		_ = conn.CloseWrite()
	})
	server, client := newPair(t, upstream, Limits{MaxStreams: 4, MaxSessions: 2})
	const streams = 12
	const payloadSize = 256 * 1024
	failures := make(chan error, streams)
	var tasks sync.WaitGroup
	for index := 0; index < streams; index++ {
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			conn, err := net.DialTimeout("tcp", client.Addr().String(), 3*time.Second)
			if err != nil {
				failures <- err
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
			payload := bytes.Repeat([]byte{byte(index)}, payloadSize)
			written := make(chan error, 1)
			go func() {
				err := writeAll(conn, payload)
				if err == nil {
					err = conn.(*net.TCPConn).CloseWrite()
				}
				written <- err
			}()
			received, readErr := io.ReadAll(io.LimitReader(conn, payloadSize+1))
			writeErr := <-written
			if writeErr != nil || readErr != nil || !bytes.Equal(payload, received) {
				failures <- fmt.Errorf("stream %d write=%v read=%v bytes=%d", index, writeErr, readErr, len(received))
			}
		}()
	}
	tasks.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	if peak.Load() > 4 {
		t.Fatalf("stream admission exceeded limit: peak=%d", peak.Load())
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.CompletedStreams+s.FailedStreams == streams })
		if snapshot.CompletedStreams != streams || snapshot.BytesToUpstream != streams*payloadSize || snapshot.BytesFromUpstream != streams*payloadSize {
			t.Errorf("multi-stream totals: %+v", snapshot)
		}
	}
}

func TestWrongCredentialsAndCertificateDoNotReachUpstream(t *testing.T) {
	var upstreamCalls atomic.Uint64
	upstream := startUpstream(t, func(conn *net.TCPConn) { upstreamCalls.Add(1) })
	serverTLS, clientTLS := testCertificates(t)
	server, err := NewServer(ServerConfig{Listen: "127.0.0.1:0", Upstream: upstream, Identity: "test-server", Secret: testSecret, TLSConfig: serverTLS})
	if err != nil {
		t.Fatal(err)
	}
	startService(t, server)
	for _, test := range []struct{ name, secret, serverName string }{{"wrong-secret", "incorrect-secret", "localhost"}, {"wrong-certificate-name", testSecret, "untrusted.invalid"}} {
		t.Run(test.name, func(t *testing.T) {
			cfg := clientTLS.Clone()
			cfg.ServerName = test.serverName
			client, err := NewClient(ClientConfig{Listen: "127.0.0.1:0", Server: server.Addr().String(), Identity: "bad-client", Secret: test.secret, TLSConfig: cfg})
			if err != nil {
				t.Fatal(err)
			}
			startService(t, client)
			conn := localConn(t, client)
			_, _ = conn.Write([]byte("must-not-reach-upstream"))
			var one [1]byte
			n, err := conn.Read(one[:])
			if n != 0 || err == nil {
				t.Fatalf("unauthenticated payload returned n=%d err=%v", n, err)
			}
			stats := awaitStats(t, client, func(s Snapshot) bool { return s.FailedStreams == 1 && s.ActiveStreams == 0 })
			if stats.AuthenticatedSessions != 0 || stats.DialFailures != 1 || stats.BytesToUpstream != 0 || stats.BytesFromUpstream != 0 {
				t.Fatalf("authentication counters: %+v", stats)
			}
		})
	}
	if upstreamCalls.Load() != 0 {
		t.Fatal("rejected peer reached the fixed upstream")
	}
}

func TestFixedUpstreamFailureIsVisible(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	server, client := newPair(t, address, Limits{})
	conn := localConn(t, client)
	_, _ = conn.Write([]byte("payload"))
	var one [1]byte
	n, err := conn.Read(one[:])
	if n != 0 || err == nil {
		t.Fatalf("unavailable upstream returned n=%d err=%v", n, err)
	}
	for _, service := range []Service{server, client} {
		stats := awaitStats(t, service, func(s Snapshot) bool { return s.FailedStreams == 1 && s.ActiveStreams == 0 })
		if stats.CompletedStreams != 0 || stats.BytesToUpstream != 0 || stats.BytesFromUpstream != 0 {
			t.Fatalf("failed upstream counters: %+v", stats)
		}
	}
	if server.Stats().DialFailures != 1 {
		t.Fatal("missing failed upstream dial")
	}
}

func TestTruncatedApplicationResponseRemainsTruncated(t *testing.T) {
	partial := bytes.Repeat([]byte{0x5a}, 64*1024)
	upstream := startUpstream(t, func(conn *net.TCPConn) {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], 1024*1024)
		_ = writeAll(conn, size[:])
		_ = writeAll(conn, partial)
		_ = conn.CloseWrite()
	})
	server, client := newPair(t, upstream, Limits{})
	conn := localConn(t, client)
	_ = conn.CloseWrite()
	var header [8]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		t.Fatal(err)
	}
	expected := binary.BigEndian.Uint64(header[:])
	response := make([]byte, expected)
	n, err := io.ReadFull(conn, response)
	if !errors.Is(err, io.ErrUnexpectedEOF) || n != len(partial) || !bytes.Equal(response[:n], partial) {
		t.Fatalf("truncation hidden: n=%d err=%v", n, err)
	}
	for _, service := range []Service{client, server} {
		stats := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 })
		if stats.BytesFromUpstream != uint64(8+len(partial)) {
			t.Fatalf("invented delivered bytes: %+v", stats)
		}
	}
}

func TestUpstreamResetSignalsStreamFailure(t *testing.T) {
	resetAllowed := make(chan struct{})
	var resetOnce sync.Once
	allowReset := func() { resetOnce.Do(func() { close(resetAllowed) }) }
	defer allowReset()
	upstream := startUpstream(t, func(conn *net.TCPConn) {
		<-resetAllowed
		_ = conn.SetLinger(0)
	})
	serverTLS, clientTLS := testCertificates(t)
	server, err := NewServer(ServerConfig{Listen: "127.0.0.1:0", Upstream: upstream, Identity: "test-server", Secret: testSecret, TLSConfig: serverTLS})
	if err != nil {
		t.Fatal(err)
	}
	startService(t, server)
	client, err := NewClient(ClientConfig{Listen: "127.0.0.1:0", Server: server.Addr().String(), Identity: "test-client", Secret: testSecret, TLSConfig: clientTLS})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	channel, err := client.openChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer client.closeLink()
	defer closeStream(channel)
	if err := receiveStatus(ctx, channel, time.Second); err != nil {
		t.Fatal(err)
	}
	// Reset only after the successful dial status reached the client.
	allowReset()
	_ = channel.SetReadDeadline(time.Now().Add(3 * time.Second))
	framed := newFramedStream(channel)
	var one [1]byte
	n, err := framed.Read(one[:])
	if n != 0 || !errors.Is(err, ErrRemoteStream) {
		t.Fatalf("reset did not propagate: n=%d err=%v", n, err)
	}
	awaitStats(t, server, func(s Snapshot) bool { return s.FailedStreams == 1 && s.ActiveStreams == 0 })
}

func TestNewStreamsReconnectAfterServerDisconnect(t *testing.T) {
	upstream := startUpstream(t, func(conn *net.TCPConn) { _, _ = io.Copy(conn, conn); _ = conn.CloseWrite() })
	server, client := newPair(t, upstream, Limits{})
	first := localConn(t, client)
	if err := writeAll(first, []byte("first")); err != nil {
		t.Fatal(err)
	}
	var echo [5]byte
	if _, err := io.ReadFull(first, echo[:]); err != nil {
		t.Fatal(err)
	}
	address := server.Addr().String()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	_ = first.SetReadDeadline(time.Now().Add(3 * time.Second))
	var one [1]byte
	if n, err := first.Read(one[:]); n != 0 || err == nil {
		t.Fatalf("old stream resumed or hung: n=%d err=%v", n, err)
	}
	replacement, err := NewServer(ServerConfig{Listen: address, Upstream: upstream, Identity: "replacement-server", Secret: testSecret, TLSConfig: server.config.TLSConfig})
	if err != nil {
		t.Fatal(err)
	}
	startService(t, replacement)
	second := localConn(t, client)
	payload := bytes.Repeat([]byte("new authenticated stream"), 10000)
	written := make(chan error, 1)
	go func() {
		err := writeAll(second, payload)
		if err == nil {
			err = second.CloseWrite()
		}
		written <- err
	}()
	data, readErr := io.ReadAll(io.LimitReader(second, int64(len(payload)+1)))
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if readErr != nil || !bytes.Equal(data, payload) {
		t.Fatalf("new stream integrity: len=%d err=%v", len(data), readErr)
	}
	stats := awaitStats(t, client, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.CompletedStreams == 1 })
	if stats.AuthenticatedSessions != 2 || stats.SessionReconnects != 1 || stats.FailedStreams != 1 {
		t.Fatalf("false reconnect accounting: %+v", stats)
	}
}

func TestCancellationStopsActiveStreams(t *testing.T) {
	reached := make(chan struct{}, 1)
	upstream := startUpstream(t, func(conn *net.TCPConn) { reached <- struct{}{}; _, _ = io.Copy(io.Discard, conn) })
	server, client := newPair(t, upstream, Limits{})
	conn := localConn(t, client)
	_, _ = conn.Write([]byte("held-open"))
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not reach upstream")
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if n, err := conn.Read(one[:]); n != 0 || err == nil {
		t.Fatalf("canceled stream remains open: n=%d err=%v", n, err)
	}
	stats := client.Stats()
	if stats.ActiveStreams != 0 || stats.FailedStreams != 1 || stats.ActiveSessions != 0 {
		t.Fatalf("shutdown counters: %+v", stats)
	}
	awaitStats(t, server, func(s Snapshot) bool { return s.ActiveStreams == 0 })
}

func TestConfigurationAndSecretBoundaries(t *testing.T) {
	for _, address := range []string{"127.0.0.1:0", "[::1]:8080", ":0", "localhost:8443"} {
		if err := ValidateEndpoint(address, true); err != nil {
			t.Errorf("listen %q: %v", address, err)
		}
	}
	for _, address := range []string{"", "localhost", "127.0.0.1:0", ":80", "0.0.0.0:80", "224.0.0.1:80", "http://localhost:80", "host:65536", "host:-1", "host:abc", "bad host:80", "-host:80"} {
		if err := ValidateEndpoint(address, false); err == nil {
			t.Errorf("accepted invalid remote %q", address)
		}
	}
	for _, test := range []struct {
		name, contents string
		valid          bool
	}{{"plain", testSecret, true}, {"line-ending", testSecret + "\r\n", true}, {"empty", "", false}, {"whitespace", "  ", false}, {"multiple-lines", testSecret + "\n\n", false}, {"embedded-zero", testSecret + "\x00", false}, {"invalid-UTF8", string([]byte{0xff}), false}, {"oversize", strings.Repeat("x", MaxSecretBytes+1), false}} {
		t.Run(test.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "secret")
			if err := os.WriteFile(name, []byte(test.contents), 0600); err != nil {
				t.Fatal(err)
			}
			secret, err := ReadSecretFile(name)
			if test.valid {
				if err != nil || secret != testSecret {
					t.Fatalf("secret read: %v", err)
				}
			} else if err == nil {
				t.Fatal("accepted invalid secret")
			}
		})
	}
	if _, err := ReadSecretFile(t.TempDir()); err == nil {
		t.Fatal("accepted a directory as secret")
	}
	serverTLS, clientTLS := testCertificates(t)
	insecure := clientTLS.Clone()
	insecure.InsecureSkipVerify = true
	oldTLS := clientTLS.Clone()
	oldTLS.MinVersion = tls.VersionTLS12
	noRoots := clientTLS.Clone()
	noRoots.RootCAs = nil
	for _, config := range []*tls.Config{nil, insecure, oldTLS, noRoots} {
		if _, err := NewClient(ClientConfig{Server: "localhost:7443", Identity: "client", Secret: testSecret, TLSConfig: config}); err == nil {
			t.Fatal("accepted unverifiable client TLS")
		}
	}
	noMutual := serverTLS.Clone()
	noMutual.ClientAuth = tls.NoClientCert
	if _, err := NewServer(ServerConfig{Upstream: "127.0.0.1:80", Identity: "server", Secret: testSecret, TLSConfig: noMutual}); err == nil {
		t.Fatal("accepted server without client verification")
	}
	client, err := NewClient(ClientConfig{Server: "localhost:7443", Identity: "client", Secret: testSecret, TLSConfig: clientTLS})
	if err != nil {
		t.Fatal(err)
	}
	if client.config.Listen != DefaultClientListen || !strings.HasPrefix(client.config.Listen, "127.0.0.1:") {
		t.Fatal("client default is not loopback")
	}
}

func TestResponseHalfCloseKeepsRequestDirectionOpen(t *testing.T) {
	greeting := []byte("response finished; request still accepted")
	payload := bytes.Repeat([]byte("after-response-eof"), 70000)
	received := make(chan []byte, 1)
	upstream := startUpstream(t, func(conn *net.TCPConn) {
		if err := writeAll(conn, greeting); err != nil {
			t.Errorf("greeting: %v", err)
			return
		}
		_ = conn.CloseWrite()
		data, err := io.ReadAll(io.LimitReader(conn, int64(len(payload)+1)))
		if err != nil {
			t.Errorf("late request: %v", err)
		}
		received <- data
	})
	server, client := newPair(t, upstream, Limits{})
	conn := localConn(t, client)
	response, err := io.ReadAll(io.LimitReader(conn, int64(len(greeting)+1)))
	if err != nil || !bytes.Equal(response, greeting) {
		t.Fatalf("response half close: bytes=%d err=%v", len(response), err)
	}
	if err := writeAll(conn, payload); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-received:
		if !bytes.Equal(data, payload) {
			t.Fatalf("request after EOF was truncated: %d", len(data))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("request direction closed with response")
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.CompletedStreams == 1 })
		if snapshot.BytesToUpstream != uint64(len(payload)) || snapshot.BytesFromUpstream != uint64(len(greeting)) || snapshot.FailedStreams != 0 {
			t.Fatalf("half-close telemetry: %+v", snapshot)
		}
	}
}

func TestStreamLifetimeDeadlineClosesIdleConnection(t *testing.T) {
	reached := make(chan struct{}, 1)
	upstream := startUpstream(t, func(conn *net.TCPConn) { reached <- struct{}{}; _, _ = io.Copy(io.Discard, conn) })
	server, client := newPair(t, upstream, Limits{StreamTimeout: 2 * time.Second})
	conn := localConn(t, client)
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("idle stream never reached upstream")
	}
	var one [1]byte
	n, err := conn.Read(one[:])
	if n != 0 || err == nil {
		t.Fatalf("idle stream did not terminate: n=%d err=%v", n, err)
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.FailedStreams == 1 })
		if snapshot.CompletedStreams != 0 {
			t.Fatalf("deadline counted as completion: %+v", snapshot)
		}
	}
}

func TestTLSForwardReusesChannelIDsWithoutPayloadLeak(t *testing.T) {
	upstream := startUpstream(t, func(conn *net.TCPConn) { _, _ = io.Copy(conn, conn); _ = conn.CloseWrite() })
	server, client := newPair(t, upstream, Limits{MaxStreams: 4})
	const streams = 260
	var total uint64
	for index := 0; index < streams; index++ {
		conn := localConn(t, client)
		payload := []byte(fmt.Sprintf("stream-%04d: distinguish delayed credits, resets, and payload", index))
		if err := writeAll(conn, payload); err != nil {
			t.Fatalf("stream %d write: %v", index, err)
		}
		if err := conn.CloseWrite(); err != nil {
			t.Fatalf("stream %d half close: %v", index, err)
		}
		received, err := io.ReadAll(io.LimitReader(conn, int64(len(payload)+1)))
		_ = conn.Close()
		if err != nil || !bytes.Equal(received, payload) {
			t.Fatalf("stream %d leaked/truncated data: bytes=%d err=%v", index, len(received), err)
		}
		total += uint64(len(payload))
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.CompletedStreams == streams })
		if snapshot.FailedStreams != 0 || snapshot.AuthenticatedSessions != 1 || snapshot.BytesToUpstream != total || snapshot.BytesFromUpstream != total {
			t.Fatalf("reused channel counters: %+v", snapshot)
		}
	}
}

func TestUpstreamResetReachesLocalTCP(t *testing.T) {
	upstream := startUpstream(t, func(conn *net.TCPConn) { _ = conn.SetLinger(0) })
	server, client := newPair(t, upstream, Limits{})
	conn := localConn(t, client)
	var one [1]byte
	n, err := conn.Read(one[:])
	if n != 0 || err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("upstream reset appeared as clean EOF: n=%d err=%v", n, err)
	}
	for _, service := range []Service{client, server} {
		snapshot := awaitStats(t, service, func(s Snapshot) bool { return s.ActiveStreams == 0 && s.FailedStreams == 1 })
		if snapshot.CompletedStreams != 0 {
			t.Fatalf("reset counted as completion: %+v", snapshot)
		}
	}
}
