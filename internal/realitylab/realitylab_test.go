package realitylab

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type labFixture struct {
	dir            string
	data           []byte
	dataset        *Dataset
	ca             *x509.Certificate
	caKey          ed25519.PrivateKey
	caFile         string
	secretFile     string
	serverCert     tls.Certificate
	clientCertFile string
	clientKeyFile  string
}

// SHA256(counter) produces deterministic, nonrepeating, incompressible test blocks.
// This is test data generation, not a cryptographic random-number API.
func deterministicData(n int) []byte {
	out := make([]byte, n)
	var counter [8]byte
	for offset := 0; offset < n; offset += sha256.Size {
		binary.BigEndian.PutUint64(counter[:], uint64(offset/sha256.Size))
		sum := sha256.Sum256(counter[:])
		copy(out[offset:], sum[:])
	}
	return out
}

func newFixture(t *testing.T, size int, chunk int64) *labFixture {
	t.Helper()
	f := &labFixture{dir: t.TempDir(), data: deterministicData(size)}
	dataPath := filepath.Join(f.dir, "dataset.bin")
	if err := os.WriteFile(dataPath, f.data, 0600); err != nil {
		t.Fatal(err)
	}
	var err error
	f.dataset, err = OpenDataset(context.Background(), dataPath, chunk, DefaultMaxObject)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.dataset.Close() })
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	f.caKey = priv
	now := time.Now()
	root := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "realitylab test root"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	der, err := x509.CreateCertificate(rand.Reader, root, root, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	f.ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	f.caFile = filepath.Join(f.dir, "ca.pem")
	if err := os.WriteFile(f.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	f.serverCert, _, _ = f.issue(t, "server", false, false)
	_, f.clientCertFile, f.clientKeyFile = f.issue(t, "client", true, false)
	f.secretFile = filepath.Join(f.dir, "secret.txt")
	if err := os.WriteFile(f.secretFile, []byte("test-only-secret-0123456789abcdef0123456789abcdef"), 0600); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *labFixture) issue(t *testing.T, name string, client, wrongName bool) (tls.Certificate, string, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}}
	if wrongName {
		leaf.DNSNames = []string{"wrong.invalid"}
		leaf.IPAddresses = nil
	}
	if client {
		leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		leaf.DNSNames = nil
		leaf.IPAddresses = nil
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, f.ca, pub, f.caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certFile := filepath.Join(f.dir, name+".cert.pem")
	keyFile := filepath.Join(f.dir, name+".key.pem")
	if err := os.WriteFile(certFile, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return pair, certFile, keyFile
}

func (f *labFixture) server(t *testing.T, faults Faults, mtls bool, certificate *tls.Certificate) (*httptest.Server, *Server) {
	t.Helper()
	cfg := ServerConfig{SecretFile: f.secretFile, MaxConcurrent: 8, Faults: faults, RequireMTLS: mtls}
	if mtls {
		cfg.SecretFile = ""
	}
	handler, err := NewServer(f.dataset, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cert := f.serverCert
	if certificate != nil {
		cert = *certificate
	}
	s := httptest.NewUnstartedServer(handler)
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, NextProtos: []string{"http/1.1"}}
	if mtls {
		pool, err := readCA(f.caFile)
		if err != nil {
			t.Fatal(err)
		}
		s.TLS.ClientCAs = pool
		s.TLS.ClientAuth = tls.RequireAndVerifyClientCert
	}
	s.EnableHTTP2 = false
	s.StartTLS()
	t.Cleanup(s.Close)
	return s, handler
}

func (f *labFixture) client(t *testing.T, endpoints []string, change func(*ClientConfig)) *Client {
	t.Helper()
	cfg := ClientConfig{Endpoints: endpoints, CAFile: f.caFile, SecretFile: f.secretFile, RequestTimeout: 5 * time.Second, Concurrency: 3, Attempts: 3, MaxMemoryBytes: 16 << 20}
	if change != nil {
		change(&cfg)
	}
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func (f *labFixture) runConfig(t *testing.T, h, workload string) RunConfig {
	t.Helper()
	m := f.dataset.Manifest()
	cfg := RunConfig{Hypothesis: h, Workload: workload, ExpectedSHA256: m.ObjectSHA256, Plan: Plan{Version: ProtocolVersion, Operation: "byte-stats", ObjectSHA256: m.ObjectSHA256, MinByte: 31, MaxByte: 197}}
	if h == "H2" {
		cfg.CacheDir = t.TempDir()
	}
	if workload == "full" {
		cfg.OutputPath = filepath.Join(t.TempDir(), "result.bin")
	} else {
		q, err := Evaluate(context.Background(), bytes.NewReader(f.data), m, cfg.Plan)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ExpectedQueryDigest = q.Digest
	}
	return cfg
}

func TestHypothesesFullObjectAndExactQuery(t *testing.T) {
	size := 16 << 20
	if testing.Short() {
		size = 512 << 10
	}
	f := newFixture(t, size, DefaultChunkSize)
	s1, stats1 := f.server(t, Faults{}, false, nil)
	s2, stats2 := f.server(t, Faults{}, false, nil)
	client := f.client(t, []string{s1.URL, s2.URL}, nil)
	var requestBytes, responseBytes, requestCount int64
	for _, workload := range []string{"full", "query"} {
		for _, h := range []string{"H1", "H2", "H3"} {
			t.Run(h+"/"+workload, func(t *testing.T) {
				cfg := f.runConfig(t, h, workload)
				result, err := client.Run(context.Background(), cfg)
				if err != nil || !result.Correct {
					t.Fatalf("incorrect result: %v %+v", err, result)
				}
				if result.ElapsedNanoseconds <= 0 || result.StartedAt.After(result.EndedAt) || result.Bytes.TLSWireBytes != nil || result.Bytes.IPWireBytes != nil {
					t.Fatal("invalid measurement provenance")
				}
				if result.DataSHA256 != f.dataset.Manifest().ObjectSHA256 {
					t.Fatal("object digest mismatch")
				}
				for _, r := range result.Requests {
					if r.TLSVersion != tls.VersionTLS13 || !r.CertificateVerified || r.LocalAddress == "" || r.RemoteAddress == "" || r.EndedAt.Before(r.StartedAt) {
						t.Fatalf("TLS/measurement invariant: %+v", r)
					}
				}
				if workload == "full" {
					got, err := os.ReadFile(cfg.OutputPath)
					if err != nil || !bytes.Equal(got, f.data) {
						t.Fatal("artifact differs from dataset")
					}
					if result.DataResponseBodyBytes != int64(size) {
						t.Fatalf("full-object body bytes=%d, want %d", result.DataResponseBodyBytes, size)
					}
				} else {
					if result.Query == nil || result.Query.Digest != cfg.ExpectedQueryDigest {
						t.Fatal("query differs from local exact result")
					}
					if h == "H3" {
						if result.Bytes.ResponseBodyBytesRead >= int64(size/4) {
							t.Fatal("query response unexpectedly contains the full object")
						}
					} else if result.DataResponseBodyBytes != int64(size) {
						t.Fatal("local query must receive the complete object")
					}
				}
				requestBytes += result.Bytes.RequestBodyBytesReadByTransport
				responseBytes += result.Bytes.ResponseBodyBytesRead
				requestCount += int64(len(result.Requests))
			})
		}
	}
	a, b := stats1.Stats(), stats2.Stats()
	if a.RequestBodyBytesRead+b.RequestBodyBytesRead != requestBytes || a.ResponseBodyBytesWritten+b.ResponseBodyBytesWritten != responseBytes || a.Requests+b.Requests != requestCount {
		t.Fatalf("client/server application body counters disagree: client=%d/%d/%d server=%+v %+v", requestBytes, responseBytes, requestCount, a, b)
	}
}

func TestStripedFaultRecovery(t *testing.T) {
	for _, fault := range []struct {
		name    string
		fault   Faults
		timeout time.Duration
	}{{"drop-mid-transfer", Faults{DropAfterBytes: 16 << 10, DropFirstRequests: 100}, 5 * time.Second}, {"slow-timeout", Faults{DelayBeforeBody: 2 * time.Second}, 500 * time.Millisecond}} {
		t.Run(fault.name, func(t *testing.T) {
			f := newFixture(t, 512<<10, 64<<10)
			bad, _ := f.server(t, fault.fault, false, nil)
			good, _ := f.server(t, Faults{}, false, nil)
			client := f.client(t, []string{bad.URL, good.URL}, func(c *ClientConfig) { c.RequestTimeout = fault.timeout; c.Concurrency = 2 })
			result, err := client.Run(context.Background(), f.runConfig(t, "H2", "full"))
			if err != nil || !result.Correct || result.Retries == 0 {
				t.Fatalf("recovery failed: %v %+v", err, result)
			}
			if result.PeakConcurrentChunkRequests > 2 {
				t.Fatal("unbounded concurrency")
			}
			failed := false
			retried := false
			for _, r := range result.Requests {
				if r.Operation == "chunk" && r.Endpoint == bad.URL && r.Error != "" {
					failed = true
				}
				if r.Operation == "chunk" && r.Endpoint == good.URL && r.Attempt > 1 {
					retried = true
				}
			}
			if !failed || !retried {
				t.Fatal("missing actual failed-path and healthy retry measurements")
			}
		})
	}
}

func TestCorruptionRejectedAndRetried(t *testing.T) {
	f := newFixture(t, 256<<10, 64<<10)
	index := 0
	bad, _ := f.server(t, Faults{CorruptChunk: &index}, false, nil)
	good, _ := f.server(t, Faults{}, false, nil)
	for _, h := range []string{"H1", "H2", "H3"} {
		t.Run(h, func(t *testing.T) {
			client := f.client(t, []string{bad.URL}, nil)
			cfg := f.runConfig(t, h, "full")
			result, err := client.Run(context.Background(), cfg)
			if err == nil || result.Correct {
				t.Fatal("corrupt object accepted")
			}
			if _, err := os.Stat(cfg.OutputPath); !os.IsNotExist(err) {
				t.Fatal("corrupt artifact was published")
			}
		})
	}
	client := f.client(t, []string{bad.URL, good.URL}, nil)
	result, err := client.Run(context.Background(), f.runConfig(t, "H2", "full"))
	if err != nil || !result.Correct || result.Retries == 0 {
		t.Fatalf("verified retry failed: %v %+v", err, result)
	}
}

func TestResumeRevalidatesCacheAndFencesWrongObject(t *testing.T) {
	f := newFixture(t, 512<<10, 64<<10)
	s, _ := f.server(t, Faults{}, false, nil)
	client := f.client(t, []string{s.URL}, nil)
	cfg := f.runConfig(t, "H2", "full")
	cfg.CheckpointAfterChunks = 3
	partial, err := client.Run(context.Background(), cfg)
	if !errors.Is(err, ErrCheckpoint) || partial.NewlyVerifiedChunks != 3 || partial.Correct {
		t.Fatalf("checkpoint: %v %+v", err, partial)
	}
	// Simulate local corruption between processes; a completed bitmap is not trusted.
	if err := os.WriteFile(filepath.Join(cfg.CacheDir, "chunk-000000.bin"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg.Resume = true
	cfg.CheckpointAfterChunks = 0
	resumed, err := client.Run(context.Background(), cfg)
	if err != nil || !resumed.Correct || resumed.ResumedChunks != 2 {
		t.Fatalf("resume: %v %+v", err, resumed)
	}
	if resumed.DataResponseBodyBytes != int64(len(f.data))-2*(64<<10) {
		t.Fatal("resume did not reuse exactly the reverified chunks")
	}
	other := newFixture(t, 513<<10, 64<<10)
	otherS, _ := other.server(t, Faults{}, false, nil)
	otherC := other.client(t, []string{otherS.URL}, nil)
	wrong := other.runConfig(t, "H2", "full")
	wrong.CacheDir = cfg.CacheDir
	wrong.Resume = true
	if r, err := otherC.Run(context.Background(), wrong); err == nil || r.Correct {
		t.Fatal("wrong-object cache was accepted")
	}
	lock, err := openCache(cfg.CacheDir, f.dataset.Manifest(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.close()
	if _, err := openCache(cfg.CacheDir, f.dataset.Manifest(), true); err == nil {
		t.Fatal("concurrent cache writer was accepted")
	}
}

func TestTLSAuthenticationHostnameAndIdentityFences(t *testing.T) {
	f := newFixture(t, 64<<10, 16<<10)
	server, _ := f.server(t, Faults{}, false, nil)
	t.Run("wrong-secret", func(t *testing.T) {
		wrong := filepath.Join(t.TempDir(), "secret")
		os.WriteFile(wrong, []byte(strings.Repeat("x", 32)), 0600)
		client := f.client(t, []string{server.URL}, func(c *ClientConfig) { c.SecretFile = wrong })
		if r, err := client.Run(context.Background(), f.runConfig(t, "H1", "full")); err == nil || r.Correct {
			t.Fatal("bad auth accepted")
		}
	})
	t.Run("untrusted-ca", func(t *testing.T) {
		other := newFixture(t, 0, 4096)
		client := f.client(t, []string{server.URL}, func(c *ClientConfig) { c.CAFile = other.caFile })
		if r, err := client.Run(context.Background(), f.runConfig(t, "H1", "full")); err == nil || r.Correct {
			t.Fatal("untrusted server accepted")
		}
	})
	t.Run("wrong-hostname", func(t *testing.T) {
		cert, _, _ := f.issue(t, "wrong-host", false, true)
		s, _ := f.server(t, Faults{}, false, &cert)
		client := f.client(t, []string{s.URL}, nil)
		if r, err := client.Run(context.Background(), f.runConfig(t, "H1", "full")); err == nil || r.Correct {
			t.Fatal("wrong hostname accepted")
		}
	})
	t.Run("mtls", func(t *testing.T) {
		s, _ := f.server(t, Faults{}, true, nil)
		without := f.client(t, []string{s.URL}, nil)
		if r, err := without.Run(context.Background(), f.runConfig(t, "H1", "full")); err == nil || r.Correct {
			t.Fatal("missing client identity accepted")
		}
		with := f.client(t, []string{s.URL}, func(c *ClientConfig) { c.SecretFile = ""; c.CertFile = f.clientCertFile; c.KeyFile = f.clientKeyFile })
		if r, err := with.Run(context.Background(), f.runConfig(t, "H1", "full")); err != nil || !r.Correct {
			t.Fatalf("mTLS failed: %v", err)
		}
	})
	t.Run("expected-object", func(t *testing.T) {
		client := f.client(t, []string{server.URL}, nil)
		cfg := f.runConfig(t, "H1", "full")
		cfg.ExpectedSHA256 = strings.Repeat("0", 64)
		if r, err := client.Run(context.Background(), cfg); err == nil || r.Correct {
			t.Fatal("wrong object pin accepted")
		}
	})
}

func TestProtocolBoundsAndNoFilesystemRouting(t *testing.T) {
	f := newFixture(t, 128<<10, 64<<10)
	s, _ := f.server(t, Faults{}, false, nil)
	client := f.client(t, []string{s.URL}, nil)
	m := f.dataset.Manifest()
	for _, route := range []string{"/v1/../dataset.bin", "/v1/%2e%2e/dataset.bin", "/v1/chunk?index=-1", "/v1/chunk?index=99999", "/v1/chunk?index=0&path=/etc/passwd", "/v1/object?url=https://example.invalid"} {
		resp, _, err := client.request(context.Background(), &observation{}, 0, http.MethodGet, route, "negative-probe", nil, 1, &m, nil)
		if resp != nil {
			resp.Body.Close()
		}
		if err == nil {
			t.Fatalf("invalid route accepted: %s", route)
		}
	}
	if _, err := NewClient(ClientConfig{Endpoints: []string{"http://127.0.0.1"}, CAFile: f.caFile, SecretFile: f.secretFile}); err == nil {
		t.Fatal("plaintext endpoint accepted")
	}
	large := newFixture(t, 2<<20, 64<<10)
	largeServer, _ := large.server(t, Faults{}, false, nil)
	cfg := large.runConfig(t, "H2", "full")
	limited := large.client(t, []string{largeServer.URL}, func(c *ClientConfig) { c.MaxMemoryBytes = 1 << 20; c.Concurrency = 32 })
	if _, err := limited.Run(context.Background(), cfg); err == nil {
		t.Fatal("chunk memory overcommit accepted")
	}
	tiny := f.client(t, []string{s.URL}, func(c *ClientConfig) { c.MaxObject = 1 })
	if _, err := tiny.Run(context.Background(), f.runConfig(t, "H1", "full")); err == nil {
		t.Fatal("oversized object accepted")
	}
	if _, err := OpenDataset(context.Background(), filepath.Join(f.dir, "dataset.bin"), 4096, 1); err == nil {
		t.Fatal("oversized local dataset accepted")
	}
	plan := Plan{Version: ProtocolVersion, Operation: "shell", ObjectSHA256: m.ObjectSHA256, MaxByte: 255}
	if _, err := Evaluate(context.Background(), bytes.NewReader(f.data), m, plan); err == nil {
		t.Fatal("arbitrary compute plan accepted")
	}
}

func TestCancellationAndMetadataMismatch(t *testing.T) {
	f := newFixture(t, 256<<10, 64<<10)
	slow, _ := f.server(t, Faults{DelayBeforeBody: time.Second}, false, nil)
	client := f.client(t, []string{slow.URL}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if r, err := client.Run(ctx, f.runConfig(t, "H1", "full")); err == nil || r.Correct {
		t.Fatal("canceled transfer accepted")
	}
	// Preserve a signed-in endpoint and manifest but deliberately return a wrong ETag.
	handler, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile})
	if err != nil {
		t.Fatal(err)
	}
	proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chunk" {
			w = &wrongETagWriter{ResponseWriter: w}
		}
		handler.ServeHTTP(w, r)
	})
	s := httptest.NewUnstartedServer(proxy)
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{f.serverCert}}
	s.StartTLS()
	defer s.Close()
	c := f.client(t, []string{s.URL}, nil)
	if r, err := c.Run(context.Background(), f.runConfig(t, "H2", "full")); err == nil || r.Correct {
		t.Fatal("wrong response ETag accepted")
	}
}

type wrongETagWriter struct{ http.ResponseWriter }

func (w *wrongETagWriter) WriteHeader(code int) {
	w.Header().Set("ETag", "\"wrong\"")
	w.ResponseWriter.WriteHeader(code)
}
func (w *wrongETagWriter) Write(p []byte) (int, error) {
	w.Header().Set("ETag", "\"wrong\"")
	return w.ResponseWriter.Write(p)
}
func (w *wrongETagWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func TestExactQueryAndManifestProperties(t *testing.T) {
	for _, size := range []int{0, 1, 4095, 4096, 4097, 65537} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := newFixture(t, size, 4096)
			m := f.dataset.Manifest()
			for _, filter := range [][2]byte{{0, 255}, {0, 0}, {255, 255}, {31, 197}} {
				p := Plan{Version: ProtocolVersion, Operation: "byte-stats", ObjectSHA256: m.ObjectSHA256, MinByte: filter[0], MaxByte: filter[1]}
				q, err := Evaluate(context.Background(), bytes.NewReader(f.data), m, p)
				if err != nil {
					t.Fatal(err)
				}
				selected := []byte{}
				var sum uint64
				for _, b := range f.data {
					if b >= filter[0] && b <= filter[1] {
						selected = append(selected, b)
						sum += uint64(b)
					}
				}
				digest := sha256.Sum256(selected)
				if q.Value.TotalBytes != int64(size) || q.Value.MatchedBytes != int64(len(selected)) || q.Value.Sum != sum || q.Value.SelectedSHA256 != hex.EncodeToString(digest[:]) || q.Digest != digestJSON(q.Value) {
					t.Fatal("query differs from independent scalar oracle")
				}
				if err := q.Validate(m, p); err != nil {
					t.Fatal(err)
				}
			}
			bad := m
			bad.ChunkSHA256 = append(append([]string{}, m.ChunkSHA256...), strings.Repeat("0", 64))
			if err := bad.Validate(DefaultMaxObject); err == nil {
				t.Fatal("invalid chunk geometry accepted")
			}
		})
	}
}

// Keep helpers' strict body boundary visible to a tiny reader with non-file EOF behavior.
func TestStrictJSONAndObjectBoundary(t *testing.T) {
	for _, body := range []string{`{"version":1}{}`, `{"unknown":true}`} {
		var p Plan
		if err := decodeJSON(strings.NewReader(body), 4096, &p); err == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
	if _, err := readBounded(io.LimitReader(strings.NewReader("0123456789"), 10), 4); err == nil {
		t.Fatal("oversized body accepted")
	}
}

func TestRemoteQueryRequiresIndependentComparison(t *testing.T) {
	f := newFixture(t, 128<<10, 64<<10)
	m := f.dataset.Manifest()
	cfg := f.runConfig(t, "H3", "query")
	reference, err := Evaluate(context.Background(), bytes.NewReader(f.data), m, cfg.Plan)
	if err != nil {
		t.Fatal(err)
	}
	forged := reference
	forged.Value.Sum++
	forged.Digest = digestJSON(forged.Value)
	ordinary, err := NewServer(f.dataset, ServerConfig{SecretFile: f.secretFile})
	if err != nil {
		t.Fatal(err)
	}
	secret, err := LoadSecretFile(f.secretFile)
	if err != nil {
		t.Fatal(err)
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/query" {
			ordinary.ServeHTTP(w, r)
			return
		}
		if !authenticated(r, secret, false) {
			http.Error(w, "auth", 401)
			return
		}
		w.Header().Set("ETag", m.ETag)
		w.Header().Set("X-Fabric-Lab-Object-SHA256", m.ObjectSHA256)
		writeJSON(w, forged)
	})
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{f.serverCert}}
	server.StartTLS()
	defer server.Close()
	client := f.client(t, []string{server.URL}, nil)
	if r, err := client.Run(context.Background(), cfg); err == nil || r.Correct {
		t.Fatal("self-consistent but false query result accepted")
	}
	cfg.ExpectedQueryDigest = ""
	r, err := client.Run(context.Background(), cfg)
	if err != nil || r.Correct || !strings.Contains(r.Validation, "independent local comparison") {
		t.Fatalf("uncompared result incorrectly graded: %v %+v", err, r)
	}
}

func FuzzExactQuery(f *testing.F) {
	f.Add([]byte{}, uint8(0), uint8(255))
	f.Add([]byte{0, 255, 1, 254, 127, 127}, uint8(31), uint8(197))
	f.Add(deterministicData(4097), uint8(0), uint8(0))
	f.Fuzz(func(t *testing.T, data []byte, lo, hi uint8) {
		if len(data) > 64<<10 {
			t.Skip()
		}
		if lo > hi {
			lo, hi = hi, lo
		}
		sum := sha256.Sum256(data)
		m := Manifest{Version: ProtocolVersion, ObjectSHA256: hex.EncodeToString(sum[:]), Size: int64(len(data)), ChunkSize: 4096, ChunkSHA256: []string{}}
		m.ETag = "\"" + m.ObjectSHA256 + "\""
		for off := 0; off < len(data); off += 4096 {
			end := off + 4096
			if end > len(data) {
				end = len(data)
			}
			h := sha256.Sum256(data[off:end])
			m.ChunkSHA256 = append(m.ChunkSHA256, hex.EncodeToString(h[:]))
		}
		if err := m.Validate(DefaultMaxObject); err != nil {
			t.Fatal(err)
		}
		p := Plan{Version: ProtocolVersion, Operation: "byte-stats", ObjectSHA256: m.ObjectSHA256, MinByte: lo, MaxByte: hi}
		result, err := Evaluate(context.Background(), bytes.NewReader(data), m, p)
		if err != nil {
			t.Fatal(err)
		}
		selected := make([]byte, 0, len(data))
		var wantSum uint64
		for i := range data {
			if lo <= data[i] && data[i] <= hi {
				selected = append(selected, data[i])
				wantSum += uint64(data[i])
			}
		}
		selectedHash := sha256.Sum256(selected)
		if result.Value.TotalBytes != int64(len(data)) || result.Value.MatchedBytes != int64(len(selected)) || result.Value.Sum != wantSum || result.Value.SelectedSHA256 != hex.EncodeToString(selectedHash[:]) || result.Digest != digestJSON(result.Value) {
			t.Fatal("typed result differs from scalar oracle")
		}
	})
}

func TestDeterministicDatasetIsNotCompressible(t *testing.T) {
	data := deterministicData(256 << 10)
	var encoded bytes.Buffer
	writer, err := flate.NewWriter(&encoded, flate.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if encoded.Len() < len(data)*99/100 {
		t.Fatal("comparison dataset unexpectedly compresses by more than one percent")
	}
	if !bytes.Equal(data, deterministicData(len(data))) {
		t.Fatal("dataset generation is not deterministic")
	}
}
