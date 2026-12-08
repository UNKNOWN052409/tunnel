package realitylab

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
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

func serverNameTestCertificate(t *testing.T, f *labFixture, name string) tls.Certificate {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: serial,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP(name)},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, f.ca, pub, f.caKey)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	if err := parsed.VerifyHostname("127.0.0.1"); err == nil {
		t.Fatal("test leaf must not authorize the loopback socket name")
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: parsed}
}

func TestServerNameMappingValidation(t *testing.T) {
	f := newFixture(t, 128<<10, 64<<10)
	origins := []string{"https://127.0.0.1:24001", "https://127.0.0.1:24002"}
	cfg := ClientConfig{Endpoints: origins, ServerNames: []string{"100.64.0.1", "fd7a:115c:a1e0::2"}, CAFile: f.caFile, SecretFile: f.secretFile}
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	for i, ep := range client.endpoints {
		tlsConfig := ep.transport.TLSClientConfig
		if tlsConfig.ServerName != cfg.ServerNames[i] || ep.serverName != cfg.ServerNames[i] || tlsConfig.RootCAs == nil || tlsConfig.MinVersion != tls.VersionTLS13 || tlsConfig.InsecureSkipVerify {
			t.Fatalf("endpoint %d lost its ordered identity or verified TLS configuration", i)
		}
	}

	for _, name := range []string{"100.64.0.0", "100.127.255.255", "fd7a:115c:a1e0::", "fd7a:115c:a1e0:ffff:ffff:ffff:ffff:ffff"} {
		t.Run("accepted/"+name, func(t *testing.T) {
			candidate := cfg
			candidate.Endpoints = origins[:1]
			candidate.ServerNames = []string{name}
			c, err := NewClient(candidate)
			if err != nil {
				t.Fatal(err)
			}
			c.Close()
		})
	}

	for _, names := range [][]string{{}, {"100.64.0.1"}, {"100.64.0.1", "100.64.0.2", "100.64.0.3"}} {
		candidate := cfg
		candidate.ServerNames = names
		if c, err := NewClient(candidate); err == nil {
			c.Close()
			t.Fatalf("accepted mismatched server-name count %d for %d endpoints", len(names), len(origins))
		}
	}
	for _, name := range []string{
		"", "100.64.0.1 ", " 100.64.0.1", "100.64.0.1\n", "localhost", "tail.example",
		"127.0.0.1", "8.8.8.8", "100.63.255.255", "100.128.0.0", "100.064.0.1",
		"100.64.0.1/32", "100.64.0.1:443", "[100.64.0.1]", "::ffff:100.64.0.1",
		"fd7a:115c:a1e1::1", "FD7A:115C:A1E0::1", "fd7a:115c:a1e0:0:0:0:0:1",
		"fd7a:115c:a1e0::1%eth0", "[fd7a:115c:a1e0::1]", "::1",
	} {
		t.Run("rejected-name/"+name, func(t *testing.T) {
			candidate := cfg
			candidate.ServerNames = []string{name, "100.64.0.2"}
			if c, err := NewClient(candidate); err == nil {
				c.Close()
				t.Fatal("accepted a noncanonical or non-Tailscale TLS identity")
			}
		})
	}
	for _, origin := range []string{
		"https://localhost:24001", "https://[::1]:24001", "https://127.0.0.2:24001",
		"https://100.64.0.1:24001", "https://8.8.8.8:24001", "https://example.invalid:24001",
		"https://[127.0.0.1]:24001", "https://127.0.0.1:", "https://127.0.0.1:0",
		"https://127.0.0.1:65536", "https://127.0.0.1:24001/object", "http://127.0.0.1:24001",
		"https://user@127.0.0.1:24001", "https://127.0.0.1:24001/?query=yes",
	} {
		t.Run("rejected-socket/"+origin, func(t *testing.T) {
			candidate := cfg
			candidate.Endpoints = []string{origin}
			candidate.ServerNames = []string{"100.64.0.1"}
			if c, err := NewClient(candidate); err == nil {
				c.Close()
				t.Fatal("explicit TLS-name mode accepted a socket outside the exact loopback origin policy")
			}
		})
	}

	// Omitting the mapping preserves ordinary URL-hostname verification and origin policy.
	for _, origin := range []string{"https://100.64.0.1:24001", "https://example.invalid:443", origins[0]} {
		candidate := cfg
		candidate.Endpoints = []string{origin}
		candidate.ServerNames = nil
		c, err := NewClient(candidate)
		if err != nil {
			t.Fatal(err)
		}
		if c.endpoints[0].transport.TLSClientConfig.ServerName != "" || c.endpoints[0].transport.TLSClientConfig.InsecureSkipVerify {
			t.Fatal("default mode overrode URL-hostname verification")
		}
		c.Close()
	}
}

func TestServerNameMappingVerifiedTLS(t *testing.T) {
	f := newFixture(t, 512<<10, 64<<10)
	names := []string{"100.64.0.11", "fd7a:115c:a1e0::12"}
	cert1 := serverNameTestCertificate(t, f, names[0])
	cert2 := serverNameTestCertificate(t, f, names[1])
	s1, _ := f.server(t, Faults{}, false, &cert1)
	s2, _ := f.server(t, Faults{}, false, &cert2)
	origins := []string{s1.URL, s2.URL}
	client := f.client(t, origins, func(c *ClientConfig) { c.ServerNames = names })
	for _, workload := range []string{"full", "query"} {
		for _, h := range []string{"H1", "H2", "H3"} {
			t.Run(h+"/"+workload, func(t *testing.T) {
				cfg := f.runConfig(t, h, workload)
				result, err := client.Run(context.Background(), cfg)
				if err != nil || !result.Correct || result.DataSHA256 != f.dataset.Manifest().ObjectSHA256 {
					t.Fatalf("ordered TLS mapping failed: %v %+v", err, result)
				}
				if len(result.Endpoints) != len(names) {
					t.Fatal("missing endpoint identity provenance")
				}
				for i, check := range result.Endpoints {
					if check.Endpoint != origins[i] || check.TLSServerName != names[i] || !check.Eligible {
						t.Fatalf("wrong endpoint identity: %+v", check)
					}
				}
				chunks := map[string]int{}
				for _, r := range result.Requests {
					if r.TLSVersion != tls.VersionTLS13 || !r.CertificateVerified || r.LocalAddress == "" || r.RemoteAddress == "" {
						t.Fatalf("connection was not verified TLS 1.3: %+v", r)
					}
					if r.Operation == "chunk" && r.Error == "" && r.Status == http.StatusOK {
						chunks[r.Endpoint]++
					}
				}
				if h == "H2" && (chunks[s1.URL] == 0 || chunks[s2.URL] == 0) {
					t.Fatal("H2 did not transfer chunks over both mapped connections")
				}
				if workload == "full" {
					got, err := os.ReadFile(cfg.OutputPath)
					if err != nil || !bytes.Equal(got, f.data) || result.DataResponseBodyBytes != int64(len(f.data)) {
						t.Fatal("full-object artifact or measured body bytes differ")
					}
				} else if result.Query == nil || result.Query.Digest != cfg.ExpectedQueryDigest {
					t.Fatal("query differs from the exact local reference")
				}
			})
		}
	}

	reversed := f.client(t, []string{s2.URL, s1.URL}, func(c *ClientConfig) {
		c.ServerNames = []string{names[1], names[0]}
	})
	for i := range reversed.endpoints {
		if _, err := reversed.manifest(context.Background(), &observation{}, i); err != nil {
			t.Fatalf("matching reversed endpoint/name order failed: %v", err)
		}
	}
	for _, supplied := range [][]string{nil, {names[1], names[0]}} {
		bad := f.client(t, origins, func(c *ClientConfig) { c.ServerNames = supplied })
		for i := range bad.endpoints {
			_, err := bad.manifest(context.Background(), &observation{}, i)
			var mismatch x509.HostnameError
			if !errors.As(err, &mismatch) {
				t.Fatalf("missing/swapped TLS name did not reject the wrong SAN: %v", err)
			}
		}
	}
}

func TestServerNameMappingTrustAndAuthentication(t *testing.T) {
	f := newFixture(t, 128<<10, 64<<10)
	other := newFixture(t, 128<<10, 64<<10)
	name := "100.64.0.21"
	cert := serverNameTestCertificate(t, f, name)
	s, _ := f.server(t, Faults{}, false, &cert)
	untrusted := f.client(t, []string{s.URL}, func(c *ClientConfig) {
		c.ServerNames = []string{name}
		c.CAFile = other.caFile
	})
	_, err := untrusted.manifest(context.Background(), &observation{}, 0)
	var authority x509.UnknownAuthorityError
	if !errors.As(err, &authority) {
		t.Fatalf("mapped TLS name bypassed CA verification: %v", err)
	}
	wrongSecret := filepath.Join(t.TempDir(), "wrong-secret.txt")
	if err := os.WriteFile(wrongSecret, []byte(strings.Repeat("x", 48)), 0600); err != nil {
		t.Fatal(err)
	}
	unauthorized := f.client(t, []string{s.URL}, func(c *ClientConfig) {
		c.ServerNames = []string{name}
		c.SecretFile = wrongSecret
	})
	if _, err := unauthorized.manifest(context.Background(), &observation{}, 0); err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("mapped TLS name bypassed header authentication: %v", err)
	}

	mutual, _ := f.server(t, Faults{}, true, &cert)
	mtls := f.client(t, []string{mutual.URL}, func(c *ClientConfig) {
		c.ServerNames = []string{name}
		c.SecretFile = ""
		c.CertFile = f.clientCertFile
		c.KeyFile = f.clientKeyFile
	})
	if _, err := mtls.manifest(context.Background(), &observation{}, 0); err != nil {
		t.Fatalf("verified mapped TLS with client authentication failed: %v", err)
	}
	missingClient := f.client(t, []string{mutual.URL}, func(c *ClientConfig) { c.ServerNames = []string{name} })
	if _, err := missingClient.manifest(context.Background(), &observation{}, 0); err == nil {
		t.Fatal("mTLS origin accepted a client without a client certificate")
	}

	legacyReached := make(chan struct{}, 1)
	legacy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case legacyReached <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	legacy.TLS = &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	legacy.StartTLS()
	t.Cleanup(legacy.Close)
	strict := f.client(t, []string{legacy.URL}, func(c *ClientConfig) { c.ServerNames = []string{name} })
	if _, err := strict.manifest(context.Background(), &observation{}, 0); err == nil {
		t.Fatal("mapped TLS name enabled a downgrade below TLS 1.3")
	}
	select {
	case <-legacyReached:
		t.Fatal("TLS 1.2 request reached the HTTP handler")
	default:
	}
}
