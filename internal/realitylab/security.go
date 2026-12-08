package realitylab

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"os"
	"strings"
)

func LoadSecretFile(filename string) ([]byte, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := readBounded(f, 4096)
	if err != nil {
		return nil, err
	}
	s := strings.TrimSpace(string(b))
	if len(s) < 32 || len(s) > 4096 {
		return nil, errors.New("auth secret must contain 32 to 4096 visible ASCII bytes")
	}
	for _, c := range []byte(s) {
		if c < 33 || c > 126 {
			return nil, errors.New("auth secret must contain visible ASCII bytes only")
		}
	}
	return []byte(s), nil
}

func readCA(filename string) (*x509.CertPool, error) {
	b, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, errors.New("CA file contains no valid certificates")
	}
	return pool, nil
}

// ServerTLSConfig always requires TLS 1.3; supplying a client CA also requires mTLS.
func ServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, NextProtos: []string{"http/1.1"}}
	if clientCAFile != "" {
		pool, err := readCA(clientCAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

func tokenOK(header string, secret []byte) bool {
	actual := sha256.Sum256([]byte(header))
	expected := sha256.Sum256(append([]byte("Bearer "), secret...))
	return subtle.ConstantTimeCompare(actual[:], expected[:]) == 1
}

func authenticated(r *http.Request, secret []byte, mtls bool) bool {
	if r.TLS == nil || r.TLS.Version < tls.VersionTLS13 {
		return false
	}
	if mtls && (len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0) {
		return false
	}
	return len(secret) == 0 || tokenOK(r.Header.Get("Authorization"), secret)
}
