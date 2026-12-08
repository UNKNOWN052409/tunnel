package control

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

const (
	controlMaxBodyBytes      = 1 << 20
	controlMaxHeaderBytes    = 32 << 10
	controlReadHeaderTimeout = 5 * time.Second
	controlReadTimeout       = 10 * time.Second
	controlWriteTimeout      = 30 * time.Second
	controlIdleTimeout       = 60 * time.Second
	controlRequestTimeout    = 30 * time.Second
)

func validAPIVersion(version string) bool {
	if version == "" || version == "." || version == ".." {
		return false
	}
	for _, character := range version {
		if !((character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') || character == '-' || character == '_' || character == '.') {
			return false
		}
	}
	return true
}

// Validate all transport configuration before opening a socket. Plaintext binds
// use literal loopback addresses, avoiding wildcard binds and DNS rebinding.
func controlTLSConfig(cfg Config) (*tls.Config, error) {
	if cfg.APIPort < 0 || cfg.APIPort > 65535 {
		return nil, fmt.Errorf("control: invalid API port")
	}
	if cfg.APIAddr == "" || strings.TrimSpace(cfg.APIAddr) != cfg.APIAddr {
		return nil, fmt.Errorf("control: explicit API bind address required")
	}
	if !cfg.APITLSEnabled {
		if cfg.APITLSCert != "" || cfg.APITLSKey != "" {
			return nil, fmt.Errorf("control: TLS certificate/key require api_tls_enabled")
		}
		addr, err := netip.ParseAddr(cfg.APIAddr)
		if err != nil || !addr.Unmap().IsLoopback() {
			return nil, fmt.Errorf("control: plaintext API requires a literal loopback bind; enable TLS for other addresses")
		}
		return nil, nil
	}
	if cfg.APITLSCert == "" || cfg.APITLSKey == "" {
		return nil, fmt.Errorf("control: TLS certificate and private key are required")
	}
	pair, err := tls.LoadX509KeyPair(cfg.APITLSCert, cfg.APITLSKey)
	if err != nil {
		return nil, fmt.Errorf("control: load API TLS certificate/key: %w", err)
	}
	switch key := pair.PrivateKey.(type) {
	case *rsa.PrivateKey:
		if key.N.BitLen() < 2048 {
			return nil, fmt.Errorf("control: API TLS RSA key must be at least 2048 bits")
		}
	case *ecdsa.PrivateKey:
		if key.Curve != elliptic.P256() && key.Curve != elliptic.P384() && key.Curve != elliptic.P521() {
			return nil, fmt.Errorf("control: unsupported API TLS elliptic curve")
		}
	case ed25519.PrivateKey:
		if len(key) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("control: invalid API TLS Ed25519 key")
		}
	default:
		return nil, fmt.Errorf("control: unsupported API TLS private key")
	}
	now := time.Now()
	for i, der := range pair.Certificate {
		certificate, err := x509.ParseCertificate(der)
		if err != nil {
			return nil, fmt.Errorf("control: parse API TLS certificate: %w", err)
		}
		if now.Before(certificate.NotBefore) || !now.Before(certificate.NotAfter) {
			return nil, fmt.Errorf("control: API TLS certificate is not currently valid")
		}
		if i == 0 {
			pair.Leaf = certificate
		}
	}
	if pair.Leaf == nil {
		return nil, fmt.Errorf("control: API TLS certificate chain is empty")
	}
	leaf := pair.Leaf
	if len(leaf.ExtKeyUsage)+len(leaf.UnknownExtKeyUsage) > 0 {
		serverAuth := false
		for _, usage := range leaf.ExtKeyUsage {
			if usage == x509.ExtKeyUsageServerAuth || usage == x509.ExtKeyUsageAny {
				serverAuth = true
			}
		}
		if !serverAuth {
			return nil, fmt.Errorf("control: API TLS certificate does not permit server authentication")
		}
	}
	if leaf.KeyUsage != 0 && leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
		return nil, fmt.Errorf("control: API TLS certificate does not permit digital signatures")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
		NextProtos:   []string{"http/1.1"},
	}, nil
}

type controlContextReader struct {
	ctx context.Context
	io.Reader
}

func (reader controlContextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := reader.Reader.Read(buffer)
	if ctxErr := reader.ctx.Err(); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}

func (s *APIServer) readControlBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.ContentLength > controlMaxBodyBytes {
		s.writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return nil, false
	}
	if r.Body == nil {
		return nil, s.requestContextValid(w, r.Context())
	}
	body := http.MaxBytesReader(w, r.Body, controlMaxBodyBytes)
	defer body.Close()
	stopClosing := context.AfterFunc(r.Context(), func() { _ = body.Close() })
	defer stopClosing()
	data, err := io.ReadAll(controlContextReader{ctx: r.Context(), Reader: body})
	if !s.requestContextValid(w, r.Context()) {
		return nil, false
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		} else {
			s.writeError(w, http.StatusBadRequest, "could not read request body")
		}
		return nil, false
	}
	return data, true
}

func (s *APIServer) requestContextValid(w http.ResponseWriter, ctx context.Context) bool {
	if err := ctx.Err(); err != nil {
		status := http.StatusRequestTimeout
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		s.writeError(w, status, "request canceled or timed out")
		return false
	}
	return true
}
