package forward

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const DefaultClientListen = "127.0.0.1:8080"
const DefaultServerListen = "127.0.0.1:7443"
const MaxSecretBytes = 4096
const maxConfigFileBytes = 1024 * 1024
const DefaultStreamTimeout = 5 * time.Minute

var ErrUpstreamUnavailable = errors.New("forward: fixed upstream unavailable")
var ErrAlreadyRunning = errors.New("forward: service already started or closed")
var ErrHalfCloseUnsupported = errors.New("forward: stream does not support CloseWrite")

// Limits bound active work; pending TCP connections remain in the OS listen backlog.
type Limits struct {
	MaxStreams    int
	MaxSessions   int
	DialTimeout   time.Duration
	StreamTimeout time.Duration
}

func normalizeLimits(l Limits) (Limits, error) {
	if l.MaxStreams == 0 {
		l.MaxStreams = 32
	}
	if l.MaxSessions == 0 {
		l.MaxSessions = 16
	}
	if l.DialTimeout == 0 {
		l.DialTimeout = 10 * time.Second
	}
	if l.StreamTimeout == 0 {
		l.StreamTimeout = DefaultStreamTimeout
	}
	if l.MaxStreams < 1 || l.MaxStreams > 64 {
		return l, errors.New("forward: max streams must be in [1,64]")
	}
	if l.MaxSessions < 1 || l.MaxSessions > 128 {
		return l, errors.New("forward: max sessions must be in [1,128]")
	}
	if l.DialTimeout <= 0 || l.DialTimeout > time.Minute {
		return l, errors.New("forward: dial timeout must be in (0,1m]")
	}
	if l.StreamTimeout <= 0 || l.StreamTimeout > 24*time.Hour {
		return l, errors.New("forward: stream timeout must be in (0,24h]")
	}
	return l, nil
}

type ServerConfig struct {
	Listen    string
	Upstream  string
	Identity  string
	Secret    string
	TLSConfig *tls.Config
	Limits    Limits
}

type ClientConfig struct {
	Listen    string
	Server    string
	Identity  string
	Secret    string
	TLSConfig *tls.Config
	Limits    Limits
}

type TLSFiles struct {
	CA          string
	Certificate string
	Key         string
	ServerName  string
}

// ValidateEndpoint accepts a TCP host and numeric port, including bracketed IPv6.
func ValidateEndpoint(address string, listen bool) error {
	if address == "" || strings.IndexFunc(address, unicode.IsSpace) >= 0 {
		return errors.New("forward: endpoint must be host:port without whitespace")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("forward: endpoint must be host:port: %w", err)
	}
	for _, c := range port {
		if c < '0' || c > '9' {
			return errors.New("forward: endpoint port must be numeric")
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 || (!listen && n == 0) {
		return errors.New("forward: endpoint port is out of range")
	}
	if host == "" {
		if listen {
			return nil
		}
		return errors.New("forward: remote endpoint requires a host")
	}
	if ip := net.ParseIP(host); ip != nil {
		if !listen && (ip.IsUnspecified() || ip.IsMulticast()) {
			return errors.New("forward: remote endpoint requires a unicast destination")
		}
		return nil
	}
	if len(host) > 253 {
		return errors.New("forward: endpoint host is too long")
	}
	host = strings.TrimSuffix(host, ".")
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return errors.New("forward: invalid endpoint host")
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
				return errors.New("forward: invalid endpoint host")
			}
		}
	}
	return nil
}

func validateIdentity(identity string) error {
	if len(identity) < 1 || len(identity) > 256 || !utf8.ValidString(identity) || strings.IndexFunc(identity, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
		return errors.New("forward: identity must be 1 to 256 bytes without whitespace or controls")
	}
	return nil
}

func validateSecret(secret string) error {
	if len(secret) < 1 || len(secret) > MaxSecretBytes || !utf8.ValidString(secret) || strings.TrimSpace(secret) != secret || strings.IndexFunc(secret, unicode.IsControl) >= 0 {
		return errors.New("forward: secret must be nonempty UTF-8 text of at most 4096 bytes without controls or surrounding whitespace")
	}
	return nil
}

func boundedFile(name string, limit int64) ([]byte, error) {
	if name == "" {
		return nil, errors.New("forward: a file path is required")
	}
	metadata, err := os.Stat(name)
	if err != nil {
		return nil, fmt.Errorf("forward: stat configuration file: %w", err)
	}
	if !metadata.Mode().IsRegular() || metadata.Size() > limit {
		return nil, errors.New("forward: configuration file must be a bounded regular file")
	}
	file, err := os.Open(name)
	if err != nil {
		return nil, fmt.Errorf("forward: open configuration file: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("forward: stat configuration file: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("forward: configuration file must be a bounded regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, fmt.Errorf("forward: read configuration file: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, errors.New("forward: configuration file exceeds size limit")
	}
	return data, nil
}

// ReadSecretFile removes one optional line ending. Secret values are never included in errors.
func ReadSecretFile(name string) (string, error) {
	data, err := boundedFile(name, MaxSecretBytes+2)
	if err != nil {
		return "", err
	}
	data = bytes.TrimSuffix(data, []byte("\n"))
	data = bytes.TrimSuffix(data, []byte("\r"))
	secret := string(data)
	if err := validateSecret(secret); err != nil {
		return "", err
	}
	return secret, nil
}

func loadTLS(files TLSFiles, server bool) (*tls.Config, error) {
	ca, err := boundedFile(files.CA, maxConfigFileBytes)
	if err != nil {
		return nil, fmt.Errorf("forward: CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("forward: CA file contains no certificates")
	}
	certPEM, err := boundedFile(files.Certificate, maxConfigFileBytes)
	if err != nil {
		return nil, fmt.Errorf("forward: certificate: %w", err)
	}
	keyPEM, err := boundedFile(files.Key, maxConfigFileBytes)
	if err != nil {
		return nil, fmt.Errorf("forward: private key: %w", err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, errors.New("forward: invalid certificate and private key pair")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}
	if server {
		cfg.ClientCAs = roots
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	} else {
		cfg.RootCAs = roots
		cfg.ServerName = files.ServerName
	}
	return strictTLS(cfg, server)
}

func LoadServerTLS(files TLSFiles) (*tls.Config, error) { return loadTLS(files, true) }
func LoadClientTLS(files TLSFiles) (*tls.Config, error) { return loadTLS(files, false) }

func strictTLS(config *tls.Config, server bool) (*tls.Config, error) {
	if config == nil {
		return nil, errors.New("forward: TLS configuration is required")
	}
	cfg := config.Clone()
	if cfg.InsecureSkipVerify {
		return nil, errors.New("forward: TLS peer verification is required")
	}
	if cfg.GetConfigForClient != nil {
		return nil, errors.New("forward: dynamic TLS configurations are unsupported")
	}
	if cfg.MinVersion == 0 {
		cfg.MinVersion = tls.VersionTLS13
	}
	if cfg.MinVersion < tls.VersionTLS13 || cfg.MaxVersion != 0 && cfg.MaxVersion < cfg.MinVersion {
		return nil, errors.New("forward: TLS 1.3 or newer is required")
	}
	if len(cfg.Certificates) == 0 {
		return nil, errors.New("forward: a certificate and private key are required for mutual TLS")
	}
	cfg.Certificates = append([]tls.Certificate(nil), cfg.Certificates...)
	for i := range cfg.Certificates {
		if len(cfg.Certificates[i].Certificate) == 0 || cfg.Certificates[i].PrivateKey == nil {
			return nil, errors.New("forward: incomplete TLS certificate")
		}
		cert := &cfg.Certificates[i]
		cert.Certificate = append([][]byte(nil), cert.Certificate...)
		for j := range cert.Certificate {
			cert.Certificate[j] = append([]byte(nil), cert.Certificate[j]...)
		}
	}
	if server {
		if cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.ClientCAs == nil {
			return nil, errors.New("forward: server must verify client certificates against a CA")
		}
		cfg.ClientCAs = cfg.ClientCAs.Clone()
	} else {
		if cfg.RootCAs == nil {
			return nil, errors.New("forward: client requires an explicit trusted CA")
		}
		cfg.RootCAs = cfg.RootCAs.Clone()
		if strings.IndexFunc(cfg.ServerName, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
			return nil, errors.New("forward: invalid TLS server name")
		}
	}
	return cfg, nil
}
