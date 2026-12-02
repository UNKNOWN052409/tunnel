// Package tls implements the TLS transport — wraps TCP with TLS encryption.
package tls

import (
	"context"
	"crypto/tls"
	"net"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for TLS.
type Transport struct {
	config      *tls.Config
	dialTimeout time.Duration
}

// Option configures the TLS transport.
type Option func(*Transport)

// WithConfig sets the TLS configuration.
func WithConfig(cfg *tls.Config) Option {
	return func(t *Transport) { t.config = cfg }
}

// New creates a TLS transport.
// The config is required and must include at minimum the ServerName for clients
// or a Certificate for servers.
func New(opts ...Option) (*Transport, error) {
	t := &Transport{
		dialTimeout: 10 * time.Second,
	}
	for _, o := range opts {
		o(t)
	}
	if t.config == nil {
		t.config = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}
	// Clone to prevent external mutation
	t.config = t.config.Clone()
	return t, nil
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	dialer := &tls.Dialer{
		Config: t.config,
	}
	conn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, mapTLSError(err)
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	ln, err := tls.Listen("tcp", address, t.config)
	if err != nil {
		return nil, err
	}
	return &listener{ln: ln}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "tls",
		Version:     "1.0.0",
		Security:    transport.SecurityStream,
		Reliability: transport.ReliabilityReliable,
		Latency:     transport.LatencyMedium,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
}

func (t *Transport) Capabilities() transport.TransportCapabilities {
	return transport.TransportCapabilities{
		Encryption:  true,
		Multiplex:   false,
		Ordered:     true,
		Reliable:    true,
		FlowControl: true,
		Congestion:  true,
		Datagram:    false,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	return transport.TransportHealth{Alive: true}
}

type listener struct {
	ln net.Listener
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (l *listener) Close() error   { return l.ln.Close() }
func (l *listener) Addr() net.Addr { return l.ln.Addr() }

func mapTLSError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case isTLSError(err):
		return transport.ErrTLSFailure
	default:
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			return transport.ErrTimeout
		}
		return err
	}
}

func isTLSError(err error) bool {
	if _, ok := err.(tls.RecordHeaderError); ok {
		return true
	}
	if _, ok := err.(*tls.CertificateVerificationError); ok {
		return true
	}
	return false
}

var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
