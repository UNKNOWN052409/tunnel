// Package http11 implements HTTP/1.1 client and server transport.
// The HTTP transport wraps net/http and provides streaming Conn semantics
// via a custom dial-based approach.
package http11

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for HTTP/1.1.
// Supports raw TCP streams and CONNECT through HTTP or HTTPS proxies.
type Transport struct {
	client        *http.Client
	tlsConfig     *tls.Config
	proxyURL      *url.URL
	httpTransport *http.Transport
}

// Option configures the HTTP transport.
type Option func(*Transport)

// WithTLSConfig sets the TLS configuration for connections to HTTPS proxies.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(t *Transport) { t.tlsConfig = cfg }
}

// WithProxy sets an HTTP or HTTPS proxy. Invalid URLs and unsupported proxy
// features are reported by Dial, since Option cannot return an error.
func WithProxy(proxyURL string) Option {
	return func(t *Transport) {
		u, err := url.Parse(proxyURL)
		if err != nil {
			// Keep invalid configuration visible to Dial. Silently dropping it
			// would bypass the requested proxy and connect directly instead.
			u = &url.URL{}
		}
		t.proxyURL = u
	}
}

// New creates an HTTP/1.1 transport.
func New(opts ...Option) *Transport {
	t := &Transport{}
	for _, o := range opts {
		o(t)
	}

	httpTransport := &http.Transport{
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		MaxConnsPerHost:       50,
	}
	if t.tlsConfig != nil {
		t.tlsConfig = t.tlsConfig.Clone()
		httpTransport.TLSClientConfig = t.tlsConfig.Clone()
	}
	if t.proxyURL != nil {
		httpTransport.Proxy = http.ProxyURL(t.proxyURL)
	}

	t.httpTransport = httpTransport
	t.client = &http.Client{
		Transport: httpTransport,
		Timeout:   30 * time.Second,
	}
	return t
}

// Dial creates an HTTP connection by making a CONNECT request to establish
// a tunnel through an HTTP proxy, or by creating a raw TCP connection if
// no proxy is configured.
func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t.proxyURL != nil {
		return t.connectViaProxy(ctx, endpoint)
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, err
	}
	return &streamConn{Conn: conn}, nil
}

// Listen creates an HTTP server listener. Accepts raw TCP connections.
func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		ln.Close()
		return nil, err
	}
	return &listener{ln: ln}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "http",
		Version:     "1.0.0",
		Security:    transport.SecurityNone,
		Reliability: transport.ReliabilityReliable,
		Latency:     transport.LatencyMedium,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
}

func (t *Transport) Capabilities() transport.TransportCapabilities {
	return transport.TransportCapabilities{
		Encryption:  false,
		Multiplex:   false,
		Ordered:     true,
		Reliable:    true,
		FlowControl: false,
		Congestion:  false,
		Datagram:    false,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	if err := ctx.Err(); err != nil {
		return transport.TransportHealth{Error: err.Error()}
	}
	return transport.TransportHealth{Error: "HTTP endpoint health not probed"}
}

// Close closes idle connections held by the underlying http.Transport.
// This should be called during transport shutdown to release resources
// (e.g., idle TCP connections, ephemeral ports).
func (t *Transport) Close() {
	if t.httpTransport != nil {
		t.httpTransport.CloseIdleConnections()
	}
}

type listener struct {
	ln net.Listener
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return &streamConn{Conn: conn}, nil
}

func (l *listener) Close() error   { return l.ln.Close() }
func (l *listener) Addr() net.Addr { return l.ln.Addr() }

var _ transport.Transport = (*Transport)(nil)
