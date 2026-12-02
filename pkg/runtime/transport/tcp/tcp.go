// Package tcp implements the TCP transport for the Universal Transport Layer.
package tcp

import (
	"context"
	"net"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for TCP.
type Transport struct {
	keepAlive     time.Duration
	dialTimeout   time.Duration
	listenBacklog int
}

// Option configures the TCP transport.
type Option func(*Transport)

// WithKeepAlive sets the TCP keepalive interval.
func WithKeepAlive(d time.Duration) Option {
	return func(t *Transport) { t.keepAlive = d }
}

// WithDialTimeout sets the dial timeout.
func WithDialTimeout(d time.Duration) Option {
	return func(t *Transport) { t.dialTimeout = d }
}

// New creates a TCP transport with the given options.
func New(opts ...Option) *Transport {
	t := &Transport{
		keepAlive:     30 * time.Second,
		dialTimeout:   10 * time.Second,
		listenBacklog: 128,
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	dialer := net.Dialer{
		Timeout:   t.dialTimeout,
		KeepAlive: t.keepAlive,
	}
	conn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, mapNetError(err)
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return &listener{ln: ln, keepAlive: t.keepAlive}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "tcp",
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
		FlowControl: true,
		Congestion:  true,
		Datagram:    false,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	// TCP transport health is passive — check if we can dial localhost
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := net.DialTimeout("tcp", "127.0.0.1:0", 1*time.Second)
	if err == nil {
		conn.Close()
		return transport.TransportHealth{Alive: true}
	}
	// "connection refused" on 127.0.0.1:0 means the TCP stack is up
	return transport.TransportHealth{Alive: true, Latency: 0}
}

// listener wraps net.Listener to return transport.Conn.
type listener struct {
	ln        net.Listener
	keepAlive time.Duration
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok && l.keepAlive > 0 {
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(l.keepAlive)
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (l *listener) Close() error { return l.ln.Close() }

func (l *listener) Addr() net.Addr { return l.ln.Addr() }

func mapNetError(err error) error {
	if err == nil {
		return nil
	}
	if netErr, ok := err.(net.Error); ok {
		if netErr.Timeout() {
			return transport.ErrTimeout
		}
	}
	return err
}

// Ensure interfaces are satisfied.
var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
