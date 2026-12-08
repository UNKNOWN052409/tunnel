// Package tcp implements the TCP transport for the Universal Transport Layer.
package tcp

import (
	"context"
	"net"
	"sync"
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
	return &listener{ln: ln, keepAlive: t.keepAlive, gate: make(chan struct{}, 1), done: make(chan struct{})}, nil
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
	if err := ctx.Err(); err != nil {
		return transport.TransportHealth{Error: err.Error()}
	}
	return transport.TransportHealth{Alive: true, Error: "passive TCP configuration readiness; endpoint health not probed"}
}

// listener wraps net.Listener to return transport.Conn.
type listener struct {
	ln        net.Listener
	keepAlive time.Duration
	gate      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case l.gate <- struct{}{}:
		defer func() { <-l.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dl := l.ln.(*net.TCPListener)
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { dl.SetDeadline(time.Now()); close(interrupted) })
	conn, err := l.ln.Accept()
	if !stop() {
		<-interrupted
	}
	resetErr := dl.SetDeadline(time.Time{})
	if ctx.Err() != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	if resetErr != nil {
		conn.Close()
		return nil, resetErr
	}
	if tc, ok := conn.(*net.TCPConn); ok && l.keepAlive > 0 {
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(l.keepAlive)
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (l *listener) Close() error {
	var err error
	l.closeOnce.Do(func() { close(l.done); err = l.ln.Close() })
	return err
}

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
