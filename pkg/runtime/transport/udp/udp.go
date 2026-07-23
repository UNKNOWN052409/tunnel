// Package udp implements the UDP transport.
// UDP is datagram-oriented; the Conn interface maps each Read to one datagram
// and each Write to one datagram. Connected-UDP mode is used for clients
// (Dial), and unconnected mode for servers (Listen).
package udp

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for UDP.
type Transport struct {
	dialTimeout time.Duration
	readTimeout time.Duration
}

// Option configures the UDP transport.
type Option func(*Transport)

// WithReadTimeout sets the default read timeout on accepted connections.
func WithReadTimeout(d time.Duration) Option {
	return func(t *Transport) { t.readTimeout = d }
}

// New creates a UDP transport.
func New(opts ...Option) *Transport {
	t := &Transport{
		dialTimeout: 10 * time.Second,
		readTimeout: 30 * time.Second,
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	addr, err := net.ResolveUDPAddr("udp", endpoint)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return nil, err
	}
	return &datagramConn{Conn: conn, readTimeout: t.readTimeout}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	addr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	return &listener{conn: conn, readTimeout: t.readTimeout}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "udp",
		Version:     "1.0.0",
		Security:    transport.SecurityNone,
		Reliability: transport.ReliabilityBestEffort,
		Latency:     transport.LatencyLow,
		MuxCapable:  true,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
}

func (t *Transport) Capabilities() transport.TransportCapabilities {
	return transport.TransportCapabilities{
		Encryption:  false,
		Multiplex:   true,
		Ordered:     false,
		Reliable:    false,
		FlowControl: false,
		Congestion:  false,
		Datagram:    true,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	return transport.TransportHealth{Alive: true}
}

// datagramConn wraps a connected UDP connection to implement transport.Conn.
type datagramConn struct {
	Conn        *net.UDPConn
	readTimeout time.Duration
	readMu      sync.Mutex
	writeMu     sync.Mutex
}

func (c *datagramConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.readTimeout > 0 {
		c.Conn.SetReadDeadline(time.Now().Add(c.readTimeout))
	}
	n, _, err := c.Conn.ReadFromUDP(p)
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (c *datagramConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.Conn.Write(p)
}

func (c *datagramConn) Close() error { return c.Conn.Close() }

func (c *datagramConn) LocalAddr() net.Addr  { return c.Conn.LocalAddr() }
func (c *datagramConn) RemoteAddr() net.Addr { return c.Conn.RemoteAddr() }

func (c *datagramConn) SetReadDeadline(t time.Time) error  { return c.Conn.SetReadDeadline(t) }
func (c *datagramConn) SetWriteDeadline(t time.Time) error { return c.Conn.SetWriteDeadline(t) }
func (c *datagramConn) Flush() error                       { return nil }

// listener wraps a UDP connection. Accept waits for a datagram and returns
// a wrapper that reads/writes through the shared listener connection,
// scoped to a specific remote address. This avoids source-port mismatch
// that would occur if we created separate connected UDP sockets.
type listener struct {
	conn        *net.UDPConn
	readTimeout time.Duration
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	buf := make([]byte, 65536)
	n, remote, err := l.conn.ReadFromUDP(buf)
	if err != nil {
		return nil, err
	}
	dc := &acceptedConn{
		listener:    l.conn,
		remote:      remote,
		buf:         make([]byte, n),
		readTimeout: l.readTimeout,
	}
	copy(dc.buf, buf[:n])
	return dc, nil
}

func (l *listener) Close() error   { return l.conn.Close() }
func (l *listener) Addr() net.Addr { return l.conn.LocalAddr() }

// acceptedConn reads/writes through a shared listener UDP connection,
// scoped to a specific remote address.
type acceptedConn struct {
	listener    *net.UDPConn
	remote      *net.UDPAddr
	buf         []byte // first datagram buffered during Accept
	readTimeout time.Duration
	mu          sync.Mutex
	consumed    bool
}

func (c *acceptedConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.consumed && len(c.buf) > 0 {
		c.consumed = true
		return copy(p, c.buf), nil
	}
	if c.readTimeout > 0 {
		c.listener.SetReadDeadline(time.Now().Add(c.readTimeout))
	}
	n, _, err := c.listener.ReadFromUDP(p)
	return n, err
}

func (c *acceptedConn) Write(p []byte) (int, error) {
	return c.listener.WriteToUDP(p, c.remote)
}

func (c *acceptedConn) Close() error {
	// Don't close the shared listener; that's done by listener.Close().
	return nil
}

func (c *acceptedConn) LocalAddr() net.Addr  { return c.listener.LocalAddr() }
func (c *acceptedConn) RemoteAddr() net.Addr { return c.remote }

func (c *acceptedConn) SetReadDeadline(t time.Time) error  { return c.listener.SetReadDeadline(t) }
func (c *acceptedConn) SetWriteDeadline(t time.Time) error { return c.listener.SetWriteDeadline(t) }
func (c *acceptedConn) Flush() error                       { return nil }

var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
var _ transport.Conn = (*datagramConn)(nil)
var _ transport.Conn = (*acceptedConn)(nil)
