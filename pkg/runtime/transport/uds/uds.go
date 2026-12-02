// Package uds implements Unix Domain Socket transport.
// UDS provides the lowest-latency local IPC. On Windows, UDS is available
// since Go 1.20 via AF_UNIX; if unavailable, this transport is not registered.
package uds

import (
	"context"
	"net"
	"os"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for Unix Domain Sockets.
type Transport struct {
	dialTimeout time.Duration
}

// Option configures the UDS transport.
type Option func(*Transport)

// New creates a UDS transport.
func New(opts ...Option) *Transport {
	t := &Transport{
		dialTimeout: 5 * time.Second,
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	// endpoint is the socket path: "/var/run/fabric.sock" on Unix
	dialer := net.Dialer{
		Timeout: t.dialTimeout,
	}
	conn, err := dialer.DialContext(ctx, "unix", endpoint)
	if err != nil {
		return nil, err
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	// Remove existing socket file if present
	os.Remove(address)
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "unix", address)
	if err != nil {
		return nil, err
	}
	return &listener{ln: ln, path: address}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "uds",
		Version:     "1.0.0",
		Security:    transport.SecurityNone,
		Reliability: transport.ReliabilityReliable,
		Latency:     transport.LatencyLow,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin"}, // Windows support varies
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
	return transport.TransportHealth{Alive: true}
}

type listener struct {
	ln   net.Listener
	path string
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (l *listener) Close() error {
	err := l.ln.Close()
	os.Remove(l.path)
	return err
}

func (l *listener) Addr() net.Addr { return l.ln.Addr() }

var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
