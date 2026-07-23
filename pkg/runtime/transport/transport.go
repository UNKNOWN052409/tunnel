// Package transport defines the Universal Transport Layer (UTL) interfaces.
// All transport implementations (TCP, UDP, TLS, UDS, SOCKS5, HTTP, etc.)
// implement the Transport, Conn, and Listener interfaces defined here.
//
// Higher layers (tunnel, proxy, gateway, router, mesh) must depend only on
// this package, never on protocol-specific implementations.
package transport

import (
	"context"
	"errors"
	"net"
	"time"
)

// Common transport errors.
var (
	ErrTimeout               = errors.New("transport: operation timed out")
	ErrConnectionRefused     = errors.New("transport: connection refused")
	ErrHandshakeFailed       = errors.New("transport: handshake failed")
	ErrProtocolError         = errors.New("transport: protocol error")
	ErrTLSFailure            = errors.New("transport: TLS failure")
	ErrUnsupportedCapability = errors.New("transport: unsupported capability")
	ErrNetworkFailure        = errors.New("transport: network failure")
	ErrTemporaryFailure      = errors.New("transport: temporary failure")
	ErrPermanentFailure      = errors.New("transport: permanent failure")
	ErrNoSuitableTransport   = errors.New("transport: no suitable transport available")
	ErrTransportClosed       = errors.New("transport: transport is closed")
)

// SecurityLevel classifies the encryption guarantees of a transport.
type SecurityLevel int8

const (
	SecurityNone   SecurityLevel = 0
	SecurityStream SecurityLevel = 1 // payload encryption (TLS)
	SecurityMutual SecurityLevel = 2 // mutual TLS authentication
)

func (s SecurityLevel) String() string {
	switch s {
	case SecurityNone:
		return "none"
	case SecurityStream:
		return "encrypted"
	case SecurityMutual:
		return "mutual"
	default:
		return "unknown"
	}
}

// Reliability classifies delivery guarantees.
type Reliability int8

const (
	ReliabilityBestEffort Reliability = 0
	ReliabilityReliable   Reliability = 1
)

// LatencyProfile classifies expected latency.
type LatencyProfile int8

const (
	LatencyLow    LatencyProfile = 0 // <5ms (local UDS)
	LatencyMedium LatencyProfile = 1 // 5-50ms (same-region TCP)
	LatencyHigh   LatencyProfile = 2 // >50ms (intercontinental, satellite)
)

// TransportInfo describes a transport implementation's metadata.
type TransportInfo struct {
	Name        string
	Version     string
	Security    SecurityLevel
	Reliability Reliability
	Latency     LatencyProfile
	MuxCapable  bool
	Platforms   []string
}

// TransportCapabilities describes the feature set of a transport.
type TransportCapabilities struct {
	Encryption  bool
	Multiplex   bool
	Ordered     bool
	Reliable    bool
	FlowControl bool
	Congestion  bool
	Datagram    bool // message-oriented (vs stream)
}

// TransportHealth describes the operational status of a transport.
type TransportHealth struct {
	Alive   bool
	Latency time.Duration
	Error   string // empty if healthy
}

// Conn is a bidirectional connection over any transport.
// It matches net.Conn semantics for compatibility, with:
// - Context-aware Flush
// - No dependency on net.Conn (implementations can wrap net.Conn)
type Conn interface {
	Read(p []byte) (n int, err error)
	Write(p []byte) (n int, err error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
}

// Listener accepts inbound connections.
type Listener interface {
	Accept(ctx context.Context) (Conn, error)
	Close() error
	Addr() net.Addr
}

// Transport creates connections and listeners for a specific protocol.
type Transport interface {
	// Dial creates an outbound connection.
	Dial(ctx context.Context, endpoint string) (Conn, error)

	// Listen creates a listener for inbound connections.
	Listen(ctx context.Context, address string) (Listener, error)

	// Info returns metadata about this transport implementation.
	Info() TransportInfo

	// Capabilities returns the feature set.
	Capabilities() TransportCapabilities

	// Health checks operational status.
	Health(ctx context.Context) TransportHealth
}

// ScoredTransport pairs a transport with a selection score.
type ScoredTransport struct {
	Transport Transport
	Score     int
}

// Registry manages available transports and provides lookup/selection.
type Registry interface {
	Register(t Transport, priority int) error
	Unregister(name string) error
	Lookup(name string) (Transport, bool)
	SelectByCapability(caps TransportCapabilities) (Transport, error)
	SelectByPreference(required TransportCapabilities, order []string) (Transport, error)
	List() []TransportInfo
}

// ConnWrapper wraps a net.Conn to implement transport.Conn.
// Most transport implementations use this to avoid boilerplate.
type ConnWrapper struct {
	Conn    net.Conn
	FlushFn func() error
}

func (w *ConnWrapper) Read(p []byte) (int, error)         { return w.Conn.Read(p) }
func (w *ConnWrapper) Write(p []byte) (int, error)        { return w.Conn.Write(p) }
func (w *ConnWrapper) Close() error                       { return w.Conn.Close() }
func (w *ConnWrapper) LocalAddr() net.Addr                { return w.Conn.LocalAddr() }
func (w *ConnWrapper) RemoteAddr() net.Addr               { return w.Conn.RemoteAddr() }
func (w *ConnWrapper) SetReadDeadline(t time.Time) error  { return w.Conn.SetReadDeadline(t) }
func (w *ConnWrapper) SetWriteDeadline(t time.Time) error { return w.Conn.SetWriteDeadline(t) }
func (w *ConnWrapper) Flush() error {
	if w.FlushFn != nil {
		return w.FlushFn()
	}
	return nil
}

// Ensure ConnWrapper implements Conn.
var _ Conn = (*ConnWrapper)(nil)
