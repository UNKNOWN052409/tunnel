// Package tunnel defines the Universal Tunnel & Session Layer (UTSL).
// All tunnel implementations (ClientTunnel, ServerTunnel, etc.) implement
// the Tunnel, Session, and Channel interfaces defined here.
//
// Higher layers (proxy, gateway, router, mesh) must depend only on this
// package, never on transport-specific or protocol-specific implementations.
package tunnel

import (
	"context"
	"errors"
	"net"
	"time"
)

// Common tunnel errors.
var (
	ErrTunnelClosed         = errors.New("tunnel: tunnel is closed")
	ErrSessionClosed        = errors.New("tunnel: session is closed")
	ErrChannelClosed        = errors.New("tunnel: channel is closed")
	ErrInvalidChannel       = errors.New("tunnel: invalid channel ID")
	ErrChannelBusy          = errors.New("tunnel: channel is busy")
	ErrFlowControlBlocked   = errors.New("tunnel: flow control window exhausted")
	ErrNegotiationFailed    = errors.New("tunnel: capability negotiation failed")
	ErrAuthenticationFailed = errors.New("tunnel: authentication failed")
	ErrReconnectLimit       = errors.New("tunnel: maximum reconnection attempts reached")
	ErrSessionExpired       = errors.New("tunnel: session has expired")
	ErrSessionMigrating     = errors.New("tunnel: session is being migrated")
	ErrInvalidState         = errors.New("tunnel: invalid state for operation")
	ErrPeerNotFound         = errors.New("tunnel: peer not found")
	ErrNoSuitableTunnel     = errors.New("tunnel: no suitable tunnel available")
)

// TunnelState represents the lifecycle state of a tunnel.
type TunnelState int8

const (
	TunnelStateNew            TunnelState = 0
	TunnelStateInitializing   TunnelState = 1
	TunnelStateAuthenticating TunnelState = 2
	TunnelStateNegotiating    TunnelState = 3
	TunnelStateActive         TunnelState = 4
	TunnelStatePaused         TunnelState = 5
	TunnelStateRecovering     TunnelState = 6
	TunnelStateMigrating      TunnelState = 7
	TunnelStateClosing        TunnelState = 8
	TunnelStateClosed         TunnelState = 9
	TunnelStateCleanedUp      TunnelState = 10
)

func (s TunnelState) String() string {
	switch s {
	case TunnelStateNew:
		return "new"
	case TunnelStateInitializing:
		return "initializing"
	case TunnelStateAuthenticating:
		return "authenticating"
	case TunnelStateNegotiating:
		return "negotiating"
	case TunnelStateActive:
		return "active"
	case TunnelStatePaused:
		return "paused"
	case TunnelStateRecovering:
		return "recovering"
	case TunnelStateMigrating:
		return "migrating"
	case TunnelStateClosing:
		return "closing"
	case TunnelStateClosed:
		return "closed"
	case TunnelStateCleanedUp:
		return "cleaned_up"
	default:
		return "unknown"
	}
}

// SessionState represents the lifecycle state of a session.
type SessionState int8

const (
	SessionStateCreated  SessionState = 0
	SessionStateOpen     SessionState = 1
	SessionStateActive   SessionState = 2
	SessionStateIdle     SessionState = 3
	SessionStateExpiring SessionState = 4
	SessionStateClosed   SessionState = 5
	SessionStateMigrating SessionState = 6
)

func (s SessionState) String() string {
	switch s {
	case SessionStateCreated:
		return "created"
	case SessionStateOpen:
		return "open"
	case SessionStateActive:
		return "active"
	case SessionStateIdle:
		return "idle"
	case SessionStateExpiring:
		return "expiring"
	case SessionStateClosed:
		return "closed"
	case SessionStateMigrating:
		return "migrating"
	default:
		return "unknown"
	}
}

// ChannelState represents the lifecycle state of a channel.
type ChannelState int8

const (
	ChannelStateNew   ChannelState = 0
	ChannelStateOpen  ChannelState = 1
	ChannelStateClosed ChannelState = 2
	ChannelStateReset ChannelState = 3
)

func (s ChannelState) String() string {
	switch s {
	case ChannelStateNew:
		return "new"
	case ChannelStateOpen:
		return "open"
	case ChannelStateClosed:
		return "closed"
	case ChannelStateReset:
		return "reset"
	default:
		return "unknown"
	}
}

// SessionID is a unique session identifier.
type SessionID string

// ChannelID is a unique channel identifier within a session (0-255).
type ChannelID uint8

// TunnelID is a unique tunnel identifier.
type TunnelID string

// TunnelIdentity represents a peer's identity.
type TunnelIdentity struct {
	PeerID     string
	Role       string // "client", "server", "relay", "gateway"
	Credential string // pre-shared key, token, or TLS cert fingerprint
	PublicKey  []byte // optional: for future asymmetric auth
	Metadata   map[string]string
}

// TunnelEndpoint describes the endpoint of a tunnel connection.
type TunnelEndpoint struct {
	Identity   TunnelIdentity
	Address    string
	Transport  string // transport protocol name (e.g., "tcp", "tls")
	Priority   int
	Tags       map[string]string
	Capability TunnelCapabilities
	Timeout    time.Duration
}

// TunnelInfo describes a tunnel implementation.
type TunnelInfo struct {
	Name        string
	Version     string
	TunnelType  string // "client", "server", "reverse", etc.
	State       TunnelState
	Transport   string // underlying transport name
	LocalID     TunnelID
	RemoteID    string
	CreatedAt   time.Time
	Platforms   []string
}

// TunnelCapabilities describes the features of a tunnel.
type TunnelCapabilities struct {
	Multiplex   bool
	Compression bool
	Encryption  bool
	FlowControl bool
	Keepalive   bool
	Reconnect   bool
	MaxChannels uint8
}

// TunnelHealth describes the operational status of a tunnel.
type TunnelHealth struct {
	Alive   bool
	State   TunnelState
	Latency time.Duration
	Error   string
}

// SessionInfo describes a session's metadata.
type SessionInfo struct {
	ID         SessionID
	TunnelID   TunnelID
	State      SessionState
	CreatedAt  time.Time
	ExpiresAt  time.Time
	BytesIn    uint64
	BytesOut   uint64
	Channels   int
	Latency    time.Duration
	RemotePeer string
}

// SessionHealth describes the operational status of a session.
type SessionHealth struct {
	Alive   bool
	State   SessionState
	Latency time.Duration
	Error   string
}

// ChannelOption configures a channel when opening.
type ChannelOption func(*channelConfig)

type channelConfig struct {
	bufferSize  int
	priority    int
}

// WithChannelBufferSize sets the channel's read buffer size.
func WithChannelBufferSize(size int) ChannelOption {
	return func(c *channelConfig) { c.bufferSize = size }
}

// WithChannelPriority sets the channel's scheduling priority.
func WithChannelPriority(priority int) ChannelOption {
	return func(c *channelConfig) { c.priority = priority }
}

// RouteContext carries routing metadata through the tunnel layer.
type RouteContext struct {
	Destination string
	Priority    int
	Tags        map[string]string
	Policy      string
}

// RoutePolicy defines routing constraints.
type RoutePolicy struct {
	MinEncryption  bool
	MinReliability bool
	MaxLatency     time.Duration
	BandwidthLimit int64
	AllowedPeers   []string
	DeniedPeers    []string
}

// ReconnectPolicy defines automatic reconnection behavior.
type ReconnectPolicy struct {
	MaxRetries   int
	BaseInterval time.Duration
	MaxInterval  time.Duration
	Multiplier   float64
	Jitter       float64
}

// DefaultReconnectPolicy returns a sane default.
func DefaultReconnectPolicy() ReconnectPolicy {
	return ReconnectPolicy{
		MaxRetries:   10,
		BaseInterval: 1 * time.Second,
		MaxInterval:  60 * time.Second,
		Multiplier:   2.0,
		Jitter:       0.1,
	}
}

// DefaultTunnelCapabilities returns a default capabilities set.
func DefaultTunnelCapabilities() TunnelCapabilities {
	return TunnelCapabilities{
		Multiplex:   true,
		FlowControl: true,
		Keepalive:   true,
		MaxChannels: 64,
	}
}

// TraceEvent describes an observable event in the tunnel layer.
type TraceEvent struct {
	Type      string // "session_create", "channel_open", "reconnect", "error"
	TunnelID  string
	SessionID string
	ChannelID uint8
	Timestamp time.Time
	Details   map[string]string
}

// TraceCallback is called when a trace event occurs.
type TraceCallback func(event TraceEvent)

// Tunnel creates and manages sessions over a transport.
type Tunnel interface {
	// Dial initiates an outbound tunnel to a remote peer.
	Dial(ctx context.Context, endpoint TunnelEndpoint) (Session, error)
	// Listen starts accepting inbound tunnel connections.
	Listen(ctx context.Context, endpoint TunnelEndpoint) error
	// Accept waits for and returns the next inbound session.
	Accept(ctx context.Context) (Session, error)
	// Close closes the tunnel and all active sessions.
	Close() error
	// Info returns metadata about this tunnel.
	Info() TunnelInfo
	// Capabilities returns supported features.
	Capabilities() TunnelCapabilities
	// Health returns operational status.
	Health(ctx context.Context) TunnelHealth
}

// Session is a logical communication context within a tunnel.
type Session interface {
	ID() SessionID
	TunnelID() TunnelID
	OpenChannel(ctx context.Context, opts ...ChannelOption) (Channel, error)
	AcceptChannel(ctx context.Context) (Channel, error)
	Close() error
	SetDeadline(t time.Time) error
	Health(ctx context.Context) SessionHealth
	Info() SessionInfo
}

// Channel is a bidirectional byte stream within a session.
// Multiple channels can be multiplexed over a single tunnel connection.
type Channel interface {
	ID() ChannelID
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	Flush() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

// NegotiationMessage is exchanged during the Negotiating state.
type NegotiationMessage struct {
	Version           uint8
	Features          uint64
	MaxChannels       uint8
	ReceiveWindow     uint32
	SendWindow        uint32
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	Compression       uint8
	Extensions        []byte
}
