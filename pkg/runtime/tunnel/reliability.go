package tunnel

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Default keepalive parameters
const (
	defaultKeepaliveInterval = 15 * time.Second
	defaultKeepaliveTimeout  = 10 * time.Second
	defaultMissedLimit       = 3
)

// ReliableConn wraps a transport Conn with keepalive and health tracking.
type ReliableConn struct {
	conn Conn

	// Keepalive
	interval time.Duration
	timeout  time.Duration
	missedLimit int

	// Heartbeat tracking
	lastReceived     int64 // atomic: unix nano timestamp
	missedHeartbeats int32 // atomic
	heartbeatSeq     uint32 // atomic: last sequence sent/received

	// Reconnect
	policy ReconnectPolicy

	// Lifecycle
	ctx          context.Context
	cancel       context.CancelFunc
	closeCh      chan struct{}
	closed       int32
	reconnecting int32

	// Notifications
	onDisconnect func(error)
	onReconnect  func()

	mu sync.Mutex
}

// NewReliableConn creates a reliable connection wrapper.
func NewReliableConn(conn Conn, opts ...ReliableOption) *ReliableConn {
	ctx, cancel := context.WithCancel(context.Background())
	rc := &ReliableConn{
		conn:         conn,
		interval:    defaultKeepaliveInterval,
		timeout:     defaultKeepaliveTimeout,
		missedLimit: defaultMissedLimit,
		policy:      DefaultReconnectPolicy(),
		ctx:         ctx,
		cancel:      cancel,
		closeCh:     make(chan struct{}),
	}
	for _, o := range opts {
		o(rc)
	}
	return rc
}

// ReliableOption configures the reliable connection.
type ReliableOption func(*ReliableConn)

// WithKeepalive sets keepalive parameters.
func WithKeepalive(interval, timeout time.Duration, missedLimit int) ReliableOption {
	return func(rc *ReliableConn) {
		rc.interval = interval
		rc.timeout = timeout
		rc.missedLimit = missedLimit
	}
}

// WithReconnectPolicy sets the reconnect policy.
func WithReconnectPolicy(policy ReconnectPolicy) ReliableOption {
	return func(rc *ReliableConn) { rc.policy = policy }
}

// WithDisconnectCallback sets a callback for disconnection.
func WithDisconnectCallback(fn func(error)) ReliableOption {
	return func(rc *ReliableConn) { rc.onDisconnect = fn }
}

// WithReconnectCallback sets a callback for successful reconnection.
func WithReconnectCallback(fn func()) ReliableOption {
	return func(rc *ReliableConn) { rc.onReconnect = fn }
}

// Start begins keepalive and health monitoring.
func (rc *ReliableConn) Start() {
	atomic.StoreInt64(&rc.lastReceived, time.Now().UnixNano())
	go rc.keepaliveLoop()
}

// Conn returns the underlying connection.
func (rc *ReliableConn) Conn() Conn {
	return rc.conn
}

// Read reads data with keepalive tracking.
func (rc *ReliableConn) Read(p []byte) (int, error) {
	// Set read deadline for keepalive-compatible reads
	if rc.timeout > 0 {
		rc.conn.SetReadDeadline(time.Now().Add(rc.timeout * 2))
	}

	n, err := rc.conn.Read(p)
	if err != nil {
		// Check if it's a timeout that could be a missed keepalive
		if isTimeoutError(err) {
			missed := atomic.AddInt32(&rc.missedHeartbeats, 1)
			if missed >= int32(rc.missedLimit) {
				rc.handleDisconnect(err)
			}
		} else {
			rc.handleDisconnect(err)
		}
		return n, err
	}

	if n > 0 {
		atomic.StoreInt64(&rc.lastReceived, time.Now().UnixNano())
		atomic.StoreInt32(&rc.missedHeartbeats, 0)
	}
	return n, nil
}

// Write writes data.
func (rc *ReliableConn) Write(p []byte) (int, error) {
	n, err := rc.conn.Write(p)
	if err != nil {
		rc.handleDisconnect(err)
	}
	return n, err
}

// Close closes the reliable wrapper.
func (rc *ReliableConn) Close() error {
	if !atomic.CompareAndSwapInt32(&rc.closed, 0, 1) {
		return nil
	}
	rc.cancel()
	close(rc.closeCh)
	return rc.conn.Close()
}

// Flush flushes the underlying connection.
func (rc *ReliableConn) Flush() error {
	return rc.conn.Flush()
}

// LocalAddr returns the local address.
func (rc *ReliableConn) LocalAddr() net.Addr {
	return rc.conn.LocalAddr()
}

// RemoteAddr returns the remote address.
func (rc *ReliableConn) RemoteAddr() net.Addr {
	return rc.conn.RemoteAddr()
}

// SetReadDeadline sets the read deadline on the underlying connection.
func (rc *ReliableConn) SetReadDeadline(t time.Time) error {
	return rc.conn.SetReadDeadline(t)
}

// SetWriteDeadline sets the write deadline.
func (rc *ReliableConn) SetWriteDeadline(t time.Time) error {
	return rc.conn.SetWriteDeadline(t)
}

// IsHealthy returns true if the connection is healthy.
func (rc *ReliableConn) IsHealthy() bool {
	if atomic.LoadInt32(&rc.closed) != 0 {
		return false
	}
	if atomic.LoadInt32(&rc.missedHeartbeats) >= int32(rc.missedLimit) {
		return false
	}
	last := atomic.LoadInt64(&rc.lastReceived)
	return time.Since(time.Unix(0, last)) < rc.interval*time.Duration(rc.missedLimit+1)
}

// keepaliveLoop sends periodic pings.
func (rc *ReliableConn) keepaliveLoop() {
	ticker := time.NewTicker(rc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if atomic.LoadInt32(&rc.closed) != 0 {
				return
			}
			rc.sendPing()
		case <-rc.closeCh:
			return
		case <-rc.ctx.Done():
			return
		}
	}
}

// sendPing sends a keepalive ping.
func (rc *ReliableConn) sendPing() {
	seq := atomic.AddUint32(&rc.heartbeatSeq, 1)
	msg := make([]byte, 5)
	msg[0] = ctrlPing
	binary.BigEndian.PutUint32(msg[1:5], seq)

	if _, err := rc.conn.Write(msg); err != nil {
		rc.handleDisconnect(err)
	}
}

// HandlePong processes an incoming pong.
func (rc *ReliableConn) HandlePong(data []byte) {
	if len(data) >= 4 {
		seq := binary.BigEndian.Uint32(data[0:4])
		_ = seq // could validate against last sent seq
	}
	atomic.StoreInt64(&rc.lastReceived, time.Now().UnixNano())
	atomic.StoreInt32(&rc.missedHeartbeats, 0)
}

// handleDisconnect processes a disconnection event.
func (rc *ReliableConn) handleDisconnect(err error) {
	if !atomic.CompareAndSwapInt32(&rc.reconnecting, 0, 1) {
		return // already reconnecting
	}

	if rc.onDisconnect != nil {
		rc.onDisconnect(err)
	}

	// Attempt reconnect
	go rc.reconnectLoop()
}

// reconnectLoop attempts to reconnect with exponential backoff.
func (rc *ReliableConn) reconnectLoop() {
	defer atomic.StoreInt32(&rc.reconnecting, 0)

	attempt := 0
	for {
		if atomic.LoadInt32(&rc.closed) != 0 {
			return
		}

		if rc.policy.MaxRetries > 0 && attempt >= rc.policy.MaxRetries {
			if rc.onDisconnect != nil {
				rc.onDisconnect(ErrReconnectLimit)
			}
			return
		}

		// Calculate backoff
		interval := float64(rc.policy.BaseInterval)
		for i := 0; i < attempt; i++ {
			interval *= rc.policy.Multiplier
		}
		if interval > float64(rc.policy.MaxInterval) {
			interval = float64(rc.policy.MaxInterval)
		}

		// Add jitter
		jitter := interval * rc.policy.Jitter * (rand.Float64() - 0.5)
		interval += jitter

		select {
		case <-time.After(time.Duration(interval)):
		case <-rc.closeCh:
			return
		}

		// Attempt reconnect is delegated to the tunnel implementation
		// The reliable wrapper just signals the need
		if rc.onReconnect != nil {
			rc.onReconnect()
			atomic.StoreInt32(&rc.missedHeartbeats, 0)
			return
		}

		attempt++
	}
}

func isTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	// Check for timeout string patterns
	errStr := err.Error()
	return contains(errStr, "timeout") || contains(errStr, "deadline exceeded") || contains(errStr, "i/o timeout")
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchString(s, substr)
}

func searchString(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// net.Addr is imported in tunnel.go; ensure compile
var _ = net.Addr(nil)
