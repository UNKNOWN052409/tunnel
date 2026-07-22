package tunnel

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// ClientTunnel implements the Tunnel interface as an outbound tunnel initiator.
// It dials the remote endpoint, performs authentication and negotiation,
// and provides sessions to higher layers.
type ClientTunnel struct {
	info     TunnelInfo
	caps     TunnelCapabilities
	identity TunnelIdentity

	transport transport.Transport
	reliable  *ReliableConn
	mux       *multiplexer

	lifecycle    *Lifecycle
	sessionMgr   *SessionManager

	reconnectCfg ReconnectPolicy
	target       TunnelEndpoint

	mu       sync.Mutex
	closed   int32
	closeCh  chan struct{}

	// Accept queue for sessions
	sessionAccept chan *session

	// Authenticator
	auth  Authenticator
	nonce *NonceTracker
}

// NewClientTunnel creates a new client tunnel.
func NewClientTunnel(
	tr transport.Transport,
	identity TunnelIdentity,
	caps TunnelCapabilities,
	opts ...ClientTunnelOption,
) *ClientTunnel {
	ct := &ClientTunnel{
		info: TunnelInfo{
			Name:       "client",
			Version:    "1.0.0",
			TunnelType: "client",
			State:      TunnelStateNew,
		},
		caps:          caps,
		identity:      identity,
		transport:     tr,
		lifecycle:     NewLifecycle(),
		sessionMgr:    NewSessionManager(),
		reconnectCfg:  DefaultReconnectPolicy(),
		closeCh:       make(chan struct{}),
		sessionAccept: make(chan *session, 64),
		nonce:         NewNonceTracker(1024),
	}
	for _, o := range opts {
		o(ct)
	}
	return ct
}

// ClientTunnelOption configures the client tunnel.
type ClientTunnelOption func(*ClientTunnel)

// WithClientAuth sets the authenticator.
func WithClientAuth(auth Authenticator) ClientTunnelOption {
	return func(ct *ClientTunnel) { ct.auth = auth }
}

// WithClientReconnect sets the reconnect policy.
func WithClientReconnect(policy ReconnectPolicy) ClientTunnelOption {
	return func(ct *ClientTunnel) { ct.reconnectCfg = policy }
}

// Dial initiates an outbound tunnel connection.
func (ct *ClientTunnel) Dial(ctx context.Context, endpoint TunnelEndpoint) (Session, error) {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	if atomic.LoadInt32(&ct.closed) != 0 {
		return nil, ErrTunnelClosed
	}

	ct.target = endpoint

	// State: New → Initializing
	if err := ct.lifecycle.Transition(TunnelStateInitializing); err != nil {
		return nil, err
	}

	// Dial the underlying transport
	conn, err := ct.transport.Dial(ctx, endpoint.Address)
	if err != nil {
		ct.lifecycle.TransitionWithError(TunnelStateClosed, err)
		return nil, fmt.Errorf("client tunnel: dial: %w", err)
	}

	raw := &transportConnWrapper{Conn: conn}

	// State: Initializing → Authenticating
	if err := ct.lifecycle.Transition(TunnelStateAuthenticating); err != nil {
		return nil, err
	}

	// Perform authentication handshake over the wire
	if err := ct.performAuthHandshake(ctx, raw, endpoint.Identity); err != nil {
		ct.lifecycle.TransitionWithError(TunnelStateClosed, err)
		return nil, fmt.Errorf("client tunnel: auth: %w", err)
	}

	// State: Authenticating → Negotiating
	if err := ct.lifecycle.Transition(TunnelStateNegotiating); err != nil {
		return nil, err
	}

	// Perform capability negotiation over the wire
	peerCaps, err := ct.performNegotiation(ctx, raw)
	if err != nil {
		ct.lifecycle.TransitionWithError(TunnelStateClosed, err)
		return nil, fmt.Errorf("client tunnel: negotiate: %w", err)
	}

	// Accept peer capabilities (will use minimum agreement)
	_ = peerCaps

	// State: Negotiating → Active
	if err := ct.lifecycle.Transition(TunnelStateActive); err != nil {
		return nil, err
	}

	// Wrap in ReliableConn
	ct.reliable = NewReliableConn(
		raw,
		WithKeepalive(15*time.Second, 10*time.Second, 3),
		WithReconnectPolicy(ct.reconnectCfg),
		WithDisconnectCallback(func(err error) {
			ct.lifecycle.TransitionWithError(TunnelStatePaused, err)
		}),
		WithReconnectCallback(func() {
			ct.reconnect()
		}),
	)

	// Create multiplexer
	ct.mux = newMultiplexer(
		raw,
		WithDefaultSendWindow(int(ct.caps.FlowControlSetting())),
		WithDefaultRecvWindow(int(ct.caps.FlowControlSetting())*4),
	)
	ct.mux.Start()
	ct.reliable.Start()
	ct.info.State = TunnelStateActive

	// Create the first session
	sess, err := ct.createSession(ctx, endpoint.Identity.PeerID)
	if err != nil {
		return nil, err
	}

	return sess, nil
}

// performAuthHandshake sends authentication credentials over the wire and
// verifies the server's response.
func (ct *ClientTunnel) performAuthHandshake(ctx context.Context, conn io.ReadWriter, identity TunnelIdentity) error {
	// Format: [peerID_len:2][peerID][credential_len:2][credential]
	if ct.auth == nil {
		// No authenticator configured — send empty credentials
		peerIDLen := uint16(len(identity.PeerID))
		credLen := uint16(0)
		buf := make([]byte, 2+len(identity.PeerID)+2)
		binary.BigEndian.PutUint16(buf[0:2], peerIDLen)
		copy(buf[2:], identity.PeerID)
		binary.BigEndian.PutUint16(buf[2+len(identity.PeerID):], credLen)
		if _, err := conn.Write(buf); err != nil {
			return fmt.Errorf("auth send: %w", err)
		}
	} else {
		credLen := uint16(len(identity.Credential))
		peerIDLen := uint16(len(identity.PeerID))
		buf := make([]byte, 2+peerIDLen+2+credLen)
		binary.BigEndian.PutUint16(buf[0:2], peerIDLen)
		copy(buf[2:], identity.PeerID)
		binary.BigEndian.PutUint16(buf[2+peerIDLen:], credLen)
		copy(buf[2+peerIDLen+2:], identity.Credential)
		if _, err := conn.Write(buf); err != nil {
			return fmt.Errorf("auth send: %w", err)
		}
	}

	// Read auth status: [status:1]
	statusBuf := make([]byte, 1)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, statusBuf); err != nil {
		return fmt.Errorf("auth read response: %w", err)
	}

	if statusBuf[0] != 0 {
		return ErrAuthenticationFailed
	}

	return nil
}

// performNegotiation exchanges capability messages with the server.
func (ct *ClientTunnel) performNegotiation(ctx context.Context, conn io.ReadWriter) (*TunnelCapabilities, error) {
	// Send our capabilities: [version:2][flags:2]
	// flags: bit0=multiplex, bit1=compression, bit2=encryption, bit3=flowControl, bit4=keepalive
	var capsFlags uint16
	if ct.caps.Multiplex {
		capsFlags |= 1 << 0
	}
	if ct.caps.FlowControl {
		capsFlags |= 1 << 1
	}
	if ct.caps.Keepalive {
		capsFlags |= 1 << 2
	}

	buf := make([]byte, 4)
	binary.BigEndian.PutUint16(buf[0:2], 1) // version 1
	binary.BigEndian.PutUint16(buf[2:4], capsFlags)
	if _, err := conn.Write(buf); err != nil {
		return nil, fmt.Errorf("negotiation send: %w", err)
	}

	// Read peer capabilities
	respBuf := make([]byte, 4)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, respBuf); err != nil {
		return nil, fmt.Errorf("negotiation read response: %w", err)
	}

	peerVersion := binary.BigEndian.Uint16(respBuf[0:2])
	peerFlags := binary.BigEndian.Uint16(respBuf[2:4])
	_ = peerVersion

	peerCaps := &TunnelCapabilities{
		Multiplex:  peerFlags&(1<<0) != 0,
		FlowControl: peerFlags&(1<<1) != 0,
		Keepalive:   peerFlags&(1<<2) != 0,
	}

	return peerCaps, nil
}

// ctxReadWriter wraps a context with a io.ReadWriter for deadline support.
type ctxReadWriter struct {
	ctx context.Context
	io.ReadWriter
}

func (c ctxReadWriter) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.ReadWriter.Read(p)
}

// Listen starts the tunnel in server mode (accept inbound connections).
// For client tunnels, this is a no-op that returns nil.
func (ct *ClientTunnel) Listen(ctx context.Context, endpoint TunnelEndpoint) error {
	return fmt.Errorf("client tunnel: cannot listen; use ServerTunnel")
}

// Accept waits for inbound sessions. For client tunnels, this blocks
// on the session accept queue (sessions are created during reconnect).
func (ct *ClientTunnel) Accept(ctx context.Context) (Session, error) {
	select {
	case sess := <-ct.sessionAccept:
		return sess, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ct.closeCh:
		return nil, ErrTunnelClosed
	}
}

// Close closes the tunnel and all sessions.
func (ct *ClientTunnel) Close() error {
	if !atomic.CompareAndSwapInt32(&ct.closed, 0, 1) {
		return ErrTunnelClosed
	}
	close(ct.closeCh)

	ct.lifecycle.Transition(TunnelStateClosing)
	ct.mux.Close()
	ct.reliable.Close()
	ct.lifecycle.Transition(TunnelStateClosed)
	ct.sessionMgr.CloseTunnelSessions(ct.info.LocalID)
	ct.lifecycle.Transition(TunnelStateCleanedUp)
	ct.info.State = TunnelStateClosed

	return nil
}

// Info returns tunnel metadata.
func (ct *ClientTunnel) Info() TunnelInfo { return ct.info }

// Capabilities returns supported features.
func (ct *ClientTunnel) Capabilities() TunnelCapabilities { return ct.caps }

// Health returns operational status.
func (ct *ClientTunnel) Health(ctx context.Context) TunnelHealth {
	alive := atomic.LoadInt32(&ct.closed) == 0 &&
		ct.lifecycle.State() == TunnelStateActive &&
		ct.reliable != nil && ct.reliable.IsHealthy()

	errStr := ""
	if !alive {
		if cerr := ct.lifecycle.LastError(); cerr != nil {
			errStr = cerr.Error()
		}
	}

	return TunnelHealth{
		Alive: alive,
		State: ct.lifecycle.State(),
		Error: errStr,
	}
}

// createSession creates a new session within the tunnel.
func (ct *ClientTunnel) createSession(ctx context.Context, peerID string) (*session, error) {
	sessionID, err := ct.sessionMgr.CreateSession(ct.info.LocalID, peerID)
	if err != nil {
		return nil, err
	}

	sess := &session{
		id:        sessionID,
		tunnelID:  ct.info.LocalID,
		tunnel:    ct,
		mux:       ct.mux,
		closeCh:   make(chan struct{}),
		acceptCh:  make(chan *channel, 64),
		createdAt: time.Now(),
		peerID:    peerID,
	}

	return sess, nil
}

// reconnect attempts to re-establish the tunnel.
func (ct *ClientTunnel) reconnect() {
	ct.mu.Lock()
	defer ct.mu.Unlock()

	if atomic.LoadInt32(&ct.closed) != 0 {
		return
	}

	ct.lifecycle.Transition(TunnelStateRecovering)

	if ct.target.Address == "" {
		ct.lifecycle.TransitionWithError(TunnelStateClosed, fmt.Errorf("no target address for reconnect"))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := ct.transport.Dial(ctx, ct.target.Address)
	if err != nil {
		ct.lifecycle.TransitionWithError(TunnelStatePaused, err)
		return
	}

	// New mux over the new connection
	ct.mux = newMultiplexer(
		&transportConnWrapper{Conn: conn},
		WithDefaultSendWindow(int(ct.caps.FlowControlSetting())),
		WithDefaultRecvWindow(int(ct.caps.FlowControlSetting())*4),
	)
	ct.mux.Start()

	ct.lifecycle.Transition(TunnelStateActive)
}

// ---------------------------------------------------------------------------
// ServerTunnel
// ---------------------------------------------------------------------------

// ServerTunnel implements the Tunnel interface as an inbound tunnel acceptor.
type ServerTunnel struct {
	info        TunnelInfo
	caps        TunnelCapabilities
	identity    TunnelIdentity

	listener    transport.Listener
	transport   transport.Transport

	sessionMgr  *SessionManager
	lifecycle   *Lifecycle

	auth        Authenticator
	nonce       *NonceTracker

	acceptCh    chan Session
	closeCh     chan struct{}
	closed      int32
	mu          sync.Mutex
}

// NewServerTunnel creates a new server tunnel.
func NewServerTunnel(
	tr transport.Transport,
	identity TunnelIdentity,
	caps TunnelCapabilities,
	opts ...ServerTunnelOption,
) *ServerTunnel {
	st := &ServerTunnel{
		info: TunnelInfo{
			Name:       "server",
			Version:    "1.0.0",
			TunnelType: "server",
			State:      TunnelStateNew,
		},
		caps:       caps,
		identity:   identity,
		transport:  tr,
		lifecycle:  NewLifecycle(),
		sessionMgr: NewSessionManager(),
		nonce:      NewNonceTracker(1024),
		acceptCh:   make(chan Session, 64),
		closeCh:    make(chan struct{}),
	}
	for _, o := range opts {
		o(st)
	}
	return st
}

// ServerTunnelOption configures the server tunnel.
type ServerTunnelOption func(*ServerTunnel)

// WithServerAuth sets the authenticator.
func WithServerAuth(auth Authenticator) ServerTunnelOption {
	return func(st *ServerTunnel) { st.auth = auth }
}

// Dial is not supported on server tunnel.
func (st *ServerTunnel) Dial(ctx context.Context, endpoint TunnelEndpoint) (Session, error) {
	return nil, fmt.Errorf("server tunnel: cannot dial; use ClientTunnel")
}

// Listen starts accepting inbound connections.
func (st *ServerTunnel) Listen(ctx context.Context, endpoint TunnelEndpoint) error {
	st.mu.Lock()
	defer st.mu.Unlock()

	if atomic.LoadInt32(&st.closed) != 0 {
		return ErrTunnelClosed
	}

	ln, err := st.transport.Listen(ctx, endpoint.Address)
	if err != nil {
		return fmt.Errorf("server tunnel: listen: %w", err)
	}

	st.listener = ln
	st.lifecycle.Transition(TunnelStateInitializing)
	st.lifecycle.Transition(TunnelStateActive)

	// Set info
	id, _ := generateTunnelID()
	st.info.LocalID = id
	st.info.State = TunnelStateActive

	// Accept loop
	go st.acceptLoop(ctx)

	return nil
}

// acceptLoop accepts inbound connections and creates sessions.
func (st *ServerTunnel) acceptLoop(ctx context.Context) {
	for {
		conn, err := st.listener.Accept(ctx)
		if err != nil {
			if atomic.LoadInt32(&st.closed) == 0 {
				st.lifecycle.TransitionWithError(TunnelStatePaused, err)
			}
			return
		}

		go st.handleConn(ctx, conn)
	}
}

// handleConn processes an inbound connection.
func (st *ServerTunnel) handleConn(ctx context.Context, conn transport.Conn) {
	raw := &transportConnWrapper{Conn: conn}

	// Step 1: Perform authentication before creating the multiplexer.
	// Read peer identity and credentials, verify, send status.
	peerID, err := st.performServerAuth(ctx, raw)
	if err != nil {
		conn.Close()
		return
	}

	// Step 2: Perform capability negotiation.
	// Read peer caps, send our caps, compute agreement.
	if _, err := st.performServerNegotiation(ctx, raw); err != nil {
		conn.Close()
		return
	}

	// Step 3: Wrap in reliable connection
	rc := NewReliableConn(
		raw,
		WithKeepalive(15*time.Second, 10*time.Second, 3),
	)

	// Create multiplexer
	mux := newMultiplexer(
		raw,
		WithDefaultSendWindow(int(st.caps.FlowControlSetting())),
		WithDefaultRecvWindow(int(st.caps.FlowControlSetting())*4),
	)
	mux.Start()
	rc.Start()

	// Step 4: Create the session
	sessionID, err := st.sessionMgr.CreateSession(st.info.LocalID, peerID)
	if err != nil {
		conn.Close()
		return
	}

	sess := &session{
		id:        sessionID,
		tunnelID:  st.info.LocalID,
		server:    st,
		mux:       mux,
		closeCh:   make(chan struct{}),
		acceptCh:  make(chan *channel, 64),
		createdAt: time.Now(),
		peerID:    peerID,
	}

	select {
	case st.acceptCh <- sess:
	case <-st.closeCh:
		return
	}

	// Block until session is closed
	<-sess.closeCh
}

// performServerAuth reads authentication credentials from the wire,
// validates them with the configured authenticator, and sends the
// status response.
func (st *ServerTunnel) performServerAuth(ctx context.Context, conn io.ReadWriter) (string, error) {
	// Read credentials: [peerID_len:2][peerID][credential_len:2][credential]
	headerBuf := make([]byte, 2)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, headerBuf); err != nil {
		return "", fmt.Errorf("auth read peerID len: %w", err)
	}
	peerIDLen := binary.BigEndian.Uint16(headerBuf)

	peerIDBuf := make([]byte, peerIDLen)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, peerIDBuf); err != nil {
		return "", fmt.Errorf("auth read peerID: %w", err)
	}
	peerID := string(peerIDBuf)

	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, headerBuf); err != nil {
		return "", fmt.Errorf("auth read credential len: %w", err)
	}
	credLen := binary.BigEndian.Uint16(headerBuf)

	// Read credential
	status := byte(0) // 0 = success, 1 = failure
	if credLen > 0 {
		credBuf := make([]byte, credLen)
		if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, credBuf); err != nil {
			return "", fmt.Errorf("auth read credential: %w", err)
		}

		// Validate using authenticator
		identity := TunnelIdentity{
			PeerID:     peerID,
			Credential: string(credBuf),
		}

		if st.auth != nil {
			if _, err := st.auth.Authenticate(ctx, identity); err != nil {
				status = 1
			}
		}
	}

	// Send status response
	if _, err := conn.Write([]byte{status}); err != nil {
		return "", fmt.Errorf("auth send status: %w", err)
	}

	if status != 0 {
		return "", ErrAuthenticationFailed
	}

	return peerID, nil
}

// performServerNegotiation reads the client's capability message and
// responds with the server's capabilities.
func (st *ServerTunnel) performServerNegotiation(ctx context.Context, conn io.ReadWriter) (*TunnelCapabilities, error) {
	// Read peer caps: [version:2][flags:2]
	buf := make([]byte, 4)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, buf); err != nil {
		return nil, fmt.Errorf("negotiation read: %w", err)
	}

	// Send our capabilities
	var capsFlags uint16
	if st.caps.Multiplex {
		capsFlags |= 1 << 0
	}
	if st.caps.FlowControl {
		capsFlags |= 1 << 1
	}
	if st.caps.Keepalive {
		capsFlags |= 1 << 2
	}

	respBuf := make([]byte, 4)
	binary.BigEndian.PutUint16(respBuf[0:2], 1) // version 1
	binary.BigEndian.PutUint16(respBuf[2:4], capsFlags)
	if _, err := conn.Write(respBuf); err != nil {
		return nil, fmt.Errorf("negotiation send: %w", err)
	}

	peerVersion := binary.BigEndian.Uint16(buf[0:2])
	peerFlags := binary.BigEndian.Uint16(buf[2:4])
	_ = peerVersion

	peerCaps := &TunnelCapabilities{
		Multiplex:   peerFlags&(1<<0) != 0,
		FlowControl: peerFlags&(1<<1) != 0,
		Keepalive:   peerFlags&(1<<2) != 0,
	}

	return peerCaps, nil
}

// Accept waits for an inbound session.
func (st *ServerTunnel) Accept(ctx context.Context) (Session, error) {
	select {
	case sess := <-st.acceptCh:
		return sess, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-st.closeCh:
		return nil, ErrTunnelClosed
	}
}

// Close closes the server tunnel.
func (st *ServerTunnel) Close() error {
	if !atomic.CompareAndSwapInt32(&st.closed, 0, 1) {
		return ErrTunnelClosed
	}
	close(st.closeCh)

	st.lifecycle.Transition(TunnelStateClosing)
	if st.listener != nil {
		st.listener.Close()
	}
	st.lifecycle.Transition(TunnelStateClosed)
	st.sessionMgr.CloseTunnelSessions(st.info.LocalID)
	st.lifecycle.Transition(TunnelStateCleanedUp)
	st.info.State = TunnelStateClosed

	return nil
}

// Info returns tunnel metadata.
func (st *ServerTunnel) Info() TunnelInfo { return st.info }

// Capabilities returns supported features.
func (st *ServerTunnel) Capabilities() TunnelCapabilities { return st.caps }

// Health returns operational status.
func (st *ServerTunnel) Health(ctx context.Context) TunnelHealth {
	alive := atomic.LoadInt32(&st.closed) == 0 &&
		st.lifecycle.State() == TunnelStateActive
	errStr := ""
	if !alive {
		if cerr := st.lifecycle.LastError(); cerr != nil {
			errStr = cerr.Error()
		}
	}
	return TunnelHealth{
		Alive: alive,
		State: st.lifecycle.State(),
		Error: errStr,
	}
}

// ---------------------------------------------------------------------------
// session implementation
// ---------------------------------------------------------------------------

// session implements the Session interface.
type session struct {
	id        SessionID
	tunnelID  TunnelID
	tunnel    *ClientTunnel
	server    *ServerTunnel
	mux       *multiplexer
	closeCh   chan struct{}
	acceptCh  chan *channel
	createdAt time.Time
	peerID    string
	closed    int32
}

func (s *session) ID() SessionID            { return s.id }
func (s *session) TunnelID() TunnelID       { return s.tunnelID }

func (s *session) OpenChannel(ctx context.Context, opts ...ChannelOption) (Channel, error) {
	return s.mux.OpenChannel(ctx)
}

func (s *session) AcceptChannel(ctx context.Context) (Channel, error) {
	return s.mux.AcceptChannel(ctx)
}

func (s *session) Close() error {
	if atomic.CompareAndSwapInt32(&s.closed, 0, 1) {
		close(s.closeCh)
	}
	return nil
}

func (s *session) SetDeadline(t time.Time) error { return nil }

func (s *session) Health(ctx context.Context) SessionHealth {
	return SessionHealth{
		Alive: atomic.LoadInt32(&s.closed) == 0,
	}
}

func (s *session) Info() SessionInfo {
	return SessionInfo{
		ID:         s.id,
		TunnelID:   s.tunnelID,
		CreatedAt:  s.createdAt,
		RemotePeer: s.peerID,
	}
}

// ---------------------------------------------------------------------------
// transportConnWrapper adapts transport.Conn to tunnel.Conn
// ---------------------------------------------------------------------------

type transportConnWrapper struct {
	transport.Conn
}

// Add FlowControlSetting method to TunnelCapabilities for defaults.
func (tc TunnelCapabilities) FlowControlSetting() uint32 {
	if tc.FlowControl {
		return 65536 // 64KB default
	}
	return 0
}
