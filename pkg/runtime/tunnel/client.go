package tunnel

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

const handshakeVersion uint16 = 2
const maxIdentityBytes = 4096
const maxCredentialBytes = 8192
const handshakeTimeout = 10 * time.Second

type ClientTunnel struct {
	info          TunnelInfo
	caps          TunnelCapabilities
	identity      TunnelIdentity
	transport     transport.Transport
	mux           *multiplexer
	lifecycle     *Lifecycle
	sessionMgr    *SessionManager
	reconnectCfg  ReconnectPolicy
	target        TunnelEndpoint
	mu            sync.Mutex
	closed        int32
	closeCh       chan struct{}
	sessionAccept chan *session
	auth          Authenticator
	active        *session
}
type ClientTunnelOption func(*ClientTunnel)

func WithClientAuth(auth Authenticator) ClientTunnelOption {
	return func(ct *ClientTunnel) { ct.auth = auth }
}
func WithClientReconnect(policy ReconnectPolicy) ClientTunnelOption {
	return func(ct *ClientTunnel) { ct.reconnectCfg = policy }
}
func NewClientTunnel(
	tr transport.Transport,
	identity TunnelIdentity,
	caps TunnelCapabilities,
	opts ...ClientTunnelOption,
) *ClientTunnel {
	caps.Compression = false
	caps.Reconnect = false
	ct := &ClientTunnel{info: TunnelInfo{Name: "client", Version: "2.0.0", TunnelType: "client", CreatedAt: time.Now()}, caps: caps, identity: identity, transport: tr, lifecycle: NewLifecycle(), sessionMgr: NewSessionManager(), closeCh: make(chan struct{}), sessionAccept: make(chan *session, 1)}
	for _, o := range opts {
		o(ct)
	}
	return ct
}
func closeLifecycle(lc *Lifecycle, err error) {
	if lc.State() == TunnelStateNew {
		_ = lc.Transition(TunnelStateInitializing)
	}
	if lc.State() != TunnelStateClosed && lc.State() != TunnelStateCleanedUp {
		_ = lc.TransitionWithError(TunnelStateClosing, err)
		_ = lc.Transition(TunnelStateClosed)
	}
}
func secureTransport(tr transport.Transport) error {
	if tr == nil {
		return fmt.Errorf("tunnel: transport is required")
	}
	caps := tr.Capabilities()
	if !caps.Encryption || !caps.Reliable || !caps.Ordered {
		return fmt.Errorf("tunnel: verified encrypted ordered reliable transport required")
	}
	return nil
}

// handshakeContext binds cancellation to the actual blocking network operations.
func handshakeContext(ctx context.Context, conn Conn) (context.Context, func()) {
	hctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	deadline, _ := hctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	_ = conn.SetWriteDeadline(deadline)
	done := make(chan struct{})
	stop := context.AfterFunc(hctx, func() { _ = conn.SetReadDeadline(time.Now()); _ = conn.SetWriteDeadline(time.Now()); close(done) })
	return hctx, func() {
		if !stop() {
			<-done
		}
		cancel()
		_ = conn.SetReadDeadline(time.Time{})
		_ = conn.SetWriteDeadline(time.Time{})
	}
}
func (ct *ClientTunnel) Dial(ctx context.Context, endpoint TunnelEndpoint) (Session, error) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	if atomic.LoadInt32(&ct.closed) != 0 {
		return nil, ErrTunnelClosed
	}
	if ct.lifecycle.State() != TunnelStateNew {
		return nil, ErrInvalidState
	}
	if err := secureTransport(ct.transport); err != nil {
		return nil, err
	}
	verifier, ok := ct.transport.(interface{ VerifiesServerIdentity() bool })
	if !ok || !verifier.VerifiesServerIdentity() {
		return nil, fmt.Errorf("tunnel: server certificate verification is required")
	}
	if ct.auth == nil {
		return nil, ErrAuthenticationFailed
	}
	if err := ct.lifecycle.Transition(TunnelStateInitializing); err != nil {
		return nil, err
	}
	dctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	stopClose := context.AfterFunc(ct.lifecycle.Context(), cancel)
	defer stopClose()
	conn, err := ct.transport.Dial(dctx, endpoint.Address)
	if err != nil {
		closeLifecycle(ct.lifecycle, err)
		return nil, fmt.Errorf("client tunnel dial: %w", err)
	}
	raw := &transportConnWrapper{Conn: conn}
	success := false
	defer func() {
		if !success {
			_ = raw.Close()
		}
	}()
	hctx, cleanup := handshakeContext(dctx, raw)
	defer cleanup()
	if err = ct.lifecycle.Transition(TunnelStateAuthenticating); err != nil {
		return nil, err
	}
	if err = ct.performAuthHandshake(hctx, raw, ct.identity); err != nil {
		closeLifecycle(ct.lifecycle, err)
		return nil, fmt.Errorf("client tunnel auth: %w", err)
	}
	if err = ct.lifecycle.Transition(TunnelStateNegotiating); err != nil {
		return nil, err
	}
	peerCaps, err := ct.performNegotiation(hctx, raw)
	if err != nil {
		closeLifecycle(ct.lifecycle, err)
		return nil, err
	}
	ct.caps.Keepalive = ct.caps.Keepalive && peerCaps.Keepalive
	ct.caps.Encryption = true
	id, err := generateTunnelID()
	if err != nil {
		closeLifecycle(ct.lifecycle, err)
		return nil, err
	}
	ct.info.LocalID = id
	ct.info.RemoteID = endpoint.Identity.PeerID
	ct.info.Transport = ct.transport.Info().Name
	ct.target = endpoint
	ct.mux = newMultiplexer(raw, WithMultiplexerInitiator(true))
	ct.mux.keepalive = ct.caps.Keepalive
	sess, err := ct.createSession(ctx, endpoint.Identity.PeerID)
	if err != nil {
		ct.mux.Close()
		closeLifecycle(ct.lifecycle, err)
		return nil, err
	}
	sess.bindSessionLifecycle(ct.sessionMgr)
	ct.mux.Start()
	ct.active = sess
	if err = ct.lifecycle.Transition(TunnelStateActive); err != nil {
		sess.Close()
		return nil, err
	}
	ct.info.State = TunnelStateActive
	success = true
	go func() {
		<-ct.mux.closeCh
		_ = ct.lifecycle.TransitionWithError(TunnelStatePaused, ct.mux.failure())
		_ = ct.sessionMgr.CloseSession(sess.id)
	}()
	return sess, nil
}
func (ct *ClientTunnel) performAuthHandshake(ctx context.Context, conn io.ReadWriter, identity TunnelIdentity) error {
	if ct.auth == nil || len(identity.PeerID) == 0 || len(identity.PeerID) > maxIdentityBytes || len(identity.Credential) == 0 || len(identity.Credential) > maxCredentialBytes {
		return ErrAuthenticationFailed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	buf := make([]byte, 4+len(identity.PeerID)+len(identity.Credential))
	binary.BigEndian.PutUint16(buf, uint16(len(identity.PeerID)))
	copy(buf[2:], identity.PeerID)
	offset := 2 + len(identity.PeerID)
	binary.BigEndian.PutUint16(buf[offset:], uint16(len(identity.Credential)))
	copy(buf[offset+2:], identity.Credential)
	if err := writeFull(conn, buf); err != nil {
		return fmt.Errorf("auth send: %w", err)
	}
	status := make([]byte, 1)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, status); err != nil {
		return fmt.Errorf("auth response: %w", err)
	}
	if status[0] != 0 {
		return ErrAuthenticationFailed
	}
	return nil
}
func wireCapabilities(caps TunnelCapabilities) []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint16(buf, handshakeVersion)
	var flags uint16
	if caps.Multiplex {
		flags |= 1
	}
	if caps.FlowControl {
		flags |= 2
	}
	if caps.Keepalive {
		flags |= 4
	}
	binary.BigEndian.PutUint16(buf[2:], flags)
	return buf
}
func parseCapabilities(buf []byte) (*TunnelCapabilities, error) {
	if len(buf) != 4 || binary.BigEndian.Uint16(buf) != handshakeVersion || binary.BigEndian.Uint16(buf[2:])&3 != 3 || binary.BigEndian.Uint16(buf[2:])&^uint16(7) != 0 {
		return nil, ErrNegotiationFailed
	}
	return &TunnelCapabilities{Multiplex: true, FlowControl: true, Keepalive: binary.BigEndian.Uint16(buf[2:])&4 != 0, MaxChannels: 64}, nil
}
func (ct *ClientTunnel) performNegotiation(ctx context.Context, conn io.ReadWriter) (*TunnelCapabilities, error) {
	if err := writeFull(conn, wireCapabilities(ct.caps)); err != nil {
		return nil, err
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, buf); err != nil {
		return nil, err
	}
	return parseCapabilities(buf)
}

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
func (ct *ClientTunnel) Listen(ctx context.Context, endpoint TunnelEndpoint) error {
	return fmt.Errorf("client tunnel cannot listen")
}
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
func (ct *ClientTunnel) Close() error {
	if !atomic.CompareAndSwapInt32(&ct.closed, 0, 1) {
		return nil
	}
	close(ct.closeCh)
	ct.lifecycle.cancel()
	ct.mu.Lock()
	defer ct.mu.Unlock()
	if ct.active != nil {
		ct.active.Close()
	} else if ct.mux != nil {
		ct.mux.Close()
	}
	closeLifecycle(ct.lifecycle, nil)
	ct.sessionMgr.CloseTunnelSessions(ct.info.LocalID)
	ct.sessionMgr.StopReaper()
	ct.info.State = TunnelStateClosed
	ct.lifecycle.Close()
	return nil
}
func (ct *ClientTunnel) Info() TunnelInfo {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	info := ct.info
	info.State = ct.lifecycle.State()
	return info
}
func (ct *ClientTunnel) Capabilities() TunnelCapabilities {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	return ct.caps
}
func (ct *ClientTunnel) Health(ctx context.Context) TunnelHealth {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	alive := ctx.Err() == nil && atomic.LoadInt32(&ct.closed) == 0 && ct.mux != nil && atomic.LoadInt32(&ct.mux.closed) == 0 && ct.lifecycle.State() == TunnelStateActive
	h := TunnelHealth{Alive: alive, State: ct.lifecycle.State()}
	if err := ct.lifecycle.LastError(); err != nil {
		h.Error = err.Error()
	}
	return h
}
func (ct *ClientTunnel) createSession(ctx context.Context, peer string) (*session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, err := ct.sessionMgr.CreateSession(ct.info.LocalID, peer)
	if err != nil {
		return nil, err
	}
	_ = ct.sessionMgr.UpdateSessionState(id, SessionStateActive)
	return &session{id: id, tunnelID: ct.info.LocalID, tunnel: ct, mux: ct.mux, closeCh: make(chan struct{}), createdAt: time.Now(), peerID: peer}, nil
}

type ServerTunnel struct {
	info       TunnelInfo
	caps       TunnelCapabilities
	identity   TunnelIdentity
	listener   transport.Listener
	transport  transport.Transport
	sessionMgr *SessionManager
	lifecycle  *Lifecycle
	auth       Authenticator
	acceptCh   chan Session
	closeCh    chan struct{}
	closed     int32
	mu         sync.Mutex
	conns      map[transport.Conn]struct{}
	handshakes chan struct{}
}
type ServerTunnelOption func(*ServerTunnel)

func WithServerAuth(auth Authenticator) ServerTunnelOption {
	return func(st *ServerTunnel) { st.auth = auth }
}
func NewServerTunnel(
	tr transport.Transport,
	identity TunnelIdentity,
	caps TunnelCapabilities,
	opts ...ServerTunnelOption,
) *ServerTunnel {
	caps.Compression = false
	caps.Reconnect = false
	st := &ServerTunnel{info: TunnelInfo{Name: "server", Version: "2.0.0", TunnelType: "server", CreatedAt: time.Now()}, caps: caps, identity: identity, transport: tr, sessionMgr: NewSessionManager(), lifecycle: NewLifecycle(), acceptCh: make(chan Session, 64), closeCh: make(chan struct{}), conns: make(map[transport.Conn]struct{}), handshakes: make(chan struct{}, 128)}
	for _, o := range opts {
		o(st)
	}
	return st
}
func (st *ServerTunnel) Dial(ctx context.Context, endpoint TunnelEndpoint) (Session, error) {
	return nil, fmt.Errorf("server tunnel cannot dial")
}
func (st *ServerTunnel) Listen(ctx context.Context, endpoint TunnelEndpoint) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if atomic.LoadInt32(&st.closed) != 0 {
		return ErrTunnelClosed
	}
	if st.listener != nil {
		return ErrInvalidState
	}
	if err := secureTransport(st.transport); err != nil {
		return err
	}
	if st.auth == nil {
		return ErrAuthenticationFailed
	}
	ln, err := st.transport.Listen(ctx, endpoint.Address)
	if err != nil {
		return err
	}
	id, err := generateTunnelID()
	if err != nil {
		ln.Close()
		return err
	}
	if err = st.lifecycle.Transition(TunnelStateInitializing); err != nil {
		ln.Close()
		return err
	}
	st.listener = ln
	st.info.LocalID = id
	st.info.Transport = st.transport.Info().Name
	st.caps.Encryption = true
	for i := 0; i < 8; i++ {
		go st.acceptLoop(ctx)
	}
	return nil
}
func (st *ServerTunnel) acceptLoop(ctx context.Context) {
	for {
		conn, err := st.listener.Accept(ctx)
		if err != nil {
			if ctx.Err() != nil {
				st.Close()
				return
			}
			if errors.Is(err, net.ErrClosed) || atomic.LoadInt32(&st.closed) != 0 {
				return
			}
			select {
			case <-st.closeCh:
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		st.mu.Lock()
		if atomic.LoadInt32(&st.closed) != 0 {
			st.mu.Unlock()
			conn.Close()
			return
		}
		if len(st.conns) >= maxSessionsPerTunnel {
			st.mu.Unlock()
			conn.Close()
			continue
		}
		st.conns[conn] = struct{}{}
		st.mu.Unlock()
		select {
		case st.handshakes <- struct{}{}:
			go st.handleConn(ctx, conn)
		default:
			conn.Close()
			st.mu.Lock()
			delete(st.conns, conn)
			st.mu.Unlock()
		}
	}
}
func (st *ServerTunnel) handleConn(ctx context.Context, conn transport.Conn) {
	raw := &transportConnWrapper{Conn: conn}
	defer func() { conn.Close(); st.mu.Lock(); delete(st.conns, conn); st.mu.Unlock() }()
	hctx, cleanup := handshakeContext(ctx, raw)
	peer, err := st.performServerAuth(hctx, raw)
	if err != nil {
		cleanup()
		<-st.handshakes
		return
	}
	caps, err := st.performServerNegotiation(hctx, raw)
	cleanup()
	<-st.handshakes
	if err != nil {
		return
	}
	mux := newMultiplexer(raw, WithMultiplexerInitiator(false))
	mux.keepalive = st.caps.Keepalive && caps.Keepalive
	id, err := st.sessionMgr.CreateSession(st.info.LocalID, peer)
	if err != nil {
		return
	}
	defer st.sessionMgr.CloseSession(id)
	sess := &session{id: id, tunnelID: st.info.LocalID, server: st, mux: mux, closeCh: make(chan struct{}), createdAt: time.Now(), peerID: peer}
	defer sess.Close()
	_ = st.sessionMgr.UpdateSessionState(id, SessionStateActive)
	sess.bindSessionLifecycle(st.sessionMgr)
	mux.Start()
	st.mu.Lock()
	if st.lifecycle.State() == TunnelStateInitializing {
		_ = st.lifecycle.Transition(TunnelStateAuthenticating)
		_ = st.lifecycle.Transition(TunnelStateNegotiating)
		_ = st.lifecycle.Transition(TunnelStateActive)
	}
	st.mu.Unlock()
	select {
	case st.acceptCh <- sess:
	case <-ctx.Done():
		return
	case <-st.closeCh:
		return
	}
	select {
	case <-mux.closeCh:
	case <-sess.closeCh:
	case <-ctx.Done():
	case <-st.closeCh:
	}
}
func (st *ServerTunnel) performServerAuth(ctx context.Context, conn io.ReadWriter) (string, error) {
	header := make([]byte, 2)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, header); err != nil {
		return "", err
	}
	peerLen := int(binary.BigEndian.Uint16(header))
	if peerLen > maxIdentityBytes {
		return "", ErrAuthenticationFailed
	}
	peerBuf := make([]byte, peerLen)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, peerBuf); err != nil {
		return "", err
	}
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, header); err != nil {
		return "", err
	}
	credLen := int(binary.BigEndian.Uint16(header))
	if credLen > maxCredentialBytes {
		return "", ErrAuthenticationFailed
	}
	cred := make([]byte, credLen)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, cred); err != nil {
		return "", err
	}
	verified := ""
	status := byte(1)
	if st.auth != nil && peerLen > 0 && credLen > 0 {
		var err error
		verified, err = st.auth.Authenticate(ctx, TunnelIdentity{PeerID: string(peerBuf), Credential: string(cred)})
		if err == nil && verified != "" {
			status = 0
		}
	}
	if err := writeFull(conn, []byte{status}); err != nil {
		return "", err
	}
	if status != 0 {
		return "", ErrAuthenticationFailed
	}
	return verified, nil
}
func (st *ServerTunnel) performServerNegotiation(ctx context.Context, conn io.ReadWriter) (*TunnelCapabilities, error) {
	buf := make([]byte, 4)
	if _, err := io.ReadFull(ctxReadWriter{ctx, conn}, buf); err != nil {
		return nil, err
	}
	peer, err := parseCapabilities(buf)
	if err != nil {
		return nil, err
	}
	if err = writeFull(conn, wireCapabilities(st.caps)); err != nil {
		return nil, err
	}
	return peer, nil
}
func (st *ServerTunnel) Accept(ctx context.Context) (Session, error) {
	select {
	case <-st.closeCh:
		return nil, ErrTunnelClosed
	default:
	}
	select {
	case sess := <-st.acceptCh:
		return sess, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-st.closeCh:
		return nil, ErrTunnelClosed
	}
}
func (st *ServerTunnel) Close() error {
	if !atomic.CompareAndSwapInt32(&st.closed, 0, 1) {
		return nil
	}
	close(st.closeCh)
	st.mu.Lock()
	ln := st.listener
	connections := make([]transport.Conn, 0, len(st.conns))
	for conn := range st.conns {
		connections = append(connections, conn)
	}
	closeLifecycle(st.lifecycle, nil)
	st.mu.Unlock()
	if ln != nil {
		ln.Close()
	}
	for _, conn := range connections {
		conn.Close()
	}
	st.sessionMgr.StopReaper()
	st.sessionMgr.CloseTunnelSessions(st.info.LocalID)
	st.lifecycle.Close()
	return nil
}
func (st *ServerTunnel) Info() TunnelInfo {
	st.mu.Lock()
	defer st.mu.Unlock()
	info := st.info
	info.State = st.lifecycle.State()
	return info
}
func (st *ServerTunnel) Capabilities() TunnelCapabilities {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.caps
}
func (st *ServerTunnel) Health(ctx context.Context) TunnelHealth {
	st.mu.Lock()
	defer st.mu.Unlock()
	h := TunnelHealth{Alive: ctx.Err() == nil && atomic.LoadInt32(&st.closed) == 0 && st.listener != nil, State: st.lifecycle.State()}
	if err := st.lifecycle.LastError(); err != nil {
		h.Error = err.Error()
	}
	return h
}

type session struct {
	id        SessionID
	tunnelID  TunnelID
	tunnel    *ClientTunnel
	server    *ServerTunnel
	mux       *multiplexer
	closeCh   chan struct{}
	createdAt time.Time
	peerID    string
	closed    int32
}

func (s *session) ID() SessionID      { return s.id }
func (s *session) TunnelID() TunnelID { return s.tunnelID }
func (s *session) OpenChannel(ctx context.Context, opts ...ChannelOption) (Channel, error) {
	if atomic.LoadInt32(&s.closed) != 0 {
		return nil, ErrSessionClosed
	}
	cfg := channelConfig{}
	for _, option := range opts {
		if option != nil {
			option(&cfg)
		}
	}
	if cfg.priority != 0 {
		return nil, fmt.Errorf("tunnel: channel priorities are not supported")
	}
	if cfg.bufferSize == 0 {
		cfg.bufferSize = int(s.mux.defaultRecvWindow)
	}
	return s.mux.openChannel(ctx, cfg.bufferSize)
}
func (s *session) AcceptChannel(ctx context.Context) (Channel, error) {
	if atomic.LoadInt32(&s.closed) != 0 {
		return nil, ErrSessionClosed
	}
	return s.mux.AcceptChannel(ctx)
}
func (s *session) Close() error {
	if atomic.CompareAndSwapInt32(&s.closed, 0, 1) {
		close(s.closeCh)
		if s.mux != nil {
			s.mux.Close()
		}
		if s.tunnel != nil {
			_ = s.tunnel.sessionMgr.CloseSession(s.id)
		}
		if s.server != nil {
			_ = s.server.sessionMgr.CloseSession(s.id)
		}
	}
	return nil
}
func (s *session) SetDeadline(t time.Time) error {
	if s.mux == nil {
		return ErrSessionClosed
	}
	s.mux.mu.Lock()
	defer s.mux.mu.Unlock()
	s.mux.sessionDeadline = t
	for _, ch := range s.mux.channels {
		_ = ch.SetReadDeadline(t)
		_ = ch.SetWriteDeadline(t)
	}
	return nil
}
func (s *session) Health(ctx context.Context) SessionHealth {
	alive := ctx.Err() == nil && atomic.LoadInt32(&s.closed) == 0 && s.mux != nil && atomic.LoadInt32(&s.mux.closed) == 0
	state := SessionStateClosed
	if alive {
		state = SessionStateActive
	}
	return SessionHealth{Alive: alive, State: state}
}
func (s *session) Info() SessionInfo {
	info := SessionInfo{ID: s.id, TunnelID: s.tunnelID, CreatedAt: s.createdAt, RemotePeer: s.peerID, State: s.Health(context.Background()).State}
	if s.mux != nil {
		info.BytesIn = s.mux.bytesIn.Load()
		info.BytesOut = s.mux.bytesOut.Load()
		s.mux.mu.RLock()
		info.Channels = len(s.mux.channels)
		s.mux.mu.RUnlock()
	}
	return info
}

type transportConnWrapper struct{ transport.Conn }

func (tc TunnelCapabilities) FlowControlSetting() uint32 {
	if tc.FlowControl {
		return defaultSendWindow
	}
	return 0
}

// bindSessionLifecycle is called before starting either mux I/O loop.
func (s *session) bindSessionLifecycle(manager *SessionManager) {
	state, ok := manager.GetSession(s.id)
	if !ok {
		_ = s.Close()
		return
	}
	s.mux.onActivity = func(sent, received uint64) {
		if sent+received > 0 {
			manager.RecordBytes(s.id, sent, received)
			manager.TouchSession(s.id)
		}
	}
	go func() {
		select {
		case <-state.stopCh:
			_ = s.Close()
		case <-s.closeCh:
		case <-s.mux.closeCh:
			_ = manager.CloseSession(s.id)
		}
	}()
}
