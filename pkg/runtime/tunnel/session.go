package tunnel

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"math/big"
	"sync"
	"time"
)

const (
	sessionIDAlphabet     = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	sessionIDLength       = 21
	maxSessionsPerTunnel  = 1024
	maxChannelsPerSession = 64
)

// generateSessionID creates a cryptographically random base62 session ID.
func generateSessionID() (SessionID, error) {
	b := make([]byte, sessionIDLength)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(sessionIDAlphabet))))
		if err != nil {
			return "", fmt.Errorf("generate session ID: %w", err)
		}
		b[i] = sessionIDAlphabet[n.Int64()]
	}
	return SessionID("s_" + string(b)), nil
}

// generateTunnelID creates a random tunnel ID.
func generateTunnelID() (TunnelID, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate tunnel ID: %w", err)
	}
	return TunnelID(fmt.Sprintf("t_%x", b)), nil
}

// SessionManager manages session lifecycle, creation, expiration, and cleanup.
type SessionManager struct {
	mu sync.RWMutex

	sessions       map[SessionID]*sessionState
	tunnelSessions map[TunnelID]map[SessionID]struct{}

	defaultIdleTimeout     time.Duration
	defaultAbsoluteTimeout time.Duration

	onSessionCreated func(SessionID)
	onSessionClosed  func(SessionID)

	stopReaper     chan struct{}
	stopReaperOnce sync.Once
}

// sessionState tracks internal session metadata.
type sessionState struct {
	id           SessionID
	tunnelID     TunnelID
	state        SessionState
	createdAt    time.Time
	lastActive   time.Time
	expiresAt    time.Time
	channelCount int
	bytesIn      uint64
	bytesOut     uint64
	remotePeer   string
	stopCh       chan struct{}
}

// SessionManagerOption configures the session manager.
type SessionManagerOption func(*SessionManager)

// WithIdleTimeout sets the default idle timeout for sessions.
func WithIdleTimeout(d time.Duration) SessionManagerOption {
	return func(sm *SessionManager) { sm.defaultIdleTimeout = d }
}

// WithAbsoluteTimeout sets the default absolute timeout.
func WithAbsoluteTimeout(d time.Duration) SessionManagerOption {
	return func(sm *SessionManager) { sm.defaultAbsoluteTimeout = d }
}

// NewSessionManager creates a new session manager.
func NewSessionManager(opts ...SessionManagerOption) *SessionManager {
	sm := &SessionManager{
		sessions:               make(map[SessionID]*sessionState),
		tunnelSessions:         make(map[TunnelID]map[SessionID]struct{}),
		defaultIdleTimeout:     300 * time.Second,
		defaultAbsoluteTimeout: 24 * time.Hour,
	}
	for _, o := range opts {
		o(sm)
	}
	sm.startReaper()
	return sm
}

// CreateSession creates a new session for the given tunnel.
func (sm *SessionManager) CreateSession(tunnelID TunnelID, remotePeer string) (SessionID, error) {
	id, err := generateSessionID()
	if err != nil {
		return "", err
	}

	sm.mu.Lock()

	// Check per-tunnel session limit
	if tunnelSessions, ok := sm.tunnelSessions[tunnelID]; ok {
		if len(tunnelSessions) >= maxSessionsPerTunnel {
			sm.mu.Unlock()
			return "", fmt.Errorf("session manager: per-tunnel session limit (%d) reached", maxSessionsPerTunnel)
		}
	}

	now := time.Now()
	state := &sessionState{
		id:           id,
		tunnelID:     tunnelID,
		state:        SessionStateCreated,
		createdAt:    now,
		lastActive:   now,
		expiresAt:    now.Add(sm.defaultAbsoluteTimeout),
		channelCount: 0,
		remotePeer:   remotePeer,
		stopCh:       make(chan struct{}),
	}

	sm.sessions[id] = state
	if sm.tunnelSessions[tunnelID] == nil {
		sm.tunnelSessions[tunnelID] = make(map[SessionID]struct{})
	}
	sm.tunnelSessions[tunnelID][id] = struct{}{}
	onCreated := sm.onSessionCreated
	sm.mu.Unlock()

	if onCreated != nil {
		onCreated(id)
	}

	return id, nil
}

// GetSession returns a snapshot of a session's state. Only the stop channel is
// shared, so a snapshot still observes the session being removed.
func (sm *SessionManager) GetSession(id SessionID) (*sessionState, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	s, ok := sm.sessions[id]
	if !ok {
		return nil, false
	}
	snapshot := *s
	return &snapshot, true
}

// UpdateSessionState transitions a session to a new state.
func (sm *SessionManager) UpdateSessionState(id SessionID, state SessionState) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	s, ok := sm.sessions[id]
	if !ok {
		return ErrSessionClosed
	}
	s.state = state
	if state == SessionStateActive || state == SessionStateIdle {
		s.lastActive = time.Now()
	}
	return nil
}

// TouchSession updates the last-active timestamp.
func (sm *SessionManager) TouchSession(id SessionID) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s, ok := sm.sessions[id]; ok {
		s.lastActive = time.Now()
	}
}

// RecordBytes updates byte counters for a session.
func (sm *SessionManager) RecordBytes(id SessionID, sent, received uint64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s, ok := sm.sessions[id]; ok {
		s.bytesIn += received
		s.bytesOut += sent
	}
}

// IncrementChannels increments the channel count.
func (sm *SessionManager) IncrementChannels(id SessionID) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	s, ok := sm.sessions[id]
	if !ok {
		return ErrSessionClosed
	}
	if s.channelCount >= maxChannelsPerSession {
		return fmt.Errorf("session: max channels (%d) reached", maxChannelsPerSession)
	}
	s.channelCount++
	return nil
}

// DecrementChannels decrements the channel count.
func (sm *SessionManager) DecrementChannels(id SessionID) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s, ok := sm.sessions[id]; ok && s.channelCount > 0 {
		s.channelCount--
	}
}

// CloseSession closes a session and cleans up.
func (sm *SessionManager) CloseSession(id SessionID) error {
	sm.mu.Lock()
	if !sm.removeSessionLocked(id) {
		sm.mu.Unlock()
		return ErrSessionClosed
	}
	onClosed := sm.onSessionClosed
	sm.mu.Unlock()

	if onClosed != nil {
		onClosed(id)
	}

	return nil
}

// CloseTunnelSessions closes all sessions for a given tunnel.
func (sm *SessionManager) CloseTunnelSessions(tunnelID TunnelID) []SessionID {
	sm.mu.Lock()

	sessions, ok := sm.tunnelSessions[tunnelID]
	if !ok {
		sm.mu.Unlock()
		return nil
	}

	closed := make([]SessionID, 0, len(sessions))
	for id := range sessions {
		if sm.removeSessionLocked(id) {
			closed = append(closed, id)
		}
	}
	delete(sm.tunnelSessions, tunnelID)
	onClosed := sm.onSessionClosed
	sm.mu.Unlock()

	if onClosed != nil {
		for _, id := range closed {
			onClosed(id)
		}
	}

	return closed
}

// removeSessionLocked removes a live entry and signals its lifetime exactly
// once. The caller must hold sm.mu and invoke any callbacks after unlocking.
func (sm *SessionManager) removeSessionLocked(id SessionID) bool {
	s, ok := sm.sessions[id]
	if !ok {
		return false
	}
	s.state = SessionStateClosed
	close(s.stopCh)
	delete(sm.sessions, id)
	if sessions, ok := sm.tunnelSessions[s.tunnelID]; ok {
		delete(sessions, id)
		if len(sessions) == 0 {
			delete(sm.tunnelSessions, s.tunnelID)
		}
	}
	return true
}

// SessionCount returns the total number of active sessions.
func (sm *SessionManager) SessionCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.sessions)
}

// ListSessions returns all sessions for a tunnel.
func (sm *SessionManager) ListSessions(tunnelID TunnelID) []SessionID {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	sessions, ok := sm.tunnelSessions[tunnelID]
	if !ok {
		return nil
	}

	ids := make([]SessionID, 0, len(sessions))
	for id := range sessions {
		ids = append(ids, id)
	}
	return ids
}

// OnSessionCreated registers a callback for session creation.
func (sm *SessionManager) OnSessionCreated(fn func(SessionID)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.onSessionCreated = fn
}

// OnSessionClosed registers a callback for session closure.
func (sm *SessionManager) OnSessionClosed(fn func(SessionID)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.onSessionClosed = fn
}

// ---------------------------------------------------------------------------
// Identity & Authentication
// ---------------------------------------------------------------------------

// Authenticator validates peer identity during tunnel handshake.
type Authenticator interface {
	// Authenticate verifies a peer's identity. Returns the peer ID if valid.
	Authenticate(ctx context.Context, identity TunnelIdentity) (peerID string, err error)
}

// PSKAuthenticator implements PSK-based authentication.
// Both sides must share the same secret key.
type PSKAuthenticator struct {
	secret     string
	knownPeers map[string]string // peerID -> secret
}

// NewPSKAuthenticator creates a PSK authenticator with a shared secret.
func NewPSKAuthenticator(secret string) *PSKAuthenticator {
	return &PSKAuthenticator{
		secret:     secret,
		knownPeers: make(map[string]string),
	}
}

// NewPSKAuthenticatorMap creates a PSK authenticator with per-peer secrets.
func NewPSKAuthenticatorMap(secrets map[string]string) *PSKAuthenticator {
	return &PSKAuthenticator{
		knownPeers: cloneSecrets(secrets),
	}
}

func (a *PSKAuthenticator) Authenticate(ctx context.Context, identity TunnelIdentity) (string, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if identity.PeerID == "" || identity.Credential == "" {
		return "", ErrAuthenticationFailed
	}

	// If a peer-specific secret exists, use it; otherwise use the shared secret
	expectedSecret, ok := a.knownPeers[identity.PeerID]
	if !ok {
		expectedSecret = a.secret
	}

	// The wire caller requires authenticated TLS before sending this secret.
	if !hmac.Equal([]byte(identity.Credential), []byte(expectedSecret)) {
		return "", ErrAuthenticationFailed
	}

	return identity.PeerID, nil
}

// TokenAuthenticator validates bearer tokens.
type TokenAuthenticator struct {
	tokens map[string]string // token -> peerID
}

// NewTokenAuthenticator creates a token-based authenticator.
func NewTokenAuthenticator(tokens map[string]string) *TokenAuthenticator {
	return &TokenAuthenticator{tokens: cloneSecrets(tokens)}
}

func (a *TokenAuthenticator) Authenticate(ctx context.Context, identity TunnelIdentity) (string, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if identity.Credential == "" {
		return "", ErrAuthenticationFailed
	}
	peerID, ok := a.tokens[identity.Credential]
	if !ok || peerID == "" {
		return "", ErrAuthenticationFailed
	}
	return peerID, nil
}

// GenerateNonce creates a random nonce for replay protection.
func GenerateNonce() ([]byte, error) {
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	return nonce, nil
}

// NonceTracker detects and rejects replayed nonces.
type NonceTracker struct {
	mu      sync.Mutex
	buffer  [][]byte
	maxSize int
}

// NewNonceTracker creates a nonce tracker with a ring buffer of the given size.
func NewNonceTracker(size int) *NonceTracker {
	if size < 1 {
		size = 1
	}
	return &NonceTracker{
		buffer:  make([][]byte, 0, size),
		maxSize: size,
	}
}

// IsSeen returns true if the nonce has been seen before (replay detected).
// If not seen, records it.
func (nt *NonceTracker) IsSeen(nonce []byte) bool {
	nt.mu.Lock()
	defer nt.mu.Unlock()

	nonceStr := base64.RawStdEncoding.EncodeToString(nonce)
	for _, n := range nt.buffer {
		if base64.RawStdEncoding.EncodeToString(n) == nonceStr {
			return true
		}
	}

	// Record the nonce
	if len(nt.buffer) >= nt.maxSize {
		nt.buffer = nt.buffer[1:]
	}
	nt.buffer = append(nt.buffer, append([]byte(nil), nonce...))
	return false
}

// ComputeSK computes a Session Key as HMAC-SHA256(key, label).
func ComputeSK(key, label []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(label)
	return mac.Sum(nil)
}

// ---------------------------------------------------------------------------
// Idle Session Reaper
// ---------------------------------------------------------------------------

// startReaper launches the background goroutine that periodically sweeps
// expired sessions and closes them. Runs until StopReaper() is called.
func (sm *SessionManager) startReaper() {
	sm.stopReaper = make(chan struct{})
	go sm.reaperLoop()
}

// StopReaper signals the reaper goroutine to shut down.
func (sm *SessionManager) StopReaper() {
	sm.stopReaperOnce.Do(func() {
		if sm.stopReaper != nil {
			close(sm.stopReaper)
		}
	})
}

func (sm *SessionManager) reaperLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			sm.sweepExpired()
		case <-sm.stopReaper:
			return
		}
	}
}

func (sm *SessionManager) sweepExpired() {
	sm.mu.Lock()

	now := time.Now()
	var closed []SessionID
	for id, state := range sm.sessions {
		if now.After(state.expiresAt) ||
			(sm.defaultIdleTimeout > 0 && now.Sub(state.lastActive) >= sm.defaultIdleTimeout) {
			sm.removeSessionLocked(id)
			closed = append(closed, id)
		}
	}
	onClosed := sm.onSessionClosed
	sm.mu.Unlock()

	if onClosed != nil {
		for _, id := range closed {
			onClosed(id)
		}
	}
}

func cloneSecrets(input map[string]string) map[string]string {
	result := make(map[string]string, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}
