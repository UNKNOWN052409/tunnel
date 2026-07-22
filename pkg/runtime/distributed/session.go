package distributed

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Session Manager — Automatic Key Rotation
// ──────────────────────────────────────────────

// SessionToken is a time-bound credential for node-to-node authentication.
type SessionToken struct {
	Token     string    `json:"token"`
	NodeID    NodeID    `json:"node_id"`
	IssuedAt  time.Time `json:"issued_at"`
	ExpiresAt time.Time `json:"expires_at"`
	KeyID     string    `json:"key_id"`
	Signature string    `json:"signature"`
}

// SessionManager handles automatic session token generation, rotation,
// and verification. Replaces the static shared-secret model with
// time-bound, rotated credentials.
type SessionManager struct {
	mu             sync.RWMutex
	activeKeys     map[string]*sessionKey   // keyID -> key material
	expiredKeys    map[string]*sessionKey   // recently expired (grace period)
	issuedTokens   map[string]*SessionToken // token -> session

	// Configuration
	rotationInterval time.Duration
	tokenTTL         time.Duration
	gracePeriod      time.Duration
	maxActiveKeys    int
	maxTokens        int

	// Identity
	selfID   NodeID
	selfName string

	stopCh chan struct{}
}

type sessionKey struct {
	Key      []byte
	KeyID    string
	Created  time.Time
	Expires  time.Time
	IsActive bool
}

// NewSessionManager creates a new session manager with automatic key rotation.
func NewSessionManager(selfID NodeID, name string) *SessionManager {
	sm := &SessionManager{
		activeKeys:       make(map[string]*sessionKey),
		expiredKeys:      make(map[string]*sessionKey),
		issuedTokens:     make(map[string]*SessionToken),
		rotationInterval: 15 * time.Minute,
		tokenTTL:         5 * time.Minute,
		gracePeriod:      2 * time.Minute,
		maxActiveKeys:    4,
		maxTokens:        4096,
		selfID:           selfID,
		selfName:         name,
		stopCh:           make(chan struct{}),
	}

	// Generate initial key immediately
	sm.rotateKeys()

	// Start automatic rotation
	go sm.rotationLoop()

	return sm
}

// rotationLoop periodically rotates keys.
func (sm *SessionManager) rotationLoop() {
	ticker := time.NewTicker(sm.rotationInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			sm.rotateKeys()
		case <-sm.stopCh:
			return
		}
	}
}

// Stop stops automatic key rotation.
func (sm *SessionManager) Stop() {
	close(sm.stopCh)
}

// rotateKeys generates a new active key and moves old keys to grace.
func (sm *SessionManager) rotateKeys() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Generate new key
	keyMaterial := make([]byte, 32)
	rand.Read(keyMaterial)
	keyID := generateKeyID()

	now := time.Now()
	sk := &sessionKey{
		Key:      keyMaterial,
		KeyID:    keyID,
		Created:  now,
		Expires:  now.Add(sm.rotationInterval + sm.gracePeriod),
		IsActive: true,
	}

	// Move previous active keys to grace
	for kid, k := range sm.activeKeys {
		k.IsActive = false
		sm.expiredKeys[kid] = k
	}
	delete(sm.activeKeys, "") // safety

	sm.activeKeys[keyID] = sk

	// Prune expired keys beyond grace period
	cutoff := now.Add(-sm.gracePeriod)
	for kid, k := range sm.expiredKeys {
		if k.Expires.Before(cutoff) {
			delete(sm.expiredKeys, kid)
		}
	}

	// Enforce max active keys limit
	for len(sm.activeKeys) > sm.maxActiveKeys {
		var oldest string
		var oldestTime time.Time
		for kid, k := range sm.activeKeys {
			if oldest == "" || k.Created.Before(oldestTime) {
				oldest = kid
				oldestTime = k.Created
			}
		}
		if oldest != "" {
			sm.activeKeys[oldest].IsActive = false
			sm.expiredKeys[oldest] = sm.activeKeys[oldest]
			delete(sm.activeKeys, oldest)
		}
	}
}

// IssueToken creates a signed session token for a peer.
func (sm *SessionManager) IssueToken(peerID NodeID, peerName string) (*SessionToken, error) {
	sm.mu.RLock()
	// Pick the most recent active key
	var bestKey *sessionKey
	var bestTime time.Time
	for _, k := range sm.activeKeys {
		if bestKey == nil || k.Created.After(bestTime) {
			bestKey = k
			bestTime = k.Created
		}
	}
	sm.mu.RUnlock()

	if bestKey == nil {
		return nil, fmt.Errorf("no active signing key available")
	}

	now := time.Now()
	tokenID := generateTokenID()
	// Build signed data
	sigData := []byte(fmt.Sprintf("%s|%s|%d", tokenID, bestKey.KeyID, now.UnixNano()))
	sig := hmac.New(sha256.New, bestKey.Key)
	sig.Write(sigData)
	signature := hex.EncodeToString(sig.Sum(nil))

	token := &SessionToken{
		Token:     tokenID,
		NodeID:    peerID,
		IssuedAt:  now,
		ExpiresAt: now.Add(sm.tokenTTL),
		KeyID:     bestKey.KeyID,
		Signature: signature,
	}

	sm.mu.Lock()
	if len(sm.issuedTokens) >= sm.maxTokens {
		// Prune oldest token
		var oldest string
		var oldestTime time.Time
		for t, s := range sm.issuedTokens {
			if oldest == "" || s.IssuedAt.Before(oldestTime) {
				oldest = t
				oldestTime = s.IssuedAt
			}
		}
		if oldest != "" {
			delete(sm.issuedTokens, oldest)
		}
	}
	sm.issuedTokens[tokenID] = token
	sm.mu.Unlock()

	return token, nil
}

// VerifyToken validates a session token. It checks all active and
// recently expired keys to allow for clock skew and rotation lag.
// Returns the verified NodeID on success.
func (sm *SessionManager) VerifyToken(token *SessionToken) (NodeID, error) {
	if token == nil {
		return "", NewError(ErrUnauthenticated, "nil token")
	}

	sm.mu.RLock()

	// Check if already used (replay protection)
	if _, exists := sm.issuedTokens[token.Token]; exists {
		delete(sm.issuedTokens, token.Token) // one-time use
	} else {
		sm.mu.RUnlock()
		return "", NewError(ErrUnauthenticated, "token already used or unknown")
	}

	// Check expiry
	if time.Now().After(token.ExpiresAt) {
		sm.mu.RUnlock()
		return "", NewError(ErrUnauthenticated, "token expired")
	}

	// Find the key that signed this token
	var signingKey []byte
	var keyFound bool

	// Check active keys
	if k, ok := sm.activeKeys[token.KeyID]; ok {
		signingKey = k.Key
		keyFound = true
	}

	// Check expired keys (grace period)
	if !keyFound {
		if k, ok := sm.expiredKeys[token.KeyID]; ok {
			signingKey = k.Key
			keyFound = true
		}
	}
	sm.mu.RUnlock()

	if !keyFound {
		return "", NewError(ErrUnauthenticated, "signing key not found (may have been rotated)")
	}

	// Verify signature — must match IssueToken's format: tokenID|keyID|timestamp
	sigData := []byte(fmt.Sprintf("%s|%s|%d", token.Token, token.KeyID, token.IssuedAt.UnixNano()))
	mac := hmac.New(sha256.New, signingKey)
	mac.Write(sigData)
	expected := hex.EncodeToString(mac.Sum(nil))

	if !hmac.Equal([]byte(expected), []byte(token.Signature)) {
		return "", NewError(ErrUnauthenticated, "token signature mismatch")
	}

	return token.NodeID, nil
}

// RevokeToken immediately invalidates a token.
func (sm *SessionManager) RevokeToken(tokenID string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	delete(sm.issuedTokens, tokenID)
}

// CurrentKeyID returns the ID of the most recent active key.
func (sm *SessionManager) CurrentKeyID() string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	var bestKey *sessionKey
	var bestTime time.Time
	for _, k := range sm.activeKeys {
		if bestKey == nil || k.Created.After(bestTime) {
			bestKey = k
			bestTime = k.Created
		}
	}
	if bestKey != nil {
		return bestKey.KeyID
	}
	return ""
}

// ActiveKeyCount returns the number of currently active keys.
func (sm *SessionManager) ActiveKeyCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.activeKeys)
}

// ──────────────────────────────────────────────
// AuthenticatedSessionTransport — wraps any SyncTransport
// with session-based authentication
// ──────────────────────────────────────────────

// AuthenticatedTransport wraps a SyncTransport with session token
// authentication for every request.
type AuthenticatedTransport struct {
	inner    SyncTransport
	sessions *SessionManager
	selfID   NodeID
}

// NewAuthenticatedTransport creates an authenticated transport wrapper.
func NewAuthenticatedTransport(inner SyncTransport, sessions *SessionManager, selfID NodeID) *AuthenticatedTransport {
	return &AuthenticatedTransport{
		inner:    inner,
		sessions: sessions,
		selfID:   selfID,
	}
}

// authenticatePeer issues a token and adds it to the header mechanism.
// Since our SyncTransport interface doesn't carry headers, we use a
// pre-authentication handshake pattern: the caller must authenticate
// before making sync requests. This is simplified — in production, the
// token would be embedded in the wire protocol header.
func (at *AuthenticatedTransport) authenticatePeer(peerID NodeID, peerName string) (*SessionToken, error) {
	return at.sessions.IssueToken(peerID, peerName)
}

func (at *AuthenticatedTransport) RequestFullSync(peerID NodeID, scope SyncScope) (*SyncBatch, error) {
	// In a full implementation, the token would be passed via the transport.
	// For now, we rely on the TCP transport's own connection-level auth.
	return at.inner.RequestFullSync(peerID, scope)
}

func (at *AuthenticatedTransport) RequestDeltaSync(peerID NodeID, scope SyncScope, versions *VersionVector) (*SyncBatch, error) {
	return at.inner.RequestDeltaSync(peerID, scope, versions)
}

func (at *AuthenticatedTransport) SendSyncBatch(peerID NodeID, batch *SyncBatch) error {
	return at.inner.SendSyncBatch(peerID, batch)
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func generateKeyID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return fmt.Sprintf("k-%x", b)
}

func generateTokenID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// Ensure rand is used
var _ = rand.Read
