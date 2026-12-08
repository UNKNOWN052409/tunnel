package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Token Types
// ──────────────────────────────────────────────

// TokenType classifies the kind of token.
type TokenType int8

const (
	TokenSession TokenType = iota // Session token (short-lived)
	TokenAccess                   // Access token for API calls
	TokenRefresh                  // Refresh token (longer-lived)
	TokenAPI                      // API key token
)

func (t TokenType) String() string {
	switch t {
	case TokenSession:
		return "SESSION"
	case TokenAccess:
		return "ACCESS"
	case TokenRefresh:
		return "REFRESH"
	case TokenAPI:
		return "API"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Token
// ──────────────────────────────────────────────

// Token represents a signed credential with claims.
type Token struct {
	ID         IdentityID        `json:"id"`
	Type       TokenType         `json:"type"`
	IdentityID IdentityID        `json:"identity_id"`
	Claims     map[string]string `json:"claims"`
	IssuedAt   time.Time         `json:"issued_at"`
	ExpiresAt  time.Time         `json:"expires_at"`
	Signature  string            `json:"signature"`
	Version    int               `json:"version"`
}

// Clone returns a deep copy.
func (t *Token) Clone() *Token {
	claims := maps.Clone(t.Claims)
	return &Token{
		ID:         t.ID,
		Type:       t.Type,
		IdentityID: t.IdentityID,
		Claims:     claims,
		IssuedAt:   t.IssuedAt,
		ExpiresAt:  t.ExpiresAt,
		Signature:  t.Signature,
		Version:    t.Version,
	}
}

// IsExpired returns true if the token has expired.
func (t *Token) IsExpired() bool {
	return !time.Now().Before(t.ExpiresAt)
}

// IsValid returns true if the token is currently valid (not expired).
func (t *Token) IsValid() bool {
	if t == nil {
		return false
	}
	return !t.IsExpired()
}

// ──────────────────────────────────────────────
// TokenManager
// ──────────────────────────────────────────────

// TokenManager issues, verifies, and revokes tokens.
type TokenManager struct {
	mu      sync.RWMutex
	signing []byte // HMAC signing key
	tokens  map[string]*Token
	revoked map[IdentityID]time.Time
	version int
	clock   func() time.Time
}

// NewTokenManager creates a token manager with a random signing key.
func NewTokenManager() *TokenManager {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(fmt.Errorf("token signing key generation failed: %w", err))
	}
	return &TokenManager{
		signing: key,
		tokens:  make(map[string]*Token),
		revoked: make(map[IdentityID]time.Time),
		version: 1,
		clock:   time.Now,
	}
}

// Issue creates a signed token for an identity.
func (tm *TokenManager) Issue(identityID IdentityID, typ TokenType, claims map[string]string, ttl time.Duration) (*Token, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("token TTL must be positive")
	}
	if identityID == "" {
		return nil, fmt.Errorf("identity ID is required")
	}

	now := tm.now()
	token := &Token{
		ID:         identityID, // reuse identity ID as token ID for traceability
		Type:       typ,
		IdentityID: identityID,
		Claims:     maps.Clone(claims),
		IssuedAt:   now,
		ExpiresAt:  now.Add(ttl),
		Version:    tm.version,
	}

	// Sign the token
	sig, err := tm.sign(token)
	if err != nil {
		return nil, fmt.Errorf("sign token: %w", err)
	}
	token.Signature = sig

	tm.mu.Lock()
	tm.tokens[string(token.ID)] = token
	tm.mu.Unlock()

	return token.Clone(), nil
}

// Verify validates a token signature and returns the parsed token.
func (tm *TokenManager) Verify(tokenStr string) (*Token, error) {
	// Decode token
	data, err := base64.RawURLEncoding.DecodeString(tokenStr)
	if err != nil {
		return nil, fmt.Errorf("decode token: %w", err)
	}

	var token Token
	if err := json.Unmarshal(data, &token); err != nil {
		return nil, fmt.Errorf("unmarshal token: %w", err)
	}

	// Check expiry
	if !tm.now().Before(token.ExpiresAt) {
		return nil, fmt.Errorf("token expired at %s", token.ExpiresAt)
	}

	// Check revocation
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	_, revoked := tm.revoked[token.IdentityID]
	if revoked {
		return nil, fmt.Errorf("identity %s is revoked", token.IdentityID)
	}

	// Verify signature
	expected, err := tm.sign(&token)
	if err != nil {
		return nil, fmt.Errorf("compute signature: %w", err)
	}
	if !hmac.Equal([]byte(expected), []byte(token.Signature)) {
		return nil, fmt.Errorf("token signature mismatch")
	}

	return token.Clone(), nil
}

// Revoke invalidates all tokens for an identity.
func (tm *TokenManager) Revoke(identityID IdentityID) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.revoked[identityID] = tm.now()
	delete(tm.tokens, string(identityID))
}

func (tm *TokenManager) now() time.Time {
	if tm.clock != nil {
		return tm.clock()
	}
	return time.Now()
}

func (tm *TokenManager) isRevoked(identityID IdentityID) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	_, revoked := tm.revoked[identityID]
	return revoked
}

// Claims returns the claims map for a valid token string.
func (tm *TokenManager) Claims(tokenStr string) (map[string]string, error) {
	token, err := tm.Verify(tokenStr)
	if err != nil {
		return nil, err
	}
	return token.Claims, nil
}

// sign creates an HMAC-SHA256 signature for the token payload.
type tokenTimestampParts struct {
	Seconds int64 `json:"seconds"`
	Nanos   int64 `json:"nanos"`
}

func canonicalTokenTimestamp(t time.Time) tokenTimestampParts {
	utc := t.UTC()
	return tokenTimestampParts{Seconds: utc.Unix(), Nanos: int64(utc.Nanosecond())}
}

func (tm *TokenManager) sign(token *Token) (string, error) {
	payload, err := json.Marshal(map[string]interface{}{
		"id":          token.ID,
		"type":        token.Type,
		"identity_id": token.IdentityID,
		"claims":      token.Claims,
		"issued_at":   canonicalTokenTimestamp(token.IssuedAt),
		"expires_at":  canonicalTokenTimestamp(token.ExpiresAt),
		"version":     token.Version,
	})
	if err != nil {
		return "", err
	}

	mac := hmac.New(sha256.New, tm.signing)
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// ──────────────────────────────────────────────
// APIKey
// ──────────────────────────────────────────────

// APIKey represents a pre-shared API key.
type APIKey struct {
	ID          string       `json:"id"`
	Name        string       `json:"name"`
	Hash        string       `json:"hash"`   // SHA-256 of the raw key
	Prefix      string       `json:"prefix"` // First 8 chars of raw key for display
	Permissions []Permission `json:"permissions"`
	Roles       []string     `json:"roles"`
	Created     time.Time    `json:"created"`
	Expires     time.Time    `json:"expires"`
	Revoked     bool         `json:"revoked"`
	LastUsed    time.Time    `json:"last_used"`
}

// APIKeyManager manages pre-shared API keys.
type APIKeyManager struct {
	mu   sync.RWMutex
	keys map[string]*APIKey // hash -> key
}

// NewAPIKeyManager creates an API key manager.
func NewAPIKeyManager() *APIKeyManager {
	return &APIKeyManager{
		keys: make(map[string]*APIKey),
	}
}

// Generate creates a new API key. Returns the raw key (one-time display) and a snapshot.
func (am *APIKeyManager) Generate(name string, permissions []Permission, roles []string, ttl time.Duration) (string, *APIKey, error) {
	if name == "" {
		return "", nil, fmt.Errorf("key name is required")
	}

	// Generate raw key
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", nil, fmt.Errorf("API key generation failed: %w", err)
	}
	rawKey := base64.RawURLEncoding.EncodeToString(raw)

	// Hash the key
	hash := sha256.Sum256([]byte(rawKey))

	key := cloneAPIKey(&APIKey{
		ID:          fmt.Sprintf("ak-%x", raw[:8]),
		Name:        name,
		Hash:        hex.EncodeToString(hash[:]),
		Prefix:      rawKey[:8],
		Permissions: permissions,
		Roles:       roles,
		Created:     time.Now(),
	})
	if ttl > 0 {
		key.Expires = time.Now().Add(ttl)
	}

	result := cloneAPIKey(key)
	am.mu.Lock()
	am.keys[key.Hash] = key
	am.mu.Unlock()

	return rawKey, result, nil
}

func cloneAPIKey(key *APIKey) *APIKey {
	result := *key
	result.Roles = slices.Clone(key.Roles)
	result.Permissions = slices.Clone(key.Permissions)
	for i := range result.Permissions {
		result.Permissions[i].Conditions = slices.Clone(key.Permissions[i].Conditions)
	}
	return &result
}

// Verify checks a raw key against stored hashes.
func (am *APIKeyManager) Verify(rawKey string) (*APIKey, bool) {
	if rawKey == "" {
		return nil, false
	}

	hash := sha256.Sum256([]byte(rawKey))
	hashStr := hex.EncodeToString(hash[:])

	am.mu.Lock()
	defer am.mu.Unlock()
	key, exists := am.keys[hashStr]

	if !exists {
		return nil, false
	}
	if key.Revoked {
		return nil, false
	}
	if !key.Expires.IsZero() && time.Now().After(key.Expires) {
		return nil, false
	}

	key.LastUsed = time.Now()
	return cloneAPIKey(key), true
}

// Revoke invalidates an API key by ID.
func (am *APIKeyManager) Revoke(id string) error {
	am.mu.Lock()
	defer am.mu.Unlock()

	for _, key := range am.keys {
		if key.ID == id {
			key.Revoked = true
			return nil
		}
	}
	return fmt.Errorf("API key %s not found", id)
}

// List returns all managed API keys.
func (am *APIKeyManager) List() []*APIKey {
	am.mu.RLock()
	defer am.mu.RUnlock()

	result := make([]*APIKey, 0, len(am.keys))
	for _, key := range am.keys {
		result = append(result, cloneAPIKey(key))
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}
