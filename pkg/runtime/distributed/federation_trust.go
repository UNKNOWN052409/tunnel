package distributed

import (
	"crypto/hmac"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Trust Store
// ──────────────────────────────────────────────

// TrustStore manages trust relationships and keys for federation security.
type TrustStore struct {
	mu     sync.RWMutex
	nodes  map[NodeID]NodeTrustEntry
	roots  map[string][]byte    // root key ID -> key material
	tokens map[string]time.Time // token -> expiry
	policy TrustPolicy
}

// NodeTrustEntry holds trust information for a node.
type NodeTrustEntry struct {
	NodeID       NodeID     `json:"node_id"`
	TrustLevel   TrustLevel `json:"trust_level"`
	PublicKey    []byte     `json:"public_key"`
	Certificate  string     `json:"certificate"`
	Fingerprint  string     `json:"fingerprint"`
	Established  time.Time  `json:"established"`
	LastVerified time.Time  `json:"last_verified"`
	ExpiresAt    time.Time  `json:"expires_at"`
}

// TrustPolicy defines the trust policy for the store.
type TrustPolicy struct {
	DefaultLevel  TrustLevel    `json:"default_level"`
	RequireExpiry bool          `json:"require_expiry"`
	MaxValidity   time.Duration `json:"max_validity"`
	RequireVerify bool          `json:"require_verify"`
}

// DefaultTrustPolicy returns a sensible trust policy.
func DefaultTrustPolicy() TrustPolicy {
	return TrustPolicy{
		DefaultLevel:  TrustLow,
		RequireExpiry: true,
		MaxValidity:   24 * time.Hour,
		RequireVerify: true,
	}
}

// NewTrustStore creates a new trust store.
func NewTrustStore() *TrustStore {
	return &TrustStore{
		nodes:  make(map[NodeID]NodeTrustEntry),
		roots:  make(map[string][]byte),
		tokens: make(map[string]time.Time),
		policy: DefaultTrustPolicy(),
	}
}

// SetTrustLevel sets the trust level for a node.
func (ts *TrustStore) SetTrustLevel(nodeID NodeID, level TrustLevel) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	entry, exists := ts.nodes[nodeID]
	if !exists {
		entry = NodeTrustEntry{
			NodeID:      nodeID,
			Established: time.Now(),
		}
	}
	entry.TrustLevel = level
	entry.LastVerified = time.Now()
	ts.nodes[nodeID] = entry
}

// GetTrustLevel returns the trust level for a node.
func (ts *TrustStore) GetTrustLevel(nodeID NodeID) TrustLevel {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	entry, exists := ts.nodes[nodeID]
	if !exists {
		return ts.policy.DefaultLevel
	}

	// Check expiry
	if !entry.ExpiresAt.IsZero() && time.Now().After(entry.ExpiresAt) {
		return TrustNone
	}

	return entry.TrustLevel
}

// RegisterKey registers a public key for a node.
func (ts *TrustStore) RegisterKey(nodeID NodeID, key []byte, fingerprint string) error {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	entry, exists := ts.nodes[nodeID]
	if !exists {
		entry = NodeTrustEntry{
			NodeID:      nodeID,
			Established: time.Now(),
			TrustLevel:  ts.policy.DefaultLevel,
		}
	}
	entry.PublicKey = make([]byte, len(key))
	copy(entry.PublicKey, key)
	entry.Fingerprint = fingerprint
	entry.LastVerified = time.Now()
	if ts.policy.RequireExpiry {
		entry.ExpiresAt = time.Now().Add(ts.policy.MaxValidity)
	}
	ts.nodes[nodeID] = entry
	return nil
}

// VerifyKey checks if a node has a registered key.
func (ts *TrustStore) VerifyKey(nodeID NodeID, key []byte) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	entry, exists := ts.nodes[nodeID]
	if !exists {
		return false
	}
	return hmac.Equal(entry.PublicKey, key)
}

// AddRootKey adds a trusted root key.
func (ts *TrustStore) AddRootKey(keyID string, key []byte) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	k := make([]byte, len(key))
	copy(k, key)
	ts.roots[keyID] = k
}

// VerifyRootKey checks if a key matches a registered root key.
func (ts *TrustStore) VerifyRootKey(keyID string, key []byte) bool {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	rootKey, exists := ts.roots[keyID]
	if !exists {
		return false
	}
	return hmac.Equal(rootKey, key)
}

// IssueToken creates a temporary trust token for federation establishment.
// Returns an error if the CSPRNG fails to avoid generating predictable tokens.
func (ts *TrustStore) IssueToken(ttl time.Duration) (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("trust: CSPRNG failure: %w", err)
	}
	token := hex.EncodeToString(b)
	ts.mu.Lock()
	ts.tokens[token] = time.Now().Add(ttl)
	ts.mu.Unlock()
	return token, nil
}

// VerifyToken checks if a token is valid.
func (ts *TrustStore) VerifyToken(token string) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	expiry, exists := ts.tokens[token]
	if !exists {
		return false
	}
	if time.Now().After(expiry) {
		delete(ts.tokens, token)
		return false
	}
	delete(ts.tokens, token) // one-time use
	return true
}

// RevokeToken invalidates a token.
func (ts *TrustStore) RevokeToken(token string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.tokens, token)
}

// RemoveNode removes all trust information for a node.
func (ts *TrustStore) RemoveNode(nodeID NodeID) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.nodes, nodeID)
}

// ListNodeTrust returns trust entries for all known nodes.
func (ts *TrustStore) ListNodeTrust() []NodeTrustEntry {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	result := make([]NodeTrustEntry, 0, len(ts.nodes))
	for _, entry := range ts.nodes {
		result = append(result, entry)
	}
	sort.Slice(result, func(i, j int) bool { return string(result[i].NodeID) < string(result[j].NodeID) })
	return result
}

// SetPolicy updates the trust policy.
func (ts *TrustStore) SetPolicy(policy TrustPolicy) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.policy = policy
}

// Policy returns the current trust policy.
func (ts *TrustStore) Policy() TrustPolicy {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.policy
}

// ──────────────────────────────────────────────
// Metadata Signing
// ──────────────────────────────────────────────

// MetadataSigner signs and verifies metadata using HMAC-SHA256.
type MetadataSigner struct {
	key []byte
}

// NewMetadataSigner creates a metadata signer with the given key.
func NewMetadataSigner(key []byte) *MetadataSigner {
	return &MetadataSigner{key: key}
}

// Sign creates a signature for the given data.
func (ms *MetadataSigner) Sign(data []byte) string {
	return SignData(data, ms.key)
}

// Verify checks a signature.
func (ms *MetadataSigner) Verify(data []byte, signature string) bool {
	return VerifySignature(data, ms.key, signature)
}

// ──────────────────────────────────────────────
// Federation Version Compatibility
// ──────────────────────────────────────────────

// CheckVersionCompatibility checks if two versions are compatible for federation.
// Returns nil if compatible, error explaining incompatibility otherwise.
func CheckVersionCompatibility(localVer string, remoteVer string) error {
	if localVer == "" || remoteVer == "" {
		return NewError(ErrVersionIncompatible, "empty version string")
	}

	parse := func(v string) (major, minor int, err error) {
		parts := strings.SplitN(v, ".", 3)
		if len(parts) < 2 {
			return 0, 0, fmt.Errorf("invalid semver: %s", v)
		}
		major, err = strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, err
		}
		minor, err = strconv.Atoi(parts[1])
		if err != nil {
			return 0, 0, err
		}
		return
	}

	lmaj, lmin, err := parse(localVer)
	if err != nil {
		return NewError(ErrVersionIncompatible, fmt.Sprintf("invalid local version: %s", localVer))
	}
	rmaj, rmin, err := parse(remoteVer)
	if err != nil {
		return NewError(ErrVersionIncompatible, fmt.Sprintf("invalid remote version: %s", remoteVer))
	}

	// Major version must match exactly
	if lmaj != rmaj {
		return NewError(ErrVersionIncompatible,
			fmt.Sprintf("major version mismatch: local=%d remote=%d", lmaj, rmaj))
	}

	// Minor version must be within 1 of each other
	if abs(lmin-rmin) > 1 {
		return NewError(ErrVersionIncompatible,
			fmt.Sprintf("minor version gap too large: local=%d remote=%d", lmin, rmin))
	}

	return nil
}

// abs returns the absolute value of an integer.
func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// Ensure imports are used.
