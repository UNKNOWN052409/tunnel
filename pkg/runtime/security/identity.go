package security

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// IdentityType
// ──────────────────────────────────────────────

// IdentityType categorises the kind of entity an identity belongs to.
type IdentityType int8

const (
	IdentityRuntime       IdentityType = iota // The runtime itself
	IdentityNode                              // A cluster node
	IdentityCluster                           // A cluster
	IdentityPlugin                            // A loaded plugin
	IdentityTransport                         // A transport protocol instance
	IdentityTunnel                            // A tunnel endpoint
	IdentitySession                           // A session
	IdentityConnection                        // A single connection
	IdentityAPIClient                         // An external API consumer
	IdentityAdministrator                     // A human administrator
)

func (t IdentityType) String() string {
	switch t {
	case IdentityRuntime:
		return "RUNTIME"
	case IdentityNode:
		return "NODE"
	case IdentityCluster:
		return "CLUSTER"
	case IdentityPlugin:
		return "PLUGIN"
	case IdentityTransport:
		return "TRANSPORT"
	case IdentityTunnel:
		return "TUNNEL"
	case IdentitySession:
		return "SESSION"
	case IdentityConnection:
		return "CONNECTION"
	case IdentityAPIClient:
		return "API_CLIENT"
	case IdentityAdministrator:
		return "ADMINISTRATOR"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// IdentityStatus
// ──────────────────────────────────────────────

// IdentityStatus represents the lifecycle status of an identity.
type IdentityStatus int8

const (
	IdentityActive    IdentityStatus = iota // Active and usable
	IdentityRevoked                         // Permanently revoked
	IdentityExpired                         // Past expiration
	IdentitySuspended                       // Temporarily suspended
)

func (s IdentityStatus) String() string {
	switch s {
	case IdentityActive:
		return "ACTIVE"
	case IdentityRevoked:
		return "REVOKED"
	case IdentityExpired:
		return "EXPIRED"
	case IdentitySuspended:
		return "SUSPENDED"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Identity — Core Identity
// ──────────────────────────────────────────────

// IdentityID is a unique identifier for an identity.
type IdentityID string

// GenerateIdentityID creates a unique identity ID.
func GenerateIdentityID(typ IdentityType, name string) IdentityID {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return IdentityID(fmt.Sprintf("%s-%s-%x", typ.String(), name, b))
}

// Identity represents a verified identity in the system.
// It supports versioning, rotation, revocation, and verification.
type Identity struct {
	ID          IdentityID        `json:"id"`
	Type        IdentityType      `json:"type"`
	Name        string            `json:"name"`
	Version     int               `json:"version"` // Incremented on each rotation
	Status      IdentityStatus    `json:"status"`
	PublicKey   []byte            `json:"public_key"` // DER-encoded public key
	IssuerID    IdentityID        `json:"issuer_id"`  // Who issued this identity
	Created     time.Time         `json:"created"`
	Rotated     time.Time         `json:"rotated"` // Last rotation
	Expires     time.Time         `json:"expires"`
	Revoked     time.Time         `json:"revoked"`
	Fingerprint string            `json:"fingerprint"` // SHA-256 of public key
	Tags        map[string]string `json:"tags"`
}

// Clone returns a deep copy of the identity.
func (id *Identity) Clone() *Identity {
	tags := make(map[string]string, len(id.Tags))
	for k, v := range id.Tags {
		tags[k] = v
	}
	pk := make([]byte, len(id.PublicKey))
	copy(pk, id.PublicKey)
	return &Identity{
		ID:          id.ID,
		Type:        id.Type,
		Name:        id.Name,
		Version:     id.Version,
		Status:      id.Status,
		PublicKey:   pk,
		IssuerID:    id.IssuerID,
		Created:     id.Created,
		Rotated:     id.Rotated,
		Expires:     id.Expires,
		Revoked:     id.Revoked,
		Fingerprint: id.Fingerprint,
		Tags:        tags,
	}
}

// IsValid checks whether the identity is currently usable.
func (id *Identity) IsValid() bool {
	if id == nil {
		return false
	}
	if id.Status != IdentityActive {
		return false
	}
	if !id.Expires.IsZero() && time.Now().After(id.Expires) {
		return false
	}
	return true
}

// NeedsRotation returns true if the identity should be rotated
// (within 10% of its expiration window).
func (id *Identity) NeedsRotation() bool {
	if id.Expires.IsZero() {
		return false
	}
	remaining := time.Until(id.Expires)
	total := id.Expires.Sub(id.Created)
	if total <= 0 {
		return false
	}
	return remaining < total/10
}

// ──────────────────────────────────────────────
// IdentityProvider
// ──────────────────────────────────────────────

// IdentityProvider manages the lifecycle of identities.
type IdentityProvider struct {
	mu         sync.RWMutex
	identities map[IdentityID]*Identity
	verifiers  map[IdentityType]IdentityVerifier
}

// IdentityVerifier is a pluggable verification function for an identity type.
type IdentityVerifier func(identity *Identity, proof []byte) bool

// NewIdentityProvider creates an empty identity provider.
func NewIdentityProvider() *IdentityProvider {
	return &IdentityProvider{
		identities: make(map[IdentityID]*Identity),
		verifiers:  make(map[IdentityType]IdentityVerifier),
	}
}

// RegisterVerifier registers a custom verifier for an identity type.
func (p *IdentityProvider) RegisterVerifier(typ IdentityType, verifier IdentityVerifier) {
	if verifier == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.verifiers[typ] = verifier
}

// Generate creates a new identity.
func (p *IdentityProvider) Generate(typ IdentityType, name string, publicKey []byte, ttl time.Duration, issuer IdentityID) (*Identity, error) {
	if name == "" {
		return nil, fmt.Errorf("identity name cannot be empty")
	}

	id := GenerateIdentityID(typ, name)

	// Compute fingerprint
	fp := sha256.Sum256(publicKey)
	fingerprint := hex.EncodeToString(fp[:])

	now := time.Now()
	identity := &Identity{
		ID:          id,
		Type:        typ,
		Name:        name,
		Version:     1,
		Status:      IdentityActive,
		PublicKey:   append([]byte(nil), publicKey...),
		IssuerID:    issuer,
		Created:     now,
		Rotated:     now,
		Fingerprint: fingerprint,
		Tags:        make(map[string]string),
	}
	if ttl > 0 {
		identity.Expires = now.Add(ttl)
	}

	result := identity.Clone()
	p.mu.Lock()
	p.identities[id] = identity
	p.mu.Unlock()

	return result, nil
}

// Rotate rotates the identity: increments version, updates public key and expiration.
func (p *IdentityProvider) Rotate(id IdentityID, newPublicKey []byte, ttl time.Duration) (*Identity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	identity, exists := p.identities[id]
	if !exists {
		return nil, fmt.Errorf("identity %s not found", id)
	}
	if identity.Status == IdentityRevoked {
		return nil, fmt.Errorf("identity %s is revoked", id)
	}

	fp := sha256.Sum256(newPublicKey)
	identity.Version++
	identity.PublicKey = make([]byte, len(newPublicKey))
	copy(identity.PublicKey, newPublicKey)
	identity.Fingerprint = hex.EncodeToString(fp[:])
	identity.Rotated = time.Now()
	if ttl > 0 {
		identity.Expires = time.Now().Add(ttl)
	}

	return identity.Clone(), nil
}

// Revoke permanently revokes an identity.
func (p *IdentityProvider) Revoke(id IdentityID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	identity, exists := p.identities[id]
	if !exists {
		return fmt.Errorf("identity %s not found", id)
	}
	identity.Status = IdentityRevoked
	identity.Revoked = time.Now()
	return nil
}

// Suspend temporarily suspends an identity.
func (p *IdentityProvider) Suspend(id IdentityID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	identity, exists := p.identities[id]
	if !exists {
		return fmt.Errorf("identity %s not found", id)
	}
	if identity.Status == IdentityRevoked {
		return fmt.Errorf("cannot suspend revoked identity %s", id)
	}
	identity.Status = IdentitySuspended
	return nil
}

// Unsuspend reactivates a suspended identity.
func (p *IdentityProvider) Unsuspend(id IdentityID) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	identity, exists := p.identities[id]
	if !exists {
		return fmt.Errorf("identity %s not found", id)
	}
	if identity.Status != IdentitySuspended {
		return fmt.Errorf("identity %s is not suspended", id)
	}
	identity.Status = IdentityActive
	return nil
}

// Get returns a clone of the identity, or nil if not found.
func (p *IdentityProvider) Get(id IdentityID) *Identity {
	p.mu.RLock()
	defer p.mu.RUnlock()

	identity, exists := p.identities[id]
	if !exists {
		return nil
	}
	return identity.Clone()
}

// Verify checks that an identity is valid and optionally verifies a proof.
func (p *IdentityProvider) Verify(id IdentityID, proof []byte) bool {
	p.mu.RLock()
	identity, exists := p.identities[id]
	if !exists {
		p.mu.RUnlock()
		return false
	}

	// Basic checks
	if !identity.IsValid() {
		p.mu.RUnlock()
		return false
	}

	// Pluggable verifier
	verifier, hasVerifier := p.verifiers[identity.Type]
	identity = identity.Clone()
	version := identity.Version
	p.mu.RUnlock()

	if hasVerifier && verifier != nil && !verifier(identity, proof) {
		return false
	}

	// A verifier runs without the provider lock and may overlap revocation or rotation.
	p.mu.RLock()
	defer p.mu.RUnlock()
	current := p.identities[id]
	return current != nil && current.Version == version && current.IsValid()
}

// List returns all identities, optionally filtered by type.
func (p *IdentityProvider) List(typ IdentityType) []*Identity {
	p.mu.RLock()
	defer p.mu.RUnlock()

	result := make([]*Identity, 0)
	for _, identity := range p.identities {
		if typ == IdentityRuntime || identity.Type == typ {
			result = append(result, identity.Clone())
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Count returns the number of identities.
func (p *IdentityProvider) Count() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.identities)
}

// NeedsRotation returns identities that should be rotated.
func (p *IdentityProvider) NeedsRotation() []*Identity {
	p.mu.RLock()
	defer p.mu.RUnlock()

	result := make([]*Identity, 0)
	for _, identity := range p.identities {
		if identity.NeedsRotation() {
			result = append(result, identity.Clone())
		}
	}
	return result
}
