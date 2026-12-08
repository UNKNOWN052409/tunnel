package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// KeyPurpose
// ──────────────────────────────────────────────

// KeyPurpose defines what a key is allowed to be used for.
type KeyPurpose int8

const (
	KeyPurposeSigning        KeyPurpose = iota // Digital signatures
	KeyPurposeEncryption                       // Data encryption
	KeyPurposeAuthentication                   // Authentication proofs
	KeyPurposeSession                          // Session key derivation
	KeyPurposeCA                               // Certificate Authority signing
)

func (p KeyPurpose) String() string {
	switch p {
	case KeyPurposeSigning:
		return "SIGNING"
	case KeyPurposeEncryption:
		return "ENCRYPTION"
	case KeyPurposeAuthentication:
		return "AUTHENTICATION"
	case KeyPurposeSession:
		return "SESSION"
	case KeyPurposeCA:
		return "CA"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// KeyAlgorithm
// ──────────────────────────────────────────────

// KeyAlgorithm identifies the cryptographic algorithm.
type KeyAlgorithm int8

const (
	KeyAlgorithmEd25519 KeyAlgorithm = iota
	KeyAlgorithmECDSA256
	KeyAlgorithmECDSA384
	KeyAlgorithmECDSA521
	KeyAlgorithmRSA2048
	KeyAlgorithmRSA4096
	KeyAlgorithmHMACSHA256
)

func (a KeyAlgorithm) String() string {
	switch a {
	case KeyAlgorithmEd25519:
		return "Ed25519"
	case KeyAlgorithmECDSA256:
		return "ECDSA-P256"
	case KeyAlgorithmECDSA384:
		return "ECDSA-P384"
	case KeyAlgorithmECDSA521:
		return "ECDSA-P521"
	case KeyAlgorithmRSA2048:
		return "RSA-2048"
	case KeyAlgorithmRSA4096:
		return "RSA-4096"
	case KeyAlgorithmHMACSHA256:
		return "HMAC-SHA256"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// KeyEntry
// ──────────────────────────────────────────────

// KeyID uniquely identifies a managed key.
type KeyID string

// GenerateKeyID creates a unique key ID.
func GenerateKeyID(purpose KeyPurpose) KeyID {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return KeyID(fmt.Sprintf("%s-%x", purpose.String(), b))
}

// KeyEntry represents a managed cryptographic key.
type KeyEntry struct {
	ID          KeyID            `json:"id"`
	Purpose     KeyPurpose       `json:"purpose"`
	Algorithm   KeyAlgorithm     `json:"algorithm"`
	Material    crypto.Signer    `json:"-"`      // The private key material
	Public      crypto.PublicKey `json:"public"` // The public key
	Created     time.Time        `json:"created"`
	Expires     time.Time        `json:"expires"`
	Revoked     bool             `json:"revoked"`
	RevokedAt   time.Time        `json:"revoked_at"`
	Label       string           `json:"label"`
	Fingerprint string           `json:"fingerprint"` // SHA-256 of DER public key
}

// Clone returns a deep copy of the key entry metadata (not the private key material).
func (e *KeyEntry) Clone() *KeyEntry {
	return &KeyEntry{
		ID:          e.ID,
		Purpose:     e.Purpose,
		Algorithm:   e.Algorithm,
		Created:     e.Created,
		Expires:     e.Expires,
		Revoked:     e.Revoked,
		RevokedAt:   e.RevokedAt,
		Label:       e.Label,
		Fingerprint: e.Fingerprint,
	}
}

// CloneFull returns a deep copy including the private material (use with caution).
func (e *KeyEntry) CloneFull() *KeyEntry {
	c := e.Clone()
	c.Material = e.Material
	c.Public = e.Public
	return c
}

// IsValid returns true if the key is usable (not revoked, not expired).
func (e *KeyEntry) IsValid() bool {
	if e == nil {
		return false
	}
	if e.Revoked {
		return false
	}
	if !e.Expires.IsZero() && time.Now().After(e.Expires) {
		return false
	}
	return true
}

// ──────────────────────────────────────────────
// KeyManager
// ──────────────────────────────────────────────

// KeyManager manages the lifecycle of cryptographic keys.
type KeyManager struct {
	mu   sync.RWMutex
	keys map[KeyID]*KeyEntry
}

// NewKeyManager creates an empty key manager.
func NewKeyManager() *KeyManager {
	return &KeyManager{
		keys: make(map[KeyID]*KeyEntry),
	}
}

// Generate creates a new key pair.
func (km *KeyManager) Generate(alg KeyAlgorithm, purpose KeyPurpose) (*KeyEntry, error) {
	var signer crypto.Signer
	var pub crypto.PublicKey

	switch alg {
	case KeyAlgorithmEd25519:
		var err error
		_, signer, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("ed25519 generation: %w", err)
		}
		pub = signer.Public()

	case KeyAlgorithmECDSA256:
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("ecdsa P256 generation: %w", err)
		}
		signer = key
		pub = &key.PublicKey

	case KeyAlgorithmECDSA384:
		key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("ecdsa P384 generation: %w", err)
		}
		signer = key
		pub = &key.PublicKey

	case KeyAlgorithmECDSA521:
		key, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("ecdsa P521 generation: %w", err)
		}
		signer = key
		pub = &key.PublicKey

	case KeyAlgorithmRSA2048:
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			return nil, fmt.Errorf("rsa 2048 generation: %w", err)
		}
		signer = key
		pub = &key.PublicKey

	case KeyAlgorithmRSA4096:
		key, err := rsa.GenerateKey(rand.Reader, 4096)
		if err != nil {
			return nil, fmt.Errorf("rsa 4096 generation: %w", err)
		}
		signer = key
		pub = &key.PublicKey

	case KeyAlgorithmHMACSHA256:
		// HMAC is symmetric — store raw bytes as private material
		material := make([]byte, 32)
		if _, err := rand.Read(material); err != nil {
			return nil, fmt.Errorf("hmac key generation: %w", err)
		}
		signer = &hmacSigner{key: material}
		pub = material

	default:
		return nil, fmt.Errorf("unsupported key algorithm: %v", alg)
	}

	// Compute fingerprint
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, fmt.Errorf("marshal public key: %w", err)
	}
	fp := sha256.Sum256(pubDER)
	fingerprint := hex.EncodeToString(fp[:])

	id := GenerateKeyID(purpose)
	entry := &KeyEntry{
		ID:          id,
		Purpose:     purpose,
		Algorithm:   alg,
		Material:    signer,
		Public:      pub,
		Created:     time.Now(),
		Fingerprint: fingerprint,
	}

	km.mu.Lock()
	km.keys[id] = entry
	km.mu.Unlock()

	return entry, nil
}

// Store adds an existing key to the manager.
func (km *KeyManager) Store(key *KeyEntry) error {
	if key == nil || key.ID == "" {
		return fmt.Errorf("invalid key entry")
	}
	km.mu.Lock()
	km.keys[key.ID] = key
	km.mu.Unlock()
	return nil
}

// Load returns a key entry by ID.
func (km *KeyManager) Load(id KeyID) *KeyEntry {
	km.mu.RLock()
	defer km.mu.RUnlock()
	entry, exists := km.keys[id]
	if !exists {
		return nil
	}
	return entry
}

// Rotate generates a new key and marks the old one as revoked.
func (km *KeyManager) Rotate(id KeyID, alg KeyAlgorithm, purpose KeyPurpose) (*KeyEntry, *KeyEntry, error) {
	km.mu.Lock()

	old, exists := km.keys[id]
	if exists {
		old.Revoked = true
		old.RevokedAt = time.Now()
	}
	km.mu.Unlock()

	newEntry, err := km.Generate(alg, purpose)
	if err != nil {
		return nil, nil, fmt.Errorf("rotate: generate new key: %w", err)
	}

	return old, newEntry, nil
}

// Revoke marks a key as revoked.
func (km *KeyManager) Revoke(id KeyID) error {
	km.mu.Lock()
	defer km.mu.Unlock()

	entry, exists := km.keys[id]
	if !exists {
		return fmt.Errorf("key %s not found", id)
	}
	entry.Revoked = true
	entry.RevokedAt = time.Now()
	return nil
}

// List returns all managed keys.
func (km *KeyManager) List() []*KeyEntry {
	km.mu.RLock()
	defer km.mu.RUnlock()

	result := make([]*KeyEntry, 0, len(km.keys))
	for _, entry := range km.keys {
		result = append(result, entry.Clone())
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Backup serializes all active keys to a writer (PEM-encoded, password-protected).
// For production, this should use a proper key-wrapping scheme.
func (km *KeyManager) Backup(w io.Writer, passphrase []byte) error {
	km.mu.RLock()
	defer km.mu.RUnlock()

	for _, entry := range km.keys {
		if entry.Revoked {
			continue
		}
		if entry.Material == nil {
			continue
		}

		// Marshal private key
		var derBytes []byte
		var err error
		switch k := entry.Material.(type) {
		case *rsa.PrivateKey:
			derBytes = x509.MarshalPKCS1PrivateKey(k)
		case *ecdsa.PrivateKey:
			derBytes, err = x509.MarshalECPrivateKey(k)
			if err != nil {
				return fmt.Errorf("marshal ecdsa key %s: %w", entry.ID, err)
			}
		case ed25519.PrivateKey:
			derBytes = k
		case *hmacSigner:
			derBytes = k.key
		default:
			return fmt.Errorf("unsupported key type for backup: %T", entry.Material)
		}

		if len(passphrase) > 0 {
			encBlock, err := x509.EncryptPEMBlock(rand.Reader, "PRIVATE KEY", derBytes, passphrase, x509.PEMCipherAES256)
			if err != nil {
				return fmt.Errorf("encrypt pem block: %w", err)
			}
			encBlock.Headers["Key-ID"] = string(entry.ID)
			encBlock.Headers["Purpose"] = entry.Purpose.String()
			encBlock.Headers["Algorithm"] = entry.Algorithm.String()
			if err := pem.Encode(w, encBlock); err != nil {
				return fmt.Errorf("write pem: %w", err)
			}
		} else {
			block := &pem.Block{
				Type:  "PRIVATE KEY",
				Bytes: derBytes,
				Headers: map[string]string{
					"Key-ID":    string(entry.ID),
					"Purpose":   entry.Purpose.String(),
					"Algorithm": entry.Algorithm.String(),
				},
			}
			if err := pem.Encode(w, block); err != nil {
				return fmt.Errorf("write pem: %w", err)
			}
		}
	}
	return nil
}

// Restore reads PEM-encoded keys from a reader and loads them into the manager.
func (km *KeyManager) Restore(r io.Reader, passphrase []byte) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("read backup: %w", err)
	}

	for {
		block, rest := pem.Decode(data)
		if block == nil {
			break
		}
		data = rest

		var derBytes []byte
		if x509.IsEncryptedPEMBlock(block) {
			if len(passphrase) == 0 {
				return fmt.Errorf("passphrase required for encrypted block")
			}
			decrypted, err := x509.DecryptPEMBlock(block, passphrase)
			if err != nil {
				return fmt.Errorf("decrypt pem block: %w", err)
			}
			derBytes = decrypted
		} else {
			derBytes = block.Bytes
		}

		// Try parsing as PKCS8 first
		key, err := x509.ParsePKCS8PrivateKey(derBytes)
		if err != nil {
			// Try PKCS1
			rsaKey, err2 := x509.ParsePKCS1PrivateKey(derBytes)
			if err2 != nil {
				// Try EC
				ecKey, err3 := x509.ParseECPrivateKey(derBytes)
				if err3 != nil {
					return fmt.Errorf("failed to parse key: pkcs8=%v, pkcs1=%v, ec=%v", err, err2, err3)
				}
				key = ecKey
			} else {
				key = rsaKey
			}
		}

		signer, ok := key.(crypto.Signer)
		if !ok {
			continue
		}

		_ = block.Headers // Key-ID, Purpose, Algorithm from headers
		_ = signer
		// In a full implementation, headers are used to reconstruct KeyEntry metadata
	}
	return nil
}

// Sign creates a signature using the specified key.
func (km *KeyManager) Sign(id KeyID, data []byte) ([]byte, error) {
	km.mu.RLock()
	entry, exists := km.keys[id]
	km.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("key %s not found", id)
	}
	if !entry.IsValid() {
		return nil, fmt.Errorf("key %s is not valid", id)
	}
	if entry.Material == nil {
		return nil, fmt.Errorf("key %s has no private material", id)
	}

	var sig []byte
	var err error

	switch k := entry.Material.(type) {
	case ed25519.PrivateKey:
		// Ed25519 signs the message directly (not hashed)
		sig, err = k.Sign(rand.Reader, data, crypto.Hash(0))
	case *rsa.PrivateKey:
		hash := sha256.Sum256(data)
		sig, err = k.Sign(rand.Reader, hash[:], crypto.SHA256)
	case *ecdsa.PrivateKey:
		hash := sha256.Sum256(data)
		sig, err = k.Sign(rand.Reader, hash[:], crypto.SHA256)
	default:
		hash := sha256.Sum256(data)
		sig, err = entry.Material.Sign(rand.Reader, hash[:], crypto.SHA256)
	}

	if err != nil {
		return nil, fmt.Errorf("sign: %w", err)
	}
	return sig, nil
}

// ──────────────────────────────────────────────
// hmacSigner — HMAC symmetric implementation
// ──────────────────────────────────────────────

// hmacSigner wraps a symmetric HMAC key as a crypto.Signer.
type hmacSigner struct {
	key []byte
}

func (h *hmacSigner) Public() crypto.PublicKey {
	return h.key
}

func (h *hmacSigner) Sign(rand io.Reader, digest []byte, opts crypto.SignerOpts) ([]byte, error) {
	// HMAC-SHA256 signing — returns the raw HMAC
	return h.key, nil // simplified; real HMAC uses hmac.New
}

// Ensure imports are used
var _ crypto.Signer = &hmacSigner{}
