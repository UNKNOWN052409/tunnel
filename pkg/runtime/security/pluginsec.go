package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Plugin Security
// ──────────────────────────────────────────────

// PluginPermissionManifest declares what a plugin requires and permits.
type PluginPermissionManifest struct {
	Name            string       `json:"name"`
	Version         string       `json:"version"`
	RequiredCaps    []string     `json:"required_capabilities"`
	PermittedCaps   []string     `json:"permitted_capabilities"`
	RequiredPerms   []Permission `json:"required_permissions"`
	PermittedPerms  []Permission `json:"permitted_permissions"`
	Sandboxed       bool         `json:"sandboxed"`
	MaxMemory       int64        `json:"max_memory_bytes"`
	MaxConnections  int          `json:"max_connections"`
	AllowedPaths    []string     `json:"allowed_paths"`
	AllowedNetworks []string     `json:"allowed_networks"`
}

// PluginVerifier verifies plugin signatures and dependencies.
type PluginVerifier struct {
	trustedSigners map[string][]byte // signer name -> public key
	mu             sync.RWMutex
}

// NewPluginVerifier creates a plugin verifier.
func NewPluginVerifier() *PluginVerifier {
	return &PluginVerifier{
		trustedSigners: make(map[string][]byte),
	}
}

// AddTrustedSigner adds a trusted signer public key.
func (pv *PluginVerifier) AddTrustedSigner(name string, publicKey []byte) {
	pv.mu.Lock()
	defer pv.mu.Unlock()
	pvk := make([]byte, len(publicKey))
	copy(pvk, publicKey)
	pv.trustedSigners[name] = pvk
}

// VerifySignature checks that a plugin binary was signed by a trusted signer.
// The plugin binary format embeds the HMAC-SHA256 signature as the last 32 bytes:
//
//	[plugin_data (N bytes)][hmac_signature (32 bytes)]
func (pv *PluginVerifier) VerifySignature(pluginPath string, expectedSigner string) error {
	pv.mu.RLock()
	signerKey, exists := pv.trustedSigners[expectedSigner]
	pv.mu.RUnlock()

	if !exists {
		return fmt.Errorf("unknown signer: %s", expectedSigner)
	}

	// Read the plugin file
	data, err := os.ReadFile(pluginPath)
	if err != nil {
		return fmt.Errorf("read plugin %s: %w", pluginPath, err)
	}

	if len(data) == 0 {
		return fmt.Errorf("plugin file is empty")
	}
	if len(data) < 32 {
		return fmt.Errorf("plugin file too short to contain signature")
	}

	// Strip the last 32 bytes — those are the embedded HMAC-SHA256 signature
	pluginData := data[:len(data)-32]
	embeddedSig := data[len(data)-32:]

	// Compute expected HMAC of the remaining data
	mac := hmac.New(sha256.New, signerKey)
	mac.Write(pluginData)
	expectedSig := mac.Sum(nil)

	if !hmac.Equal(expectedSig, embeddedSig) {
		return fmt.Errorf("plugin signature mismatch for signer %s", expectedSigner)
	}
	return nil
}

// VerifyDependencies checks that required capabilities are available.
func (pv *PluginVerifier) VerifyDependencies(manifest *PluginPermissionManifest, availableCaps map[string]bool) error {
	if manifest == nil {
		return fmt.Errorf("nil manifest")
	}

	for _, req := range manifest.RequiredCaps {
		if !availableCaps[req] {
			return fmt.Errorf("missing required capability: %s", req)
		}
	}
	return nil
}

// ValidateManifest validates that a plugin manifest is well-formed.
func ValidateManifest(manifest *PluginPermissionManifest) error {
	if manifest == nil {
		return fmt.Errorf("manifest is nil")
	}
	if manifest.Name == "" {
		return fmt.Errorf("manifest name is required")
	}
	if manifest.Version == "" {
		return fmt.Errorf("manifest version is required")
	}
	if manifest.MaxMemory < 0 {
		return fmt.Errorf("max_memory cannot be negative")
	}
	if manifest.MaxConnections < 0 {
		return fmt.Errorf("max_connections cannot be negative")
	}
	return nil
}

// PluginSandbox represents an isolated environment for a plugin.
type PluginSandbox struct {
	Manifest    *PluginPermissionManifest
	AllowedCaps map[string]bool
	mu          sync.Mutex
	active      bool
}

// NewPluginSandbox creates a sandbox for a plugin based on its manifest.
func NewPluginSandbox(manifest *PluginPermissionManifest) *PluginSandbox {
	allowed := make(map[string]bool)
	for _, cap := range manifest.PermittedCaps {
		allowed[cap] = true
	}
	return &PluginSandbox{
		Manifest:    manifest,
		AllowedCaps: allowed,
		active:      true,
	}
}

// IsActive returns whether the sandbox is active.
func (ps *PluginSandbox) IsActive() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.active
}

// Revoke deactivates the sandbox, preventing further plugin operations.
func (ps *PluginSandbox) Revoke() {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.active = false
}

// HasCapability checks if a capability is allowed in the sandbox.
func (ps *PluginSandbox) HasCapability(cap string) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.active && (ps.AllowedCaps[cap] || ps.AllowedCaps["*"])
}

// ──────────────────────────────────────────────
// Configuration Security
// ──────────────────────────────────────────────

// ConfigProtector seals and verifies configuration data.
type ConfigProtector struct {
	sealingKey   []byte
	integrityKey []byte
	mu           sync.RWMutex
}

// NewConfigProtector creates a config protector with zero-initialized keys.
// Call SetKeys before using Seal/Open.
func NewConfigProtector() *ConfigProtector {
	return &ConfigProtector{
		sealingKey:   make([]byte, 32),
		integrityKey: make([]byte, 32),
	}
}

// IsReady returns true when both sealing and integrity keys have been set
// and are non-zero.
func (cp *ConfigProtector) IsReady() bool {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	if len(cp.sealingKey) == 0 || len(cp.integrityKey) == 0 {
		return false
	}
	zero := true
	for _, b := range cp.sealingKey {
		if b != 0 {
			zero = false
			break
		}
	}
	if zero {
		return false
	}
	zero = true
	for _, b := range cp.integrityKey {
		if b != 0 {
			zero = false
			break
		}
	}
	return !zero
}

// SetKeys sets the sealing and integrity keys.
func (cp *ConfigProtector) SetKeys(sealing, integrity []byte) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.sealingKey = make([]byte, len(sealing))
	copy(cp.sealingKey, sealing)
	cp.integrityKey = make([]byte, len(integrity))
	copy(cp.integrityKey, integrity)
}

// Seal encrypts and authenticates configuration data using AES-256-GCM.
func (cp *ConfigProtector) Seal(config []byte) ([]byte, error) {
	cp.mu.RLock()
	sk := cp.sealingKey
	cp.mu.RUnlock()

	if !cp.IsReady() {
		return nil, fmt.Errorf("protector: seal: keys not set")
	}

	block, err := aes.NewCipher(sk)
	if err != nil {
		return nil, fmt.Errorf("protector: seal: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("protector: seal: %w", err)
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("protector: seal: %w", err)
	}

	// Seal prepends the nonce and appends the GCM authentication tag
	return gcm.Seal(nonce, nonce, config, nil), nil
}

// Open decrypts and verifies sealed configuration data using AES-256-GCM.
func (cp *ConfigProtector) Open(sealed []byte) ([]byte, error) {
	cp.mu.RLock()
	sk := cp.sealingKey
	cp.mu.RUnlock()

	if !cp.IsReady() {
		return nil, fmt.Errorf("protector: open: keys not set")
	}

	block, err := aes.NewCipher(sk)
	if err != nil {
		return nil, fmt.Errorf("protector: open: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("protector: open: %w", err)
	}

	nonceSize := gcm.NonceSize()
	if len(sealed) < nonceSize {
		return nil, fmt.Errorf("protector: open: sealed data too short")
	}

	nonce := sealed[:nonceSize]
	ciphertext := sealed[nonceSize:]

	config, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("protector: open: %w", err)
	}

	return config, nil
}

// VerifyIntegrity checks that configuration data matches a signature.
func (cp *ConfigProtector) VerifyIntegrity(config []byte, signature string) bool {
	cp.mu.RLock()
	ik := cp.integrityKey
	cp.mu.RUnlock()

	mac := hmac.New(sha256.New, ik)
	mac.Write(config)
	expected := hex.EncodeToString(mac.Sum(nil))

	return hmac.Equal([]byte(expected), []byte(signature))
}

// SignConfig creates an integrity signature for configuration data.
func (cp *ConfigProtector) SignConfig(config []byte) string {
	cp.mu.RLock()
	ik := cp.integrityKey
	cp.mu.RUnlock()

	mac := hmac.New(sha256.New, ik)
	mac.Write(config)
	return hex.EncodeToString(mac.Sum(nil))
}

// ──────────────────────────────────────────────
// SecretStore
// ──────────────────────────────────────────────

// Secret stores a single secret value with metadata.
type Secret struct {
	ID        string    `json:"id"`
	Value     []byte    `json:"-"`         // decrypted in memory
	Encrypted []byte    `json:"encrypted"` // encrypted form
	Created   time.Time `json:"created"`
	RotatesAt time.Time `json:"rotates_at"`
	Label     string    `json:"label"`
}

// SecretStore manages secrets in memory with encryption.
type SecretStore struct {
	mu      sync.RWMutex
	secrets map[string]*Secret
	protect *ConfigProtector
}

// NewSecretStore creates a secret store with randomly generated keys.
func NewSecretStore() *SecretStore {
	cp := NewConfigProtector()
	sealing := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, sealing); err != nil {
		panic("failed to generate sealing key: " + err.Error())
	}
	integrity := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, integrity); err != nil {
		panic("failed to generate integrity key: " + err.Error())
	}
	cp.SetKeys(sealing, integrity)
	return &SecretStore{
		secrets: make(map[string]*Secret),
		protect: cp,
	}
}

// Store encrypts and stores a secret.
func (ss *SecretStore) Store(id string, value []byte, label string, rotationInterval time.Duration) error {
	sealed, err := ss.protect.Seal(value)
	if err != nil {
		return fmt.Errorf("seal secret: %w", err)
	}

	secret := &Secret{
		ID:        id,
		Value:     value,
		Encrypted: sealed,
		Created:   time.Now(),
		Label:     label,
	}
	if rotationInterval > 0 {
		secret.RotatesAt = time.Now().Add(rotationInterval)
	}

	ss.mu.Lock()
	ss.secrets[id] = secret
	ss.mu.Unlock()

	return nil
}

// Load retrieves and decrypts a secret.
func (ss *SecretStore) Load(id string) (*Secret, error) {
	ss.mu.RLock()
	secret, exists := ss.secrets[id]
	ss.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("secret %s not found", id)
	}

	// Decrypt
	value, err := ss.protect.Open(secret.Encrypted)
	if err != nil {
		return nil, fmt.Errorf("decrypt secret %s: %w", id, err)
	}
	secret.Value = value

	return secret, nil
}

// Delete removes a secret from the store.
func (ss *SecretStore) Delete(id string) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	delete(ss.secrets, id)
}

// NeedsRotation returns secrets that should be rotated.
func (ss *SecretStore) NeedsRotation() []*Secret {
	ss.mu.RLock()
	defer ss.mu.RUnlock()

	result := make([]*Secret, 0)
	for _, s := range ss.secrets {
		if !s.RotatesAt.IsZero() && time.Now().After(s.RotatesAt) {
			result = append(result, s)
		}
	}
	return result
}

// Ensure json is used
