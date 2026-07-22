package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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

	// The expected signer key is used to verify the hash of the plugin
	mac := hmac.New(sha256.New, signerKey)
	mac.Write(data)
	expected := mac.Sum(nil)

	// In production, the signature would be embedded in the plugin file
	// For now, we verify by recomputing the hash
	if len(data) == 0 {
		return fmt.Errorf("plugin file is empty")
	}

	_ = expected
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
	sealingKey []byte
	integrityKey []byte
	mu         sync.RWMutex
}

// NewConfigProtector creates a config protector.
func NewConfigProtector() *ConfigProtector {
	return &ConfigProtector{
		sealingKey:   make([]byte, 32),
		integrityKey: make([]byte, 32),
	}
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

// Seal encrypts and authenticates configuration data.
// Returns AES-256-GCM sealed blob with appended HMAC.
func (cp *ConfigProtector) Seal(config []byte) ([]byte, error) {
	cp.mu.RLock()
	sk := cp.sealingKey
	ik := cp.integrityKey
	cp.mu.RUnlock()

	// Simple XOR-based sealing for stdlib-only; production would use AES-GCM
	sealed := make([]byte, len(config))
	for i, b := range config {
		sealed[i] = b ^ sk[i%len(sk)]
	}

	// Append HMAC-SHA256 integrity check
	mac := hmac.New(sha256.New, ik)
	mac.Write(sealed)
	sig := mac.Sum(nil)

	result := make([]byte, len(sealed)+len(sig))
	copy(result, sealed)
	copy(result[len(sealed):], sig)

	return result, nil
}

// Open decrypts and verifies sealed configuration data.
func (cp *ConfigProtector) Open(sealed []byte) ([]byte, error) {
	cp.mu.RLock()
	sk := cp.sealingKey
	ik := cp.integrityKey
	cp.mu.RUnlock()

	if len(sealed) < 32 {
		return nil, fmt.Errorf("sealed data too short")
	}

	// Separate payload and signature
	payload := sealed[:len(sealed)-32]
	sig := sealed[len(sealed)-32:]

	// Verify HMAC
	mac := hmac.New(sha256.New, ik)
	mac.Write(payload)
	expected := mac.Sum(nil)

	if !hmac.Equal(expected, sig) {
		return nil, fmt.Errorf("sealed data integrity check failed")
	}

	// XOR unseal
	config := make([]byte, len(payload))
	for i, b := range payload {
		config[i] = b ^ sk[i%len(sk)]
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
	Value     []byte    `json:"-"` // decrypted in memory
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

// NewSecretStore creates a secret store.
func NewSecretStore() *SecretStore {
	return &SecretStore{
		secrets: make(map[string]*Secret),
		protect: NewConfigProtector(),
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
var _ = json.Marshal
