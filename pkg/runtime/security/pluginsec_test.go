package security

import (
	"testing"
	"time"
)

func TestPluginVerifierAddTrustedSigner(t *testing.T) {
	pv := NewPluginVerifier()
	pv.AddTrustedSigner("test-signer", []byte("public-key-material"))

	if len(pv.trustedSigners) != 1 {
		t.Errorf("expected 1 trusted signer, got %d", len(pv.trustedSigners))
	}
}

func TestValidateManifest(t *testing.T) {
	manifest := &PluginPermissionManifest{
		Name:    "test-plugin",
		Version: "1.0.0",
	}
	err := ValidateManifest(manifest)
	if err != nil {
		t.Errorf("ValidateManifest: %v", err)
	}
}

func TestValidateManifestEmptyName(t *testing.T) {
	manifest := &PluginPermissionManifest{Version: "1.0.0"}
	err := ValidateManifest(manifest)
	if err == nil {
		t.Error("expected error for empty name")
	}
}

func TestPluginSandbox(t *testing.T) {
	manifest := &PluginPermissionManifest{
		Name:          "test",
		Version:       "1.0.0",
		PermittedCaps: []string{"network", "storage"},
	}
	sandbox := NewPluginSandbox(manifest)
	if !sandbox.IsActive() {
		t.Error("expected sandbox to be active")
	}
	if !sandbox.HasCapability("network") {
		t.Error("expected network capability")
	}
	if sandbox.HasCapability("admin") {
		t.Error("expected no admin capability")
	}
}

func TestPluginSandboxRevoke(t *testing.T) {
	manifest := &PluginPermissionManifest{
		Name:    "test",
		Version: "1.0.0",
	}
	sandbox := NewPluginSandbox(manifest)
	sandbox.Revoke()
	if sandbox.IsActive() {
		t.Error("expected sandbox to be inactive after revoke")
	}
	if sandbox.HasCapability("anything") {
		t.Error("expected no capabilities after revoke")
	}
}

func TestConfigProtectorSealOpen(t *testing.T) {
	cp := NewConfigProtector()
	cp.SetKeys(
		[]byte("01234567890123456789012345678901"), // 32-byte sealing key
		[]byte("abcdefghijklmnopqrstuvwxyz123456"), // 32-byte integrity key
	)
	original := []byte(`{"key": "secret-value"}`)

	sealed, err := cp.Seal(original)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(sealed) <= len(original) {
		t.Error("expected sealed to include nonce and tag")
	}

	opened, err := cp.Open(sealed)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if string(opened) != string(original) {
		t.Errorf("round-trip: expected %s, got %s", original, opened)
	}
}

func TestConfigProtectorTampered(t *testing.T) {
	cp := NewConfigProtector()
	cp.SetKeys(
		[]byte("01234567890123456789012345678901"),
		[]byte("abcdefghijklmnopqrstuvwxyz123456"),
	)
	original := []byte("config-data")

	sealed, _ := cp.Seal(original)

	// Tamper with the sealed data
	sealed[len(sealed)-1] ^= 0xFF

	_, err := cp.Open(sealed)
	if err == nil {
		t.Error("expected error for tampered data")
	}
}

func TestConfigProtectorVerifyIntegrity(t *testing.T) {
	cp := NewConfigProtector()
	config := []byte("config-data")

	sig := cp.SignConfig(config)
	if !cp.VerifyIntegrity(config, sig) {
		t.Error("expected valid signature")
	}

	if cp.VerifyIntegrity([]byte("tampered"), sig) {
		t.Error("expected invalid signature for tampered data")
	}
}

func TestSecretStore(t *testing.T) {
	ss := NewSecretStore()
	err := ss.Store("db-password", []byte("supersecret"), "Database", time.Hour)
	if err != nil {
		t.Fatalf("Store: %v", err)
	}

	secret, err := ss.Load("db-password")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(secret.Value) != "supersecret" {
		t.Errorf("expected supersecret, got %s", secret.Value)
	}
}

func TestSecretStoreMissing(t *testing.T) {
	ss := NewSecretStore()
	_, err := ss.Load("nonexistent")
	if err == nil {
		t.Error("expected error for missing secret")
	}
}

func TestSecretStoreDelete(t *testing.T) {
	ss := NewSecretStore()
	ss.Store("secret1", []byte("value1"), "Test", time.Hour)
	ss.Delete("secret1")
	_, err := ss.Load("secret1")
	if err == nil {
		t.Error("expected error after delete")
	}
}

func TestSecretStoreNeedsRotation(t *testing.T) {
	ss := NewSecretStore()
	// rotationInterval must be > 0 for rotation to be scheduled; use a negative
	// duration to mean "already expired" from the start
	ss.Store("secret1", []byte("value1"), "Test", 1*time.Nanosecond)
	time.Sleep(time.Microsecond)

	rotating := ss.NeedsRotation()
	if len(rotating) != 1 {
		t.Errorf("expected 1 secret needing rotation, got %d", len(rotating))
	}
}
