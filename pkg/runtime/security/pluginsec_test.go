package security

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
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

// HC-20: verifying a plugin must authenticate the exact file contents under
// the named trusted signer's key. This tests the file boundary, using an RFC
// 4231 known answer and bounded generated messages, rather than a round trip
// through a production signing helper. The format uses shared-key HMAC.
func TestHistoricalPluginSignatureAuthenticatesFileBytes(t *testing.T) {
	t.Run("RFC4231", func(t *testing.T) {
		verifier := NewPluginVerifier()
		verifier.AddTrustedSigner("publisher", bytes.Repeat([]byte{0x0b}, 20))
		tag, err := hex.DecodeString("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7")
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "plugin.bin")
		if err := os.WriteFile(path, append([]byte("Hi There"), tag...), 0600); err != nil {
			t.Fatal(err)
		}
		if err := verifier.VerifySignature(path, "publisher"); err != nil {
			t.Fatalf("RFC 4231 HMAC-SHA256 fixture rejected: %v", err)
		}
	})

	for keyIndex := 0; keyIndex < 2; keyIndex++ {
		for _, size := range []int{0, 1, 31, 32, 33, 64, 257} {
			t.Run(fmt.Sprintf("key=%d/bytes=%d", keyIndex, size), func(t *testing.T) {
				key := make([]byte, sha256.Size)
				for i := range key {
					key[i] = byte(17*i + 71*keyIndex + 1)
				}
				body := make([]byte, size)
				for i := range body {
					body[i] = byte(i*i + 29*i + size + keyIndex)
				}
				mac := hmac.New(sha256.New, key)
				mac.Write(body)
				signed := append(append([]byte(nil), body...), mac.Sum(nil)...)
				verifier := NewPluginVerifier()
				verifier.AddTrustedSigner("publisher", key)
				wrongKey := append([]byte(nil), key...)
				wrongKey[0] ^= 1
				verifier.AddTrustedSigner("other-publisher", wrongKey)
				path := filepath.Join(t.TempDir(), "plugin.bin")
				check := func(data []byte, signer string, accept bool, label string) {
					t.Helper()
					if err := os.WriteFile(path, data, 0600); err != nil {
						t.Fatalf("write %s: %v", label, err)
					}
					err := verifier.VerifySignature(path, signer)
					if accept && err != nil {
						t.Fatalf("%s rejected: %v", label, err)
					}
					if !accept && err == nil {
						t.Fatalf("%s accepted", label)
					}
				}
				check(signed, "publisher", true, "valid signed plugin")
				for i := range body {
					for bit := uint(0); bit < 8; bit++ {
						changed := append([]byte(nil), signed...)
						changed[i] ^= 1 << bit
						check(changed, "publisher", false, fmt.Sprintf("modified plugin body byte %d bit %d", i, bit))
					}
				}
				for i := 0; i < sha256.Size; i++ {
					for bit := uint(0); bit < 8; bit++ {
						changed := append([]byte(nil), signed...)
						changed[len(body)+i] ^= 1 << bit
						check(changed, "publisher", false, fmt.Sprintf("modified plugin tag byte %d bit %d", i, bit))
					}
				}
				check(signed, "other-publisher", false, "signature under a different trusted key")
				check(signed, "unknown-publisher", false, "unknown signer")
				check(body, "publisher", false, "unsigned plugin")
				check(append(append([]byte(nil), signed...), 0), "publisher", false, "appended plugin byte")
				for removed := 1; removed <= sha256.Size; removed++ {
					check(signed[:len(signed)-removed], "publisher", false, fmt.Sprintf("truncated signature by %d bytes", removed))
				}
				for short := 0; short < sha256.Size; short++ {
					check(make([]byte, short), "publisher", false, fmt.Sprintf("short plugin of %d bytes", short))
				}
				check(signed, "publisher", true, "original plugin after rejected mutations")
			})
		}
	}
}
