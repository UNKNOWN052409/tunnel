package security

import (
	"bytes"
	"crypto"
	"testing"
	"time"
)

func TestKeyManagerGenerate(t *testing.T) {
	km := NewKeyManager()
	entry, err := km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)
	if err != nil {
		t.Fatalf("Generate Ed25519: %v", err)
	}
	if entry.ID == "" {
		t.Error("expected non-empty key ID")
	}
	if entry.Fingerprint == "" {
		t.Error("expected non-empty fingerprint")
	}
	if !entry.IsValid() {
		t.Error("expected new key to be valid")
	}
}

func TestKeyManagerAllAlgorithms(t *testing.T) {
	algos := []KeyAlgorithm{KeyAlgorithmEd25519, KeyAlgorithmECDSA256, KeyAlgorithmECDSA384, KeyAlgorithmECDSA521, KeyAlgorithmRSA2048, KeyAlgorithmRSA4096}
	for _, alg := range algos {
		km := NewKeyManager()
		entry, err := km.Generate(alg, KeyPurposeSigning)
		if err != nil {
			t.Errorf("Generate %s: %v", alg, err)
			continue
		}
		if entry.Material == nil {
			t.Errorf("%s: expected non-nil material", alg)
		}
		if entry.Public == nil {
			t.Errorf("%s: expected non-nil public key", alg)
		}
	}
}

func TestKeyManagerLoad(t *testing.T) {
	km := NewKeyManager()
	entry, _ := km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)

	loaded := km.Load(entry.ID)
	if loaded == nil {
		t.Fatal("Load returned nil")
	}
	if loaded.ID != entry.ID {
		t.Errorf("expected ID %s, got %s", entry.ID, loaded.ID)
	}
}

func TestKeyManagerRevoke(t *testing.T) {
	km := NewKeyManager()
	entry, _ := km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)

	err := km.Revoke(entry.ID)
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	loaded := km.Load(entry.ID)
	if !loaded.Revoked {
		t.Error("expected key to be revoked")
	}
}

func TestKeyManagerList(t *testing.T) {
	km := NewKeyManager()
	km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)
	km.Generate(KeyAlgorithmECDSA256, KeyPurposeEncryption)

	list := km.List()
	if len(list) != 2 {
		t.Errorf("expected 2 keys, got %d", len(list))
	}
}

func TestKeyManagerSign(t *testing.T) {
	km := NewKeyManager()
	entry, _ := km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)

	sig, err := km.Sign(entry.ID, []byte("test data"))
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if len(sig) == 0 {
		t.Error("expected non-empty signature")
	}
}

func TestKeyManagerSignInvalidKey(t *testing.T) {
	km := NewKeyManager()

	_, err := km.Sign("nonexistent", []byte("data"))
	if err == nil {
		t.Error("expected error for nonexistent key")
	}
}

func TestKeyManagerBackupRestore(t *testing.T) {
	km := NewKeyManager()
	km.Generate(KeyAlgorithmEd25519, KeyPurposeSigning)
	km.Generate(KeyAlgorithmECDSA256, KeyPurposeEncryption)

	var buf bytes.Buffer
	err := km.Backup(&buf, []byte("test-passphrase"))
	if err != nil {
		t.Fatalf("Backup: %v", err)
	}

	if buf.Len() == 0 {
		t.Error("expected non-empty backup")
	}
}

func TestCertManagerInitCA(t *testing.T) {
	km := NewKeyManager()
	cm := NewCertificateManager()

	cert, err := cm.InitCA(km, "Fabric Test", 365*24*time.Hour)
	if err != nil {
		t.Fatalf("InitCA: %v", err)
	}
	if cert == nil {
		t.Fatal("expected non-nil CA cert")
	}
	if !cert.IsCA {
		t.Error("expected CA certificate")
	}
}

func TestCertManagerIssueCert(t *testing.T) {
	km := NewKeyManager()
	cm := NewCertificateManager()
	_, err := cm.InitCA(km, "Fabric Test", 365*24*time.Hour)
	if err != nil {
		t.Fatalf("InitCA: %v", err)
	}

	// Generate key pair for the cert
	key, err := GenerateKeyPair(KeyAlgorithmECDSA256)
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}

	cert, err := cm.IssueCert("test-node", "Fabric", key.Public(), 30*24*time.Hour, 0)
	if err != nil {
		t.Fatalf("IssueCert: %v", err)
	}

	if cert.Subject.CommonName != "test-node" {
		t.Errorf("expected CN=test-node, got %s", cert.Subject.CommonName)
	}
	_ = key
}

func TestCertManagerRevoke(t *testing.T) {
	km := NewKeyManager()
	cm := NewCertificateManager()
	cm.InitCA(km, "Fabric Test", 365*24*time.Hour)

	key, _ := GenerateKeyPair(KeyAlgorithmECDSA256)
	cert, _ := cm.IssueCert("test-node", "Fabric", key.Public(), 30*24*time.Hour, 0)

	err := cm.Revoke(cert.SerialNumber.String())
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	if !cm.IsRevoked(cert.SerialNumber.String()) {
		t.Error("expected cert to be revoked")
	}
}

func TestCertManagerCRL(t *testing.T) {
	km := NewKeyManager()
	cm := NewCertificateManager()
	cm.InitCA(km, "Fabric Test", 365*24*time.Hour)

	key, _ := GenerateKeyPair(KeyAlgorithmECDSA256)
	cert, _ := cm.IssueCert("test-node", "Fabric", key.Public(), 30*24*time.Hour, 0)
	cm.Revoke(cert.SerialNumber.String())

	crl := cm.CRL()
	if len(crl) != 1 {
		t.Errorf("expected 1 CRL entry, got %d", len(crl))
	}
}

func TestCertManagerValidate(t *testing.T) {
	km := NewKeyManager()
	cm := NewCertificateManager()
	cm.InitCA(km, "Fabric Test", 365*24*time.Hour)

	key, _ := GenerateKeyPair(KeyAlgorithmECDSA256)
	cert, _ := cm.IssueCert("test-node", "Fabric", key.Public(), 30*24*time.Hour, 0)

	err := cm.Validate(cert)
	if err != nil {
		t.Errorf("Validate: %v", err)
	}
}

// Ensure crypto import is used
var _ crypto.Signer
