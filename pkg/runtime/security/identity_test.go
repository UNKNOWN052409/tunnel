package security

import (
	"testing"
	"time"
)

func TestIdentityGenerate(t *testing.T) {
	p := NewIdentityProvider()
	ident, err := p.Generate(IdentityNode, "test-node", []byte("key-material"), time.Hour, "")
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if ident.Type != IdentityNode {
		t.Errorf("expected IdentityNode, got %v", ident.Type)
	}
	if ident.Status != IdentityActive {
		t.Errorf("expected active, got %v", ident.Status)
	}
	if ident.Version != 1 {
		t.Errorf("expected version 1, got %d", ident.Version)
	}
	if p.Count() != 1 {
		t.Errorf("expected 1 identity, got %d", p.Count())
	}
}

func TestIdentityRevoke(t *testing.T) {
	p := NewIdentityProvider()
	ident, _ := p.Generate(IdentityNode, "test", []byte("key"), time.Hour, "")

	err := p.Revoke(ident.ID)
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}

	got := p.Get(ident.ID)
	if got.Status != IdentityRevoked {
		t.Errorf("expected revoked, got %v", got.Status)
	}
}

func TestIdentitySuspendUnsuspend(t *testing.T) {
	p := NewIdentityProvider()
	ident, _ := p.Generate(IdentityNode, "test", []byte("key"), time.Hour, "")

	_ = p.Suspend(ident.ID)
	got := p.Get(ident.ID)
	if got.Status != IdentitySuspended {
		t.Errorf("expected suspended, got %v", got.Status)
	}

	_ = p.Unsuspend(ident.ID)
	got = p.Get(ident.ID)
	if got.Status != IdentityActive {
		t.Errorf("expected active after unsuspend, got %v", got.Status)
	}
}

func TestIdentityExpiry(t *testing.T) {
	p := NewIdentityProvider()
	// Create with a short TTL that expires before we check
	ident, _ := p.Generate(IdentityNode, "test", []byte("key"), 1*time.Nanosecond, "")
	time.Sleep(time.Microsecond)

	valid := ident.IsValid()
	if valid {
		t.Error("expected expired identity to be invalid")
	}
}

func TestIdentityList(t *testing.T) {
	p := NewIdentityProvider()
	p.Generate(IdentityNode, "node1", []byte("k1"), time.Hour, "")
	p.Generate(IdentityPlugin, "plugin1", []byte("k2"), time.Hour, "")
	p.Generate(IdentityNode, "node2", []byte("k3"), time.Hour, "")

	nodes := p.List(IdentityNode)
	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(nodes))
	}

	all := p.List(IdentityRuntime) // runtime = no filter
	if len(all) != 3 {
		t.Errorf("expected 3 total, got %d", len(all))
	}
}

func TestIdentityNeedsRotation(t *testing.T) {
	p := NewIdentityProvider()
	ident, _ := p.Generate(IdentityNode, "test", []byte("key"), time.Nanosecond, "")
	time.Sleep(time.Microsecond)

	rotating := p.NeedsRotation()
	if len(rotating) == 0 {
		t.Error("expected identity to need rotation")
	}
	_ = ident
}

func TestIdentityRotate(t *testing.T) {
	p := NewIdentityProvider()
	ident, _ := p.Generate(IdentityNode, "test", []byte("key1"), time.Hour, "")

	rotated, err := p.Rotate(ident.ID, []byte("key2"), 2*time.Hour)
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}
	if rotated.Version != 2 {
		t.Errorf("expected version 2, got %d", rotated.Version)
	}
	if rotated.Fingerprint == ident.Fingerprint {
		t.Error("expected fingerprint to change after rotation")
	}
}

func TestIdentityVerify(t *testing.T) {
	p := NewIdentityProvider()
	ident, _ := p.Generate(IdentityNode, "test", []byte("key"), time.Hour, "")

	if !p.Verify(ident.ID, nil) {
		t.Error("expected Verify to return true for active identity")
	}

	p.Revoke(ident.ID)
	if p.Verify(ident.ID, nil) {
		t.Error("expected Verify to return false for revoked identity")
	}
}
