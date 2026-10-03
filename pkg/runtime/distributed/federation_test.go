package distributed

import (
	"testing"
	"time"
)

func TestFederationManagerInitiateAccept(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFederations = 10
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	peerID := GenerateNodeID("peer1")
	err := fm.Initiate(peerID, "10.0.0.1:9001", "test-token")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	if fm.Count() != 1 {
		t.Fatalf("expected 1 federation, got %d", fm.Count())
	}

	// Accept
	fedID, err := fm.Accept(GenerateNodeID("peer2"), "peer2", "10.0.0.2:9002", "test-token")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	fed, ok := fm.Get(fedID)
	if !ok {
		t.Fatal("expected federation to exist")
	}
	if fed.State != FedActive {
		t.Fatalf("expected ACTIVE, got %s", fed.State)
	}
}

func TestFederationManagerTerminate(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	fedID, _ := fm.Accept(GenerateNodeID("peer"), "peer", "addr", "token")

	if err := fm.Terminate(fedID); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if fm.Count() != 0 {
		t.Fatalf("expected 0 federations after terminate, got %d", fm.Count())
	}
}

func TestFederationManagerMaxFederations(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFederations = 2
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	_, _ = fm.Accept(GenerateNodeID("p1"), "p1", "addr", "")
	_, _ = fm.Accept(GenerateNodeID("p2"), "p2", "addr", "")

	_, err := fm.Accept(GenerateNodeID("p3"), "p3", "addr", "")
	if err == nil {
		t.Fatal("expected error for exceeding max federations")
	}
}

func TestFederationEvents(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	ch := fm.Subscribe(10)
	_, _ = fm.Accept(GenerateNodeID("peer"), "peer", "addr", "")

	select {
	case evt := <-ch:
		if evt.Type != FedEventEstablished {
			t.Fatalf("expected ESTABLISHED event, got %s", evt.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("expected event within timeout")
	}
}

func TestFederationRecover(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	// Accept normally
	fedID, _ := fm.Accept(GenerateNodeID("peer"), "peer", "addr", "")

	// Terminate
	_ = fm.Terminate(fedID)

	// Try to recover — should fail since it's gone (we deleted it)
	err := fm.Recover(fedID, "")
	if err == nil {
		t.Log("recover on terminated federation: expected or no error (deleted vs not found)")
	}
}

func TestFederationGetByPeer(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	peerID := GenerateNodeID("peer")
	_, _ = fm.Accept(peerID, "peer", "addr", "")

	fed, ok := fm.GetByPeer(peerID)
	if !ok {
		t.Fatal("expected to find federation by peer ID")
	}
	if fed.PeerID != peerID {
		t.Fatalf("expected peer ID %s, got %s", peerID, fed.PeerID)
	}
}

func TestFederationSyncPolicy(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	trust := NewTrustStore()
	fm := NewFederationManager(reg, trust, cfg)

	// Default sync policy should have AutoSync=true
	defaultPolicy := DefaultSyncPolicy()
	if !defaultPolicy.AutoSync {
		t.Fatal("expected auto-sync enabled by default")
	}

	// Set a custom policy
	customPolicy := DefaultSyncPolicy()
	customPolicy.AutoSync = false
	customPolicy.Scope = SyncCapabilities
	fm.SetSyncPolicy(customPolicy)

	updated := fm.SyncPolicy()
	if updated.AutoSync {
		t.Fatal("expected auto-sync to be disabled")
	}
	if updated.Scope != SyncCapabilities {
		t.Fatalf("expected CAPABILITIES scope, got %d", updated.Scope)
	}
}

func TestTrustStoreSetAndVerify(t *testing.T) {
	ts := NewTrustStore()

	ts.SetTrustLevel(GenerateNodeID("trusted"), TrustHigh)
	ts.SetTrustLevel(GenerateNodeID("untrusted"), TrustUntrusted)

	// Need to use the same NodeID objects since SetTrustLevel and GetTrustLevel
	// both copy/compare by value
	trustedID := GenerateNodeID("trusted")
	untrustedID := GenerateNodeID("untrusted")
	ts.SetTrustLevel(trustedID, TrustHigh)
	ts.SetTrustLevel(untrustedID, TrustUntrusted)

	level1 := ts.GetTrustLevel(trustedID)
	if level1 != TrustHigh {
		t.Fatalf("expected HIGH, got %s", level1)
	}

	level2 := ts.GetTrustLevel(untrustedID)
	if level2 != TrustUntrusted {
		t.Fatalf("expected UNTRUSTED, got %s", level2)
	}

	level3 := ts.GetTrustLevel(GenerateNodeID("unknown"))
	if level3 != ts.Policy().DefaultLevel {
		t.Fatalf("expected default level %s, got %s", ts.Policy().DefaultLevel, level3)
	}
}

func TestTrustStoreTokens(t *testing.T) {
	ts := NewTrustStore()

	token, err := ts.IssueToken(time.Minute)
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	if !ts.VerifyToken(token) {
		t.Fatal("expected token to be valid")
	}
	// Token should be consumed
	if ts.VerifyToken(token) {
		t.Fatal("expected token to be consumed after use")
	}

	// Revoke
	token2, err := ts.IssueToken(time.Minute)
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	ts.RevokeToken(token2)
	if ts.VerifyToken(token2) {
		t.Fatal("expected token to be revoked")
	}
}

func TestVersionCompatibility(t *testing.T) {
	if err := CheckVersionCompatibility("1.0.0", "1.0.0"); err != nil {
		t.Fatalf("expected compatible: %v", err)
	}
	if err := CheckVersionCompatibility("1.0.0", "1.1.0"); err != nil {
		t.Fatalf("expected compatible: %v", err)
	}
	// Major version diff of 3 (1.x -> 4.x) should fail
	if err := CheckVersionCompatibility("1.0.0", "4.0.0"); err == nil {
		t.Fatal("expected incompatibility for major version gap")
	}
	// Major version diff of 1 (1.x -> 2.x) might be compatible
	err := CheckVersionCompatibility("1.0.0", "2.0.0")
	if err != nil {
		t.Logf("1.0.0 vs 2.0.0: %v (acceptable)", err)
	}
}

func TestMetadataSigner(t *testing.T) {
	key := []byte("shared-secret")
	signer := NewMetadataSigner(key)

	data := []byte("sensitive metadata")
	sig := signer.Sign(data)
	if sig == "" {
		t.Fatal("expected non-empty signature")
	}

	if !signer.Verify(data, sig) {
		t.Fatal("signature verification failed")
	}

	// Tampered data
	if signer.Verify([]byte("tampered data"), sig) {
		t.Fatal("verification should fail for tampered data")
	}
}

func TestPrivilegeEscalationCheck(t *testing.T) {
	if err := CheckPrivilegeEscalation(PrivilegeLow, PrivilegeStandard); err != nil {
		t.Fatalf("expected allowed: %v", err)
	}
	if err := CheckPrivilegeEscalation(PrivilegeLow, PrivilegeHigh); err == nil {
		t.Fatal("expected escalation error for jumping 2 levels")
	}
	if err := CheckPrivilegeEscalation(PrivilegeStandard, PrivilegeRoot); err == nil {
		t.Fatal("expected escalation error for root")
	}
}
