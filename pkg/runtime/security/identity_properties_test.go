package security

import (
	"context"
	"testing"
	"time"
)

func TestIdentityProviderOwnsInputAndVerifierSnapshots(t *testing.T) {
	provider := NewIdentityProvider()
	publicKey := []byte("original-public-key")
	identity, err := provider.Generate(IdentityAPIClient, "snapshot", publicKey, time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	publicKey[0] = 'X'
	identity.PublicKey[1] = 'Y'
	identity.Tags["role"] = "admin"
	provider.RegisterVerifier(IdentityAPIClient, func(snapshot *Identity, _ []byte) bool {
		snapshot.Name = "caller mutation"
		snapshot.Status = IdentitySuspended
		snapshot.PublicKey[0] = 'Z'
		snapshot.Tags["role"] = "admin"
		return true
	})
	if !provider.Verify(identity.ID, nil) {
		t.Fatal("valid proof denied")
	}
	current := provider.Get(identity.ID)
	if current.Name != "snapshot" || current.Status != IdentityActive || string(current.PublicKey) != "original-public-key" || len(current.Tags) != 0 {
		t.Fatalf("caller or verifier changed provider-owned identity: %#v", current)
	}
}

func TestIdentityVerifierCannotOutliveRevocation(t *testing.T) {
	provider := NewIdentityProvider()
	identity, err := provider.Generate(IdentityAPIClient, "overlap", []byte("public-key"), time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	verified := make(chan bool, 1)
	provider.RegisterVerifier(IdentityAPIClient, func(snapshot *Identity, _ []byte) bool {
		close(entered)
		<-release
		snapshot.Status = IdentityActive
		return true
	})
	go func() { verified <- provider.Verify(identity.ID, nil) }()
	<-entered
	if err := provider.Revoke(identity.ID); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if <-verified {
		t.Fatal("proof callback accepted identity after revocation completed")
	}
	if provider.Get(identity.ID).Status != IdentityRevoked {
		t.Fatal("verifier undid revocation")
	}
}

func TestIdentityContextOwnsSnapshots(t *testing.T) {
	identity := &Identity{ID: "principal", Status: IdentityActive, PublicKey: []byte("public-key"), Tags: map[string]string{"scope": "read"}}
	ctx := WithIdentity(context.Background(), identity)
	identity.ID = "forged"
	identity.PublicKey[0] = 'X'
	identity.Tags["scope"] = "admin"
	first, ok := IdentityFromContext(ctx)
	if !ok || first.ID != "principal" || string(first.PublicKey) != "public-key" || first.Tags["scope"] != "read" {
		t.Fatal("context aliases caller-owned identity")
	}
	first.ID = "forged-again"
	first.PublicKey[0] = 'Y'
	first.Tags["scope"] = "admin"
	second, ok := IdentityFromContext(ctx)
	if !ok || second.ID != "principal" || string(second.PublicKey) != "public-key" || second.Tags["scope"] != "read" {
		t.Fatal("returned identity aliases context-owned state")
	}
	if value, ok := IdentityFromContext(WithIdentity(ctx, nil)); ok || value != nil {
		t.Fatal("nil identity did not mask earlier identity")
	}
}

func TestTokenIssueSnapshotsPreserveSignedClaims(t *testing.T) {
	for _, claims := range []map[string]string{nil, {}, {"scope": "read"}} {
		manager := NewTokenManager()
		token, err := manager.Issue("principal", TokenAccess, claims, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		raw := encodeAuthorizationToken(t, token)
		if claims != nil {
			claims["scope"] = "admin"
		}
		verified, err := manager.Verify(raw)
		if err != nil {
			t.Fatalf("issued snapshot invalidated its own signature: %v", err)
		}
		if (token.Claims == nil) != (verified.Claims == nil) {
			t.Fatal("snapshot changed nil claim encoding")
		}
		if verified.Claims["scope"] == "admin" {
			t.Fatal("caller mutation changed signed claims")
		}
		manager.mu.RLock()
		stored := manager.tokens["principal"].Clone()
		manager.mu.RUnlock()
		if _, err := manager.Verify(encodeAuthorizationToken(t, stored)); err != nil {
			t.Fatalf("input mutation changed manager-owned token: %v", err)
		}
		if token.Claims != nil {
			token.Claims["scope"] = "caller mutation"
		}
		if _, err := manager.Verify(raw); err != nil {
			t.Fatalf("returned mutation changed later verification: %v", err)
		}
	}
}
