package security

import (
	"context"
	"testing"
	"time"
)

func testZTComponents(t *testing.T) (*ZTEngine, *IdentityProvider, *TokenManager, *APIKeyManager, *AccessController, *AuditLog) {
	identities := NewIdentityProvider()
	tokens := NewTokenManager()
	apiKeys := NewAPIKeyManager()
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	access := NewAccessController(rbac, abac)
	audit := NewAuditLog(1000)

	zt := NewZTEngine(DefaultZTEngineConfig(), identities, tokens, apiKeys, access, audit)
	return zt, identities, tokens, apiKeys, access, audit
}

func TestZTEngineDisabled(t *testing.T) {
	cfg := DefaultZTEngineConfig()
	cfg.Enabled = false

	identities := NewIdentityProvider()
	tokens := NewTokenManager()
	apiKeys := NewAPIKeyManager()
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	access := NewAccessController(rbac, abac)
	audit := NewAuditLog(100)

	zt := NewZTEngine(cfg, identities, tokens, apiKeys, access, audit)
	result, err := zt.VerifyRequest("anything", ActionRead, Resource("anything"), nil)
	if err != nil {
		t.Fatalf("VerifyRequest: %v", err)
	}
	if result.Decision != "deny" || result.Reason == "" {
		t.Errorf("disabled verification must explicitly deny, got %#v", result)
	}
}

func TestZTEngineDenyNoAuth(t *testing.T) {
	zt, _, _, _, _, _ := testZTComponents(t)
	zt.config.RequireAuth = true

	result, err := zt.VerifyRequest("invalid-token", ActionRead, Resource("anything"), nil)
	if err != nil {
		t.Fatalf("VerifyRequest: %v", err)
	}
	if result.Decision != "deny" {
		t.Errorf("expected deny for invalid token, got %s", result.Decision)
	}
}

func TestZTEngineAPIKey(t *testing.T) {
	zt, _, _, apiKeys, _, _ := testZTComponents(t)
	raw, _, _ := apiKeys.Generate("test-key", []Permission{
		{Action: ActionRead, Resource: Resource("logs")},
	}, nil, time.Hour)

	result, err := zt.VerifyRequest(raw, ActionRead, Resource("logs"), nil)
	if err != nil {
		t.Fatalf("VerifyRequest: %v", err)
	}
	if result.Decision != "allow" {
		t.Errorf("expected allow, got %s: %s", result.Decision, result.Reason)
	}
}

func TestZTEngineAPIKeyDenied(t *testing.T) {
	zt, _, _, apiKeys, _, _ := testZTComponents(t)
	raw, _, _ := apiKeys.Generate("test-key", []Permission{
		{Action: ActionRead, Resource: Resource("logs")},
	}, nil, time.Hour)

	result, err := zt.VerifyRequest(raw, ActionDelete, Resource("logs"), nil)
	if err != nil {
		t.Fatalf("VerifyRequest: %v", err)
	}
	if result.Decision != "deny" {
		t.Errorf("expected deny, got %s", result.Decision)
	}
}

func TestZTEngineCheckAccess(t *testing.T) {
	zt, identities, _, _, access, _ := testZTComponents(t)

	ident, _ := identities.Generate(IdentityNode, "test-node", []byte("key"), time.Hour, "")
	access.RBAC().AssignRole(ident.ID, "observer")

	_ = zt
	_ = ident

	// Direct RBAC check (bypassing ZT for non-token path)
	err := access.CheckAccess(ident.ID, ActionRead, Resource("system"), nil)
	if err != nil {
		t.Errorf("expected allow, got: %v", err)
	}
}

func TestZTContextKeys(t *testing.T) {
	ctx := context.Background()

	identity := &Identity{ID: "test-id", Name: "test"}
	ctx = WithIdentity(ctx, identity)
	extracted, ok := IdentityFromContext(ctx)
	if !ok {
		t.Fatal("expected identity in context")
	}
	if extracted.ID != "test-id" {
		t.Errorf("expected test-id, got %s", extracted.ID)
	}

	ctx2 := WithCaller(context.Background(), "caller-1")
	caller, ok := CallerFromContext(ctx2)
	if !ok {
		t.Fatal("expected caller in context")
	}
	if caller != "caller-1" {
		t.Errorf("expected caller-1, got %s", caller)
	}
}

func TestZTVerifyContextRequest(t *testing.T) {
	zt, identities, _, _, access, _ := testZTComponents(t)

	ident, _ := identities.Generate(IdentityNode, "test-node", []byte("key"), time.Hour, "")
	access.RBAC().AssignRole(ident.ID, "admin")

	ctx := WithIdentity(context.Background(), ident)
	err := zt.VerifyContextRequest(ctx, ActionRead, Resource("*"), nil)
	if err != nil {
		t.Errorf("expected allow, got: %v", err)
	}
}

// testMetricsSpy implements security.MetricsCollector for testing.
type testMetricsSpy struct {
	authInc        int
	authDeniedInc  int
	authzDeniedInc int
}

func (s *testMetricsSpy) SecurityAuthInc()        { s.authInc++ }
func (s *testMetricsSpy) SecurityAuthDeniedInc()  { s.authDeniedInc++ }
func (s *testMetricsSpy) SecurityAuthzDeniedInc() { s.authzDeniedInc++ }

func TestZTEngineMetricsAuthDenied(t *testing.T) {
	spy := &testMetricsSpy{}
	cfg := DefaultZTEngineConfig()
	cfg.Enabled = true
	cfg.RequireAuth = true

	identities := NewIdentityProvider()
	tokens := NewTokenManager()
	apiKeys := NewAPIKeyManager()
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	access := NewAccessController(rbac, abac)
	audit := NewAuditLog(1000)
	zt := NewZTEngine(cfg, identities, tokens, apiKeys, access, audit)
	zt.SetMetricsCollector(spy)

	_, _ = zt.VerifyRequest("invalid-token", ActionRead, "res", nil)

	if spy.authInc != 1 {
		t.Errorf("authInc = %d, want 1", spy.authInc)
	}
	if spy.authDeniedInc != 1 {
		t.Errorf("authDeniedInc = %d, want 1", spy.authDeniedInc)
	}
	if spy.authzDeniedInc != 0 {
		t.Errorf("authzDeniedInc = %d, want 0", spy.authzDeniedInc)
	}
}

func TestZTEngineMetricsAuthzDenied(t *testing.T) {
	spy := &testMetricsSpy{}
	cfg := DefaultZTEngineConfig()
	cfg.Enabled = true
	cfg.RequireAuth = true

	identities := NewIdentityProvider()
	tokens := NewTokenManager()
	apiKeys := NewAPIKeyManager()
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	access := NewAccessController(rbac, abac)
	audit := NewAuditLog(1000)
	zt := NewZTEngine(cfg, identities, tokens, apiKeys, access, audit)
	zt.SetMetricsCollector(spy)

	// Use an API key with read permission on "logs" but request "secret-resource"
	raw, _, _ := apiKeys.Generate("test-key", []Permission{
		{Action: ActionRead, Resource: Resource("logs")},
	}, nil, time.Hour)

	_, _ = zt.VerifyRequest(raw, ActionRead, "secret-resource", nil)

	if spy.authInc != 1 {
		t.Errorf("authInc = %d, want 1", spy.authInc)
	}
	if spy.authDeniedInc != 0 {
		t.Errorf("authDeniedInc = %d, want 0", spy.authDeniedInc)
	}
	if spy.authzDeniedInc != 1 {
		t.Errorf("authzDeniedInc = %d, want 1", spy.authzDeniedInc)
	}
}

func TestZTEngineMetricsAllowed(t *testing.T) {
	spy := &testMetricsSpy{}
	cfg := DefaultZTEngineConfig()
	cfg.Enabled = true
	cfg.RequireAuth = true

	identities := NewIdentityProvider()
	tokens := NewTokenManager()
	apiKeys := NewAPIKeyManager()
	rbac := NewRBACEngine()
	abac := NewABACEngine()
	access := NewAccessController(rbac, abac)
	audit := NewAuditLog(1000)
	zt := NewZTEngine(cfg, identities, tokens, apiKeys, access, audit)
	zt.SetMetricsCollector(spy)

	// Use an API key with matching permission
	raw, _, _ := apiKeys.Generate("test-key", []Permission{
		{Action: ActionRead, Resource: Resource("any-resource")},
	}, nil, time.Hour)

	_, _ = zt.VerifyRequest(raw, ActionRead, "any-resource", nil)

	if spy.authInc != 1 {
		t.Errorf("authInc = %d, want 1", spy.authInc)
	}
	if spy.authDeniedInc != 0 {
		t.Errorf("authDeniedInc = %d, want 0", spy.authDeniedInc)
	}
	if spy.authzDeniedInc != 0 {
		t.Errorf("authzDeniedInc = %d, want 0", spy.authzDeniedInc)
	}
}

func TestZTEngineMetricsNilCollector(t *testing.T) {
	// Nil metrics collector must not cause panic
	zt, _, _, _, _, _ := testZTComponents(t)
	_, err := zt.VerifyRequest("invalid", ActionRead, "res", nil)
	if err != nil {
		t.Logf("expected error for invalid token: %v", err)
	}
}
