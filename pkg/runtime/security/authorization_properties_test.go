package security

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type authorizationFixture struct {
	zt         *ZTEngine
	identities *IdentityProvider
	tokens     *TokenManager
	keys       *APIKeyManager
	access     *AccessController
	audit      *AuditLog
	identityID IdentityID
	key        *APIKey
	raw        string
}

func encodeAuthorizationToken(t testing.TB, token *Token) string {
	t.Helper()
	data, err := json.Marshal(token)
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(data)
}

func newAuthorizationFixture(t testing.TB, apiKey bool, permissions []Permission) *authorizationFixture {
	t.Helper()
	f := &authorizationFixture{
		identities: NewIdentityProvider(),
		tokens:     NewTokenManager(),
		keys:       NewAPIKeyManager(),
		access:     NewAccessController(NewRBACEngine(), NewABACEngine()),
		audit:      NewAuditLog(1000),
	}
	cfg := DefaultZTEngineConfig()
	cfg.CacheTTL = time.Hour
	cfg.CacheMaxEntries = 1
	f.zt = NewZTEngine(cfg, f.identities, f.tokens, f.keys, f.access, f.audit)
	if apiKey {
		var err error
		f.raw, f.key, err = f.keys.Generate("restricted", permissions, []string{"admin"}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		f.identityID = IdentityID(f.key.ID)
		return f
	}
	identity, err := f.identities.Generate(IdentityAPIClient, "restricted", []byte("public-key"), time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	f.identityID = identity.ID
	f.setPermissions(t, permissions)
	if err := f.access.RBAC().AssignRole(identity.ID, "restricted"); err != nil {
		t.Fatal(err)
	}
	token, err := f.tokens.Issue(identity.ID, TokenAccess, map[string]string{"scope": "restricted"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	f.raw = encodeAuthorizationToken(t, token)
	return f
}

func (f *authorizationFixture) setPermissions(t testing.TB, permissions []Permission) {
	t.Helper()
	if f.key != nil {
		f.keys.mu.Lock()
		f.keys.keys[f.key.Hash].Permissions = cloneAPIKey(&APIKey{Permissions: permissions}).Permissions
		f.keys.mu.Unlock()
		return
	}
	if err := f.access.RBAC().RegisterRole(&Role{ID: "restricted", Permissions: permissions}); err != nil {
		t.Fatal(err)
	}
}

func requireAuthorization(t testing.TB, f *authorizationFixture, action Action, resource Resource, attrs map[string]string, decision string) *RequestVerification {
	t.Helper()
	result, err := f.zt.VerifyRequest(f.raw, action, resource, attrs)
	if err != nil || result == nil {
		t.Fatalf("verification returned result=%#v, error=%v", result, err)
	}
	if result.Decision != decision {
		t.Fatalf("decision=%s, want %s: %s", result.Decision, decision, result.Reason)
	}
	if decision == "allow" && (result.Identity == nil || result.Identity.ID != f.identityID || !result.Identity.IsValid()) {
		t.Fatalf("allow lacks the current verified identity: %#v", result.Identity)
	}
	return result
}

func restrictedAuthorizationPermission() []Permission {
	return []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "us-east"}}}}
}

func TestZTEngineRequestIsolationMatrix(t *testing.T) {
	for _, apiKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("api_key=%t", apiKey), func(t *testing.T) {
			f := newAuthorizationFixture(t, apiKey, restrictedAuthorizationPermission())
			cases := []struct {
				name     string
				action   Action
				resource Resource
				attrs    map[string]string
				decision string
			}{
				{"initial-allow", ActionRead, "logs", map[string]string{"region": "us-east"}, "allow"},
				{"changed-action", ActionDelete, "logs", map[string]string{"region": "us-east"}, "deny"},
				{"changed-resource", ActionRead, "secrets", map[string]string{"region": "us-east"}, "deny"},
				{"changed-attribute", ActionRead, "logs", map[string]string{"region": "eu-west"}, "deny"},
				{"missing-attribute", ActionRead, "logs", nil, "deny"},
				{"empty-attributes", ActionRead, "logs", map[string]string{}, "deny"},
				{"unrelated-attribute", ActionRead, "logs", map[string]string{"other": "us-east"}, "deny"},
				{"allow-after-denials", ActionRead, "logs", map[string]string{"region": "us-east"}, "allow"},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					requireAuthorization(t, f, tc.action, tc.resource, tc.attrs, tc.decision)
				})
			}
		})
	}
}

func TestZTEnginePermissionChangesAndEmptyGrants(t *testing.T) {
	for _, apiKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("api_key=%t", apiKey), func(t *testing.T) {
			f := newAuthorizationFixture(t, apiKey, []Permission{{Action: ActionRead, Resource: "logs"}})
			requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			f.setPermissions(t, nil)
			requireAuthorization(t, f, ActionRead, "logs", nil, "deny")
			f.setPermissions(t, []Permission{})
			requireAuthorization(t, f, ActionAdminister, "*", nil, "deny")
			f.setPermissions(t, restrictedAuthorizationPermission())
			requireAuthorization(t, f, ActionRead, "logs", nil, "deny")
			requireAuthorization(t, f, ActionRead, "logs", map[string]string{"region": "us-east"}, "allow")
			f.setPermissions(t, []Permission{{Action: ActionRead, Resource: "logs", Conditions: []Condition{{Attribute: "region", Operator: "eq", Value: "eu-west"}}}})
			requireAuthorization(t, f, ActionRead, "logs", map[string]string{"region": "us-east"}, "deny")
			requireAuthorization(t, f, ActionRead, "logs", map[string]string{"region": "eu-west"}, "allow")
		})
	}
}

func TestZTEngineCredentialStateTransitions(t *testing.T) {
	for _, state := range []string{"token-revoked", "token-expired", "identity-revoked", "identity-suspended", "identity-expired", "identity-missing", "role-revoked", "key-revoked", "key-expired"} {
		t.Run(state, func(t *testing.T) {
			f := newAuthorizationFixture(t, strings.HasPrefix(state, "key-"), []Permission{{Action: ActionRead, Resource: "logs"}})
			requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			switch state {
			case "token-revoked":
				f.tokens.Revoke(f.identityID)
			case "token-expired":
				token, err := f.tokens.Verify(f.raw)
				if err != nil {
					t.Fatal(err)
				}
				// Deterministic expiry at the exact boundary, using the same raw credential.
				f.tokens.clock = func() time.Time { return token.ExpiresAt }
			case "identity-revoked":
				if err := f.identities.Revoke(f.identityID); err != nil {
					t.Fatal(err)
				}
			case "identity-suspended":
				if err := f.identities.Suspend(f.identityID); err != nil {
					t.Fatal(err)
				}
			case "identity-expired":
				f.identities.mu.Lock()
				f.identities.identities[f.identityID].Expires = time.Unix(1, 0)
				f.identities.mu.Unlock()
			case "identity-missing":
				f.identities.mu.Lock()
				delete(f.identities.identities, f.identityID)
				f.identities.mu.Unlock()
			case "role-revoked":
				if err := f.access.RBAC().RevokeRole(f.identityID, "restricted"); err != nil {
					t.Fatal(err)
				}
			case "key-revoked":
				if err := f.keys.Revoke(f.key.ID); err != nil {
					t.Fatal(err)
				}
			case "key-expired":
				f.keys.mu.Lock()
				f.keys.keys[f.key.Hash].Expires = time.Unix(1, 0)
				f.keys.mu.Unlock()
			}
			for i := 0; i < 3; i++ {
				requireAuthorization(t, f, ActionRead, "logs", nil, "deny")
			}
		})
	}
}

func TestZTEngineSuspensionCanBeReevaluated(t *testing.T) {
	f := newAuthorizationFixture(t, false, []Permission{{Action: ActionRead, Resource: "logs"}})
	if err := f.identities.Suspend(f.identityID); err != nil {
		t.Fatal(err)
	}
	requireAuthorization(t, f, ActionRead, "logs", nil, "deny")
	if err := f.identities.Unsuspend(f.identityID); err != nil {
		t.Fatal(err)
	}
	requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
}

func TestZTEngineReturnedResultsAreIndependent(t *testing.T) {
	for _, apiKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("api_key=%t", apiKey), func(t *testing.T) {
			f := newAuthorizationFixture(t, apiKey, []Permission{{Action: ActionRead, Resource: "logs"}})
			first := requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			first.Identity.Status = IdentityRevoked
			first.Identity.Name = "caller mutation"
			first.Identity.Tags = map[string]string{"role": "admin"}
			first.Identity.PublicKey = []byte("caller mutation")
			first.Decision = "deny"
			if first.Token != nil {
				first.Token.Claims["scope"] = "admin"
			}
			second := requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			if second == first || second.Identity == first.Identity || second.Identity.Name == "caller mutation" {
				t.Fatal("verification exposed mutable shared result or identity")
			}
			if second.Token != nil && second.Token.Claims["scope"] != "restricted" {
				t.Fatal("caller mutation changed later token claims")
			}
			requireAuthorization(t, f, ActionDelete, "logs", nil, "deny").Decision = "allow"
			requireAuthorization(t, f, ActionDelete, "logs", nil, "deny")
		})
	}
}

func TestZTEngineContextRevalidatesLiveState(t *testing.T) {
	for _, change := range []string{"identity-revoked", "identity-suspended", "token-revoked", "role-revoked"} {
		t.Run(change, func(t *testing.T) {
			f := newAuthorizationFixture(t, false, []Permission{{Action: ActionRead, Resource: "logs"}})
			result := requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			ctx := WithIdentity(context.Background(), result.Identity)
			if err := f.zt.VerifyContextRequest(ctx, ActionRead, "logs", nil); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "identity-revoked":
				if err := f.identities.Revoke(f.identityID); err != nil {
					t.Fatal(err)
				}
			case "identity-suspended":
				if err := f.identities.Suspend(f.identityID); err != nil {
					t.Fatal(err)
				}
			case "token-revoked":
				f.tokens.Revoke(f.identityID)
			case "role-revoked":
				if err := f.access.RBAC().RevokeRole(f.identityID, "restricted"); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.zt.VerifyContextRequest(ctx, ActionRead, "logs", nil); err == nil {
				t.Fatal("stale context bypassed current identity or authorization state")
			}
		})
	}
	f := newAuthorizationFixture(t, false, []Permission{{Action: ActionRead, Resource: "logs"}})
	ctx := context.WithValue(WithIdentity(context.Background(), f.identities.Get(f.identityID)), ContextKeyToken, f.raw)
	if result, err := f.zt.VerifyRequestWithContext(ctx, ActionRead, "logs", nil); err != nil || result.Decision != "allow" {
		t.Fatalf("valid context credential denied: result=%#v, error=%v", result, err)
	}
	f.tokens.Revoke(f.identityID)
	if err := f.zt.VerifyContextRequest(ctx, ActionRead, "logs", nil); err == nil {
		t.Fatal("context credential bypassed revocation")
	}
	if result, err := f.zt.VerifyRequestWithContext(ctx, ActionRead, "logs", nil); err != nil || result.Decision != "deny" {
		t.Fatalf("context credential bypassed revocation: result=%#v, error=%v", result, err)
	}
}

func TestZTEngineConcurrentVerificationAndRevocation(t *testing.T) {
	for _, change := range []string{"token", "key", "identity", "role"} {
		t.Run(change, func(t *testing.T) {
			f := newAuthorizationFixture(t, change == "key", []Permission{{Action: ActionRead, Resource: "logs"}})
			requireAuthorization(t, f, ActionRead, "logs", nil, "allow")
			started := make(chan struct{}, 8)
			revoked := make(chan struct{})
			errors := make(chan error, 8)
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					started <- struct{}{}
					for j := 0; j < 32; j++ {
						result, err := f.zt.VerifyRequest(f.raw, ActionRead, "logs", nil)
						if err != nil || result == nil || (result.Decision != "allow" && result.Decision != "deny") {
							errors <- fmt.Errorf("invalid concurrent verification result: error=%v", err)
							return
						}
						if result.Identity != nil {
							result.Identity.Status = IdentityActive
							result.Identity.Tags = map[string]string{"caller": "mutation"}
						}
					}
					<-revoked
					// Every call in this phase begins after revocation has returned.
					for j := 0; j < 16; j++ {
						result, err := f.zt.VerifyRequest(f.raw, ActionRead, "logs", nil)
						if err != nil || result == nil || result.Decision != "deny" {
							errors <- fmt.Errorf("authorization allowed after completed %s revocation", change)
							return
						}
					}
				}()
			}
			for i := 0; i < 8; i++ {
				<-started
			}
			var err error
			switch change {
			case "token":
				f.tokens.Revoke(f.identityID)
			case "key":
				err = f.keys.Revoke(f.key.ID)
			case "identity":
				err = f.identities.Revoke(f.identityID)
			case "role":
				err = f.access.RBAC().RevokeRole(f.identityID, "restricted")
			}
			close(revoked)
			wg.Wait()
			close(errors)
			if err != nil {
				t.Fatal(err)
			}
			for err := range errors {
				t.Error(err)
			}
		})
	}
}

func TestZTEngineDisabledAndUnauthenticatedFailClosed(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, requireAuth := range []bool{false, true} {
			for _, requireIdentity := range []bool{false, true} {
				t.Run(fmt.Sprintf("enabled=%t/auth=%t/identity=%t", enabled, requireAuth, requireIdentity), func(t *testing.T) {
					cfg := DefaultZTEngineConfig()
					cfg.Enabled, cfg.RequireAuth, cfg.RequireIdentity = enabled, requireAuth, requireIdentity
					zt := NewZTEngine(cfg, NewIdentityProvider(), NewTokenManager(), NewAPIKeyManager(), NewAccessController(NewRBACEngine(), NewABACEngine()), nil)
					result, err := zt.VerifyRequest("invalid", ActionRead, "logs", nil)
					if err != nil || result == nil || result.Decision != "deny" || result.Reason == "" {
						t.Fatalf("unverified allow or misleading disabled result: %#v, %v", result, err)
					}
					result, err = zt.VerifyRequestWithContext(context.Background(), ActionRead, "logs", nil)
					if err != nil || result == nil || result.Decision != "deny" {
						t.Fatal("missing context credentials allowed")
					}
					if err := zt.VerifyContextRequest(context.Background(), ActionRead, "logs", nil); err == nil {
						t.Fatal("missing context identity allowed")
					}
				})
			}
		}
	}
}

func TestZTEngineDoesNotCreateUnknownIdentity(t *testing.T) {
	f := newAuthorizationFixture(t, false, nil)
	unknown := IdentityID("unregistered")
	if err := f.access.RBAC().AssignRole(unknown, "admin"); err != nil {
		t.Fatal(err)
	}
	token, err := f.tokens.Issue(unknown, TokenAccess, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	before := f.identities.Count()
	result, err := f.zt.VerifyRequest(encodeAuthorizationToken(t, token), ActionRead, "logs", nil)
	if err != nil || result == nil || result.Decision != "deny" || f.identities.Count() != before {
		t.Fatalf("unknown credential principal accepted or auto-created: %#v, %v", result, err)
	}
}

func TestZTEngineDoesNotAuditRawCredentials(t *testing.T) {
	f := newAuthorizationFixture(t, false, nil)
	for _, raw := range []string{"raw-secret-not-base64", base64.RawURLEncoding.EncodeToString([]byte("raw-secret-invalid-json"))} {
		result, err := f.zt.VerifyRequest(raw, ActionRead, "logs", nil)
		if err != nil || result.Decision != "deny" || result.Reason != "authentication failed" {
			t.Fatalf("unexpected authentication failure: %#v, %v", result, err)
		}
		for _, event := range f.audit.Query(AuditFilter{}) {
			data, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(data), raw) || strings.Contains(string(data), "raw-secret") {
				t.Fatal("audit record contains raw credential input")
			}
		}
	}
}

func FuzzZTEngineRequestIsolation(f *testing.F) {
	f.Add(false, "read", "logs", "us-east", true)
	f.Add(true, "delete", "logs", "us-east", true)
	f.Add(false, "read", "secrets", "us-east", true)
	f.Add(true, "read", "logs", "eu-west", true)
	f.Add(false, "read", "logs", "us-east", false)
	f.Fuzz(func(t *testing.T, apiKey bool, action, resource, region string, present bool) {
		if len(action)+len(resource)+len(region) > 512 {
			t.Skip()
		}
		fixture := newAuthorizationFixture(t, apiKey, restrictedAuthorizationPermission())
		requireAuthorization(t, fixture, ActionRead, "logs", map[string]string{"region": "us-east"}, "allow")
		var attrs map[string]string
		if present {
			attrs = map[string]string{"region": region}
		}
		expected := "deny"
		if action == "read" && resource == "logs" && present && region == "us-east" {
			expected = "allow"
		}
		result := requireAuthorization(t, fixture, Action(action), Resource(resource), attrs, expected)
		result.Decision = "allow"
		requireAuthorization(t, fixture, Action(action), Resource(resource), attrs, expected)
		requireAuthorization(t, fixture, ActionRead, "logs", map[string]string{"region": "us-east"}, "allow")
	})
}
