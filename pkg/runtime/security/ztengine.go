package security

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Context Keys
// ──────────────────────────────────────────────

// contextKey is a private type for context keys to prevent collisions.
type contextKey string

const (
	// ContextKeyIdentity is the context key for the verified identity.
	ContextKeyIdentity contextKey = "security_identity"
	// ContextKeyToken is the context key for the raw token.
	ContextKeyToken contextKey = "security_token"
	// ContextKeyCaller is the context key for the caller identity.
	ContextKeyCaller contextKey = "security_caller"
)

// WithIdentity attaches a private identity snapshot to a new context.
func WithIdentity(ctx context.Context, identity *Identity) context.Context {
	if identity != nil {
		identity = identity.Clone()
	}
	return context.WithValue(ctx, ContextKeyIdentity, identity)
}

// IdentityFromContext returns a caller-owned identity snapshot.
func IdentityFromContext(ctx context.Context) (*Identity, bool) {
	if ctx == nil {
		return nil, false
	}
	identity, ok := ctx.Value(ContextKeyIdentity).(*Identity)
	if !ok || identity == nil {
		return nil, false
	}
	return identity.Clone(), true
}

// WithCaller returns a new context with the caller identity attached.
func WithCaller(ctx context.Context, caller IdentityID) context.Context {
	return context.WithValue(ctx, ContextKeyCaller, caller)
}

// CallerFromContext extracts the caller identity from context.
func CallerFromContext(ctx context.Context) (IdentityID, bool) {
	caller, ok := ctx.Value(ContextKeyCaller).(IdentityID)
	return caller, ok
}

// ──────────────────────────────────────────────
// RequestVerification
// ──────────────────────────────────────────────

// RequestVerification is the result of a zero-trust verification.
type RequestVerification struct {
	Identity *Identity     `json:"identity"`
	Token    *Token        `json:"token"`
	Decision string        `json:"decision"` // "allow" or "deny"
	Reason   string        `json:"reason,omitempty"`
	Duration time.Duration `json:"duration_ns"`
}

// ──────────────────────────────────────────────
// ZTEngine — Zero Trust Engine
// ──────────────────────────────────────────────

// ZTEngineConfig configures the zero trust engine.
type ZTEngineConfig struct {
	Enabled         bool          `json:"enabled"`
	RequireAuth     bool          `json:"require_auth"`      // Retained for compatibility; verification always requires credentials
	RequireIdentity bool          `json:"require_identity"`  // Retained for compatibility; an allow always has a verified identity
	CacheTTL        time.Duration `json:"cache_ttl"`         // Deprecated: authorization decisions are never cached
	CacheMaxEntries int           `json:"cache_max_entries"` // Deprecated: authorization decisions are never cached
}

// MetricsCollector is an interface for recording security metrics.
// Implemented by observability.MetricsCollector. Defined here as an interface
// to avoid an import dependency from security → observability.
type MetricsCollector interface {
	SecurityAuthInc()
	SecurityAuthDeniedInc()
	SecurityAuthzDeniedInc()
}

// DefaultZTEngineConfig returns sensible defaults.
func DefaultZTEngineConfig() ZTEngineConfig {
	return ZTEngineConfig{
		Enabled:         true,
		RequireAuth:     true,
		RequireIdentity: true,
		CacheTTL:        30 * time.Second,
		CacheMaxEntries: 10000,
	}
}

// ZTEngine implements the Zero Trust architecture.
// Every request goes through: identity extraction → authentication → authorization → audit.
type ZTEngine struct {
	config     ZTEngineConfig
	identities *IdentityProvider
	tokens     *TokenManager
	apiKeys    *APIKeyManager
	access     *AccessController
	audit      *AuditLog
	metrics    MetricsCollector

	mu sync.RWMutex // guards metrics collector replacement
}

// NewZTEngine creates a zero trust engine with the required dependencies.
func NewZTEngine(config ZTEngineConfig, identities *IdentityProvider, tokens *TokenManager,
	apiKeys *APIKeyManager, access *AccessController, audit *AuditLog) *ZTEngine {
	return &ZTEngine{
		config:     config,
		identities: identities,
		tokens:     tokens,
		apiKeys:    apiKeys,
		access:     access,
		audit:      audit,
	}
}

// SetMetricsCollector attaches an optional metrics collector for security telemetry.
// Nil-safe — no metrics are recorded if this is not called.
func (zt *ZTEngine) SetMetricsCollector(mc MetricsCollector) {
	zt.mu.Lock()
	defer zt.mu.Unlock()
	zt.metrics = mc
}

// VerifyRequest performs full zero-trust verification:
// 1. Extract identity from token or API key
// 2. Verify identity is active
// 3. Check authentication (token valid, non-expired, non-revoked)
// 4. Check authorization (RBAC/ABAC via AccessController)
// 5. Record audit
func (zt *ZTEngine) VerifyRequest(tokenStr string, action Action, resource Resource, attrs map[string]string) (*RequestVerification, error) {
	start := time.Now()
	if !zt.config.Enabled {
		return zt.verificationResult(nil, nil, action, resource, "deny", "zero-trust verification is disabled", false, start)
	}

	// Decisions depend on live credential, identity and policy state, not just the token string.
	if zt.tokens != nil {
		if token, err := zt.tokens.Verify(tokenStr); err == nil && token != nil {
			var identity *Identity
			if zt.identities != nil {
				identity = zt.identities.Get(token.IdentityID)
			}
			if !identity.IsValid() {
				return zt.verificationResult(identity, token, action, resource, "deny", "identity is missing, inactive or expired", false, start)
			}
			if zt.access == nil {
				return zt.verificationResult(identity, token, action, resource, "deny", "access controller is unavailable", true, start)
			}
			if err := zt.access.CheckAccess(identity.ID, action, resource, attrs); err != nil {
				return zt.verificationResult(identity, token, action, resource, "deny", err.Error(), true, start)
			}
			return zt.verificationResult(identity, token, action, resource, "allow", "", false, start)
		}
	}
	if zt.apiKeys != nil {
		if apiKey, ok := zt.apiKeys.Verify(tokenStr); ok {
			return zt.allowAPIKey(apiKey, action, resource, attrs, start)
		}
	}

	// Do not put raw credentials or parser errors containing attacker input in audit records.
	return zt.verificationResult(nil, nil, action, resource, "deny", "authentication failed", false, start)
}

// VerifyRequestWithContext is like VerifyRequest but accepts a context for identity propagation.
func (zt *ZTEngine) VerifyRequestWithContext(ctx context.Context, action Action, resource Resource, attrs map[string]string) (*RequestVerification, error) {
	var tokenStr string
	if ctx != nil {
		tokenStr, _ = ctx.Value(ContextKeyToken).(string)
	}
	return zt.VerifyRequest(tokenStr, action, resource, attrs)
}

// CheckAccess is a shortcut that returns nil if allowed, error if denied.
func (zt *ZTEngine) CheckAccess(tokenStr string, action Action, resource Resource, attrs map[string]string) error {
	result, err := zt.VerifyRequest(tokenStr, action, resource, attrs)
	if err != nil {
		return err
	}
	if result.Decision != "allow" {
		return fmt.Errorf("access denied: %s", result.Reason)
	}
	return nil
}

// VerifyContextRequest verifies based on identity in context (already-authenticated path).
func (zt *ZTEngine) VerifyContextRequest(ctx context.Context, action Action, resource Resource, attrs map[string]string) error {
	if !zt.config.Enabled {
		return fmt.Errorf("zero-trust verification is disabled")
	}
	if ctx != nil {
		if tokenStr, ok := ctx.Value(ContextKeyToken).(string); ok {
			return zt.CheckAccess(tokenStr, action, resource, attrs)
		}
	}
	identity, ok := IdentityFromContext(ctx)
	if !ok || identity.ID == "" {
		return fmt.Errorf("no identity in context")
	}
	if zt.identities == nil {
		return fmt.Errorf("identity provider is unavailable")
	}
	// The context contains a caller-owned snapshot, not revocation authority.
	current := zt.identities.Get(identity.ID)
	if !current.IsValid() {
		return fmt.Errorf("identity %s is not valid", identity.ID)
	}
	if zt.tokens != nil && zt.tokens.isRevoked(identity.ID) {
		return fmt.Errorf("identity %s is revoked", identity.ID)
	}
	if zt.access == nil {
		return fmt.Errorf("access controller is unavailable")
	}
	return zt.access.CheckAccess(current.ID, action, resource, attrs)
}

// InvalidateCache is retained for compatibility. Authorization decisions are never cached.
func (zt *ZTEngine) InvalidateCache(tokenStr string) {}

// ──────────────────────────────────────────────
// Internal methods
// ──────────────────────────────────────────────

func (zt *ZTEngine) allowAPIKey(apiKey *APIKey, action Action, resource Resource, attrs map[string]string, start time.Time) (*RequestVerification, error) {
	identity := &Identity{
		ID:      IdentityID(apiKey.ID),
		Type:    IdentityAPIClient,
		Name:    apiKey.Name,
		Status:  IdentityActive,
		Created: apiKey.Created,
		Expires: apiKey.Expires,
	}
	abac := NewABACEngine()
	ctx := ABACContext{Subject: identity.ID, Action: action, Resource: resource, Attrs: attrs}
	for _, perm := range apiKey.Permissions {
		if perm.Action == action && perm.Resource == resource && abac.Eval(perm, ctx) {
			return zt.verificationResult(identity, nil, action, resource, "allow", "", false, start)
		}
	}
	return zt.verificationResult(identity, nil, action, resource, "deny", "API key does not grant the requested permission and conditions", true, start)
}

func (zt *ZTEngine) verificationResult(identity *Identity, token *Token, action Action, resource Resource, decision, reason string, authzDenied bool, start time.Time) (*RequestVerification, error) {
	zt.mu.RLock()
	metrics := zt.metrics
	zt.mu.RUnlock()
	if metrics != nil {
		metrics.SecurityAuthInc()
		if decision != "allow" {
			if authzDenied {
				metrics.SecurityAuthzDeniedInc()
			} else {
				metrics.SecurityAuthDeniedInc()
			}
		}
	}
	var identityID IdentityID
	if identity != nil {
		identityID = identity.ID
	} else if token != nil {
		identityID = token.IdentityID
	}
	zt.recordAudit(identityID, action, resource, decision, reason)
	return &RequestVerification{
		Identity: identity,
		Token:    token,
		Decision: decision,
		Reason:   reason,
		Duration: time.Since(start),
	}, nil
}

func (zt *ZTEngine) recordAudit(identity IdentityID, action Action, resource Resource, result string, reason string) {
	if zt.audit == nil {
		return
	}
	_ = zt.audit.Append(AuditEvent{
		Type:     AuditAuthorization,
		Identity: identity,
		Action:   string(action),
		Resource: string(resource),
		Result:   result,
		Detail:   reason,
	})
}
