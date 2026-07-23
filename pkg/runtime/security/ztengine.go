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

// WithIdentity returns a new context with the identity attached.
func WithIdentity(ctx context.Context, identity *Identity) context.Context {
	return context.WithValue(ctx, ContextKeyIdentity, identity)
}

// IdentityFromContext extracts the identity from context.
func IdentityFromContext(ctx context.Context) (*Identity, bool) {
	identity, ok := ctx.Value(ContextKeyIdentity).(*Identity)
	return identity, ok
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
	RequireAuth     bool          `json:"require_auth"`      // Reject unauthenticated requests
	RequireIdentity bool          `json:"require_identity"`  // Reject requests without identity
	CacheTTL        time.Duration `json:"cache_ttl"`         // Verification cache TTL
	CacheMaxEntries int           `json:"cache_max_entries"` // Max cached verifications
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

	mu    sync.RWMutex
	cache map[string]*cachedVerification // token string -> cached result
}

type cachedVerification struct {
	result *RequestVerification
	expiry time.Time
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
		cache:      make(map[string]*cachedVerification),
	}
}

// SetMetricsCollector attaches an optional metrics collector for security telemetry.
// Nil-safe — no metrics are recorded if this is not called.
func (zt *ZTEngine) SetMetricsCollector(mc MetricsCollector) {
	zt.metrics = mc
}

// VerifyRequest performs full zero-trust verification:
// 1. Extract identity from token or API key
// 2. Verify identity is active
// 3. Check authentication (token valid, non-expired, non-revoked)
// 4. Check authorization (RBAC/ABAC via AccessController)
// 5. Record audit
func (zt *ZTEngine) VerifyRequest(tokenStr string, action Action, resource Resource, attrs map[string]string) (*RequestVerification, error) {
	if !zt.config.Enabled {
		return &RequestVerification{Decision: "allow", Reason: "ZT disabled"}, nil
	}

	start := time.Now()

	// Check cache
	if zt.config.CacheTTL > 0 {
		zt.mu.RLock()
		cached, exists := zt.cache[tokenStr]
		zt.mu.RUnlock()
		if exists && time.Now().Before(cached.expiry) {
			return cached.result, nil
		}
	}

	var identityID IdentityID
	var identity *Identity
	var token *Token

	// 1. Try as token first
	tok, err := zt.tokens.Verify(tokenStr)
	if err == nil && tok != nil {
		token = tok
		identityID = tok.IdentityID
		identity = zt.identities.Get(identityID)
		if identity == nil {
			// Auto-create identity for token-bearing entities
			created, err := zt.identities.Generate(IdentityNode, string(identityID), nil, 24*time.Hour, "")
			if err == nil {
				identity = created
			}
		}
	} else if zt.config.RequireAuth {
		// 2. Try as API key
		if apiKey, ok := zt.apiKeys.Verify(tokenStr); ok {
			identityID = IdentityID(apiKey.ID)
			// API keys don't get full identity
			return zt.allowAPIKey(apiKey, tokenStr, action, resource, start)
		}

		// Authentication failure — record metrics
		if zt.metrics != nil {
			zt.metrics.SecurityAuthInc()
			zt.metrics.SecurityAuthDeniedInc()
		}

		result := &RequestVerification{
			Decision: "deny",
			Reason:   fmt.Sprintf("authentication failed: %v", err),
			Duration: time.Since(start),
		}

		// Record audit
		zt.recordAudit("", action, resource, "deny", result.Reason)

		// Cache denial briefly to prevent hammering
		zt.cacheResult(tokenStr, result)
		return result, nil
	}

	// 3. Verify identity
	if identity == nil || !identity.IsValid() {
		// Authentication failure — record metrics
		if zt.metrics != nil {
			zt.metrics.SecurityAuthInc()
			zt.metrics.SecurityAuthDeniedInc()
		}

		result := &RequestVerification{
			Decision: "deny",
			Reason:   "identity is invalid or expired",
			Duration: time.Since(start),
		}
		zt.recordAudit(identityID, action, resource, "deny", result.Reason)
		zt.cacheResult(tokenStr, result)
		return result, nil
	}

	// 4. Check authorization
	if err := zt.access.CheckAccess(identityID, action, resource, attrs); err != nil {
		// Authorization failure — record metrics
		if zt.metrics != nil {
			zt.metrics.SecurityAuthInc()
			zt.metrics.SecurityAuthzDeniedInc()
		}

		result := &RequestVerification{
			Decision: "deny",
			Reason:   err.Error(),
			Duration: time.Since(start),
		}
		zt.recordAudit(identityID, action, resource, "deny", result.Reason)
		zt.cacheResult(tokenStr, result)
		return result, nil
	}

	// 5. Allowed — record successful auth metric
	if zt.metrics != nil {
		zt.metrics.SecurityAuthInc()
	}
	result := &RequestVerification{
		Identity: identity,
		Token:    token,
		Decision: "allow",
		Duration: time.Since(start),
	}
	zt.recordAudit(identityID, action, resource, "allow", "")
	zt.cacheResult(tokenStr, result)
	return result, nil
}

// VerifyRequestWithContext is like VerifyRequest but accepts a context for identity propagation.
func (zt *ZTEngine) VerifyRequestWithContext(ctx context.Context, action Action, resource Resource, attrs map[string]string) (*RequestVerification, error) {
	// Extract token from context
	if tokenStr, ok := ctx.Value(ContextKeyToken).(string); ok {
		return zt.VerifyRequest(tokenStr, action, resource, attrs)
	}

	if !zt.config.RequireAuth {
		return &RequestVerification{Decision: "allow", Reason: "no auth required"}, nil
	}

	return &RequestVerification{
		Decision: "deny",
		Reason:   "no authentication token in context",
	}, nil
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
	identity, ok := IdentityFromContext(ctx)
	if !ok || identity == nil {
		if zt.config.RequireIdentity {
			return fmt.Errorf("no identity in context")
		}
		return nil
	}

	if !identity.IsValid() {
		return fmt.Errorf("identity %s is not valid", identity.ID)
	}

	return zt.access.CheckAccess(identity.ID, action, resource, attrs)
}

// InvalidateCache removes a cached verification result.
func (zt *ZTEngine) InvalidateCache(tokenStr string) {
	zt.mu.Lock()
	defer zt.mu.Unlock()
	delete(zt.cache, tokenStr)
}

// ──────────────────────────────────────────────
// Internal methods
// ──────────────────────────────────────────────

func (zt *ZTEngine) allowAPIKey(apiKey *APIKey, tokenStr string, action Action, resource Resource, start time.Time) (*RequestVerification, error) {
	// API key permissions are checked directly
	identityID := IdentityID(apiKey.ID)

	// Check each permission
	allowed := false
	for _, perm := range apiKey.Permissions {
		if perm.Action == action && perm.Resource == resource {
			allowed = true
			break
		}
	}

	if !allowed && len(apiKey.Permissions) > 0 {
		// Authorization denied — record metrics
		if zt.metrics != nil {
			zt.metrics.SecurityAuthInc()
			zt.metrics.SecurityAuthzDeniedInc()
		}

		result := &RequestVerification{
			Decision: "deny",
			Reason:   fmt.Sprintf("API key %s does not have %s on %s", apiKey.ID, action, resource),
			Duration: time.Since(start),
		}
		zt.recordAudit(identityID, action, resource, "deny", result.Reason)
		zt.cacheResult(tokenStr, result)
		return result, nil
	}

	// Allowed — record successful auth metric
	if zt.metrics != nil {
		zt.metrics.SecurityAuthInc()
	}

	result := &RequestVerification{
		Decision: "allow",
		Duration: time.Since(start),
	}
	zt.recordAudit(identityID, action, resource, "allow", "")
	zt.cacheResult(tokenStr, result)
	return result, nil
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

func (zt *ZTEngine) cacheResult(tokenStr string, result *RequestVerification) {
	if zt.config.CacheTTL <= 0 {
		return
	}

	zt.mu.Lock()
	defer zt.mu.Unlock()

	// Evict oldest if at capacity
	if len(zt.cache) >= zt.config.CacheMaxEntries {
		var oldestKey string
		var oldestTime time.Time
		for k, v := range zt.cache {
			if oldestKey == "" || v.expiry.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.expiry
			}
		}
		delete(zt.cache, oldestKey)
	}

	zt.cache[tokenStr] = &cachedVerification{
		result: result,
		expiry: time.Now().Add(zt.config.CacheTTL),
	}
}
