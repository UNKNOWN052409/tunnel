package plugin

import (
	"fmt"
	"sort"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// Capability Framework
// ──────────────────────────────────────────────

// CapabilityID uniquely identifies a capability.
type CapabilityID string

// CapabilityDecl declares a capability with metadata and requirements.
type CapabilityDecl struct {
	ID                     CapabilityID            `json:"id"`
	Version                string                  `json:"version"`
	Description            string                  `json:"description"`
	Dependencies           []CapabilityID          `json:"dependencies,omitempty"`
	PermissionRequirements []security.Permission   `json:"permission_requirements,omitempty"`
}

// CapabilityProvider binds a capability to a concrete provider function.
type CapabilityProvider struct {
	CapabilityID CapabilityID            `json:"capability_id"`
	Priority     int                     `json:"priority"`
	Provider     func() interface{}      `json:"-"`
}

// CapabilityRegistry manages capability declaration and resolution.
type CapabilityRegistry struct {
	mu        sync.RWMutex
	decls     map[CapabilityID]*CapabilityDecl
	providers map[CapabilityID][]CapabilityProvider
}

// NewCapabilityRegistry creates an empty capability registry.
func NewCapabilityRegistry() *CapabilityRegistry {
	return &CapabilityRegistry{
		decls:     make(map[CapabilityID]*CapabilityDecl),
		providers: make(map[CapabilityID][]CapabilityProvider),
	}
}

// RegisterCapability registers a capability declaration.
func (cr *CapabilityRegistry) RegisterCapability(decl *CapabilityDecl) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if decl == nil {
		return fmt.Errorf("capability declaration is nil")
	}
	if decl.ID == "" {
		return fmt.Errorf("capability ID is required")
	}
	if _, exists := cr.decls[decl.ID]; exists {
		return fmt.Errorf("capability %s already registered", decl.ID)
	}

	declCopy := *decl
	cr.decls[decl.ID] = &declCopy
	return nil
}

// UnregisterCapability removes a capability declaration.
func (cr *CapabilityRegistry) UnregisterCapability(id CapabilityID) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	delete(cr.decls, id)
	delete(cr.providers, id)
}

// LookupCapability returns the declaration for a capability ID.
func (cr *CapabilityRegistry) LookupCapability(id CapabilityID) (*CapabilityDecl, bool) {
	cr.mu.RLock()
	defer cr.mu.RUnlock()
	decl, ok := cr.decls[id]
	if !ok {
		return nil, false
	}
	declCopy := *decl
	return &declCopy, true
}

// RegisterProvider registers a provider for a capability.
func (cr *CapabilityRegistry) RegisterProvider(provider CapabilityProvider) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if provider.CapabilityID == "" {
		return fmt.Errorf("provider capability ID is required")
	}
	if _, exists := cr.decls[provider.CapabilityID]; !exists {
		return fmt.Errorf("capability %s not declared", provider.CapabilityID)
	}

	cr.providers[provider.CapabilityID] = append(
		cr.providers[provider.CapabilityID], provider)
	return nil
}

// ResolveCapabilities resolves required capabilities to their providers.
// Returns a map of capability ID to provider instance.
func (cr *CapabilityRegistry) ResolveCapabilities(required []CapabilityID) (map[CapabilityID]interface{}, error) {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	// First pass: validate all required capabilities exist
	seen := make(map[CapabilityID]bool)
	var visit func(id CapabilityID) error
	visit = func(id CapabilityID) error {
		if seen[id] {
			return nil // already visited
		}
		decl, ok := cr.decls[id]
		if !ok {
			return fmt.Errorf("required capability %s not declared", id)
		}
		seen[id] = true
		for _, depID := range decl.Dependencies {
			if err := visit(depID); err != nil {
				return fmt.Errorf("capability %s dependency %s: %w", id, depID, err)
			}
		}
		return nil
	}

	for _, req := range required {
		if err := visit(req); err != nil {
			return nil, err
		}
	}

	// Second pass: resolve each capability to its best provider
	result := make(map[CapabilityID]interface{})
	for _, req := range required {
		providers, ok := cr.providers[req]
		if !ok || len(providers) == 0 {
			return nil, fmt.Errorf("no provider for capability %s", req)
		}

		// Pick the highest-priority provider
		best := providers[0]
		for _, p := range providers[1:] {
			if p.Priority > best.Priority {
				best = p
			}
		}

		if best.Provider == nil {
			return nil, fmt.Errorf("provider for capability %s has nil provider function", req)
		}

		result[req] = best.Provider()
	}

	return result, nil
}

// HasCapability checks if a capability is declared.
func (cr *CapabilityRegistry) HasCapability(id CapabilityID) bool {
	cr.mu.RLock()
	defer cr.mu.RUnlock()
	_, ok := cr.decls[id]
	return ok
}

// ListCapabilities returns all declarations matching an optional filter.
func (cr *CapabilityRegistry) ListCapabilities(filter func(*CapabilityDecl) bool) []*CapabilityDecl {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	var result []*CapabilityDecl
	for _, decl := range cr.decls {
		if filter == nil || filter(decl) {
			declCopy := *decl
			result = append(result, &declCopy)
		}
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

// DependencyChain returns the transitive dependency chain for a capability.
func (cr *CapabilityRegistry) DependencyChain(id CapabilityID) ([]CapabilityID, error) {
	cr.mu.RLock()
	defer cr.mu.RUnlock()

	var chain []CapabilityID
	seen := make(map[CapabilityID]bool)

	var dfs func(cid CapabilityID) error
	dfs = func(cid CapabilityID) error {
		if seen[cid] {
			return fmt.Errorf("circular dependency detected at %s", cid)
		}
		seen[cid] = true

		decl, ok := cr.decls[cid]
		if !ok {
			return fmt.Errorf("capability %s not declared", cid)
		}

		for _, depID := range decl.Dependencies {
			if err := dfs(depID); err != nil {
				return fmt.Errorf("%s -> %s: %w", cid, depID, err)
			}
		}

		chain = append(chain, cid)
		return nil
	}

	if err := dfs(id); err != nil {
		return nil, err
	}
	return chain, nil
}
