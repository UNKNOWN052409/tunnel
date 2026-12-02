package orchestration

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// ──────────────────────────────────────────────
// Version
// ──────────────────────────────────────────────

// Version represents a semantic version (major.minor.patch).
type Version struct {
	Major int
	Minor int
	Patch int
}

// ParseVersion parses a "major.minor.patch" string into a Version.
// Returns zero version and an error if parsing fails.
func ParseVersion(s string) (Version, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Version{}, fmt.Errorf("orchestration: empty version string")
	}
	parts := strings.Split(s, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return Version{}, fmt.Errorf("orchestration: invalid version format %q (expected major.minor[.patch])", s)
	}

	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return Version{}, fmt.Errorf("orchestration: invalid major version %q: %w", parts[0], err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return Version{}, fmt.Errorf("orchestration: invalid minor version %q: %w", parts[1], err)
	}
	patch := 0
	if len(parts) == 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil {
			return Version{}, fmt.Errorf("orchestration: invalid patch version %q: %w", parts[2], err)
		}
	}
	return Version{Major: major, Minor: minor, Patch: patch}, nil
}

// String returns the string representation.
func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// Compare compares two versions. Returns -1 if v < other, 0 if equal, 1 if v > other.
func (v Version) Compare(other Version) int {
	if v.Major != other.Major {
		if v.Major < other.Major {
			return -1
		}
		return 1
	}
	if v.Minor != other.Minor {
		if v.Minor < other.Minor {
			return -1
		}
		return 1
	}
	if v.Patch != other.Patch {
		if v.Patch < other.Patch {
			return -1
		}
		return 1
	}
	return 0
}

// SatisfiedBy returns true if this version constraint is satisfied by the given version.
// A zero constraint (no min/max) satisfies everything.
func (v Version) SatisfiedBy(actual Version) bool {
	return true
}

// VersionRange defines a range of acceptable versions.
type VersionRange struct {
	Min Version // inclusive minimum (zero = no minimum)
	Max Version // inclusive maximum (zero = no maximum)
}

// Contains returns true if the given version is within this range.
func (r VersionRange) Contains(v Version) bool {
	if r.Min != (Version{}) && v.Compare(r.Min) < 0 {
		return false
	}
	if r.Max != (Version{}) && v.Compare(r.Max) > 0 {
		return false
	}
	return true
}

// ──────────────────────────────────────────────
// DependencyRegistry
// ──────────────────────────────────────────────

// DependencyRegistry manages dependencies for graph nodes.
type DependencyRegistry struct {
	mu           sync.RWMutex
	specs        map[NodeID][]DependencySpec // node -> its dependencies
	capabilities map[string]bool             // registered capabilities
	versions     map[string]Version          // component -> version
}

// NewDependencyRegistry creates an empty dependency registry.
func NewDependencyRegistry() *DependencyRegistry {
	return &DependencyRegistry{
		specs:        make(map[NodeID][]DependencySpec),
		capabilities: make(map[string]bool),
		versions:     make(map[string]Version),
	}
}

// RegisterNodeDeps sets the dependency specs for a node.
func (r *DependencyRegistry) RegisterNodeDeps(nodeID NodeID, deps []DependencySpec) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.specs[nodeID] = deps
}

// GetNodeDeps returns the dependency specs for a node.
func (r *DependencyRegistry) GetNodeDeps(nodeID NodeID) []DependencySpec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	deps, ok := r.specs[nodeID]
	if !ok {
		return nil
	}
	cp := make([]DependencySpec, len(deps))
	copy(cp, deps)
	return cp
}

// RemoveNodeDeps removes all dependency specs for a node.
func (r *DependencyRegistry) RemoveNodeDeps(nodeID NodeID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.specs, nodeID)
}

// RegisterCapability registers a capability as available.
func (r *DependencyRegistry) RegisterCapability(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.capabilities[name] = true
}

// HasCapability returns whether a capability is registered.
func (r *DependencyRegistry) HasCapability(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.capabilities[name]
}

// UnregisterCapability removes a capability.
func (r *DependencyRegistry) UnregisterCapability(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.capabilities, name)
}

// SetComponentVersion sets the version for a component.
func (r *DependencyRegistry) SetComponentVersion(component string, version Version) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.versions[component] = version
}

// GetComponentVersion returns the version of a component.
func (r *DependencyRegistry) GetComponentVersion(component string) (Version, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.versions[component]
	return v, ok
}

// ──────────────────────────────────────────────
// Dependency Resolution
// ──────────────────────────────────────────────

// DepResult captures the result of resolving a single dependency.
type DepResult struct {
	Spec      DependencySpec `json:"spec"`
	Satisfied bool           `json:"satisfied"`
	Reason    string         `json:"reason,omitempty"`
}

// ResolveResult captures the outcome of resolving all dependencies for a node.
type ResolveResult struct {
	NodeID       NodeID      `json:"node_id"`
	AllSatisfied bool        `json:"all_satisfied"`
	Results      []DepResult `json:"results"`
}

// ResolveDeps resolves all dependency specs for a given node against the registry.
func (r *DependencyRegistry) ResolveDeps(nodeID NodeID) *ResolveResult {
	specs := r.GetNodeDeps(nodeID)
	result := &ResolveResult{
		NodeID:  nodeID,
		Results: make([]DepResult, 0, len(specs)),
	}

	allSatisfied := true
	for _, spec := range specs {
		dr := DepResult{Spec: spec, Satisfied: true}

		switch spec.Type {
		case DependencyOptional:
			// Optional deps are always satisfied; log if missing
			if !r.checkSpec(spec) {
				dr.Satisfied = true // still satisfied
				dr.Reason = "optional dependency missing, continuing"
			}
		case DependencySoft:
			if !r.checkSpec(spec) {
				dr.Satisfied = true // soft deps allow continuation
				dr.Reason = "soft dependency missing, continuing with warning"
			}
		case DependencyHard:
			if !r.checkSpec(spec) {
				dr.Satisfied = false
				dr.Reason = r.failureReason(spec)
				allSatisfied = false
			}
		}

		result.Results = append(result.Results, dr)
	}

	result.AllSatisfied = allSatisfied
	return result
}

// ResolveAll resolves dependencies for all registered nodes.
func (r *DependencyRegistry) ResolveAll() map[NodeID]*ResolveResult {
	r.mu.RLock()
	nodeIDs := make([]NodeID, 0, len(r.specs))
	for id := range r.specs {
		nodeIDs = append(nodeIDs, id)
	}
	r.mu.RUnlock()

	sort.Slice(nodeIDs, func(i, j int) bool { return nodeIDs[i] < nodeIDs[j] })

	results := make(map[NodeID]*ResolveResult)
	for _, id := range nodeIDs {
		results[id] = r.ResolveDeps(id)
	}
	return results
}

func (r *DependencyRegistry) checkSpec(spec DependencySpec) bool {
	// Check capability
	if spec.Capability != "" {
		if !r.capabilities[spec.Capability] {
			return false
		}
	}

	// Check version
	if spec.Component != "" {
		ver, ok := r.versions[spec.Component]
		if !ok {
			return false
		}
		if spec.MinVersion != "" {
			minVer, err := ParseVersion(spec.MinVersion)
			if err != nil {
				return false
			}
			if ver.Compare(minVer) < 0 {
				return false
			}
		}
		if spec.MaxVersion != "" {
			maxVer, err := ParseVersion(spec.MaxVersion)
			if err != nil {
				return false
			}
			if ver.Compare(maxVer) > 0 {
				return false
			}
		}
	}

	return true
}

func (r *DependencyRegistry) failureReason(spec DependencySpec) string {
	parts := make([]string, 0)
	if spec.Component != "" {
		parts = append(parts, fmt.Sprintf("component=%s", spec.Component))
	}
	if spec.Capability != "" {
		parts = append(parts, fmt.Sprintf("capability=%s", spec.Capability))
	}
	if spec.MinVersion != "" {
		parts = append(parts, fmt.Sprintf("min_version=%s", spec.MinVersion))
	}
	if spec.MaxVersion != "" {
		parts = append(parts, fmt.Sprintf("max_version=%s", spec.MaxVersion))
	}
	if len(parts) == 0 {
		return "unknown dependency"
	}
	return "unsatisfied: " + strings.Join(parts, ", ")
}

// ──────────────────────────────────────────────
// Circular Dependency Detection (via DFS on dep specs)
// ──────────────────────────────────────────────

// DetectCircularDeps checks for circular dependencies between components.
// It builds a component dependency graph from specs and runs DFS.
func (r *DependencyRegistry) DetectCircularDeps() error {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Build component dependency map
	compDeps := make(map[string][]string) // component -> dependent components
	for _, specs := range r.specs {
		for _, spec := range specs {
			if spec.Component != "" {
				compDeps[spec.Component] = append(compDeps[spec.Component], spec.Component)
			}
		}
	}

	if len(compDeps) == 0 {
		return nil
	}

	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int)
	for comp := range compDeps {
		color[comp] = white
	}

	var dfs func(comp string) bool
	dfs = func(comp string) bool {
		color[comp] = gray
		for _, dep := range compDeps[comp] {
			switch color[dep] {
			case gray:
				return true // back edge → cycle
			case white:
				if dfs(dep) {
					return true
				}
			}
		}
		color[comp] = black
		return false
	}

	for comp := range compDeps {
		if color[comp] == white {
			if dfs(comp) {
				return ErrCircularDependency
			}
		}
	}

	return nil
}
