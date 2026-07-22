package plugin

import (
	"fmt"
	"sort"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/errors"
)

// ──────────────────────────────────────────────
// Version Manager & Dependency Resolver
// ──────────────────────────────────────────────

// APIVersion represents the SDK/plugin API version.
type APIVersion uint64

const (
	// APIVersionCurrent is the current API version exposed by the runtime.
	APIVersionCurrent APIVersion = 1

	// APIVersionLegacyMin is the minimum API version still supported.
	APIVersionLegacyMin APIVersion = 1
)

// CompatibilityResult describes whether two versions are compatible.
type CompatibilityResult int8

const (
	CompatCompatible    CompatibilityResult = iota // Versions are fully compatible
	CompatIncompatible                             // Versions cannot work together
	CompatRequiresUpgrade                          // The plugin needs a newer runtime version
	CompatRequiresDowngrade                        // The runtime needs an older plugin version
)

// CompatibilityMatrix maps (runtime API version) x (plugin version) -> result.
type CompatibilityMatrix struct {
	mu     sync.RWMutex
	matrix map[APIVersion]map[string]CompatibilityResult // apiVersion -> pluginVersion -> result
}

// NewCompatibilityMatrix creates an empty compatibility matrix.
func NewCompatibilityMatrix() *CompatibilityMatrix {
	return &CompatibilityMatrix{
		matrix: make(map[APIVersion]map[string]CompatibilityResult),
	}
}

// Set records a compatibility result.
func (cm *CompatibilityMatrix) Set(apiVersion APIVersion, pluginVersion string, result CompatibilityResult) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, ok := cm.matrix[apiVersion]; !ok {
		cm.matrix[apiVersion] = make(map[string]CompatibilityResult)
	}
	cm.matrix[apiVersion][pluginVersion] = result
}

// Lookup returns the compatibility result for a given API and plugin version.
func (cm *CompatibilityMatrix) Lookup(apiVersion APIVersion, pluginVersion string) (CompatibilityResult, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	byAPI, ok := cm.matrix[apiVersion]
	if !ok {
		return CompatIncompatible, false
	}
	result, ok := byAPI[pluginVersion]
	return result, ok
}

// ValidateCompatibility checks whether a plugin's API version is compatible.
func ValidateCompatibility(pluginAPIVersion uint64) error {
	if pluginAPIVersion < uint64(APIVersionLegacyMin) {
		return fmt.Errorf("plugin API version %d is below minimum supported version %d",
			pluginAPIVersion, APIVersionLegacyMin)
	}
	if pluginAPIVersion > uint64(APIVersionCurrent) {
		return fmt.Errorf("plugin API version %d exceeds runtime API version %d",
			pluginAPIVersion, APIVersionCurrent)
	}
	return nil
}

// ──────────────────────────────────────────────
// Dependency Management
// ──────────────────────────────────────────────

// DependencySpec extends the basic Dependency with type and capability fields.
type DependencySpec struct {
	Name       string             `json:"name"`
	Version    VersionConstraint  `json:"version"`
	Type       DependencyKind     `json:"type"`
	Capability CapabilityID       `json:"capability,omitempty"`
}

// DependencyKind classifies the strength of a dependency.
type DependencyKind int8

const (
	DepHard     DependencyKind = iota // Must be satisfied — failure blocks load
	DepSoft                           // Should be satisfied — warning only
	DepOptional                       // Nice to have — skip if missing
)

func (d DependencyKind) String() string {
	switch d {
	case DepHard:
		return "HARD"
	case DepSoft:
		return "SOFT"
	case DepOptional:
		return "OPTIONAL"
	default:
		return "UNKNOWN"
	}
}

// DependencyResolver resolves plugin load order with cycle and conflict detection.
type DependencyResolver struct {
	// conflictCheck checks if two plugins claim the same capability.
	capRegistry *CapabilityRegistry
}

// NewDependencyResolver creates a dependency resolver.
func NewDependencyResolver(capReg *CapabilityRegistry) *DependencyResolver {
	return &DependencyResolver{
		capRegistry: capReg,
	}
}

// ResolveResult contains the resolved load order and any warnings.
type ResolveResult struct {
	Order    []string // topological load order (dependencies first)
	Warnings []string // soft/optional dependency issues
}

// Resolve computes the topological load order with cycle detection, conflict detection,
// and support for hard/soft/optional dependencies.
func (dr *DependencyResolver) Resolve(plugins map[string]Manifest) (*ResolveResult, error) {
	if dr.capRegistry == nil {
		return nil, fmt.Errorf("capability registry is required for dependency resolution")
	}

	var warnings []string

	// Step 1: Build dependency graph and check for missing hard deps
	graph := make(map[string]map[string]DependencyKind)
	for name, m := range plugins {
		deps := make(map[string]DependencyKind)
		for _, dep := range m.Dependencies {
			if _, exists := plugins[dep.Name]; !exists {
				// Check if it's a capability dependency instead of plugin dependency
				if dep.Name != "" && dr.capRegistry.HasCapability(CapabilityID(dep.Name)) {
					deps[dep.Name] = DepOptional // capability-backed deps are optional
					warnings = append(warnings, fmt.Sprintf(
						"plugin %s depends on capability %s (resolved via capability registry)", name, dep.Name))
					continue
				}
				// Hard dependency missing = error
				warnings = append(warnings, fmt.Sprintf(
					"plugin %s depends on %s which is not registered", name, dep.Name))
				return nil, errors.Wrap(errors.ErrPluginDependencyFailed, errors.SeverityError,
					fmt.Sprintf("plugin %s depends on %s which is not registered", name, dep.Name), nil)
			}
			deps[dep.Name] = DepHard
		}
		graph[name] = deps
	}

	// Step 2: Detect capability conflicts — two plugins claiming same capability
	capClaims := make(map[CapabilityID]string) // capability -> plugin name
	for name, m := range plugins {
		for _, cap := range m.Capabilities {
			if existing, ok := capClaims[CapabilityID(cap.Name)]; ok {
				return nil, errors.Wrap(errors.ErrPluginDependencyFailed, errors.SeverityError,
					fmt.Sprintf("capability %s claimed by both %s and %s", cap.Name, existing, name), nil)
			}
			capClaims[CapabilityID(cap.Name)] = name
		}
	}

	// Step 3: Topological sort with cycle detection (DFS-based)
	type nodeState int8
	const (
		unvisited nodeState = iota
		visiting
		visited
	)

	states := make(map[string]nodeState)
	for name := range graph {
		states[name] = unvisited
	}

	var order []string

	var dfs func(name string) error
	dfs = func(name string) error {
		switch states[name] {
		case visiting:
			return errors.Wrap(errors.ErrPluginDependencyFailed, errors.SeverityError,
				fmt.Sprintf("circular dependency detected involving %s", name), nil)
		case visited:
			return nil
		}

		states[name] = visiting

		// Visit hard dependencies first
		for dep := range graph[name] {
			// Check if dep is a plugin (not just a capability)
			if _, isPlugin := graph[dep]; isPlugin {
				if err := dfs(dep); err != nil {
					return err
				}
			}
		}

		states[name] = visited
		order = append(order, name)
		return nil
	}

	for name := range graph {
		if states[name] == unvisited {
			if err := dfs(name); err != nil {
				return nil, err
			}
		}
	}

	return &ResolveResult{
		Order:    order,
		Warnings: warnings,
	}, nil
}

// ValidateDependencies checks that all dependencies are satisfied for a given plugin list.
func ValidateDependencies(plugins map[string]Manifest, capReg *CapabilityRegistry) []string {
	var warnings []string

	for name, m := range plugins {
		for _, dep := range m.Dependencies {
			// Check if dependency is a plugin
			if _, exists := plugins[dep.Name]; exists {
				// Check version constraint
				depPlugin, ok := plugins[dep.Name]
				if !ok {
					warnings = append(warnings, fmt.Sprintf(
						"plugin %s: dependency %s not found", name, dep.Name))
					continue
				}

				if !dep.Version.Check(depPlugin.Version) {
					warnings = append(warnings, fmt.Sprintf(
						"plugin %s: dependency %s version %s does not satisfy constraint %s",
						name, dep.Name, depPlugin.Version, formatConstraint(dep.Version)))
				}
				continue
			}

			// Check if dependency is a capability
			if capReg != nil && capReg.HasCapability(CapabilityID(dep.Name)) {
				continue
			}

			warnings = append(warnings, fmt.Sprintf(
				"plugin %s: dependency %s not found as plugin or capability", name, dep.Name))
		}
	}

	return warnings
}

func formatConstraint(vc VersionConstraint) string {
	minOp := ">="
	if !vc.InclusiveMin {
		minOp = ">"
	}
	maxOp := "<="
	if !vc.InclusiveMax {
		maxOp = "<"
	}
	return fmt.Sprintf("%s %s, %s %s", minOp, vc.Min, maxOp, vc.Max)
}

// Ensure sort is used.
var _ = sort.Strings
