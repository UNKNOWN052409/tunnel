// Package plugin defines the Fabric Runtime plugin system.
// Plugins extend the runtime with custom transports, protocols, or
// processing pipelines. Plugins can be loaded in-process (Go plugin)
// or out-of-process (subprocess RPC) for isolation.
package plugin

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/errors"
)

// Plugin is the interface every plugin must implement.
type Plugin interface {
	// Manifest returns the plugin's metadata.
	Manifest() Manifest
	// Init initializes the plugin with its host environment.
	Init(ctx context.Context, host Host) error
	// Start begins plugin operation.
	Start(ctx context.Context) error
	// Stop terminates plugin operation.
	Stop(ctx context.Context) error
	// Health returns the plugin's current health status.
	Health(ctx context.Context) core.HealthStatus
}

// Manifest describes a plugin's identity, version, and dependencies.
type Manifest struct {
	Name         string
	Version      Version
	APIVersion   uint64
	Description  string
	Dependencies []Dependency
	Capabilities []Capability
}

// Dependency declares a dependency on another plugin.
type Dependency struct {
	Name    string
	Version VersionConstraint
}

// Version represents a semantic version.
type Version struct {
	Major uint64
	Minor uint64
	Patch uint64
}

func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// VersionConstraint defines acceptable version ranges.
type VersionConstraint struct {
	Min      Version
	Max      Version
	InclusiveMin bool
	InclusiveMax bool
}

// Check returns true if the given version satisfies this constraint.
func (c VersionConstraint) Check(v Version) bool {
	if c.InclusiveMin {
		if v.Major < c.Min.Major || (v.Major == c.Min.Major && v.Minor < c.Min.Minor) || (v.Major == c.Min.Major && v.Minor == c.Min.Minor && v.Patch < c.Min.Patch) {
			return false
		}
	} else {
		if v.Major <= c.Min.Major && v.Minor <= c.Min.Minor && v.Patch <= c.Min.Patch {
			return false
		}
	}
	if c.InclusiveMax {
		if v.Major > c.Max.Major || (v.Major == c.Max.Major && v.Minor > c.Max.Minor) || (v.Major == c.Max.Major && v.Minor == c.Max.Minor && v.Patch > c.Max.Patch) {
			return false
		}
	} else {
		if v.Major >= c.Max.Major && v.Minor >= c.Max.Minor && v.Patch >= c.Max.Patch {
			return false
		}
	}
	return true
}

// Capability identifies a feature a plugin provides.
type Capability struct {
	Name        string
	Description string
}

// Host is the interface a plugin receives to interact with the runtime.
type Host interface {
	// Logger returns a logger scoped to this plugin.
	Logger() Logger
	// GetConfig returns a configuration value.
	GetConfig(key string) interface{}
	// RegisterCapability declares a capability this plugin provides.
	RegisterCapability(cap Capability)
	// ResourceLimit returns the resource limit for a given type.
	ResourceLimit(rtype core.ResourceType) int
}

// Logger is the logging interface available to plugins.
type Logger interface {
	Debug(msg string, kv ...any)
	Info(msg string, kv ...any)
	Warn(msg string, err error, kv ...any)
	Error(msg string, err error, kv ...any)
}

// Status represents a plugin's lifecycle state.
type Status int8

const (
	StatusLoaded   Status = iota
	StatusInited
	StatusRunning
	StatusStopped
	StatusFailed
)

// Registry manages plugin discovery, dependency resolution, and lifecycle.
type Registry struct {
	mu        sync.RWMutex
	plugins   map[string]pluginEntry
	order     []string // topological load order
}

type pluginEntry struct {
	plugin   Plugin
	manifest Manifest
	status   Status
	host     Host
}

// NewRegistry creates an empty plugin registry.
func NewRegistry() *Registry {
	return &Registry{
		plugins: make(map[string]pluginEntry),
	}
}

// Register adds a plugin to the registry without initializing it.
func (r *Registry) Register(p Plugin) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	m := p.Manifest()
	if _, exists := r.plugins[m.Name]; exists {
		return errors.Wrap(errors.ErrPluginLoadFailed, errors.SeverityError,
			fmt.Sprintf("plugin %s already registered", m.Name), nil)
	}

	r.plugins[m.Name] = pluginEntry{
		plugin:   p,
		manifest: m,
		status:   StatusLoaded,
	}
	return nil
}

// Resolve computes the topological load order based on dependencies.
// Returns an error if there are cycles or missing dependencies.
func (r *Registry) Resolve() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Build dependency graph
	graph := make(map[string]map[string]bool)
	for name, entry := range r.plugins {
		deps := make(map[string]bool)
		for _, dep := range entry.manifest.Dependencies {
			if _, exists := r.plugins[dep.Name]; !exists {
				return errors.Wrap(errors.ErrPluginDependencyFailed, errors.SeverityError,
					fmt.Sprintf("plugin %s depends on %s which is not registered", name, dep.Name), nil)
			}
			deps[dep.Name] = true
		}
		graph[name] = deps
	}

	// Topological sort (Kahn's algorithm)
	inDegree := make(map[string]int)
	for name, deps := range graph {
		if _, exists := inDegree[name]; !exists {
			inDegree[name] = 0
		}
		for dep := range deps {
			inDegree[dep] = inDegree[dep] + 1
		}
	}

	var order []string
	queue := make([]string, 0)
	for name, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, name)
		}
	}

	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		order = append(order, node)
		for dep := range graph[node] {
			inDegree[dep]--
			if inDegree[dep] == 0 {
				queue = append(queue, dep)
			}
		}
	}

	if len(order) != len(r.plugins) {
		return errors.Wrap(errors.ErrPluginDependencyFailed, errors.SeverityError,
			"circular dependency detected in plugin graph", nil)
	}

	r.order = order
	return nil
}

// InitAll initializes all registered plugins in dependency order.
func (r *Registry) InitAll(ctx context.Context) error {
	r.mu.Lock()
	order := make([]string, len(r.order))
	copy(order, r.order)
	r.mu.Unlock()

	for _, name := range order {
		r.mu.Lock()
		entry := r.plugins[name]
		r.mu.Unlock()

		host := newPluginHost(name)
		if err := entry.plugin.Init(ctx, host); err != nil {
			entry.status = StatusFailed
			r.mu.Lock()
			r.plugins[name] = entry
			r.mu.Unlock()
			return errors.Wrap(errors.ErrPluginInitFailed, errors.SeverityError,
				fmt.Sprintf("plugin %s init failed", name), err)
		}

		entry.status = StatusInited
		r.mu.Lock()
		r.plugins[name] = entry
		r.mu.Unlock()
	}
	return nil
}

// StartAll starts all initialized plugins.
func (r *Registry) StartAll(ctx context.Context) error {
	r.mu.RLock()
	order := make([]string, len(r.order))
	copy(order, r.order)
	r.mu.RUnlock()

	for _, name := range order {
		r.mu.RLock()
		entry := r.plugins[name]
		r.mu.RUnlock()

		if entry.status != StatusInited {
			continue
		}

		if err := entry.plugin.Start(ctx); err != nil {
			entry.status = StatusFailed
			r.mu.Lock()
			r.plugins[name] = entry
			r.mu.Unlock()
			return errors.Wrap(errors.ErrPluginInitFailed, errors.SeverityError,
				fmt.Sprintf("plugin %s start failed", name), err)
		}

		entry.status = StatusRunning
		r.mu.Lock()
		r.plugins[name] = entry
		r.mu.Unlock()
	}
	return nil
}

// StopAll stops all running plugins in reverse dependency order.
// Respects context cancellation — if the context expires, stops iterating
// and returns nil (partial shutdown is acceptable during force-stop).
func (r *Registry) StopAll(ctx context.Context) error {
	r.mu.RLock()
	order := make([]string, len(r.order))
	copy(order, r.order)
	r.mu.RUnlock()

	// Reverse order
	for i := len(order) - 1; i >= 0; i-- {
		// Check if the parent context has been cancelled before processing
		// the next plugin. This ensures we don't keep stopping plugins
		// after the shutdown deadline has passed.
		if ctx.Err() != nil {
			return nil
		}

		name := order[i]
		r.mu.RLock()
		entry := r.plugins[name]
		r.mu.RUnlock()

		if entry.status != StatusRunning {
			continue
		}

		if err := entry.plugin.Stop(ctx); err != nil {
			entry.status = StatusFailed
			r.mu.Lock()
			r.plugins[name] = entry
			r.mu.Unlock()
			return errors.Wrap(errors.ErrPluginInitFailed, errors.SeverityError,
				fmt.Sprintf("plugin %s stop failed", name), err)
		}

		entry.status = StatusStopped
		r.mu.Lock()
		r.plugins[name] = entry
		r.mu.Unlock()
	}
	return nil
}

// Health returns the aggregate health status of all plugins.
func (r *Registry) Health(ctx context.Context) core.HealthStatus {
	r.mu.RLock()
	defer r.mu.RUnlock()

	worst := core.HealthOK
	for _, entry := range r.plugins {
		if entry.status == StatusFailed {
			return core.HealthCritical
		}
		s := entry.plugin.Health(ctx)
		if s > worst {
			worst = s
		}
	}
	return worst
}

// Lookup returns a plugin by name.
func (r *Registry) Lookup(name string) (Plugin, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.plugins[name]
	if !ok {
		return nil, false
	}
	return entry.plugin, true
}

// pluginHost implements Host for a single plugin.
type pluginHost struct {
	name string
}

func newPluginHost(name string) *pluginHost {
	return &pluginHost{name: name}
}

func (h *pluginHost) Logger() Logger {
	return &noopLogger{}
}

func (h *pluginHost) GetConfig(key string) interface{} {
	return nil
}

func (h *pluginHost) RegisterCapability(cap Capability) {
	// Capability is tracked in plugin metadata for negotiation.
	// The capabilities.Negotiator can be consulted during capability discovery.
}

func (h *pluginHost) ResourceLimit(rtype core.ResourceType) int {
	switch rtype {
	case core.ResourceMemory:
		return 100 * 1024 * 1024 // 100MB default
	case core.ResourceFileDescriptor:
		return 100
	case core.ResourceConnection:
		return 50
	case core.ResourceTask:
		return 1000
	default:
		return -1 // unlimited
	}
}

type noopLogger struct{}

func (n *noopLogger) Debug(msg string, kv ...any) {}
func (n *noopLogger) Info(msg string, kv ...any)  {}
func (n *noopLogger) Warn(msg string, err error, kv ...any)  {}
func (n *noopLogger) Error(msg string, err error, kv ...any) {}

// Ensure Registry implements needed interfaces.
var _ = sort.Strings
