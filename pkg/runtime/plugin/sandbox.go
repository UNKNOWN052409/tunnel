package plugin

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// Plugin Sandbox & Resource Management
// ──────────────────────────────────────────────

// ResourceUsage tracks resource consumption for a plugin.
type ResourceUsage struct {
	MemoryBytes    int64         `json:"memory_bytes"`
	CPUAccumulated time.Duration `json:"cpu_accumulated"`
	Connections    int32         `json:"connections"`
	FileDescriptors int32        `json:"file_descriptors"`
	Goroutines     int32         `json:"goroutines"`
}

// ResourceManager tracks and enforces resource limits for plugins.
type ResourceManager struct {
	mu      sync.RWMutex
	usage   map[string]*resourceTracker
	limits  map[string]ResourceLimits
	actions map[string]SandboxAction
}

// ResourceLimits defines maximum resource usage for a plugin.
type ResourceLimits struct {
	MaxMemoryBytes    int64 `json:"max_memory_bytes"`
	MaxConnections    int32 `json:"max_connections"`
	MaxFileDescriptors int32 `json:"max_file_descriptors"`
	MaxGoroutines     int32 `json:"max_goroutines"`
}

// DefaultResourceLimits returns sensible default limits.
func DefaultResourceLimits() ResourceLimits {
	return ResourceLimits{
		MaxMemoryBytes:    100 * 1024 * 1024, // 100MB
		MaxConnections:    50,
		MaxFileDescriptors: 100,
		MaxGoroutines:     50,
	}
}

type resourceTracker struct {
	usage ResourceUsage
	limit ResourceLimits
}

// NewResourceManager creates a resource manager.
func NewResourceManager() *ResourceManager {
	return &ResourceManager{
		usage:   make(map[string]*resourceTracker),
		limits:  make(map[string]ResourceLimits),
		actions: make(map[string]SandboxAction),
	}
}

// RegisterPlugin sets up resource tracking for a plugin.
func (rm *ResourceManager) RegisterPlugin(name string, limits ResourceLimits) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.usage[name] = &resourceTracker{
		limit: limits,
	}
	rm.limits[name] = limits
	rm.actions[name] = ActionWarn // default: warn on violation
}

// SetAction sets the action taken when a resource limit is exceeded.
func (rm *ResourceManager) SetAction(name string, action SandboxAction) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	rm.actions[name] = action
}

// TrackMemory records memory allocation by a plugin.
func (rm *ResourceManager) TrackMemory(name string, delta int64) error {
	rm.mu.RLock()
	tracker, exists := rm.usage[name]
	rm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("plugin %s not registered", name)
	}

	newVal := atomic.AddInt64(&tracker.usage.MemoryBytes, delta)
	limit := tracker.limit.MaxMemoryBytes

	if limit > 0 && newVal > limit {
		action := rm.getAction(name)
		return rm.handleViolation(name, action, fmt.Sprintf(
			"memory limit exceeded: %d > %d", newVal, limit))
	}
	return nil
}

// TrackCPU records CPU time used by a plugin.
func (rm *ResourceManager) TrackCPU(name string, delta time.Duration) {
	rm.mu.RLock()
	tracker, exists := rm.usage[name]
	rm.mu.RUnlock()

	if exists {
		atomic.AddInt64((*int64)(&tracker.usage.CPUAccumulated), int64(delta))
	}
}

// TrackConnection records a connection open/close (+1/-1).
func (rm *ResourceManager) TrackConnection(name string, delta int32) error {
	rm.mu.RLock()
	tracker, exists := rm.usage[name]
	rm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("plugin %s not registered", name)
	}

	newVal := atomic.AddInt32(&tracker.usage.Connections, delta)
	limit := tracker.limit.MaxConnections

	if limit > 0 && newVal > limit {
		action := rm.getAction(name)
		return rm.handleViolation(name, action, fmt.Sprintf(
			"connection limit exceeded: %d > %d", newVal, limit))
	}
	return nil
}

// GetUsage returns the current resource usage for a plugin.
func (rm *ResourceManager) GetUsage(name string) (ResourceUsage, error) {
	rm.mu.RLock()
	tracker, exists := rm.usage[name]
	rm.mu.RUnlock()

	if !exists {
		return ResourceUsage{}, fmt.Errorf("plugin %s not registered", name)
	}

	return ResourceUsage{
		MemoryBytes:     atomic.LoadInt64(&tracker.usage.MemoryBytes),
		CPUAccumulated: time.Duration(atomic.LoadInt64((*int64)(&tracker.usage.CPUAccumulated))),
		Connections:    atomic.LoadInt32(&tracker.usage.Connections),
		FileDescriptors: atomic.LoadInt32(&tracker.usage.FileDescriptors),
		Goroutines:     atomic.LoadInt32(&tracker.usage.Goroutines),
	}, nil
}

// AllUsage returns resource usage for all tracked plugins.
func (rm *ResourceManager) AllUsage() map[string]ResourceUsage {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	result := make(map[string]ResourceUsage)
	for name := range rm.usage {
		u, err := rm.GetUsage(name)
		if err == nil {
			result[name] = u
		}
	}
	return result
}

// UnregisterPlugin removes resource tracking for a plugin.
func (rm *ResourceManager) UnregisterPlugin(name string) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	delete(rm.usage, name)
	delete(rm.limits, name)
	delete(rm.actions, name)
}

func (rm *ResourceManager) getAction(name string) SandboxAction {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	if a, ok := rm.actions[name]; ok {
		return a
	}
	return ActionWarn
}

func (rm *ResourceManager) handleViolation(name string, action SandboxAction, msg string) error {
	switch action {
	case ActionWarn:
		return fmt.Errorf("RESOURCE_WARN: %s: %s", name, msg)
	case ActionThrottle:
		return fmt.Errorf("RESOURCE_THROTTLE: %s: %s", name, msg)
	case ActionTerminate:
		return fmt.Errorf("RESOURCE_TERMINATE: %s: %s", name, msg)
	default:
		return fmt.Errorf("RESOURCE_VIOLATION: %s: %s", name, msg)
	}
}

// ──────────────────────────────────────────────
// Sandbox Actions
// ──────────────────────────────────────────────

// SandboxAction defines what happens when a sandbox limit is exceeded.
type SandboxAction int8

const (
	ActionWarn      SandboxAction = iota // Log a warning, allow operation
	ActionThrottle                       // Return error, caller should back off
	ActionTerminate                      // Return fatal error, plugin should be stopped
)

func (a SandboxAction) String() string {
	switch a {
	case ActionWarn:
		return "WARN"
	case ActionThrottle:
		return "THROTTLE"
	case ActionTerminate:
		return "TERMINATE"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// PluginMonitor
// ──────────────────────────────────────────────

// PluginMonitor periodically checks plugin health and resource usage.
type PluginMonitor struct {
	rm       *ResourceManager
	registry *Registry
	interval time.Duration
	done     chan struct{}
	wg       sync.WaitGroup
	alerts   []func(name string, alert string)
	mu       sync.RWMutex
}

// NewPluginMonitor creates a plugin monitor.
func NewPluginMonitor(rm *ResourceManager, registry *Registry, interval time.Duration) *PluginMonitor {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &PluginMonitor{
		rm:       rm,
		registry: registry,
		interval: interval,
		done:     make(chan struct{}),
	}
}

// AddAlertHandler registers a function called on resource violations.
func (pm *PluginMonitor) AddAlertHandler(fn func(name string, alert string)) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.alerts = append(pm.alerts, fn)
}

// Start begins periodic monitoring.
func (pm *PluginMonitor) Start(ctx context.Context) {
	pm.wg.Add(1)
	go func() {
		defer pm.wg.Done()
		ticker := time.NewTicker(pm.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				pm.checkAll(ctx)
			case <-pm.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop terminates monitoring.
func (pm *PluginMonitor) Stop() {
	close(pm.done)
	pm.wg.Wait()
}

func (pm *PluginMonitor) checkAll(ctx context.Context) {
	usage := pm.rm.AllUsage()
	for name, u := range usage {
		// Check health
		plug, ok := pm.registry.Lookup(name)
		if ok {
			health := plug.Health(ctx)
			if health == core.HealthCritical {
				pm.fireAlert(name, fmt.Sprintf("plugin health is CRITICAL"))
			}
		}

		// Check resource thresholds (>80% of limit)
		pm.mu.RLock()
		limits := pm.rm.limits
		_ = limits
		pm.mu.RUnlock()

		tracker, hasTracker := pm.rm.usage[name]
		if hasTracker {
			limit := tracker.limit
			if limit.MaxMemoryBytes > 0 && u.MemoryBytes > limit.MaxMemoryBytes*80/100 {
				pm.fireAlert(name, fmt.Sprintf(
					"memory usage at %d%% of limit", u.MemoryBytes*100/limit.MaxMemoryBytes))
			}
		}
	}
}

func (pm *PluginMonitor) fireAlert(name string, alert string) {
	pm.mu.RLock()
	alerts := pm.alerts
	pm.mu.RUnlock()

	for _, fn := range alerts {
		fn(name, alert)
	}
}

// ──────────────────────────────────────────────
// PermissionGuard
// ──────────────────────────────────────────────

// PermissionGuard wraps runtime security components for plugin permission checks.
type PermissionGuard struct {
	identityProvider *security.IdentityProvider
	accessController *security.AccessController
}

// NewPermissionGuard creates a permission guard.
func NewPermissionGuard(ip *security.IdentityProvider, ac *security.AccessController) *PermissionGuard {
	return &PermissionGuard{
		identityProvider: ip,
		accessController: ac,
	}
}

// CheckPermission checks whether a plugin identity can perform an action on a resource.
func (pg *PermissionGuard) CheckPermission(identityID string, action, resource string, ctxAttrs map[string]string) error {
	if pg.accessController == nil {
		return nil // no access control configured
	}
	if pg.identityProvider == nil {
		return nil
	}

	ident := pg.identityProvider.Get(security.IdentityID(identityID))
	if ident == nil {
		return fmt.Errorf("identity %s not found", identityID)
	}

	if !ident.IsValid() {
		return fmt.Errorf("identity %s is not valid (expired, revoked, or suspended)", identityID)
	}

	return pg.accessController.CheckAccess(
		ident.ID,
		security.Action(action),
		security.Resource(resource),
		ctxAttrs,
	)
}

// Ensure core is used.
var _ = core.HealthOK
