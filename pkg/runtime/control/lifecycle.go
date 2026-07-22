package control

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// LifecycleManager
// ──────────────────────────────────────────────

// LifecycleManager provides lifecycle operations for runtime components.
// All operations are dependency-aware and audited.
type LifecycleManager struct {
	cp        *ControlPlane
	audit     *security.AuditLog
}

// NewLifecycleManager creates a lifecycle manager.
func NewLifecycleManager(cp *ControlPlane, audit *security.AuditLog) *LifecycleManager {
	return &LifecycleManager{
		cp:    cp,
		audit: audit,
	}
}

// StartSequence defines the ordered startup sequence for subsystems.
// Later subsystems depend on earlier ones.
var StartSequence = []string{
	"config",
	"event-loop",
	"plugins-init",
	"scheduler",
	"plugins-start",
	"health",
}

// ShutdownSequence defines the ordered shutdown sequence (reverse of start).
var ShutdownSequence = []string{
	"health",
	"scheduler",
	"plugins-stop",
	"event-loop",
}

// GracefulShutdown performs an ordered, timed shutdown of all subsystems.
func (lm *LifecycleManager) GracefulShutdown(ctx context.Context) error {
	fr := lm.cp.runtime
	return fr.Shutdown(ctx)
}

// EmergencyShutdown forces shutdown with a hard deadline.
func (lm *LifecycleManager) EmergencyShutdown(ctx context.Context) error {
	emergencyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_ = lm.audit.Append(security.AuditEvent{
		Type:     security.AuditAuthorization,
		Action:   "lifecycle.emergency-shutdown",
		Resource: "runtime",
		Result:   "success",
		Detail:   "Emergency shutdown initiated (5s timeout)",
		Source:   "lifecycle",
	})

	return lm.cp.runtime.Shutdown(emergencyCtx)
}

// PauseComponent suspends a named component.
func (lm *LifecycleManager) PauseComponent(ctx context.Context, name string) error {
	if lm.audit != nil {
		_ = lm.audit.Append(security.AuditEvent{
			Type:     security.AuditAuthorization,
			Action:   "lifecycle.pause",
			Resource: name,
			Result:   "success",
			Source:   "lifecycle",
		})
	}

	switch name {
	case "scheduler":
		return fmt.Errorf("pause not supported for %s", name)
	case "router":
		if lm.cp == nil || lm.cp.runtime == nil || lm.cp.runtime.Router() == nil {
			return fmt.Errorf("router not enabled")
		}
		lm.cp.runtime.Router().Stop()
		return nil
	case "optimizer":
		if lm.cp == nil || lm.cp.runtime == nil || lm.cp.runtime.Optimizer() == nil {
			return fmt.Errorf("optimizer not enabled")
		}
		lm.cp.runtime.Optimizer().Stop()
		return nil
	default:
		return fmt.Errorf("unknown component: %s", name)
	}
}

// ResumeComponent resumes a paused component.
func (lm *LifecycleManager) ResumeComponent(ctx context.Context, name string) error {
	if lm.audit != nil {
		_ = lm.audit.Append(security.AuditEvent{
			Type:     security.AuditAuthorization,
			Action:   "lifecycle.resume",
			Resource: name,
			Result:   "success",
			Source:   "lifecycle",
		})
	}

	switch name {
	case "router":
		return fmt.Errorf("resume not directly supported for %s", name)
	default:
		return fmt.Errorf("unknown component: %s", name)
	}
}

// ReloadConfig triggers a configuration reload.
func (lm *LifecycleManager) ReloadConfig(ctx context.Context) error {
	if lm.cp == nil || lm.cp.runtime == nil || lm.cp.runtime.Config() == nil {
		return fmt.Errorf("runtime not available for config reload")
	}
	fr := lm.cp.runtime
	if err := fr.Config().Reload(); err != nil {
		return fmt.Errorf("config reload failed: %w", err)
	}

	if lm.audit != nil {
		_ = lm.audit.Append(security.AuditEvent{
			Type:     security.AuditConfigurationChange,
			Action:   "lifecycle.reload-config",
			Resource: "config",
			Result:   "success",
			Source:   "lifecycle",
		})
	}
	return nil
}

// ──────────────────────────────────────────────
// Component Dependency Ordering
// ──────────────────────────────────────────────

// DependencyOrder returns the startup or shutdown order of components.
func DependencyOrder(startup bool) []string {
	if startup {
		result := make([]string, len(StartSequence))
		copy(result, StartSequence)
		return result
	}
	result := make([]string, len(ShutdownSequence))
	copy(result, ShutdownSequence)
	return result
}

// TopologicalSort sorts components by dependency order.
// dependencies maps component -> components it depends on.
func TopologicalSort(names []string, dependencies map[string][]string) ([]string, error) {
	visited := make(map[string]bool)
	inStack := make(map[string]bool)
	order := make([]string, 0)

	var dfs func(name string) error
	dfs = func(name string) error {
		if inStack[name] {
			return fmt.Errorf("cycle detected involving %s", name)
		}
		if visited[name] {
			return nil
		}
		visited[name] = true
		inStack[name] = true

		for _, dep := range dependencies[name] {
			if err := dfs(dep); err != nil {
				return err
			}
		}
		inStack[name] = false
		order = append(order, name)
		return nil
	}

	for _, name := range names {
		if !visited[name] {
			if err := dfs(name); err != nil {
				return nil, err
			}
		}
	}

	// Deduplicate (DFS post-order gives dependencies first, which is the correct order)
	seen := make(map[string]bool)
	filtered := make([]string, 0, len(order))
	for _, n := range order {
		if !seen[n] {
			seen[n] = true
			filtered = append(filtered, n)
		}
	}

	return filtered, nil
}

// SortSubsystems returns subsystem names in dependency order.
func SortSubsystems(names []string) ([]string, error) {
	// Built-in dependency graph
	deps := map[string][]string{
		"config":      {},
		"event-loop":  {"config"},
		"plugins":     {"config", "event-loop"},
		"scheduler":   {"config", "plugins"},
		"router":      {"config"},
		"optimizer":   {"config"},
		"knowledge":   {"config"},
		"resilience":  {"config", "scheduler"},
		"orchestration": {"config", "scheduler"},
		"federation":  {"config"},
		"health":      {"config", "scheduler"},
	}
	return TopologicalSort(names, deps)
}

// ──────────────────────────────────────────────
// Time constants
// ──────────────────────────────────────────────

const (
	DefaultShutdownTimeout = 30 * time.Second
	EmergencyShutdownTimeout = 5 * time.Second
	DrainTimeout           = 10 * time.Second
	PluginStopTimeout      = 5 * time.Second
	EventLoopStopTimeout   = 5 * time.Second
)

// Ensure sort import is used
var _ = sort.Strings
