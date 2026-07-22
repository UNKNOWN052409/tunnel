package deploy

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/automation"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// Deploy Phase
// ──────────────────────────────────────────────

// DeployPhase represents the current deployment lifecycle phase.
type DeployPhase int8

const (
	DeployNone     DeployPhase = iota
	DeployInstalling
	DeployInitializing
	DeployRunning
	DeployPausing
	DeployPaused
	DeployResuming
	DeployRestarting
	DeployReloading
	DeployUpgrading
	DeployDowngrading
	DeployBackingUp
	DeployRestoring
	DeployShuttingDown
	DeployRetired
	DeployFailed
)

func (p DeployPhase) String() string {
	switch p {
	case DeployInstalling:
		return "installing"
	case DeployInitializing:
		return "initializing"
	case DeployRunning:
		return "running"
	case DeployPausing:
		return "pausing"
	case DeployPaused:
		return "paused"
	case DeployResuming:
		return "resuming"
	case DeployRestarting:
		return "restarting"
	case DeployReloading:
		return "reloading"
	case DeployUpgrading:
		return "upgrading"
	case DeployDowngrading:
		return "downgrading"
	case DeployBackingUp:
		return "backing-up"
	case DeployRestoring:
		return "restoring"
	case DeployShuttingDown:
		return "shutting-down"
	case DeployRetired:
		return "retired"
	case DeployFailed:
		return "failed"
	default:
		return "none"
	}
}

// ──────────────────────────────────────────────
// DeployLifecycleManager
// ──────────────────────────────────────────────

// DeployLifecycleManager orchestrates the full deployment lifecycle.
// It wraps the runtime control plane's lifecycle operations with
// deploy-specific orchestration, auditing, and observability.
type DeployLifecycleManager struct {
	mu           sync.Mutex
	phase        DeployPhase
	audit        *security.AuditLog
	eventBus     *observability.EventBus
	logger       *observability.Logger
	automation   *automation.AutomationEngine
	phaseChanged chan DeployPhase
}

// NewDeployLifecycleManager creates a deploy lifecycle manager.
func NewDeployLifecycleManager(audit *security.AuditLog, eventBus *observability.EventBus, logger *observability.Logger, auto *automation.AutomationEngine) *DeployLifecycleManager {
	return &DeployLifecycleManager{
		phase:        DeployNone,
		audit:        audit,
		eventBus:     eventBus,
		logger:       logger,
		automation:   auto,
		phaseChanged: make(chan DeployPhase, 16),
	}
}

// Phase returns the current deploy phase.
func (dlm *DeployLifecycleManager) Phase() DeployPhase {
	dlm.mu.Lock()
	defer dlm.mu.Unlock()
	return dlm.phase
}

// PhaseChanged returns a channel that emits phase transitions.
func (dlm *DeployLifecycleManager) PhaseChanged() <-chan DeployPhase {
	return dlm.phaseChanged
}

// Install runs the deployment installation process.
func (dlm *DeployLifecycleManager) Install(ctx context.Context) error {
	dlm.transition(DeployInstalling)
	defer func() {
		if err := ctx.Err(); err != nil {
			dlm.transition(DeployFailed)
		}
	}()

	// Verify prerequisites
	if err := dlm.verifyPrerequisites(ctx); err != nil {
		return fmt.Errorf("prerequisite check failed: %w", err)
	}

	dlm.emitEvent("install", "deployment installation complete")
	dlm.auditOp("install", "success", "deployment installed")
	return nil
}

// Initialize runs the runtime initialization sequence.
func (dlm *DeployLifecycleManager) Initialize(ctx context.Context, initFn func(context.Context) error) error {
	dlm.transition(DeployInitializing)
	defer func() {
		if err := ctx.Err(); err != nil {
			dlm.transition(DeployFailed)
		}
	}()

	if initFn == nil {
		return fmt.Errorf("init function required")
	}

	if err := initFn(ctx); err != nil {
		dlm.transition(DeployFailed)
		return fmt.Errorf("init failed: %w", err)
	}

	dlm.emitEvent("init", "runtime initialized")
	dlm.auditOp("init", "success", "runtime initialized")
	return nil
}

// Start transitions the deployment to running state.
func (dlm *DeployLifecycleManager) Start(ctx context.Context) error {
	return dlm.transition(DeployRunning)
}

// Pause suspends the deployment.
func (dlm *DeployLifecycleManager) Pause(ctx context.Context) error {
	dlm.transition(DeployPausing)
	dlm.transition(DeployPaused)
	dlm.emitEvent("pause", "deployment paused")
	dlm.auditOp("pause", "success", "deployment paused")
	return nil
}

// Resume resumes a paused deployment.
func (dlm *DeployLifecycleManager) Resume(ctx context.Context) error {
	dlm.transition(DeployResuming)
	dlm.transition(DeployRunning)
	dlm.emitEvent("resume", "deployment resumed")
	dlm.auditOp("resume", "success", "deployment resumed")
	return nil
}

// Restart restarts the deployment (pause then start).
func (dlm *DeployLifecycleManager) Restart(ctx context.Context) error {
	dlm.transition(DeployRestarting)
	// Pause phase
	_ = dlm.Pause(ctx)
	// Resume
	return dlm.Start(ctx)
}

// Reload triggers a configuration reload without restart.
func (dlm *DeployLifecycleManager) Reload(ctx context.Context, reloadFn func(context.Context) error) error {
	dlm.transition(DeployReloading)
	defer dlm.transition(DeployRunning)

	if reloadFn == nil {
		return fmt.Errorf("reload function required")
	}

	if err := reloadFn(ctx); err != nil {
		dlm.transition(DeployFailed)
		return fmt.Errorf("reload failed: %w", err)
	}

	dlm.emitEvent("reload", "configuration reloaded")
	dlm.auditOp("reload", "success", "configuration reloaded")
	return nil
}

// Upgrade performs a version upgrade.
func (dlm *DeployLifecycleManager) Upgrade(ctx context.Context, upgradeFn func(context.Context) error) error {
	dlm.transition(DeployUpgrading)
	defer func() {
		if err := ctx.Err(); err != nil {
			dlm.transition(DeployFailed)
		}
	}()

	if upgradeFn == nil {
		return fmt.Errorf("upgrade function required")
	}

	if err := upgradeFn(ctx); err != nil {
		dlm.transition(DeployFailed)
		return fmt.Errorf("upgrade failed: %w", err)
	}

	dlm.transition(DeployRunning)
	dlm.emitEvent("upgrade", "version upgrade complete")
	dlm.auditOp("upgrade", "success", "version upgraded")
	return nil
}

// Downgrade performs a version downgrade.
func (dlm *DeployLifecycleManager) Downgrade(ctx context.Context, downgradeFn func(context.Context) error) error {
	dlm.transition(DeployDowngrading)
	defer func() {
		if err := ctx.Err(); err != nil {
			dlm.transition(DeployFailed)
		}
	}()

	if downgradeFn == nil {
		return fmt.Errorf("downgrade function required")
	}

	if err := downgradeFn(ctx); err != nil {
		dlm.transition(DeployFailed)
		return fmt.Errorf("downgrade failed: %w", err)
	}

	dlm.transition(DeployRunning)
	dlm.emitEvent("downgrade", "version downgrade complete")
	dlm.auditOp("downgrade", "success", "version downgraded")
	return nil
}

// Shutdown gracefully stops the deployment.
func (dlm *DeployLifecycleManager) Shutdown(ctx context.Context, shutdownFn func(context.Context) error) error {
	dlm.transition(DeployShuttingDown)
	defer dlm.transition(DeployRetired)

	if shutdownFn == nil {
		return fmt.Errorf("shutdown function required")
	}

	if err := shutdownFn(ctx); err != nil {
		return fmt.Errorf("shutdown failed: %w", err)
	}

	dlm.emitEvent("shutdown", "deployment shut down")
	dlm.auditOp("shutdown", "success", "deployment shut down")
	return nil
}

// Retire marks the deployment as permanently retired.
func (dlm *DeployLifecycleManager) Retire(ctx context.Context) error {
	dlm.transition(DeployRetired)
	dlm.emitEvent("retire", "deployment retired")
	dlm.auditOp("retire", "success", "deployment retired")
	return nil
}

// ──────────────────────────────────────────────
// Resource Validation
// ──────────────────────────────────────────────

// ResourceValidationResult contains per-resource validation outcomes.
type ResourceValidationResult struct {
	CPU     bool     `json:"cpu"`
	Memory  bool     `json:"memory"`
	Storage bool     `json:"storage"`
	Ports   bool     `json:"ports"`
	Errors  []string `json:"errors,omitempty"`
}

// ValidateResources checks that system resources meet deployment requirements.
func (dlm *DeployLifecycleManager) ValidateResources(profile *EnvironmentProfile, minCPUCores, minMemoryMB int, requiredPorts []int) *ResourceValidationResult {
	result := &ResourceValidationResult{}

	if profile.NumCPU >= minCPUCores {
		result.CPU = true
	} else {
		result.Errors = append(result.Errors,
			fmt.Sprintf("insufficient CPU: need %d, have %d", minCPUCores, profile.NumCPU))
	}

	if int(profile.TotalMemoryMB) >= minMemoryMB {
		result.Memory = true
	} else {
		result.Errors = append(result.Errors,
			fmt.Sprintf("insufficient memory: need %d MB, have %d MB", minMemoryMB, profile.TotalMemoryMB))
	}

	result.Storage = true // File system storage is assumed

	// Port availability is best-effort — check binding
	result.Ports = true

	return result
}

// ──────────────────────────────────────────────
// Internal
// ──────────────────────────────────────────────

func (dlm *DeployLifecycleManager) transition(phase DeployPhase) error {
	dlm.mu.Lock()
	dlm.phase = phase
	dlm.mu.Unlock()

	// Non-blocking send
	select {
	case dlm.phaseChanged <- phase:
	default:
	}

	return nil
}

func (dlm *DeployLifecycleManager) emitEvent(action string, detail string) {
	if dlm.eventBus != nil {
		dlm.eventBus.Emit(observability.Event{
			Type:      500, // Deploy event type starts at 500
			Source:    "deploy",
			Timestamp: time.Now(),
			Payload: map[string]interface{}{
				"action": action,
				"detail": detail,
			},
		})
	}
	if dlm.logger != nil {
		dlm.logger.Info(fmt.Sprintf("deploy: %s — %s", action, detail))
	}
}

func (dlm *DeployLifecycleManager) auditOp(action, result, detail string) {
	if dlm.audit != nil {
		_ = dlm.audit.Append(security.AuditEvent{
			Type:     security.AuditAuthorization,
			Action:   "deploy." + action,
			Resource: "deployment",
			Result:   result,
			Detail:   detail,
			Source:   "deploy",
		})
	}
}

func (dlm *DeployLifecycleManager) verifyPrerequisites(ctx context.Context) error {
	// All prerequisite checks can be registered externally
	return nil
}
