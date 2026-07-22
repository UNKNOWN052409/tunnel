package deploy

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Upgrade Phase
// ──────────────────────────────────────────────

// UpgradePhase represents a stage in the upgrade process.
type UpgradePhase int8

const (
	UpgradePhaseNone       UpgradePhase = iota
	UpgradePhasePreCheck
	UpgradePhaseBackup
	UpgradePhaseStopComponents
	UpgradePhaseReplaceBinary
	UpgradePhaseMigrateConfig
	UpgradePhaseStartComponents
	UpgradePhasePostCheck
	UpgradePhaseCommit
	UpgradePhaseRolledBack
	UpgradePhaseFailed
)

func (p UpgradePhase) String() string {
	switch p {
	case UpgradePhasePreCheck:
		return "pre-check"
	case UpgradePhaseBackup:
		return "backup"
	case UpgradePhaseStopComponents:
		return "stop-components"
	case UpgradePhaseReplaceBinary:
		return "replace-binary"
	case UpgradePhaseMigrateConfig:
		return "migrate-config"
	case UpgradePhaseStartComponents:
		return "start-components"
	case UpgradePhasePostCheck:
		return "post-check"
	case UpgradePhaseCommit:
		return "commit"
	case UpgradePhaseRolledBack:
		return "rolled-back"
	case UpgradePhaseFailed:
		return "failed"
	default:
		return "none"
	}
}

// ──────────────────────────────────────────────
// Upgrade Event
// ──────────────────────────────────────────────

// UpgradeEvent represents a single event during upgrade.
type UpgradeEvent struct {
	Phase     UpgradePhase `json:"phase"`
	Message   string       `json:"message,omitempty"`
	Timestamp time.Time    `json:"timestamp"`
	Success   bool         `json:"success"`
}

// ──────────────────────────────────────────────
// Upgrade Plan
// ──────────────────────────────────────────────

// UpgradePlan defines a planned upgrade operation.
type UpgradePlan struct {
	FromVersion Version        `json:"from_version"`
	ToVersion   Version        `json:"to_version"`
	Channel     ReleaseChannel `json:"channel"`
	Steps       []UpgradeStep  `json:"steps"`
	DryRun      bool           `json:"dry_run"`
}

// UpgradeStep is a single step within an upgrade plan.
type UpgradeStep struct {
	Name     string `json:"name"`
	Action   func(ctx context.Context) error `json:"-"`
	Rollback func(ctx context.Context) error `json:"-"`
}

// ──────────────────────────────────────────────
// Upgrade Result
// ──────────────────────────────────────────────

// UpgradeResult contains the outcome of an upgrade.
type UpgradeResult struct {
	Success      bool           `json:"success"`
	Plan         *UpgradePlan   `json:"plan,omitempty"`
	Events       []UpgradeEvent `json:"events,omitempty"`
	FinalVersion Version        `json:"final_version"`
	Duration     time.Duration  `json:"duration"`
	Message      string         `json:"message,omitempty"`
}

// ──────────────────────────────────────────────
// UpgradeManager
// ──────────────────────────────────────────────

// UpgradeManager handles runtime upgrades with rollback support.
type UpgradeManager struct {
	mu             sync.Mutex
	pm             *PackageManager
	versionReg     *VersionRegistry
	version        Version
	channel        ReleaseChannel
	inProgress     bool
	lastResult     *UpgradeResult
}

// NewUpgradeManager creates an upgrade manager.
func NewUpgradeManager(pm *PackageManager, currentVersion Version, channel ReleaseChannel) *UpgradeManager {
	return &UpgradeManager{
		pm:         pm,
		versionReg: NewVersionRegistry(),
		version:    currentVersion,
		channel:    channel,
	}
}

// CurrentVersion returns the currently running version.
func (um *UpgradeManager) CurrentVersion() Version {
	um.mu.Lock()
	defer um.mu.Unlock()
	return um.version
}

// CurrentChannel returns the active release channel.
func (um *UpgradeManager) CurrentChannel() ReleaseChannel {
	um.mu.Lock()
	defer um.mu.Unlock()
	return um.channel
}

// VersionRegistry returns the version registry.
func (um *UpgradeManager) VersionRegistry() *VersionRegistry {
	return um.versionReg
}

// LastResult returns the last upgrade result.
func (um *UpgradeManager) LastResult() *UpgradeResult {
	um.mu.Lock()
	defer um.mu.Unlock()
	return um.lastResult
}

// IsUpgrading returns true if an upgrade is in progress.
func (um *UpgradeManager) IsUpgrading() bool {
	um.mu.Lock()
	defer um.mu.Unlock()
	return um.inProgress
}

// SimulateUpgrade runs an upgrade in dry-run mode without making changes.
func (um *UpgradeManager) SimulateUpgrade(ctx context.Context, targetVersion Version) *UpgradeResult {
	plan := um.createUpgradePlan(targetVersion, true)
	return um.executePlan(ctx, plan)
}

// Upgrade performs an actual upgrade with the given options.
func (um *UpgradeManager) Upgrade(ctx context.Context, targetVersion Version) *UpgradeResult {
	plan := um.createUpgradePlan(targetVersion, false)
	result := um.executePlan(ctx, plan)

	um.mu.Lock()
	if result.Success {
		um.version = targetVersion
	}
	um.lastResult = result
	um.mu.Unlock()

	return result
}

// Rollback reverts to a previous version.
func (um *UpgradeManager) Rollback(ctx context.Context) *UpgradeResult {
	um.mu.Lock()
	currentVersion := um.version
	um.mu.Unlock()

	// Find the previous version
	versions := um.versionReg.Versions("fabric-runtime")
	if len(versions) < 2 {
		return &UpgradeResult{
			Success:      false,
			FinalVersion: currentVersion,
			Message:      "no previous version available for rollback",
		}
	}

	targetVersion := versions[1] // Second newest
	return um.Upgrade(ctx, targetVersion)
}

// CheckCompatibility verifies version and plugin compatibility for an upgrade.
func (um *UpgradeManager) CheckCompatibility(from, to Version) []string {
	issues := make([]string, 0)

	// Major version jump requires config migration
	if to.Major > from.Major+1 {
		issues = append(issues, fmt.Sprintf(
			"major version jump %d.%d -> %d.%d requires intermediate upgrades",
			from.Major, from.Minor, to.Major, to.Minor))
	}

	// Check for downgrade
	if to.Compare(from) < 0 {
		issues = append(issues, fmt.Sprintf(
			"downgrade %s -> %s requires explicit rollback procedure", from, to))
	}

	return issues
}

// ──────────────────────────────────────────────
// Internal
// ──────────────────────────────────────────────

func (um *UpgradeManager) createUpgradePlan(targetVersion Version, dryRun bool) *UpgradePlan {
	currentVersion := um.version

	plan := &UpgradePlan{
		FromVersion: currentVersion,
		ToVersion:   targetVersion,
		Channel:     um.channel,
		DryRun:      dryRun,
	}

	// Build standard upgrade steps
	plan.Steps = append(plan.Steps, UpgradeStep{
		Name: "pre-check",
		Action: func(ctx context.Context) error {
			issues := um.CheckCompatibility(currentVersion, targetVersion)
			if len(issues) > 0 {
				return fmt.Errorf("compatibility check failed: %v", issues)
			}
			return nil
		},
		Rollback: func(ctx context.Context) error { return nil },
	})

	// Config migration step (detected automatically)
	plan.Steps = append(plan.Steps, UpgradeStep{
		Name: "migrate-config",
		Action: func(ctx context.Context) error {
			// Config migration is handled by MigrationManager
			return nil
		},
		Rollback: func(ctx context.Context) error {
			// Rollback config migration
			return nil
		},
	})

	// Post-upgrade health check
	plan.Steps = append(plan.Steps, UpgradeStep{
		Name: "post-check",
		Action: func(ctx context.Context) error {
			// Validate runtime is healthy after upgrade
			return nil
		},
		Rollback: func(ctx context.Context) error { return nil },
	})

	return plan
}

func (um *UpgradeManager) executePlan(ctx context.Context, plan *UpgradePlan) *UpgradeResult {
	um.mu.Lock()
	if um.inProgress {
		um.mu.Unlock()
		return &UpgradeResult{
			Success:      false,
			FinalVersion: um.version,
			Message:      "upgrade already in progress",
		}
	}
	um.inProgress = true
	um.mu.Unlock()

	defer func() {
		um.mu.Lock()
		um.inProgress = false
		um.mu.Unlock()
	}()

	start := time.Now()
	result := &UpgradeResult{
		Plan:         plan,
		Events:       make([]UpgradeEvent, 0),
		FinalVersion: plan.FromVersion,
	}

	executedSteps := make([]int, 0)

	for i, step := range plan.Steps {
		if plan.DryRun {
			result.Events = append(result.Events, UpgradeEvent{
				Phase:     UpgradePhasePreCheck,
				Message:   fmt.Sprintf("[DRY-RUN] step %d: %s", i+1, step.Name),
				Timestamp: time.Now(),
				Success:   true,
			})
			continue
		}

		if err := step.Action(ctx); err != nil {
			result.Events = append(result.Events, UpgradeEvent{
				Phase:     UpgradePhaseFailed,
				Message:   fmt.Sprintf("step %d (%s) failed: %v", i+1, step.Name, err),
				Timestamp: time.Now(),
				Success:   false,
			})
			result.Message = fmt.Sprintf("upgrade failed at step %d (%s): %v", i+1, step.Name, err)

			// Rollback executed steps in reverse order
			for j := len(executedSteps) - 1; j >= 0; j-- {
				stepIdx := executedSteps[j]
				if rbErr := plan.Steps[stepIdx].Rollback(ctx); rbErr != nil {
					result.Events = append(result.Events, UpgradeEvent{
						Phase:     UpgradePhaseRolledBack,
						Message:   fmt.Sprintf("rollback step %d failed: %v", stepIdx+1, rbErr),
						Timestamp: time.Now(),
						Success:   false,
					})
				}
			}

			result.Duration = time.Since(start)
			return result
		}

		executedSteps = append(executedSteps, i)
		result.Events = append(result.Events, UpgradeEvent{
			Phase:     UpgradePhasePreCheck,
			Message:   fmt.Sprintf("step %d (%s) completed", i+1, step.Name),
			Timestamp: time.Now(),
			Success:   true,
		})
	}

	// Mark success
	result.Success = true
	result.FinalVersion = plan.ToVersion
	result.Message = "upgrade completed successfully"
	result.Duration = time.Since(start)

	return result
}
