package deploy

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Migration Kind
// ──────────────────────────────────────────────

// MigrationKind classifies the type of migration.
type MigrationKind int8

const (
	MigrationConfig MigrationKind = iota
	MigrationVersion
	MigrationSchema
	MigrationPlugin
	MigrationCluster
	MigrationPlatform
)

func (k MigrationKind) String() string {
	switch k {
	case MigrationConfig:
		return "config"
	case MigrationVersion:
		return "version"
	case MigrationSchema:
		return "schema"
	case MigrationPlugin:
		return "plugin"
	case MigrationCluster:
		return "cluster"
	case MigrationPlatform:
		return "platform"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// Migration Step
// ──────────────────────────────────────────────

// MigrationStep defines a single migration operation with rollback.
type MigrationStep struct {
	Name        string                          `json:"name"`
	Kind        MigrationKind                   `json:"kind"`
	Description string                          `json:"description,omitempty"`
	Version     Version                         `json:"version"`
	Up          func(ctx context.Context) error `json:"-"`
	Down        func(ctx context.Context) error `json:"-"` // Rollback
}

// ──────────────────────────────────────────────
// Migration Plan
// ──────────────────────────────────────────────

// MigrationPlan defines a complete migration with steps.
type MigrationPlan struct {
	Name        string          `json:"name"`
	FromVersion Version         `json:"from_version"`
	ToVersion   Version         `json:"to_version"`
	Kind        MigrationKind   `json:"kind"`
	Steps       []MigrationStep `json:"steps"`
}

// ──────────────────────────────────────────────
// Migration Result
// ──────────────────────────────────────────────

// MigrationResult contains the outcome of a migration.
type MigrationResult struct {
	Success      bool           `json:"success"`
	Plan         *MigrationPlan `json:"plan,omitempty"`
	AppliedSteps []string       `json:"applied_steps,omitempty"`
	Duration     time.Duration  `json:"duration"`
	Message      string         `json:"message,omitempty"`
}

// ──────────────────────────────────────────────
// MigrationManager
// ──────────────────────────────────────────────

// MigrationManager handles versioned migrations with rollback support.
type MigrationManager struct {
	mu             sync.Mutex
	migrations     []MigrationStep
	applied        map[string]bool    // "name@version" -> applied
	versionTracker map[string]Version // component -> current schema version
}

// NewMigrationManager creates a migration manager.
func NewMigrationManager() *MigrationManager {
	return &MigrationManager{
		migrations:     make([]MigrationStep, 0),
		applied:        make(map[string]bool),
		versionTracker: make(map[string]Version),
	}
}

// RegisterMigration adds a migration step.
func (mm *MigrationManager) RegisterMigration(step MigrationStep) error {
	if step.Name == "" {
		return fmt.Errorf("migration step name cannot be empty")
	}
	if step.Up == nil {
		return fmt.Errorf("migration step %s has no Up function", step.Name)
	}

	mm.mu.Lock()
	defer mm.mu.Unlock()

	key := mm.stepKey(step.Name, step.Version)
	if _, exists := mm.applied[key]; exists {
		return fmt.Errorf("migration %s already applied", key)
	}

	// Insert in version order
	mm.migrations = append(mm.migrations, step)
	sort.Slice(mm.migrations, func(i, j int) bool {
		vi := mm.migrations[i].Version
		vj := mm.migrations[j].Version
		if cmp := vi.Compare(vj); cmp != 0 {
			return cmp < 0
		}
		return mm.migrations[i].Name < mm.migrations[j].Name
	})

	return nil
}

// PendingMigrations returns migrations not yet applied and within target version, sorted.
func (mm *MigrationManager) PendingMigrations(targetVersion Version) []MigrationStep {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	pending := make([]MigrationStep, 0)
	for _, step := range mm.migrations {
		key := mm.stepKey(step.Name, step.Version)
		if !mm.applied[key] && step.Version.Compare(targetVersion) <= 0 {
			pending = append(pending, step)
		}
	}
	return pending
}

// Migrate runs all pending migrations up to the target version.
// If dryRun is true, no changes are applied.
func (mm *MigrationManager) Migrate(ctx context.Context, targetVersion Version, dryRun bool) *MigrationResult {
	pending := mm.PendingMigrations(targetVersion)
	if len(pending) == 0 {
		return &MigrationResult{
			Success: true,
			Message: "no pending migrations",
		}
	}

	result := &MigrationResult{
		Plan: &MigrationPlan{
			Name:      fmt.Sprintf("migrate-to-%s", targetVersion),
			ToVersion: targetVersion,
			Steps:     pending,
		},
		AppliedSteps: make([]string, 0),
	}

	start := time.Now()

	for _, step := range pending {
		if dryRun {
			result.AppliedSteps = append(result.AppliedSteps,
				fmt.Sprintf("[DRY-RUN] %s@%s (%s)", step.Name, step.Version, step.Description))
			continue
		}

		if err := step.Up(ctx); err != nil {
			// Rollback on failure
			mm.rollbackApplied(ctx, result.AppliedSteps)
			result.Success = false
			result.Message = fmt.Sprintf("migration %s@%s failed: %v", step.Name, step.Version, err)
			result.Duration = time.Since(start)
			return result
		}

		// Mark as applied
		key := mm.stepKey(step.Name, step.Version)
		mm.mu.Lock()
		mm.applied[key] = true
		mm.versionTracker[step.Name] = step.Version
		mm.mu.Unlock()

		result.AppliedSteps = append(result.AppliedSteps,
			fmt.Sprintf("%s@%s (%s)", step.Name, step.Version, step.Description))
	}

	result.Success = true
	result.Message = fmt.Sprintf("migrated to %s (%d steps)", targetVersion, len(pending))
	result.Duration = time.Since(start)
	return result
}

// RollbackToVersion reverts all migrations after the given version.
func (mm *MigrationManager) RollbackToVersion(ctx context.Context, targetVersion Version) *MigrationResult {
	mm.mu.Lock()
	// Collect applied steps after targetVersion
	toRollback := make([]MigrationStep, 0)
	for _, step := range mm.migrations {
		key := mm.stepKey(step.Name, step.Version)
		if mm.applied[key] && step.Version.Compare(targetVersion) > 0 {
			toRollback = append(toRollback, step)
		}
	}
	mm.mu.Unlock()

	if len(toRollback) == 0 {
		return &MigrationResult{
			Success: true,
			Message: "no migrations to rollback",
		}
	}

	result := &MigrationResult{
		AppliedSteps: make([]string, 0),
	}

	// Rollback in reverse order (newest first)
	for i := len(toRollback) - 1; i >= 0; i-- {
		step := toRollback[i]
		if step.Down == nil {
			continue
		}

		if err := step.Down(ctx); err != nil {
			result.Success = false
			result.Message = fmt.Sprintf("rollback %s@%s failed: %v", step.Name, step.Version, err)
			return result
		}

		key := mm.stepKey(step.Name, step.Version)
		mm.mu.Lock()
		delete(mm.applied, key)
		mm.mu.Unlock()

		result.AppliedSteps = append(result.AppliedSteps,
			fmt.Sprintf("rollback %s@%s", step.Name, step.Version))
	}

	result.Success = true
	result.Message = fmt.Sprintf("rolled back %d migrations to %s", len(toRollback), targetVersion)
	return result
}

// AppliedMigrations returns the list of applied migration keys.
func (mm *MigrationManager) AppliedMigrations() []string {
	mm.mu.Lock()
	defer mm.mu.Unlock()
	keys := make([]string, 0, len(mm.applied))
	for k := range mm.applied {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// CurrentVersion returns the highest applied schema version for a component.
func (mm *MigrationManager) CurrentVersion(component string) (Version, bool) {
	mm.mu.Lock()
	defer mm.mu.Unlock()
	v, ok := mm.versionTracker[component]
	return v, ok
}

// ──────────────────────────────────────────────
// Internal
// ──────────────────────────────────────────────

func (mm *MigrationManager) stepKey(name string, version Version) string {
	return fmt.Sprintf("%s@%s", name, version)
}

func (mm *MigrationManager) rollbackApplied(ctx context.Context, applied []string) {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	for _, key := range applied {
		delete(mm.applied, key)
	}
}
