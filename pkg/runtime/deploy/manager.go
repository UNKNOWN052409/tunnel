package deploy

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/automation"
	"github.com/fabric/fabric-runtime/pkg/runtime/config"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

// ──────────────────────────────────────────────
// DeploymentStatus
// ──────────────────────────────────────────────

// DeploymentStatus provides a snapshot of the current deployment state.
type DeploymentStatus struct {
	Phase        DeployPhase             `json:"phase"`
	Version      Version                 `json:"version"`
	Channel      ReleaseChannel          `json:"channel"`
	Profile      *EnvironmentProfile     `json:"profile,omitempty"`
	StartTime    time.Time               `json:"start_time"`
	Uptime       time.Duration           `json:"uptime"`
	Health       map[string]bool         `json:"health,omitempty"`
	LastUpgrade  *UpgradeResult          `json:"last_upgrade,omitempty"`
	BackupCount  int                     `json:"backup_count"`
	ActiveConfig string                  `json:"active_config,omitempty"`
	ProfileName  string                  `json:"profile_name,omitempty"`
}

// ──────────────────────────────────────────────
// DeploymentConfig
// ──────────────────────────────────────────────

// DeploymentConfig configures the DeploymentManager.
type DeploymentConfig struct {
	Version          Version
	Channel          ReleaseChannel
	ConfigPath       string
	PluginPaths      []string
	BootstrapTimeout time.Duration
	EnableAutoUpgrade bool
	AutoUpgradeChannel ReleaseChannel
	MaxBackups       int
	HealthInterval   time.Duration
	ProfileName      string
}

// DefaultDeploymentConfig returns sensible defaults.
func DefaultDeploymentConfig() DeploymentConfig {
	v, _ := ParseVersion("1.0.0")
	return DeploymentConfig{
		Version:           v,
		Channel:           ChannelDev,
		ConfigPath:        "fabric.toml",
		PluginPaths:       []string{},
		BootstrapTimeout:  30 * time.Second,
		EnableAutoUpgrade: false,
		MaxBackups:        10,
		HealthInterval:    10 * time.Second,
	}
}

// ──────────────────────────────────────────────
// HealthCheck interface (for runtime integration)
// ──────────────────────────────────────────────

// HealthChecker allows subsystems to register health checks.
type HealthChecker interface {
	RegisterCheck(name string, check func(context.Context) bool)
	Status() map[string]bool
}

// ──────────────────────────────────────────────
// Diagnosable interface (for runtime integration)
// ──────────────────────────────────────────────

// Diagnosable allows the deployment manager to be inspected by diagnostics.
func (dm *DeploymentManager) Diagnose() map[string]interface{} {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	return map[string]interface{}{
		"phase":          dm.phase.String(),
		"version":        dm.cfg.Version.String(),
		"channel":        dm.cfg.Channel.String(),
		"profile":        dm.cfg.ProfileName,
		"uptime":         time.Since(dm.startTime).String(),
		"backup_count":   len(dm.backup.ListBackups()),
		"upgrading":      dm.upgrade.IsUpgrading(),
	}
}

// ──────────────────────────────────────────────
// HealthCheck for runtime integration
// ──────────────────────────────────────────────

// Health returns the deployment manager's health status.
func (dm *DeploymentManager) Health(ctx context.Context) map[string]bool {
	status := make(map[string]bool)
	status["bootstrap"] = dm.bootstrap.Phase() == BootstrapPhaseComplete
	status["lifecycle"] = dm.lifecycle.Phase() == DeployRunning
	status["upgrade"] = !dm.upgrade.IsUpgrading()
	status["config"] = dm.configMgr != nil
	return status
}

// ──────────────────────────────────────────────
// DeploymentManager
// ──────────────────────────────────────────────

// DeploymentManager is the top-level orchestrator for all deployment operations.
// It composes all sub-managers and provides a unified API.
type DeploymentManager struct {
	mu        sync.RWMutex
	cfg       DeploymentConfig
	startTime time.Time

	// Sub-managers
	bootstrap    *BootstrapManager
	configMgr    *ConfigurationManager
	packaging    *PackageManager
	upgrade      *UpgradeManager
	backup       *BackupManager
	migration    *MigrationManager
	lifecycle    *DeployLifecycleManager

	// Runtime integration
	eventBus     *observability.EventBus
	logger       *observability.Logger
	audit        *security.AuditLog
	automation   *automation.AutomationEngine

	// Phase tracking
	phase        DeployPhase
	initialized  bool
}

// NewDeploymentManager creates a fully wired DeploymentManager.
func NewDeploymentManager(
	cfg DeploymentConfig,
	baseCfgMgr *config.Manager,
	auto *automation.AutomationEngine,
	eventBus *observability.EventBus,
	logger *observability.Logger,
	audit *security.AuditLog,
) *DeploymentManager {
	if logger == nil {
		logger = observability.NewLogger("deploy", 0, observability.NewNoopSink())
	}

	dm := &DeploymentManager{
		cfg:       cfg,
		startTime: time.Now(),
		eventBus:  eventBus,
		logger:    logger,
		audit:     audit,
		automation: auto,
		phase:     DeployNone,
		initialized: false,
	}

	// Initialize sub-managers
	dm.bootstrap = NewBootstrapManager(baseCfgMgr)
	dm.configMgr = NewConfigurationManager(baseCfgMgr)
	dm.packaging = NewPackageManager(cfg.Version, cfg.Channel)
	dm.upgrade = NewUpgradeManager(dm.packaging, cfg.Version, cfg.Channel)
	dm.backup = NewBackupManager(cfg.MaxBackups)
	dm.migration = NewMigrationManager()
	dm.lifecycle = NewDeployLifecycleManager(audit, eventBus, logger, auto)

	// Register default config profiles
	for _, profile := range DefaultProfiles() {
		_ = dm.configMgr.RegisterProfile(profile)
	}

	// Register default config schemas
	for _, schema := range DefaultSchemas() {
		_ = dm.configMgr.RegisterSchema(schema)
	}

	// Register the runtime version in the upgrade version registry
	dm.upgrade.VersionRegistry().RegisterVersion("fabric-runtime", cfg.Version)

	return dm
}

// Init performs the full deployment bootstrap sequence.
func (dm *DeploymentManager) Init(ctx context.Context) error {
	dm.mu.Lock()
	if dm.initialized {
		dm.mu.Unlock()
		return fmt.Errorf("deployment manager already initialized")
	}
	dm.mu.Unlock()

	// Detect environment
	profile := GetEnvironment()
	dm.logger.Info("deployment environment detected", "os", profile.OS.String(), "arch", profile.Arch.String())

	// Apply environment overrides
	overrideCount := dm.configMgr.ApplyEnvironmentOverrides()
	if overrideCount > 0 {
		dm.logger.Info("environment overrides applied", "count", overrideCount)
	}

	// Resolve secrets
	if errs := dm.configMgr.ResolveSecrets(); len(errs) > 0 {
		for _, err := range errs {
			dm.logger.Warn("secret resolution", err)
		}
	}

	// Run bootstrap
	opts := DefaultBootstrapOptions()
	opts.ConfigPath = dm.cfg.ConfigPath
	opts.PluginPaths = dm.cfg.PluginPaths
	opts.Timeout = dm.cfg.BootstrapTimeout

	bootstrapResult := dm.bootstrap.Bootstrap(ctx, opts)
	if !bootstrapResult.Success {
		dm.mu.Lock()
		dm.phase = DeployFailed
		dm.mu.Unlock()
		return fmt.Errorf("bootstrap failed: %s", bootstrapResult.Message)
	}

	dm.mu.Lock()
	dm.initialized = true
	dm.phase = DeployInitializing
	dm.mu.Unlock()

	dm.logger.Info("deployment initialized",
		"version", dm.cfg.Version.String(),
		"channel", dm.cfg.Channel.String())

	return nil
}

// Start transitions the deployment to running state.
func (dm *DeploymentManager) Start(ctx context.Context) error {
	return dm.lifecycle.Start(ctx)
}

// Stop gracefully shuts down the deployment.
func (dm *DeploymentManager) Stop(ctx context.Context) error {
	return dm.lifecycle.Shutdown(ctx, nil)
}

// Status returns the current deployment status.
func (dm *DeploymentManager) Status() *DeploymentStatus {
	dm.mu.RLock()
	defer dm.mu.RUnlock()

	profile := GetEnvironment()
	health := dm.Health(context.Background())

	return &DeploymentStatus{
		Phase:        dm.phase,
		Version:      dm.cfg.Version,
		Channel:      dm.cfg.Channel,
		Profile:      profile,
		StartTime:    dm.startTime,
		Uptime:       time.Since(dm.startTime),
		Health:       health,
		LastUpgrade:  dm.upgrade.LastResult(),
		BackupCount:  len(dm.backup.ListBackups()),
		ActiveConfig: dm.cfg.ConfigPath,
		ProfileName:  dm.configMgr.ActiveProfile(),
	}
}

// Config returns the deploy-level configuration manager.
func (dm *DeploymentManager) Config() *ConfigurationManager { return dm.configMgr }

// Packaging returns the package manager.
func (dm *DeploymentManager) Packaging() *PackageManager { return dm.packaging }

// Upgrade returns the upgrade manager.
func (dm *DeploymentManager) Upgrade() *UpgradeManager { return dm.upgrade }

// Backup returns the backup manager.
func (dm *DeploymentManager) Backup() *BackupManager { return dm.backup }

// Migration returns the migration manager.
func (dm *DeploymentManager) Migration() *MigrationManager { return dm.migration }

// Lifecycle returns the deploy lifecycle manager.
func (dm *DeploymentManager) Lifecycle() *DeployLifecycleManager { return dm.lifecycle }

// Bootstrap returns the bootstrap manager.
func (dm *DeploymentManager) Bootstrap() *BootstrapManager { return dm.bootstrap }

// EmitEvent sends a deployment event through the event bus.
func (dm *DeploymentManager) EmitEvent(action, detail string) {
	dm.emitEvent(action, detail)
}

// ──────────────────────────────────────────────
// Internal helpers
// ──────────────────────────────────────────────

func (dm *DeploymentManager) emitEvent(action string, detail string) {
	if dm.eventBus != nil {
		dm.eventBus.Emit(observability.Event{
			Type:      500,
			Source:    "deploy",
			Timestamp: time.Now(),
			Payload: map[string]interface{}{
				"action": action,
				"detail": detail,
			},
		})
	}
	if dm.logger != nil {
		dm.logger.Info(fmt.Sprintf("deploy: %s — %s", action, detail))
	}
}

// Ensure the automation and security imports are used
var _ = automation.AutomationEngine{}
var _ = security.AuditEvent{}
