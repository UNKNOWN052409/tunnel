package deploy

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/config"
)

// ──────────────────────────────────────────────
// Bootstrap Phases
// ──────────────────────────────────────────────

// BootstrapPhase represents a stage in the bootstrap process.
type BootstrapPhase int8

const (
	BootstrapPhaseNone          BootstrapPhase = iota
	BootstrapPhaseConfigLoad
	BootstrapPhaseConfigValidate
	BootstrapPhaseDependencyCheck
	BootstrapPhasePluginDiscovery
	BootstrapPhaseHealthCheck
	BootstrapPhaseInit
	BootstrapPhaseComplete
	BootstrapPhaseFailed
)

func (p BootstrapPhase) String() string {
	switch p {
	case BootstrapPhaseConfigLoad:
		return "config-load"
	case BootstrapPhaseConfigValidate:
		return "config-validate"
	case BootstrapPhaseDependencyCheck:
		return "dependency-check"
	case BootstrapPhasePluginDiscovery:
		return "plugin-discovery"
	case BootstrapPhaseHealthCheck:
		return "health-check"
	case BootstrapPhaseInit:
		return "init"
	case BootstrapPhaseComplete:
		return "complete"
	case BootstrapPhaseFailed:
		return "failed"
	default:
		return "none"
	}
}

// ──────────────────────────────────────────────
// Bootstrap Checkpoint
// ──────────────────────────────────────────────

// BootstrapCheckpoint records progress for rollback support.
type BootstrapCheckpoint struct {
	Phase     BootstrapPhase `json:"phase"`
	Timestamp time.Time      `json:"timestamp"`
	Message   string         `json:"message,omitempty"`
}

// ──────────────────────────────────────────────
// BootstrapResult
// ──────────────────────────────────────────────

// BootstrapResult contains the outcome of bootstrap.
type BootstrapResult struct {
	Success      bool                 `json:"success"`
	Phase        BootstrapPhase       `json:"phase"`
	Checkpoints  []BootstrapCheckpoint `json:"checkpoints,omitempty"`
	Message      string               `json:"message,omitempty"`
	Errors       []string             `json:"errors,omitempty"`
	Duration     time.Duration        `json:"duration"`
	Profile      *EnvironmentProfile  `json:"profile,omitempty"`
}

// ──────────────────────────────────────────────
// BootstrapOptions
// ──────────────────────────────────────────────

// BootstrapOptions configures the bootstrap process.
type BootstrapOptions struct {
	ConfigPath      string
	PluginPaths     []string
	SkipHealthCheck bool
	Timeout         time.Duration
	Force           bool // Skip validation errors
}

// DefaultBootstrapOptions returns sensible defaults.
func DefaultBootstrapOptions() BootstrapOptions {
	return BootstrapOptions{
		ConfigPath:  "",
		PluginPaths: []string{},
		Timeout:     30 * time.Second,
		Force:       false,
	}
}

// ──────────────────────────────────────────────
// Dependency Check
// ──────────────────────────────────────────────

// DependencyCheck verifies that required system dependencies exist.
type DependencyCheck struct {
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Found    bool   `json:"found"`
	Error    string `json:"error,omitempty"`
}

// RunDependencyChecks performs dependency verification.
func RunDependencyChecks(profile *EnvironmentProfile) []DependencyCheck {
	checks := make([]DependencyCheck, 0)

	// OS check
	checks = append(checks, DependencyCheck{
		Name:     "operating-system",
		Required: true,
		Found:    profile.OS != OSUnknown,
	})

	// Architecture check
	checks = append(checks, DependencyCheck{
		Name:     "architecture",
		Required: true,
		Found:    profile.Arch != ArchUnknown,
	})

	// CPU check
	checks = append(checks, DependencyCheck{
		Name:     "cpu",
		Required: true,
		Found:    profile.NumCPU > 0,
	})

	// Memory check
	checks = append(checks, DependencyCheck{
		Name:     "memory",
		Required: true,
		Found:    profile.TotalMemoryMB > 0,
	})

	// Check for AES-NI if available (crypto operations)
	hasAES := false
	for _, f := range profile.CPUFeatures {
		if f == CPUFeatureAES {
			hasAES = true
			break
		}
	}
	if profile.Arch == ArchAMD64 {
		checks = append(checks, DependencyCheck{
			Name:     "aes-ni",
			Required: false,
			Found:    hasAES,
			Error:    "AES-NI not available, crypto performance may be reduced",
		})
	}

	return checks
}

// ──────────────────────────────────────────────
// Bootstrap Manager
// ──────────────────────────────────────────────

// BootstrapManager manages the runtime bootstrap process.
type BootstrapManager struct {
	mu           sync.Mutex
	phase        BootstrapPhase
	checkpoints  []BootstrapCheckpoint
	errors       []string
	profile      *EnvironmentProfile
	configMgr    *config.Manager
	options      BootstrapOptions
}

// NewBootstrapManager creates a bootstrap manager.
func NewBootstrapManager(cfgMgr *config.Manager) *BootstrapManager {
	return &BootstrapManager{
		phase:       BootstrapPhaseNone,
		checkpoints: make([]BootstrapCheckpoint, 0),
		errors:      make([]string, 0),
		configMgr:   cfgMgr,
		options:     DefaultBootstrapOptions(),
	}
}

// Bootstrap runs the full bootstrap process and returns the result.
// This is the primary entry point for runtime initialization.
func (bm *BootstrapManager) Bootstrap(ctx context.Context, opts BootstrapOptions) *BootstrapResult {
	start := time.Now()

	bm.mu.Lock()
	bm.options = opts
	bm.phase = BootstrapPhaseNone
	bm.checkpoints = make([]BootstrapCheckpoint, 0)
	bm.errors = make([]string, 0)
	bm.mu.Unlock()

	result := &BootstrapResult{
		Success:     false,
		Phase:       BootstrapPhaseNone,
		Checkpoints: make([]BootstrapCheckpoint, 0),
		Duration:    0,
	}

	// Phase 1: Environment detection
	profile := DetectEnvironment()
	bm.setPhase(BootstrapPhaseConfigLoad, "environment detected")
	result.Profile = profile

	// Phase 2: Configuration load and validation
	bm.setPhase(BootstrapPhaseConfigLoad, "loading configuration")
	if err := bm.loadConfig(ctx); err != nil {
		bm.addError(fmt.Sprintf("config load: %v", err))
		bm.setPhase(BootstrapPhaseFailed, err.Error())
		result.Phase = BootstrapPhaseFailed
		result.Errors = bm.errors
		result.Message = fmt.Sprintf("bootstrap failed at config load: %v", err)
		result.Duration = time.Since(start)
		return result
	}
	bm.setPhase(BootstrapPhaseConfigValidate, "configuration validated")

	// Phase 3: Dependency checks
	bm.setPhase(BootstrapPhaseDependencyCheck, "checking dependencies")
	deps := RunDependencyChecks(profile)
	for _, dep := range deps {
		if dep.Required && !dep.Found {
			bm.addError(fmt.Sprintf("required dependency missing: %s", dep.Name))
		}
	}
	if len(bm.errors) > 0 && !opts.Force {
		bm.setPhase(BootstrapPhaseFailed, "dependency check failed")
		result.Phase = BootstrapPhaseFailed
		result.Errors = bm.errors
		result.Message = fmt.Sprintf("bootstrap failed: %d dependency errors", len(bm.errors))
		result.Duration = time.Since(start)
		return result
	}
	bm.setPhase(BootstrapPhaseDependencyCheck, "dependencies verified")

	// Phase 4: Plugin discovery
	bm.setPhase(BootstrapPhasePluginDiscovery, "discovering plugins")
	// Plugin discovery is opt-in — scan configured paths
	bm.discoverPlugins(ctx)
	bm.setPhase(BootstrapPhasePluginDiscovery, "plugin discovery complete")

	// Phase 5: Health check
	if !opts.SkipHealthCheck {
		bm.setPhase(BootstrapPhaseHealthCheck, "running health checks")
		// Delegate to config manager health if available
		if err := bm.runHealthCheck(ctx); err != nil {
			bm.addError(fmt.Sprintf("health check: %v", err))
			if !opts.Force {
				bm.setPhase(BootstrapPhaseFailed, err.Error())
				result.Phase = BootstrapPhaseFailed
				result.Errors = bm.errors
				result.Message = fmt.Sprintf("bootstrap failed: %v", err)
				result.Duration = time.Since(start)
				return result
			}
		}
		bm.setPhase(BootstrapPhaseHealthCheck, "health checks passed")
	}

	// Phase 6: Init
	bm.setPhase(BootstrapPhaseInit, "initializing runtime")
	if err := bm.runInit(ctx); err != nil {
		bm.addError(fmt.Sprintf("init: %v", err))
		bm.setPhase(BootstrapPhaseFailed, err.Error())
		result.Phase = BootstrapPhaseFailed
		result.Errors = bm.errors
		result.Message = fmt.Sprintf("bootstrap failed at init: %v", err)
		result.Duration = time.Since(start)
		return result
	}

	// Complete
	bm.setPhase(BootstrapPhaseComplete, "bootstrap complete")
	result.Success = true
	result.Phase = BootstrapPhaseComplete
	result.Checkpoints = bm.snapshotCheckpoints()
	result.Message = "bootstrap completed successfully"
	result.Duration = time.Since(start)

	return result
}

// Phase returns the current bootstrap phase.
func (bm *BootstrapManager) Phase() BootstrapPhase {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.phase
}

// Checkpoints returns a snapshot of all checkpoints.
func (bm *BootstrapManager) Checkpoints() []BootstrapCheckpoint {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	return bm.snapshotCheckpoints()
}

// Errors returns accumulated errors.
func (bm *BootstrapManager) Errors() []string {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	cp := make([]string, len(bm.errors))
	copy(cp, bm.errors)
	return cp
}

// ──────────────────────────────────────────────
// Internal helpers
// ──────────────────────────────────────────────

func (bm *BootstrapManager) setPhase(phase BootstrapPhase, msg string) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.phase = phase
	bm.checkpoints = append(bm.checkpoints, BootstrapCheckpoint{
		Phase:     phase,
		Timestamp: time.Now(),
		Message:   msg,
	})
}

func (bm *BootstrapManager) addError(err string) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.errors = append(bm.errors, err)
}

func (bm *BootstrapManager) snapshotCheckpoints() []BootstrapCheckpoint {
	cp := make([]BootstrapCheckpoint, len(bm.checkpoints))
	copy(cp, bm.checkpoints)
	return cp
}

func (bm *BootstrapManager) loadConfig(ctx context.Context) error {
	if bm.configMgr == nil {
		return fmt.Errorf("config manager not available")
	}
	if err := bm.configMgr.Init(); err != nil {
		return fmt.Errorf("config init: %w", err)
	}
	return nil
}

func (bm *BootstrapManager) discoverPlugins(ctx context.Context) {
	// Scan standard plugin paths
	paths := bm.options.PluginPaths
	if len(paths) == 0 {
		// Default search paths
		if home, err := os.UserHomeDir(); err == nil {
			paths = append(paths, filepath.Join(home, ".fabric", "plugins"))
		}
		paths = append(paths, "fabric-plugins")
		if env := os.Getenv("FABRIC_PLUGIN_PATH"); env != "" {
			paths = append(paths, filepath.SplitList(env)...)
		}
	}

	found := make([]string, 0)
	for _, dir := range paths {
		if entries, err := os.ReadDir(dir); err == nil {
			for _, entry := range entries {
				if !entry.IsDir() && isPluginFile(entry.Name()) {
					found = append(found, filepath.Join(dir, entry.Name()))
				}
			}
		}
	}

	if len(found) > 0 {
		bm.setPhase(BootstrapPhasePluginDiscovery,
			fmt.Sprintf("discovered %d plugins: %s", len(found), strings.Join(found, ", ")))
	}
}

func isPluginFile(name string) bool {
	ext := filepath.Ext(name)
	// Common plugin extensions
	switch ext {
	case ".so", ".wasm", ".plugin", ".fabric":
		return true
	}
	return false
}

func (bm *BootstrapManager) runHealthCheck(ctx context.Context) error {
	// Basic self-check: config manager is loaded and responsive
	if bm.configMgr == nil {
		return fmt.Errorf("config manager not initialized")
	}
	if snap := bm.configMgr.Snapshot(); snap == nil {
		return fmt.Errorf("config snapshot is nil after init")
	}
	return nil
}

func (bm *BootstrapManager) runInit(ctx context.Context) error {
	// The actual runtime initialization (calling FabricRuntime.Init)
	// is handled externally by the DeploymentManager.
	// Here we just validate that prerequisites are met.
	if bm.configMgr == nil {
		return fmt.Errorf("config manager not available for init")
	}
	return nil
}

// ──────────────────────────────────────────────
// First-Run Detection
// ──────────────────────────────────────────────

// IsFirstRun checks whether this appears to be a fresh installation.
// Checks for absence of config file, data directory, or a marker file.
func IsFirstRun(configPath string) bool {
	if configPath != "" {
		if _, err := os.Stat(configPath); err == nil {
			return false
		}
	}

	// Check for marker in standard locations
	home, err := os.UserHomeDir()
	if err != nil {
		return true
	}

	marker := filepath.Join(home, ".fabric", ".initialized")
	if _, err := os.Stat(marker); os.IsNotExist(err) {
		return true
	}

	return false
}

// MarkInitialized creates the initialization marker file.
func MarkInitialized() error {
	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("cannot determine home directory: %w", err)
	}

	dir := filepath.Join(home, ".fabric")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("cannot create fabric directory: %w", err)
	}

	marker := filepath.Join(dir, ".initialized")
	return os.WriteFile(marker, []byte(time.Now().UTC().Format(time.RFC3339)), 0644)
}
