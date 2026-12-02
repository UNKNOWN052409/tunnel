package plugin

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"sync"
	"time"
)

func init() {
	gob.Register(map[string]interface{}{})
	gob.Register([]interface{}{})
}

// ──────────────────────────────────────────────
// Hot Reload & Lifecycle Enhancement
// ──────────────────────────────────────────────

// ReloadStrategy defines how a plugin handles reload.
type ReloadStrategy int8

const (
	ReloadCold ReloadStrategy = iota // Stop, re-register, init, start (no state transfer)
	ReloadWarm                       // Stop with state save, re-register, load state, init, start
	ReloadHot                        // Live upgrade with zero downtime (future)
)

func (rs ReloadStrategy) String() string {
	switch rs {
	case ReloadCold:
		return "COLD"
	case ReloadWarm:
		return "WARM"
	case ReloadHot:
		return "HOT"
	default:
		return "UNKNOWN"
	}
}

// StatefulPlugin is an optional interface plugins can implement to support
// warm reload via state save/load.
type StatefulPlugin interface {
	Plugin
	// OnSave returns the current plugin state for persistence across reload.
	OnSave(ctx context.Context) (interface{}, error)
	// OnLoad restores plugin state after reload.
	OnLoad(ctx context.Context, state interface{}) error
}

// StateEntry holds serialized state for a plugin.
type StateEntry struct {
	Name      string
	State     []byte // gob-encoded
	SavedAt   time.Time
	PluginVer Version
}

// StatePreserver handles plugin state serialization for warm reloads.
type StatePreserver struct {
	mu     sync.RWMutex
	states map[string]StateEntry
}

// NewStatePreserver creates a state preserver.
func NewStatePreserver() *StatePreserver {
	return &StatePreserver{
		states: make(map[string]StateEntry),
	}
}

// Save serializes and stores a plugin's state using gob encoding.
func (sp *StatePreserver) Save(name string, state interface{}, pluginVer Version) error {
	if state == nil {
		return fmt.Errorf("state is nil")
	}

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(state); err != nil {
		return fmt.Errorf("gob encode state for plugin %s: %w", name, err)
	}

	entry := StateEntry{
		Name:      name,
		State:     buf.Bytes(),
		SavedAt:   time.Now(),
		PluginVer: pluginVer,
	}

	sp.mu.Lock()
	sp.states[name] = entry
	sp.mu.Unlock()

	return nil
}

// Load retrieves and deserializes a plugin's state.
func (sp *StatePreserver) Load(name string) (*StateEntry, error) {
	sp.mu.RLock()
	entry, exists := sp.states[name]
	sp.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("no saved state for plugin %s", name)
	}

	entryCopy := entry
	return &entryCopy, nil
}

// Decode decodes the stored state into the provided value.
func (e *StateEntry) Decode(v interface{}) error {
	buf := bytes.NewBuffer(e.State)
	dec := gob.NewDecoder(buf)
	return dec.Decode(v)
}

// Delete removes saved state for a plugin.
func (sp *StatePreserver) Delete(name string) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	delete(sp.states, name)
}

// List returns names of all plugins with saved state.
func (sp *StatePreserver) List() []string {
	sp.mu.RLock()
	defer sp.mu.RUnlock()

	names := make([]string, 0, len(sp.states))
	for n := range sp.states {
		names = append(names, n)
	}
	return names
}

// ──────────────────────────────────────────────
// HotReloadManager
// ──────────────────────────────────────────────

// HotReloadManager manages plugin reload, upgrade, and rollback.
type HotReloadManager struct {
	registry   *Registry
	resolver   *DependencyResolver
	preserver  *StatePreserver
	strategies map[string]ReloadStrategy // plugin name -> strategy
	mu         sync.RWMutex
}

// NewHotReloadManager creates a hot reload manager.
func NewHotReloadManager(registry *Registry, resolver *DependencyResolver) *HotReloadManager {
	return &HotReloadManager{
		registry:   registry,
		resolver:   resolver,
		preserver:  NewStatePreserver(),
		strategies: make(map[string]ReloadStrategy),
	}
}

// SetStrategy sets the reload strategy for a plugin.
func (hrm *HotReloadManager) SetStrategy(name string, strategy ReloadStrategy) {
	hrm.mu.Lock()
	defer hrm.mu.Unlock()
	hrm.strategies[name] = strategy
}

// GetStrategy returns the reload strategy for a plugin.
func (hrm *HotReloadManager) GetStrategy(name string) ReloadStrategy {
	hrm.mu.RLock()
	defer hrm.mu.RUnlock()
	if s, ok := hrm.strategies[name]; ok {
		return s
	}
	return ReloadCold
}

// StatePreserver returns the state preserver.
func (hrm *HotReloadManager) StatePreserver() *StatePreserver {
	return hrm.preserver
}

// Reload performs a cold or warm reload of a plugin.
func (hrm *HotReloadManager) Reload(ctx context.Context, name string, newPlugin Plugin) error {
	if newPlugin == nil {
		return fmt.Errorf("new plugin is nil")
	}

	strategy := hrm.GetStrategy(name)

	// Step 1: Stop the existing plugin
	existing, ok := hrm.registry.Lookup(name)
	if !ok {
		return fmt.Errorf("plugin %s not found in registry", name)
	}

	if err := existing.Stop(ctx); err != nil {
		return fmt.Errorf("stop existing plugin %s: %w", name, err)
	}

	// Step 2: Save state for warm reload
	if strategy == ReloadWarm {
		if stateful, ok := existing.(StatefulPlugin); ok {
			state, err := stateful.OnSave(ctx)
			if err != nil {
				return fmt.Errorf("save state for plugin %s: %w", name, err)
			}
			ver := existing.Manifest().Version
			if err := hrm.preserver.Save(name, state, ver); err != nil {
				return fmt.Errorf("preserver save for plugin %s: %w", name, err)
			}
		}
	}

	// Step 3: Register new plugin and resolve
	if err := hrm.registry.Register(newPlugin); err != nil {
		return fmt.Errorf("re-register plugin %s: %w", name, err)
	}

	if err := hrm.registry.Resolve(); err != nil {
		return fmt.Errorf("resolve dependencies after reload: %w", err)
	}

	// Step 4: Load state and init
	if strategy == ReloadWarm {
		if savedState, err := hrm.preserver.Load(name); err == nil {
			if stateful, ok := newPlugin.(StatefulPlugin); ok {
				var decoded interface{}
				var stateVal interface{}
				err := savedState.Decode(&stateVal)
				if err == nil {
					decoded = stateVal
				} else {
					// Try decoding into a generic map
					var genericState map[string]interface{}
					if decErr := savedState.Decode(&genericState); decErr == nil {
						decoded = genericState
					}
				}
				if decoded != nil {
					_ = stateful.OnLoad(ctx, decoded)
				}
			}
		}
	}

	// Init and start via registry
	if err := hrm.registry.InitAll(ctx); err != nil {
		return fmt.Errorf("init after reload: %w", err)
	}

	if err := hrm.registry.StartAll(ctx); err != nil {
		return fmt.Errorf("start after reload: %w", err)
	}

	return nil
}

// Upgrade performs a version-aware reload. Validates compatibility before reloading.
func (hrm *HotReloadManager) Upgrade(ctx context.Context, name string, newPlugin Plugin) error {
	if newPlugin == nil {
		return fmt.Errorf("new plugin is nil")
	}

	existing, ok := hrm.registry.Lookup(name)
	if !ok {
		return hrm.Reload(ctx, name, newPlugin)
	}

	existingVer := existing.Manifest().Version
	newVer := newPlugin.Manifest().Version

	if !isVersionUpgrade(existingVer, newVer) {
		return fmt.Errorf("plugin %s version %s cannot be upgraded to %s (not a forward upgrade)",
			name, existingVer, newVer)
	}

	if err := ValidateCompatibility(newPlugin.Manifest().APIVersion); err != nil {
		return fmt.Errorf("new plugin version compatibility: %w", err)
	}

	return hrm.Reload(ctx, name, newPlugin)
}

// Rollback restores a plugin to a previous version using saved state.
func (hrm *HotReloadManager) Rollback(ctx context.Context, name string, previousVersion Plugin) error {
	if previousVersion == nil {
		return fmt.Errorf("previous version plugin is nil")
	}

	// Save current state before rollback (in case rollback is reversed)
	current, ok := hrm.registry.Lookup(name)
	if ok {
		if stateful, ok := current.(StatefulPlugin); ok {
			currentState, saveErr := stateful.OnSave(ctx)
			if saveErr == nil {
				_ = hrm.preserver.Save(name+"_rollback_target", currentState, current.Manifest().Version)
			}
		}
	}

	return hrm.Reload(ctx, name, previousVersion)
}

// isVersionUpgrade checks that newVer > oldVer.
func isVersionUpgrade(oldVer, newVer Version) bool {
	if newVer.Major > oldVer.Major {
		return true
	}
	if newVer.Major == oldVer.Major && newVer.Minor > oldVer.Minor {
		return true
	}
	if newVer.Major == oldVer.Major && newVer.Minor == oldVer.Minor && newVer.Patch > oldVer.Patch {
		return true
	}
	return false
}
