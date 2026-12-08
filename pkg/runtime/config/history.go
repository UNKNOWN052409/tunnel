package config

import (
	"fmt"
	"reflect"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Config Version History
// ──────────────────────────────────────────────

// ConfigVersion represents a single version in config history.
type ConfigVersion struct {
	Snapshot  *ConfigSnapshot `json:"snapshot"`
	Timestamp time.Time       `json:"timestamp"`
	Version   uint64          `json:"version"`
	Reason    string          `json:"reason,omitempty"`
}

// ConfigHistory tracks configuration versions for rollback support.
type ConfigHistory struct {
	mu       sync.RWMutex
	versions []ConfigVersion
	maxSize  int
	lastKey  uint64 // monotonic version counter
}

// NewConfigHistory creates a config history with a maximum size.
func NewConfigHistory(maxSize int) *ConfigHistory {
	if maxSize <= 0 {
		maxSize = 50
	}
	return &ConfigHistory{
		versions: make([]ConfigVersion, 0, maxSize),
		maxSize:  maxSize,
	}
}

// Append adds a snapshot to history.
func (ch *ConfigHistory) Append(snap *ConfigSnapshot, reason string) ConfigVersion {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	ch.lastKey++
	v := ConfigVersion{
		Snapshot:  snap,
		Timestamp: time.Now(),
		Version:   ch.lastKey,
		Reason:    reason,
	}

	ch.versions = append(ch.versions, v)

	// Ring buffer eviction
	if len(ch.versions) > ch.maxSize {
		ch.versions = ch.versions[1:]
	}

	return v
}

// Get returns a specific version by number.
func (ch *ConfigHistory) Get(version uint64) (*ConfigVersion, bool) {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	for _, v := range ch.versions {
		if v.Version == version {
			cp := v
			return &cp, true
		}
	}
	return nil, false
}

// Latest returns the most recent version.
func (ch *ConfigHistory) Latest() *ConfigVersion {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	if len(ch.versions) == 0 {
		return nil
	}
	cp := ch.versions[len(ch.versions)-1]
	return &cp
}

// List returns all versions in order (newest first).
func (ch *ConfigHistory) List() []ConfigVersion {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	result := make([]ConfigVersion, len(ch.versions))
	for i, v := range ch.versions {
		result[len(ch.versions)-1-i] = v
	}
	return result
}

// Count returns the number of stored versions.
func (ch *ConfigHistory) Count() int {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	return len(ch.versions)
}

// ──────────────────────────────────────────────
// Config Diff
// ──────────────────────────────────────────────

// ConfigDiff represents a single field-level difference.
type ConfigDiff struct {
	Field    string      `json:"field"`
	OldValue interface{} `json:"old_value"`
	NewValue interface{} `json:"new_value"`
	Type     DiffType    `json:"type"`
}

// DiffType classifies a configuration diff.
type DiffType int8

const (
	DiffAdded   DiffType = iota // Field added (not in old)
	DiffRemoved                 // Field removed (not in new)
	DiffChanged                 // Field value changed
)

func (d DiffType) String() string {
	switch d {
	case DiffAdded:
		return "added"
	case DiffRemoved:
		return "removed"
	case DiffChanged:
		return "changed"
	default:
		return "unknown"
	}
}

// Diff computes the differences between two snapshots.
func Diff(old, new *ConfigSnapshot) []ConfigDiff {
	if old == nil && new == nil {
		return nil
	}
	if old == nil {
		old = &ConfigSnapshot{values: make(map[string]ConfigValue)}
	}
	if new == nil {
		new = &ConfigSnapshot{values: make(map[string]ConfigValue)}
	}

	diffs := make([]ConfigDiff, 0)
	allKeys := make(map[string]bool)

	for k := range old.values {
		allKeys[k] = true
	}
	for k := range new.values {
		allKeys[k] = true
	}

	keys := make([]string, 0, len(allKeys))
	for k := range allKeys {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		oldVal, oldExists := old.values[k]
		newVal, newExists := new.values[k]

		if !oldExists {
			diffs = append(diffs, ConfigDiff{
				Field:    k,
				NewValue: newVal.Value,
				Type:     DiffAdded,
			})
		} else if !newExists {
			diffs = append(diffs, ConfigDiff{
				Field:    k,
				OldValue: oldVal.Value,
				Type:     DiffRemoved,
			})
		} else if !reflect.DeepEqual(oldVal.Value, newVal.Value) {
			diffs = append(diffs, ConfigDiff{
				Field:    k,
				OldValue: oldVal.Value,
				NewValue: newVal.Value,
				Type:     DiffChanged,
			})
		}
	}

	return diffs
}

// ──────────────────────────────────────────────
// Preview
// ──────────────────────────────────────────────

// PreviewResult contains a preview of configuration changes.
type PreviewResult struct {
	Snapshot *ConfigSnapshot `json:"snapshot"`
	Diffs    []ConfigDiff    `json:"diffs"`
	Valid    bool            `json:"valid"`
	Errors   []string        `json:"errors,omitempty"`
}

// Preview validates changes to configuration without applying them.
func Preview(m *Manager, changes map[string]interface{}) (*PreviewResult, error) {
	current := m.Snapshot()

	// Build a merged snapshot
	merged := make(map[string]ConfigValue)
	if current != nil {
		for k, v := range current.values {
			merged[k] = v
		}
	}
	for k, v := range changes {
		merged[k] = ConfigValue{Value: v, Source: SourceOverride}
	}

	newSnapshot := &ConfigSnapshot{values: merged}
	diffs := Diff(current, newSnapshot)

	result := &PreviewResult{
		Snapshot: newSnapshot,
		Diffs:    diffs,
		Valid:    true,
	}

	// Validate against schemas
	m.mu.Lock()
	defer m.mu.Unlock()

	for comp, schema := range m.schemas {
		for field, fSchema := range schema.Fields {
			key := comp + "." + field
			v := newSnapshot.Get(key)
			if v == nil {
				if fSchema.Required {
					result.Valid = false
					result.Errors = append(result.Errors, fmt.Sprintf("required field %s missing", key))
				}
				continue
			}
			if fSchema.Validation != nil {
				if err := fSchema.Validation(v); err != nil {
					result.Valid = false
					result.Errors = append(result.Errors, fmt.Sprintf("field %s: %v", key, err))
				}
			}
		}
		if schema.Validator != nil {
			if err := schema.Validator(newSnapshot); err != nil {
				result.Valid = false
				result.Errors = append(result.Errors, fmt.Sprintf("validator %s: %v", comp, err))
			}
		}
	}

	return result, nil
}

// ──────────────────────────────────────────────
// Manager history integration
// ──────────────────────────────────────────────

// InitHistory initializes version tracking on a config manager.
// Must be called after Manager.Init().
func (m *Manager) InitHistory(maxSize int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.history = NewConfigHistory(maxSize)
	if m.state != nil && m.state.snapshot != nil {
		m.history.Append(m.state.snapshot, "initial")
	}
}

// History returns the config version history. Returns nil if InitHistory was not called.
func (m *Manager) History() *ConfigHistory {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.history
}

// ReloadWithReason reloads config and records the reason in history.
func (m *Manager) ReloadWithReason(reason string) error {
	if err := m.Reload(); err != nil {
		return err
	}
	if m.history != nil {
		m.history.Append(m.Snapshot(), reason)
	}
	return nil
}

// RollbackToVersion restores configuration to a previous version.
func (m *Manager) RollbackToVersion(version uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.history == nil {
		return fmt.Errorf("config history not initialized — call InitHistory first")
	}
	v, ok := m.history.Get(version)
	if !ok {
		return fmt.Errorf("config version %d not found", version)
	}
	if v.Snapshot == nil {
		return fmt.Errorf("config version %d has no snapshot", version)
	}
	if m.state == nil || m.state.version == ^uint64(0) {
		return fmt.Errorf("config manager cannot advance its version")
	}

	// Validate a private copy so defaults cannot mutate a retained snapshot.
	values := make(map[string]ConfigValue, len(v.Snapshot.values))
	for key, value := range v.Snapshot.values {
		values[key] = value
	}
	candidate := &ConfigSnapshot{values: values}
	for comp, schema := range m.schemas {
		for field, fSchema := range schema.Fields {
			key := comp + "." + field
			value := candidate.Get(key)
			if value == nil {
				if fSchema.Required {
					return &ValidationError{Field: key, Message: "required field missing"}
				}
				if fSchema.Default != nil {
					values[key] = ConfigValue{Value: fSchema.Default, Source: SourceDefault}
				}
				continue
			}
			if fSchema.Validation != nil {
				if err := fSchema.Validation(value); err != nil {
					return &ValidationError{Field: key, Message: err.Error()}
				}
			}
		}
		if schema.Validator != nil {
			if err := schema.Validator(candidate); err != nil {
				return fmt.Errorf("config: validator for %s failed: %w", comp, err)
			}
		}
	}

	m.state.snapshot = candidate
	m.state.version++
	m.snapshot.Store(candidate)
	m.history.Append(candidate, fmt.Sprintf("rollback to %d", version))
	for _, listeners := range m.listeners {
		for _, fn := range listeners {
			fn(candidate)
		}
	}
	return nil
}
