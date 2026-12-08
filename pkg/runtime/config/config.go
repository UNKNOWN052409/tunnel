// Package config implements the Fabric Runtime configuration manager.
// It supports TOML files, environment variables, and default values.
// Hot-reload is supported via atomic snapshot swapping.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Source defines where configuration values come from.
type Source int8

const (
	SourceDefault Source = iota
	SourceFile
	SourceEnv
	SourceOverride
)

// ConfigValue stores a single configuration value with provenance for debugging.
type ConfigValue struct {
	Value  interface{}
	Source Source
}

// ConfigSnapshot is an immutable point-in-time view of configuration.
// Readers hold a pointer to a snapshot; the manager atomically swaps
// snapshots on reload.
type ConfigSnapshot struct {
	values map[string]ConfigValue
}

// Get retrieves a configuration value by key (dot-separated path).
// Returns nil if not found.
func (s *ConfigSnapshot) Get(key string) interface{} {
	if s == nil {
		return nil
	}
	v, ok := s.values[key]
	if !ok {
		return nil
	}
	return v.Value
}

// GetString retrieves a string value or the default.
func (s *ConfigSnapshot) GetString(key, def string) string {
	v := s.Get(key)
	if v == nil {
		return def
	}
	switch vv := v.(type) {
	case string:
		return vv
	default:
		return fmt.Sprintf("%v", vv)
	}
}

// GetInt retrieves an int value or the default.
func (s *ConfigSnapshot) GetInt(key string, def int) int {
	v := s.Get(key)
	if v == nil {
		return def
	}
	switch vv := v.(type) {
	case float64:
		return int(vv)
	case int:
		return vv
	case int64:
		return int(vv)
	case json.Number:
		n, err := strconv.Atoi(string(vv))
		if err != nil {
			return def
		}
		return n
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(vv)); err == nil {
			return n
		}
		return def
	default:
		return def
	}
}

// GetDuration retrieves a duration value or the default.
func (s *ConfigSnapshot) GetDuration(key string, def time.Duration) time.Duration {
	v := s.Get(key)
	if v == nil {
		return def
	}
	switch vv := v.(type) {
	case string:
		d, err := time.ParseDuration(vv)
		if err != nil {
			return def
		}
		return d
	case float64:
		return time.Duration(vv)
	default:
		return def
	}
}

// GetBool retrieves a bool value or the default.
func (s *ConfigSnapshot) GetBool(key string, def bool) bool {
	v := s.Get(key)
	if v == nil {
		return def
	}
	switch vv := v.(type) {
	case bool:
		return vv
	case string:
		return vv == "true" || vv == "1" || vv == "yes"
	default:
		return def
	}
}

// ConfigSchema defines validation rules for a component's configuration.
type ConfigSchema struct {
	Component string
	Fields    map[string]FieldSchema
	Validator func(*ConfigSnapshot) error // optional whole-config validator
}

// FieldSchema describes a single configuration field.
type FieldSchema struct {
	Type       reflect.Kind
	Required   bool
	Default    interface{}
	Validation func(interface{}) error
}

// ValidationError describes a single validation failure.
type ValidationError struct {
	Field   string
	Message string
}

func (v ValidationError) Error() string {
	return fmt.Sprintf("config: field %s: %s", v.Field, v.Message)
}

// Manager manages the runtime configuration lifecycle.
type Manager struct {
	mu         sync.Mutex
	state      *ManagerState
	snapshot   atomic.Value // *ConfigSnapshot
	schemas    map[string]ConfigSchema
	listeners  map[string][]func(*ConfigSnapshot)
	sources    []ConfigSource
	filePath   string
	reloadTick chan struct{}
	done       chan struct{}
	closeOnce  sync.Once
	history    *ConfigHistory // optional version history, set via InitHistory
}

// ManagerState holds mutable manager state.
type ManagerState struct {
	snapshot *ConfigSnapshot
	version  uint64
}

// ConfigSource abstracts where configuration is loaded from.
type ConfigSource interface {
	Name() string
	Load() (map[string]interface{}, error)
}

// FileSource loads configuration from a TOML or JSON file.
type FileSource struct {
	Path string
}

func (f FileSource) Name() string { return "file:" + f.Path }

func (f FileSource) Load() (map[string]interface{}, error) {
	data, err := os.ReadFile(f.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[string]interface{}), nil // file not found is not an error
		}
		return nil, err
	}
	// Try JSON first, then TOML-like dotted key parsing
	result := make(map[string]interface{})
	if len(data) == 0 {
		return result, nil
	}
	// JSON parse attempt
	if data[0] == '{' {
		if err := json.Unmarshal(data, &result); err != nil {
			return nil, fmt.Errorf("config: JSON parse error in %s: %w", f.Path, err)
		}
		flattenMap("", result, result)
		return result, nil
	}
	// Simple line-based parser for key=value and bare [section] headers.
	// Keys in a section are relative to it; flat dotted keys remain supported.
	section := ""
	lines := strings.Split(string(data), "\n")
	for lineNumber, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}
		if strings.HasPrefix(line, "[") {
			var ok bool
			section, ok = parseSectionHeader(line)
			if !ok {
				return nil, fmt.Errorf("config: unsupported section header in %s at line %d", f.Path, lineNumber+1)
			}
			continue
		}
		eqIdx := strings.IndexByte(line, '=')
		if eqIdx < 0 {
			continue
		}
		key := strings.TrimSpace(line[:eqIdx])
		if section != "" {
			key = section + "." + key
		}
		val := strings.TrimSpace(line[eqIdx+1:])
		// Strip quotes
		if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') ||
			(val[0] == '\'' && val[len(val)-1] == '\'')) {
			val = val[1 : len(val)-1]
		}
		result[key] = val
	}
	return result, nil
}

// parseSectionHeader accepts bare dotted table names, not general TOML syntax.
func parseSectionHeader(line string) (string, bool) {
	end := strings.IndexByte(line, ']')
	if end < 0 || strings.HasPrefix(line, "[[") {
		return "", false
	}
	tail := strings.TrimSpace(line[end+1:])
	if tail != "" && !strings.HasPrefix(tail, "#") && !strings.HasPrefix(tail, "//") {
		return "", false
	}
	parts := strings.Split(line[1:end], ".")
	for i, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return "", false
		}
		for _, r := range part {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
				return "", false
			}
		}
		parts[i] = part
	}
	return strings.Join(parts, "."), true
}

// EnvSource loads configuration from environment variables with a prefix.
type EnvSource struct {
	Prefix string
}

func (e EnvSource) Name() string { return "env:" + e.Prefix }

func (e EnvSource) Load() (map[string]interface{}, error) {
	result := make(map[string]interface{})
	for _, env := range os.Environ() {
		eqIdx := strings.IndexByte(env, '=')
		if eqIdx < 0 {
			continue
		}
		key := env[:eqIdx]
		val := env[eqIdx+1:]
		if e.Prefix != "" {
			if !strings.HasPrefix(key, e.Prefix) {
				continue
			}
			key = strings.TrimPrefix(key, e.Prefix)
			key = strings.TrimPrefix(key, "_")
		}
		// Convert FABRIC_SCHEDULER_WORKERS -> scheduler.workers
		key = strings.ToLower(strings.ReplaceAll(key, "_", "."))
		result[key] = val
	}
	return result, nil
}

// DefaultSource provides built-in default values.
type DefaultSource struct {
	Defaults map[string]interface{}
}

func (d DefaultSource) Name() string { return "defaults" }

func (d DefaultSource) Load() (map[string]interface{}, error) {
	return d.Defaults, nil
}

// NewManager creates a configuration manager with default sources.
func NewManager(filePath string) *Manager {
	m := &Manager{
		filePath:   filePath,
		schemas:    make(map[string]ConfigSchema),
		listeners:  make(map[string][]func(*ConfigSnapshot)),
		reloadTick: make(chan struct{}, 1),
		done:       make(chan struct{}),
	}
	// Default sources: defaults → file → env
	m.sources = []ConfigSource{
		DefaultSource{Defaults: defaultConfig()},
		FileSource{Path: filePath},
		EnvSource{Prefix: "FABRIC"},
	}

	// Initialize with empty snapshot
	initial := &ConfigSnapshot{values: make(map[string]ConfigValue)}
	m.state = &ManagerState{snapshot: initial, version: 0}
	m.snapshot.Store(initial)
	return m
}

// defaultConfig returns the built-in default configuration values.
func defaultConfig() map[string]interface{} {
	return map[string]interface{}{
		"runtime.scheduler.workers":       0,
		"runtime.scheduler.local_queue":   256,
		"runtime.scheduler.global_queue":  65536,
		"runtime.scheduler.max_inflight":  65536,
		"runtime.shutdown.timeout":        "30s",
		"runtime.task.deadline":           "5m",
		"runtime.health.interval":         "10s",
		"runtime.metrics.port":            9090,
		"runtime.log.level":               "info",
		"runtime.plugin.dir":              "./plugins",
		"runtime.plugin.autoload":         true,
		"runtime.memory.slab_page_size":   4096,
		"runtime.memory.arena_block_size": 65536,
		"runtime.debug":                   false,
	}
}

// Init loads configuration from all sources and produces the first snapshot.
func (m *Manager) Init() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.reload()
}

// Snapshot returns the current configuration snapshot (atomic read).
func (m *Manager) Snapshot() *ConfigSnapshot {
	return m.snapshot.Load().(*ConfigSnapshot)
}

// RegisterSchema registers a configuration schema for a component.
func (m *Manager) RegisterSchema(schema ConfigSchema) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.schemas[schema.Component]; exists {
		return fmt.Errorf("config: schema already registered for component %s", schema.Component)
	}
	m.schemas[schema.Component] = schema
	return nil
}

// OnChange registers a callback that fires when the configuration is reloaded.
func (m *Manager) OnChange(component string, fn func(*ConfigSnapshot)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listeners[component] = append(m.listeners[component], fn)
}

// Reload triggers a configuration reload. In production this would be called
// on SIGHUP or file change notification.
func (m *Manager) Reload() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reload()
}

// reload builds a new snapshot from all sources and atomically swaps it in.
func (m *Manager) reload() error {
	merged := make(map[string]ConfigValue)

	// Load from each source in order (later sources override)
	for _, src := range m.sources {
		vals, err := src.Load()
		if err != nil {
			return fmt.Errorf("config: source %s failed: %w", src.Name(), err)
		}
		for k, v := range vals {
			merged[k] = ConfigValue{Value: v, Source: sourceFor(src)}
		}
	}

	// Build snapshot
	newSnapshot := &ConfigSnapshot{values: merged}

	// Validate against registered schemas
	for comp, schema := range m.schemas {
		for field, fSchema := range schema.Fields {
			key := comp + "." + field
			v := newSnapshot.Get(key)
			if v == nil {
				if fSchema.Required {
					return &ValidationError{Field: key, Message: "required field missing"}
				}
				// Apply default
				if fSchema.Default != nil {
					merged[key] = ConfigValue{Value: fSchema.Default, Source: SourceDefault}
				}
				continue
			}
			if fSchema.Validation != nil {
				if err := fSchema.Validation(v); err != nil {
					return &ValidationError{Field: key, Message: err.Error()}
				}
			}
		}
		if schema.Validator != nil {
			if err := schema.Validator(newSnapshot); err != nil {
				return fmt.Errorf("config: validator for %s failed: %w", comp, err)
			}
		}
	}

	// Atomic swap
	m.state.snapshot = newSnapshot
	m.state.version++
	m.snapshot.Store(newSnapshot)

	// Fire change listeners
	for comp, listeners := range m.listeners {
		_ = comp
		for _, fn := range listeners {
			fn(newSnapshot)
		}
	}

	return nil
}

// Version returns the current configuration version (increments on reload).
func (m *Manager) Version() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.version
}

// Close stops the configuration manager.
func (m *Manager) Close() {
	m.closeOnce.Do(func() { close(m.done) })
}

func sourceFor(s ConfigSource) Source {
	switch s.(type) {
	case DefaultSource:
		return SourceDefault
	case FileSource:
		return SourceFile
	case EnvSource:
		return SourceEnv
	default:
		return SourceOverride
	}
}

// flattenMap converts nested maps to dot-separated keys.
func flattenMap(prefix string, src map[string]interface{}, dest map[string]interface{}) {
	for k, v := range src {
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		if sub, ok := v.(map[string]interface{}); ok {
			flattenMap(fullKey, sub, dest)
		} else {
			dest[fullKey] = v
		}
	}
}
