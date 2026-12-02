package deploy

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/config"
)

// ──────────────────────────────────────────────
// Value types for field schema
// ──────────────────────────────────────────────

// ValueType represents the type of a configuration value.
type ValueType int8

const (
	ValueTypeString ValueType = iota
	ValueTypeInt
	ValueTypeFloat
	ValueTypeBool
	ValueTypeDuration
	ValueTypeStringSlice
)

// ──────────────────────────────────────────────
// Config Profile
// ──────────────────────────────────────────────

// ConfigProfile defines a named configuration profile (development, staging,
// production, etc.) with overrides applied on top of base configuration.
type ConfigProfile struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description,omitempty"`
	Overrides   map[string]interface{} `json:"overrides"`
	Extends     string                 `json:"extends,omitempty"` // Parent profile name
}

// ──────────────────────────────────────────────
// Secret Reference
// ──────────────────────────────────────────────

// SecretSource indicates where a secret value comes from.
type SecretSource int8

const (
	SecretEnvVar SecretSource = iota // From environment variable
	SecretFile                       // From a file on disk
	SecretPrompt                     // User-provided at runtime
)

func (s SecretSource) String() string {
	switch s {
	case SecretEnvVar:
		return "env"
	case SecretFile:
		return "file"
	case SecretPrompt:
		return "prompt"
	default:
		return "unknown"
	}
}

// SecretReference defines how to resolve a secret value at runtime.
type SecretReference struct {
	Source SecretSource `json:"source"`
	Key    string       `json:"key"`             // Env var name, file path, or prompt key
	Field  string       `json:"field,omitempty"` // Optional sub-field within the config
}

// Resolve resolves a secret reference to its actual value.
func (sr *SecretReference) Resolve() (string, error) {
	switch sr.Source {
	case SecretEnvVar:
		val := os.Getenv(sr.Key)
		if val == "" {
			return "", fmt.Errorf("environment variable %s is empty or not set", sr.Key)
		}
		return val, nil
	case SecretFile:
		data, err := os.ReadFile(sr.Key)
		if err != nil {
			return "", fmt.Errorf("cannot read secret file %s: %w", sr.Key, err)
		}
		return strings.TrimSpace(string(data)), nil
	case SecretPrompt:
		return "", fmt.Errorf("prompt-based secrets not supported in non-interactive mode")
	default:
		return "", fmt.Errorf("unknown secret source: %d", sr.Source)
	}
}

// ──────────────────────────────────────────────
// Config Schema Definition
// ──────────────────────────────────────────────

// FieldSchema describes a single configuration field.
type FieldSchema struct {
	Type        ValueType               `json:"type"`
	Required    bool                    `json:"required"`
	Default     interface{}             `json:"default,omitempty"`
	Description string                  `json:"description,omitempty"`
	Validation  func(interface{}) error `json:"-"`                // Custom validation function
	Secret      bool                    `json:"secret,omitempty"` // Whether this is a secret reference
	Min         float64                 `json:"min,omitempty"`
	Max         float64                 `json:"max,omitempty"`
}

// ComponentSchema describes the configuration schema for a single subsystem.
type ComponentSchema struct {
	Name        string                             `json:"name"`
	Description string                             `json:"description,omitempty"`
	Fields      map[string]FieldSchema             `json:"fields"`
	Validator   func(*config.ConfigSnapshot) error `json:"-"` // Cross-field validation
}

// ──────────────────────────────────────────────
// ConfigurationManager (Deploy-Level)
// ──────────────────────────────────────────────

// ConfigurationManager wraps the runtime config.Manager with deployment-level
// features: profiles, environment overrides, secret references, and schemas.
// Overrides are maintained in memory and merged with the base config snapshot
// on query, since config.Manager is a read-only snapshot manager (no Set method).
type ConfigurationManager struct {
	mu            sync.RWMutex
	base          *config.Manager
	profiles      map[string]*ConfigProfile
	schemas       map[string]*ComponentSchema
	activeProfile string
	envPrefix     string
	overrides     map[string]interface{} // Local overrides (env, profile, secret)
	secretCache   map[string]string
}

// NewConfigurationManager creates a deploy-level configuration manager.
func NewConfigurationManager(base *config.Manager) *ConfigurationManager {
	return &ConfigurationManager{
		base:        base,
		profiles:    make(map[string]*ConfigProfile),
		schemas:     make(map[string]*ComponentSchema),
		envPrefix:   "FABRIC_",
		overrides:   make(map[string]interface{}),
		secretCache: make(map[string]string),
	}
}

// SetEnvPrefix sets the prefix for automatic environment variable overrides.
func (cm *ConfigurationManager) SetEnvPrefix(prefix string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.envPrefix = prefix
}

// RegisterProfile adds a named configuration profile.
func (cm *ConfigurationManager) RegisterProfile(profile *ConfigProfile) error {
	if profile == nil {
		return fmt.Errorf("profile cannot be nil")
	}
	if profile.Name == "" {
		return fmt.Errorf("profile name cannot be empty")
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, exists := cm.profiles[profile.Name]; exists {
		return fmt.Errorf("profile %s already registered", profile.Name)
	}
	cm.profiles[profile.Name] = profile
	return nil
}

// ActivateProfile applies a named profile's overrides.
func (cm *ConfigurationManager) ActivateProfile(name string) error {
	cm.mu.RLock()
	profile, exists := cm.profiles[name]
	cm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("profile %s not found", name)
	}

	// If profile extends another, apply parent first
	if profile.Extends != "" {
		if err := cm.ActivateProfile(profile.Extends); err != nil {
			return fmt.Errorf("cannot activate parent profile %s: %w", profile.Extends, err)
		}
	}

	cm.mu.Lock()
	for key, val := range profile.Overrides {
		cm.overrides[key] = val
	}
	cm.activeProfile = name
	cm.mu.Unlock()

	return nil
}

// ActiveProfile returns the currently active profile name.
func (cm *ConfigurationManager) ActiveProfile() string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.activeProfile
}

// ListProfiles returns all registered profile names.
func (cm *ConfigurationManager) ListProfiles() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	names := make([]string, 0, len(cm.profiles))
	for n := range cm.profiles {
		names = append(names, n)
	}
	return names
}

// RegisterSchema adds a configuration schema for a subsystem.
func (cm *ConfigurationManager) RegisterSchema(schema *ComponentSchema) error {
	if schema == nil {
		return fmt.Errorf("schema cannot be nil")
	}
	if schema.Name == "" {
		return fmt.Errorf("schema name cannot be empty")
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	if _, exists := cm.schemas[schema.Name]; exists {
		return fmt.Errorf("schema for %s already registered", schema.Name)
	}
	cm.schemas[schema.Name] = schema
	return nil
}

// ValidateAll validates the current configuration against all registered schemas.
func (cm *ConfigurationManager) ValidateAll() []string {
	cm.mu.RLock()
	schemas := make([]*ComponentSchema, 0, len(cm.schemas))
	for _, s := range cm.schemas {
		schemas = append(schemas, s)
	}
	cm.mu.RUnlock()

	errors := make([]string, 0)
	for _, schema := range schemas {
		if errs := cm.validateComponent(schema); len(errs) > 0 {
			errors = append(errors, errs...)
		}
	}
	return errors
}

func (cm *ConfigurationManager) validateComponent(schema *ComponentSchema) []string {
	errors := make([]string, 0)
	snap := cm.base.Snapshot()
	if snap == nil {
		return append(errors, "config snapshot is nil")
	}

	for field, fSchema := range schema.Fields {
		key := schema.Name + "." + field

		// Check local overrides first, then base snapshot
		var val interface{}
		cm.mu.RLock()
		if ov, ok := cm.overrides[key]; ok {
			val = ov
		} else {
			val = snap.Get(key)
		}
		cm.mu.RUnlock()

		// Required check
		if fSchema.Required && val == nil {
			errors = append(errors, fmt.Sprintf("%s: required field missing", key))
			continue
		}
		if val == nil {
			continue
		}

		// Custom validation
		if fSchema.Validation != nil {
			if err := fSchema.Validation(val); err != nil {
				errors = append(errors, fmt.Sprintf("%s: %v", key, err))
			}
		}

		// Range check
		if fSchema.Min != 0 || fSchema.Max != 0 {
			if num, ok := toFloat64(val); ok {
				if fSchema.Min != 0 && num < fSchema.Min {
					errors = append(errors, fmt.Sprintf("%s: value %v below minimum %v", key, num, fSchema.Min))
				}
				if fSchema.Max != 0 && num > fSchema.Max {
					errors = append(errors, fmt.Sprintf("%s: value %v above maximum %v", key, num, fSchema.Max))
				}
			}
		}
	}

	// Cross-field validator
	if schema.Validator != nil {
		if err := schema.Validator(snap); err != nil {
			errors = append(errors, fmt.Sprintf("%s validator: %v", schema.Name, err))
		}
	}

	return errors
}

// ApplyEnvironmentOverrides reads environment variables matching the configured
// prefix and stores them as local overrides.
func (cm *ConfigurationManager) ApplyEnvironmentOverrides() int {
	cm.mu.RLock()
	prefix := cm.envPrefix
	cm.mu.RUnlock()

	count := 0
	for _, env := range os.Environ() {
		parts := strings.SplitN(env, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key, val := parts[0], parts[1]

		if !strings.HasPrefix(key, prefix) {
			continue
		}

		// Convert FABRIC_SCHEDULER_WORKERS to scheduler.workers
		configKey := strings.ToLower(strings.ReplaceAll(
			strings.TrimPrefix(key, prefix), "_", "."))

		cm.mu.Lock()
		cm.overrides[configKey] = val
		cm.mu.Unlock()
		count++
	}

	return count
}

// ResolveSecrets replaces secret references in configuration with actual values.
func (cm *ConfigurationManager) ResolveSecrets() []error {
	cm.mu.RLock()
	schemas := make([]*ComponentSchema, 0, len(cm.schemas))
	for _, s := range cm.schemas {
		schemas = append(schemas, s)
	}
	cm.mu.RUnlock()

	errs := make([]error, 0)
	snap := cm.base.Snapshot()
	if snap == nil {
		return append(errs, fmt.Errorf("config snapshot is nil"))
	}

	for _, schema := range schemas {
		for field, fSchema := range schema.Fields {
			if !fSchema.Secret {
				continue
			}

			key := schema.Name + "." + field

			// Check local overrides first, then base
			var val interface{}
			cm.mu.RLock()
			if ov, ok := cm.overrides[key]; ok {
				val = ov
			} else {
				val = snap.Get(key)
			}
			cm.mu.RUnlock()

			if val == nil {
				continue
			}

			// If the value looks like a secret reference, resolve it
			valStr := fmt.Sprintf("%v", val)
			if ref, err := cm.parseSecretRef(valStr); err == nil {
				resolved, err := ref.Resolve()
				if err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", key, err))
					continue
				}

				cm.mu.Lock()
				cm.secretCache[key] = resolved
				cm.overrides[key] = resolved
				cm.mu.Unlock()
			}
		}
	}

	return errs
}

// parseSecretRef parses a secret reference string like "${env:MY_SECRET}" or "${file:/path/to/secret}".
func (cm *ConfigurationManager) parseSecretRef(val string) (*SecretReference, error) {
	if !strings.HasPrefix(val, "${") || !strings.HasSuffix(val, "}") {
		return nil, fmt.Errorf("not a secret reference: %s", val)
	}

	inner := strings.TrimSuffix(strings.TrimPrefix(val, "${"), "}")
	parts := strings.SplitN(inner, ":", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid secret reference format: %s", val)
	}

	ref := &SecretReference{
		Source: SecretEnvVar, // default
		Key:    parts[1],
	}

	switch strings.ToLower(parts[0]) {
	case "env":
		ref.Source = SecretEnvVar
	case "file":
		ref.Source = SecretFile
	case "prompt":
		ref.Source = SecretPrompt
	default:
		return nil, fmt.Errorf("unknown secret source: %s", parts[0])
	}

	return ref, nil
}

// Overrides returns the current local overrides map.
func (cm *ConfigurationManager) Overrides() map[string]interface{} {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	cp := make(map[string]interface{}, len(cm.overrides))
	for k, v := range cm.overrides {
		cp[k] = v
	}
	return cp
}

// ExportConfig serializes the current configuration to JSON.
func (cm *ConfigurationManager) ExportConfig() ([]byte, error) {
	// Combine base snapshot with overrides
	data := make(map[string]interface{})
	snap := cm.base.Snapshot()
	if snap != nil {
		// We can only export known keys from overrides since Snapshot
		// doesn't export all keys. Export overrides only.
		cm.mu.RLock()
		for k, v := range cm.overrides {
			data[k] = v
		}
		cm.mu.RUnlock()
	}
	return json.MarshalIndent(data, "", "  ")
}

// ImportConfig loads configuration from JSON bytes into local overrides.
func (cm *ConfigurationManager) ImportConfig(data []byte) error {
	var cfg map[string]interface{}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return fmt.Errorf("cannot parse config JSON: %w", err)
	}

	cm.mu.Lock()
	for key, val := range cfg {
		cm.overrides[key] = val
	}
	cm.mu.Unlock()
	return nil
}

// ──────────────────────────────────────────────
// Default Profiles
// ──────────────────────────────────────────────

// DefaultProfiles returns the built-in configuration profiles.
func DefaultProfiles() []*ConfigProfile {
	return []*ConfigProfile{
		{
			Name:        "development",
			Description: "Development profile with verbose logging and debug defaults",
			Overrides: map[string]interface{}{
				"runtime.debug":             true,
				"runtime.log.level":         "debug",
				"runtime.scheduler.workers": 1,
			},
		},
		{
			Name:        "staging",
			Description: "Staging profile matching production settings with relaxed security",
			Overrides: map[string]interface{}{
				"runtime.debug":             false,
				"runtime.log.level":         "info",
				"runtime.scheduler.workers": 2,
			},
		},
		{
			Name:        "production",
			Description: "Production profile with optimized defaults and strict security",
			Overrides: map[string]interface{}{
				"runtime.debug":             false,
				"runtime.log.level":         "warn",
				"runtime.scheduler.workers": 4,
			},
		},
	}
}

// ──────────────────────────────────────────────
// Default Schemas
// ──────────────────────────────────────────────

// DefaultSchemas returns the built-in component schemas.
func DefaultSchemas() []*ComponentSchema {
	return []*ComponentSchema{
		{
			Name:        "runtime",
			Description: "Core runtime configuration",
			Fields: map[string]FieldSchema{
				"debug": {
					Type:        ValueTypeBool,
					Default:     false,
					Description: "Enable debug mode",
				},
				"log.level": {
					Type:        ValueTypeString,
					Default:     "info",
					Description: "Log level (debug, info, warn, error)",
				},
			},
		},
		{
			Name:        "scheduler",
			Description: "Task scheduler configuration",
			Fields: map[string]FieldSchema{
				"workers": {
					Type:        ValueTypeInt,
					Default:     1,
					Min:         1,
					Max:         64,
					Description: "Number of scheduler worker goroutines",
				},
				"queue_size": {
					Type:        ValueTypeInt,
					Default:     1024,
					Min:         64,
					Max:         65536,
					Description: "Task queue capacity",
				},
			},
		},
		{
			Name:        "security",
			Description: "Security and authentication configuration",
			Fields: map[string]FieldSchema{
				"token.secret": {
					Type:        ValueTypeString,
					Required:    true,
					Secret:      true,
					Description: "JWT signing secret (secret reference)",
				},
				"tls.cert": {
					Type:        ValueTypeString,
					Required:    false,
					Secret:      true,
					Description: "TLS certificate path or content",
				},
				"tls.key": {
					Type:        ValueTypeString,
					Required:    false,
					Secret:      true,
					Description: "TLS private key path or content",
				},
			},
		},
	}
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func toFloat64(val interface{}) (float64, bool) {
	switch v := val.(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
