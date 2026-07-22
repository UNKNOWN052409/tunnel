package plugin

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Extension Manager
// ──────────────────────────────────────────────

// ExtensionType classifies the kind of extension.
type ExtensionType int8

const (
	ExtCLI          ExtensionType = iota // CLI commands
	ExtManagement                        // Management/dashboard UI
	ExtProtocol                          // Protocol handler
	ExtTelemetryBackend                  // Telemetry/observability backend
	ExtStorageBackend                    // Storage engine
	ExtAuthProvider                      // Authentication provider
	ExtTransport                         // Transport protocol
	ExtTunnel                            // Tunnel protocol
	ExtRouting                           // Routing algorithm
	ExtSecurity                          // Security/authentication module
	ExtKnowledge                         // Knowledge/policy engine
	ExtOptimization                      // Optimization module
)

func (et ExtensionType) String() string {
	switch et {
	case ExtCLI:
		return "CLI"
	case ExtManagement:
		return "MANAGEMENT"
	case ExtProtocol:
		return "PROTOCOL"
	case ExtTelemetryBackend:
		return "TELEMETRY"
	case ExtStorageBackend:
		return "STORAGE"
	case ExtAuthProvider:
		return "AUTH"
	case ExtTransport:
		return "TRANSPORT"
	case ExtTunnel:
		return "TUNNEL"
	case ExtRouting:
		return "ROUTING"
	case ExtSecurity:
		return "SECURITY"
	case ExtKnowledge:
		return "KNOWLEDGE"
	case ExtOptimization:
		return "OPTIMIZATION"
	default:
		return "UNKNOWN"
	}
}

// Extension is the interface that non-plugin extensions must implement.
type Extension interface {
	// Type returns the extension type for categorization.
	Type() ExtensionType
	// Name returns the unique extension name.
	Name() string
	// Description returns a human-readable description.
	Description() string
	// Init initializes the extension.
	Init(ctx context.Context, host Host) error
	// Start begins extension operation.
	Start(ctx context.Context) error
	// Stop terminates extension operation.
	Stop(ctx context.Context) error
}

// CLICommand describes a CLI command registered by an extension.
type CLICommand struct {
	Name        string
	Description string
	Usage       string
	Run         func(args []string) error
}

// CLIProvider is an optional interface for CLI extensions.
type CLIProvider interface {
	// Commands returns CLI commands this extension provides.
	Commands() []CLICommand
}

// ExtensionRegistry manages extensions and their types.
type ExtensionRegistry struct {
	mu         sync.RWMutex
	extensions map[string]Extension // name -> extension
	byType     map[ExtensionType]map[string]Extension
}

// NewExtensionRegistry creates an empty extension registry.
func NewExtensionRegistry() *ExtensionRegistry {
	return &ExtensionRegistry{
		extensions: make(map[string]Extension),
		byType:     make(map[ExtensionType]map[string]Extension),
	}
}

// Register adds an extension.
func (er *ExtensionRegistry) Register(ext Extension) error {
	er.mu.Lock()
	defer er.mu.Unlock()

	if ext == nil {
		return fmt.Errorf("extension is nil")
	}
	name := ext.Name()
	if name == "" {
		return fmt.Errorf("extension name is required")
	}
	if _, exists := er.extensions[name]; exists {
		return fmt.Errorf("extension %s already registered", name)
	}

	er.extensions[name] = ext

	// Index by type
	extType := ext.Type()
	if _, ok := er.byType[extType]; !ok {
		er.byType[extType] = make(map[string]Extension)
	}
	er.byType[extType][name] = ext

	return nil
}

// Lookup returns an extension by name.
func (er *ExtensionRegistry) Lookup(name string) (Extension, bool) {
	er.mu.RLock()
	defer er.mu.RUnlock()
	ext, ok := er.extensions[name]
	return ext, ok
}

// ListByType returns all extensions of a given type.
func (er *ExtensionRegistry) ListByType(extType ExtensionType) []Extension {
	er.mu.RLock()
	defer er.mu.RUnlock()

	byType, ok := er.byType[extType]
	if !ok {
		return nil
	}

	result := make([]Extension, 0, len(byType))
	for _, ext := range byType {
		result = append(result, ext)
	}
	return result
}

// ListAll returns all registered extensions.
func (er *ExtensionRegistry) ListAll() []Extension {
	er.mu.RLock()
	defer er.mu.RUnlock()

	result := make([]Extension, 0, len(er.extensions))
	for _, ext := range er.extensions {
		result = append(result, ext)
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Name() < result[j].Name()
	})
	return result
}

// Unregister removes an extension.
func (er *ExtensionRegistry) Unregister(name string) {
	er.mu.Lock()
	defer er.mu.Unlock()

	ext, exists := er.extensions[name]
	if !exists {
		return
	}

	extType := ext.Type()
	delete(er.extensions, name)
	if byType, ok := er.byType[extType]; ok {
		delete(byType, name)
	}
}

// InitAll initializes all registered extensions.
func (er *ExtensionRegistry) InitAll(ctx context.Context, host Host) error {
	extensions := er.ListAll()

	for _, ext := range extensions {
		if err := ext.Init(ctx, host); err != nil {
			return fmt.Errorf("extension %s init failed: %w", ext.Name(), err)
		}
	}
	return nil
}

// StartAll starts all initialized extensions.
func (er *ExtensionRegistry) StartAll(ctx context.Context) error {
	extensions := er.ListAll()

	for _, ext := range extensions {
		if err := ext.Start(ctx); err != nil {
			return fmt.Errorf("extension %s start failed: %w", ext.Name(), err)
		}
	}
	return nil
}

// StopAll stops all extensions in reverse type order.
func (er *ExtensionRegistry) StopAll(ctx context.Context) error {
	extensions := er.ListAll()

	// Stop in reverse order
	for i := len(extensions) - 1; i >= 0; i-- {
		if ctx.Err() != nil {
			return nil
		}

		if err := extensions[i].Stop(ctx); err != nil {
			return fmt.Errorf("extension %s stop failed: %w", extensions[i].Name(), err)
		}
	}
	return nil
}

// ExtractCLICommands collects all CLI commands from CLIProvider extensions.
func (er *ExtensionRegistry) ExtractCLICommands() []CLICommand {
	extensions := er.ListByType(ExtCLI)

	var commands []CLICommand
	for _, ext := range extensions {
		cliExt, ok := ext.(CLIProvider)
		if !ok {
			continue
		}
		commands = append(commands, cliExt.Commands()...)
	}

	sort.Slice(commands, func(i, j int) bool {
		return commands[i].Name < commands[j].Name
	})
	return commands
}

// Ensure core is used.
var _ = core.HealthOK
