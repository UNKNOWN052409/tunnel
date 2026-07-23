package tunnel

import (
	"context"
	"errors"
	"sync"
)

// Registry manages available tunnel types and provides lookup/selection.
type Registry interface {
	Register(t Tunnel, info TunnelInfo) error
	Unregister(name string) error
	Lookup(name string) (Tunnel, bool)
	SelectByCapability(caps TunnelCapabilities) (Tunnel, error)
	List() []TunnelInfo
}

// TunnelRegistry is the default Registry implementation.
type TunnelRegistry struct {
	mu      sync.RWMutex
	tunnels map[string]Tunnel
	infos   map[string]TunnelInfo
}

// NewRegistry creates a new tunnel registry.
func NewRegistry() *TunnelRegistry {
	return &TunnelRegistry{
		tunnels: make(map[string]Tunnel),
		infos:   make(map[string]TunnelInfo),
	}
}

// Register adds a tunnel to the registry.
func (r *TunnelRegistry) Register(t Tunnel, info TunnelInfo) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	name := info.Name
	if name == "" {
		return errors.New("tunnel registry: info.Name must not be empty")
	}
	if _, exists := r.tunnels[name]; exists {
		return errors.New("tunnel registry: tunnel already registered: " + name)
	}

	r.tunnels[name] = t
	r.infos[name] = info
	return nil
}

// Unregister removes a tunnel from the registry.
func (r *TunnelRegistry) Unregister(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.tunnels[name]; !exists {
		return errors.New("tunnel registry: tunnel not found: " + name)
	}

	delete(r.tunnels, name)
	delete(r.infos, name)
	return nil
}

// Lookup returns a tunnel by name.
func (r *TunnelRegistry) Lookup(name string) (Tunnel, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.tunnels[name]
	return t, ok
}

// SelectByCapability finds the first tunnel matching the required capabilities.
func (r *TunnelRegistry) SelectByCapability(caps TunnelCapabilities) (Tunnel, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for name, t := range r.tunnels {
		info := r.infos[name]
		// Only consider active-capable tunnels
		if info.State == TunnelStateActive || info.State == TunnelStateNew {
			tc := t.Capabilities()
			if capabilitiesMatch(tc, caps) {
				return t, nil
			}
		}
	}
	return nil, ErrNoSuitableTunnel
}

// List returns info for all registered tunnels.
func (r *TunnelRegistry) List() []TunnelInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	infos := make([]TunnelInfo, 0, len(r.infos))
	for _, info := range r.infos {
		infos = append(infos, info)
	}
	return infos
}

func capabilitiesMatch(have, need TunnelCapabilities) bool {
	if need.Multiplex && !have.Multiplex {
		return false
	}
	if need.Compression && !have.Compression {
		return false
	}
	if need.Encryption && !have.Encryption {
		return false
	}
	if need.FlowControl && !have.FlowControl {
		return false
	}
	if need.Keepalive && !have.Keepalive {
		return false
	}
	if need.Reconnect && !have.Reconnect {
		return false
	}
	if need.MaxChannels > 0 && have.MaxChannels > 0 && need.MaxChannels > have.MaxChannels {
		return false
	}
	return true
}

// Manager orchestrates the tunnel lifecycle.
type Manager struct {
	registry *TunnelRegistry

	mu         sync.Mutex
	started    bool
	onShutdown []func()
}

// NewManager creates a new tunnel manager.
func NewManager(registry *TunnelRegistry) *Manager {
	return &Manager{
		registry: registry,
	}
}

// Registry returns the underlying registry.
func (m *Manager) Registry() *TunnelRegistry {
	return m.registry
}

// Register adds a tunnel to the manager's registry.
func (m *Manager) Register(t Tunnel, info TunnelInfo) error {
	return m.registry.Register(t, info)
}

// Unregister removes a tunnel.
func (m *Manager) Unregister(name string) error {
	return m.registry.Unregister(name)
}

// Lookup returns a tunnel by name.
func (m *Manager) Lookup(name string) (Tunnel, bool) {
	return m.registry.Lookup(name)
}

// Health returns health status for all registered tunnels.
func (m *Manager) Health(ctx context.Context) map[string]TunnelHealth {
	m.registry.mu.RLock()
	defer m.registry.mu.RUnlock()

	result := make(map[string]TunnelHealth, len(m.registry.tunnels))
	for name, t := range m.registry.tunnels {
		result[name] = t.Health(ctx)
	}
	return result
}

// Shutdown gracefully closes all tunnels.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.started = false

	// Execute shutdown hooks in reverse order
	for i := len(m.onShutdown) - 1; i >= 0; i-- {
		m.onShutdown[i]()
	}

	// Close all tunnels
	m.registry.mu.Lock()
	for name, t := range m.registry.tunnels {
		t.Close()
		delete(m.registry.tunnels, name)
		delete(m.registry.infos, name)
	}
	m.registry.mu.Unlock()
}

// OnShutdown registers a callback to run during shutdown.
func (m *Manager) OnShutdown(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onShutdown = append(m.onShutdown, fn)
}
