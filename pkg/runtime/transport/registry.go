package transport

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// registryEntry holds a registered transport with its priority.
type registryEntry struct {
	transport Transport
	priority  int
}

// registry implements Registry.
type registry struct {
	mu   sync.RWMutex
	ents map[string]registryEntry
}

// NewRegistry creates an empty transport registry.
func NewRegistry() Registry {
	return &registry{
		ents: make(map[string]registryEntry),
	}
}

func (r *registry) Register(t Transport, priority int) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	name := t.Info().Name
	if _, exists := r.ents[name]; exists {
		return fmt.Errorf("transport %q already registered", name)
	}
	r.ents[name] = registryEntry{transport: t, priority: priority}
	return nil
}

func (r *registry) Unregister(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.ents[name]; !exists {
		return fmt.Errorf("transport %q not found", name)
	}
	delete(r.ents, name)
	return nil
}

func (r *registry) Lookup(name string) (Transport, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.ents[name]
	if !ok {
		return nil, false
	}
	return entry.transport, true
}

func (r *registry) SelectByCapability(required TransportCapabilities) (Transport, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var best ScoredTransport
	for _, entry := range r.ents {
		caps := entry.transport.Capabilities()
		score := scoreCapabilityMatch(required, caps, entry.priority)
		if score > 0 && score > best.Score {
			best = ScoredTransport{Transport: entry.transport, Score: score}
		}
	}
	if best.Transport == nil {
		return nil, ErrNoSuitableTransport
	}
	return best.Transport, nil
}

func (r *registry) SelectByPreference(required TransportCapabilities, order []string) (Transport, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Build preference order map
	pref := make(map[string]int)
	for i, name := range order {
		pref[name] = len(order) - i // higher = better
	}

	var best ScoredTransport
	for _, entry := range r.ents {
		name := entry.transport.Info().Name
		caps := entry.transport.Capabilities()
		score := scoreCapabilityMatch(required, caps, entry.priority)
		if prefScore, ok := pref[name]; ok {
			score += prefScore * 5 // preference is significant
		}
		if score > 0 && score > best.Score {
			best = ScoredTransport{Transport: entry.transport, Score: score}
		}
	}
	if best.Transport == nil {
		return nil, ErrNoSuitableTransport
	}
	return best.Transport, nil
}

func (r *registry) List() []TransportInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	infos := make([]TransportInfo, 0, len(r.ents))
	for _, entry := range r.ents {
		infos = append(infos, entry.transport.Info())
	}
	sort.Slice(infos, func(i, j int) bool {
		return infos[i].Name < infos[j].Name
	})
	return infos
}

func scoreCapabilityMatch(required, actual TransportCapabilities, priority int) int {
	score := 1
	if required.Encryption && actual.Encryption {
		score += 10
	}
	if required.Reliable && actual.Reliable {
		score += 10
	}
	if required.Ordered && actual.Ordered {
		score += 5
	}
	if required.FlowControl && actual.FlowControl {
		score += 3
	}
	if required.Multiplex && actual.Multiplex {
		score += 3
	}
	if required.Datagram && actual.Datagram {
		score += 5
	}
	score += priority * 2
	return score
}

// Manager manages transport lifecycle and integrates with the runtime.
type Manager struct {
	reg          Registry
	mu           sync.Mutex
	transports   []Transport
	observers    []func(string, interface{})
}

// NewManager creates a transport manager with the given registry.
func NewManager(reg Registry) *Manager {
	if reg == nil {
		reg = NewRegistry()
	}
	return &Manager{
		reg: reg,
	}
}

// Register adds a transport to the manager.
func (m *Manager) Register(t Transport, priority int) error {
	if err := m.reg.Register(t, priority); err != nil {
		return err
	}
	m.mu.Lock()
	m.transports = append(m.transports, t)
	m.mu.Unlock()
	m.notify("registered", t.Info().Name)
	return nil
}

// Registry returns the underlying registry.
func (m *Manager) Registry() Registry { return m.reg }

// Health returns the aggregate health of all transports.
func (m *Manager) Health(ctx context.Context) map[string]TransportHealth {
	m.mu.Lock()
	ts := make([]Transport, len(m.transports))
	copy(ts, m.transports)
	m.mu.Unlock()

	result := make(map[string]TransportHealth)
	for _, t := range ts {
		result[t.Info().Name] = t.Health(ctx)
	}
	return result
}

// Shutdown closes all transports.
func (m *Manager) Shutdown() error {
	m.mu.Lock()
	ts := m.transports
	m.transports = nil
	m.mu.Unlock()

	var lastErr error
	for _, t := range ts {
		m.notify("shutdown", t.Info().Name)
	}
	return lastErr
}

// Observer registers a lifecycle observer.
func (m *Manager) Observer(fn func(string, interface{})) {
	m.mu.Lock()
	m.observers = append(m.observers, fn)
	m.mu.Unlock()
}

func (m *Manager) notify(event string, data interface{}) {
	m.mu.Lock()
	obs := make([]func(string, interface{}), len(m.observers))
	copy(obs, m.observers)
	m.mu.Unlock()
	for _, fn := range obs {
		fn(event, data)
	}
}
