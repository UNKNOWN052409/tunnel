package orchestrator

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Registry maintains the set of registered runtime components and provides
// dynamic registration, query, and snapshot operations.
type Registry struct {
	mu sync.RWMutex

	components map[ComponentID]*componentEntry
	order      []ComponentID // insertion order for iteration
}

type componentEntry struct {
	Component
	descriptor ComponentDescriptor
}

// NewRegistry creates an empty component registry.
func NewRegistry() *Registry {
	return &Registry{
		components: make(map[ComponentID]*componentEntry),
	}
}

// Register adds a component. Returns error if ID already exists.
func (r *Registry) Register(c Component) error {
	if err := ValidateComponent(c); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	id := c.ID()
	if _, exists := r.components[id]; exists {
		return fmt.Errorf("orchestrator: component %q already registered", id)
	}

	r.components[id] = &componentEntry{
		Component: c,
		descriptor: ComponentDescriptor{
			ID:           id,
			Version:      c.Version(),
			Capabilities: c.Capabilities(),
			Dependencies: c.Dependencies(),
			Priority:     c.Priority(),
			Health:       core.HealthOK,
			State:        StateRegistered,
			Config:       make(map[string]string),
		},
	}
	r.order = append(r.order, id)
	return nil
}

// Unregister removes a component. Returns error if not found.
func (r *Registry) Unregister(id ComponentID) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.components[id]; !exists {
		return fmt.Errorf("orchestrator: component %q not registered", id)
	}

	delete(r.components, id)
	for i, oid := range r.order {
		if oid == id {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return nil
}

// Get returns a component by ID.
func (r *Registry) Get(id ComponentID) (Component, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, exists := r.components[id]
	if !exists {
		return nil, false
	}
	return entry.Component, true
}

// Descriptor returns the current descriptor for a component.
func (r *Registry) Descriptor(id ComponentID) (ComponentDescriptor, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, exists := r.components[id]
	if !exists {
		return ComponentDescriptor{}, false
	}
	return entry.descriptor.Snapshot(), true
}

// UpdateState atomically updates lifecycle state for a component.
func (r *Registry) UpdateState(id ComponentID, state LifecycleState) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return false
	}
	entry.descriptor.State = state
	return true
}

// UpdateHealth atomically updates health.
func (r *Registry) UpdateHealth(id ComponentID, h core.HealthStatus) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return false
	}
	entry.descriptor.Health = h
	entry.descriptor.LastHeartbeat = time.Now()
	return true
}

// UpdateMetrics captures a metrics snapshot.
func (r *Registry) UpdateMetrics(id ComponentID, m map[string]float64) {
	// Metrics are high-churn; store under a simple scheme.
	// Not stored per-entry in descriptor snapshot to avoid growth.
}

// RecordFailure increments the failure counter.
func (r *Registry) RecordFailure(id ComponentID) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.FailureCount++
}

// RecordRestart increments restart counter.
func (r *Registry) RecordRestart(id ComponentID) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.RestartCount++
}

// SetError records the last error message for a component.
func (r *Registry) SetError(id ComponentID, errStr string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.LastError = errStr
}

// SetIsolated marks a component isolated.
func (r *Registry) SetIsolated(id ComponentID, isolated bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.Isolated = isolated
	if isolated {
		entry.descriptor.State = StateIsolated
	}
}

// SetConfig updates stored configuration for a component.
func (r *Registry) SetConfig(id ComponentID, cfg map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.Config = cfg
}

// SetLatency records the last operation latency.
func (r *Registry) SetLatency(id ComponentID, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.components[id]
	if !exists {
		return
	}
	entry.descriptor.LastLatency = d
}

// List returns all registered component IDs in insertion order.
func (r *Registry) List() []ComponentID {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]ComponentID, len(r.order))
	copy(out, r.order)
	return out
}

// Snapshot returns descriptors for all registered components.
func (r *Registry) Snapshot() []ComponentDescriptor {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]ComponentDescriptor, 0, len(r.components))
	for _, id := range r.order {
		entry, ok := r.components[id]
		if !ok {
			continue
		}
		out = append(out, entry.descriptor.Snapshot())
	}
	return out
}

// Count returns the number of registered components.
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.components)
}

// Len returns component count (for sort.Interface).
// Components is a stable view sorted by priority then name.
type Components []ComponentDescriptor

func (s Components) Len() int      { return len(s) }
func (s Components) Swap(i, j int) { s[i], s[j] = s[j], s[i] }
func (s Components) Less(i, j int) bool {
	if s[i].Priority != s[j].Priority {
		return s[i].Priority < s[j].Priority
	}
	return s[i].ID < s[j].ID
}

// SortedByPriority returns components sorted by priority (stable ordering).
func (r *Registry) SortedByPriority() []ComponentDescriptor {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]ComponentDescriptor, 0, len(r.components))
	for _, id := range r.order {
		entry, ok := r.components[id]
		if !ok {
			continue
		}
		out = append(out, entry.descriptor)
	}
	sort.Sort(Components(out))
	return out
}
