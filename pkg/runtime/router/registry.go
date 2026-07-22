package router

import (
	"sort"
	"sync"
	"time"
)

// RouteRegistry is a thread-safe store of all known routes.
// It supports register, lookup, list, and filter operations,
// and provides channel-based change notifications.
type RouteRegistry struct {
	mu       sync.RWMutex
	routes   map[RouteID]*Route
	byCap    map[string]map[RouteID]struct{} // capability -> set of route IDs
	watchers []chan RouteEvent
}

// RouteEvent describes a change to the route registry.
type RouteEvent struct {
	Type  string // "added", "updated", "removed"
	Route *Route
}

// NewRouteRegistry creates a new route registry.
func NewRouteRegistry() *RouteRegistry {
	return &RouteRegistry{
		routes: make(map[RouteID]*Route),
		byCap:  make(map[string]map[RouteID]struct{}),
	}
}

// Register adds or updates a route in the registry.
func (r *RouteRegistry) Register(route *Route) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	existing, exists := r.routes[route.ID]
	now := timeNow()

	if exists {
		// Remove old capability indices
		for _, cap := range existing.Capabilities {
			delete(r.byCap[cap], route.ID)
			if len(r.byCap[cap]) == 0 {
				delete(r.byCap, cap)
			}
		}
	}

	route.updatedAt = now
	if !exists {
		route.createdAt = now
	}
	r.routes[route.ID] = route

	// Index by capability
	for _, cap := range route.Capabilities {
		if r.byCap[cap] == nil {
			r.byCap[cap] = make(map[RouteID]struct{})
		}
		r.byCap[cap][route.ID] = struct{}{}
	}

	// Notify watchers
	eventType := "added"
	if exists {
		eventType = "updated"
	}
	r.notify(RouteEvent{Type: eventType, Route: route.Clone()})

	return nil
}

// Unregister removes a route from the registry.
func (r *RouteRegistry) Unregister(id RouteID) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	route, exists := r.routes[id]
	if !exists {
		return ErrRouteNotFound
	}

	// Remove capability indices
	for _, cap := range route.Capabilities {
		delete(r.byCap[cap], id)
		if len(r.byCap[cap]) == 0 {
			delete(r.byCap, cap)
		}
	}

	delete(r.routes, id)
	r.notify(RouteEvent{Type: "removed", Route: route.Clone()})
	return nil
}

// Lookup returns a route by ID.
func (r *RouteRegistry) Lookup(id RouteID) (*Route, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	route, ok := r.routes[id]
	if !ok {
		return nil, false
	}
	return route.Clone(), true
}

// List returns all routes, optionally filtered.
func (r *RouteRegistry) List(filter *RouteFilter) []*Route {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*Route
	for _, route := range r.routes {
		if filter != nil {
			if !r.matchFilter(route, filter) {
				continue
			}
		}
		result = append(result, route.Clone())
	}
	return result
}

// SelectN returns the top N routes matching the given filter, ordered by score descending.
func (r *RouteRegistry) SelectN(filter *RouteFilter, n int) []*Route {
	routes := r.List(filter)
	sort.Slice(routes, func(i, j int) bool {
		return routes[i].Score > routes[j].Score
	})
	if n > 0 && n < len(routes) {
		routes = routes[:n]
	}
	return routes
}

// Count returns the total number of registered routes.
func (r *RouteRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.routes)
}

// UpdateRoute atomically updates a route's fields via the provided function.
func (r *RouteRegistry) UpdateRoute(id RouteID, fn func(route *Route)) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	route, exists := r.routes[id]
	if !exists {
		return ErrRouteNotFound
	}

	fn(route)
	route.updatedAt = timeNow()
	r.notify(RouteEvent{Type: "updated", Route: route.Clone()})
	return nil
}

// FindByCapability returns all routes that have the given capability.
func (r *RouteRegistry) FindByCapability(cap string) []*Route {
	r.mu.RLock()
	defer r.mu.RUnlock()

	ids, ok := r.byCap[cap]
	if !ok {
		return nil
	}

	result := make([]*Route, 0, len(ids))
	for id := range ids {
		if route, ok := r.routes[id]; ok {
			result = append(result, route.Clone())
		}
	}
	return result
}

// Watch returns a channel that receives route change events.
// The caller must drain the channel to avoid blocking the registry.
func (r *RouteRegistry) Watch() <-chan RouteEvent {
	ch := make(chan RouteEvent, 64)
	r.mu.Lock()
	r.watchers = append(r.watchers, ch)
	r.mu.Unlock()
	return ch
}

// Unwatch removes a watcher channel.
func (r *RouteRegistry) Unwatch(ch <-chan RouteEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, w := range r.watchers {
		if w == ch {
			r.watchers = append(r.watchers[:i], r.watchers[i+1:]...)
			close(w)
			return
		}
	}
}

func (r *RouteRegistry) matchFilter(route *Route, filter *RouteFilter) bool {
	if filter.Capability != "" && !route.HasCapability(filter.Capability) {
		return false
	}
	if filter.State >= 0 && route.State != filter.State {
		return false
	}
	if filter.TransportHint != "" && route.TransportHint != filter.TransportHint {
		return false
	}
	if filter.TagKey != "" {
		val, ok := route.Tags[filter.TagKey]
		if !ok || (filter.TagValue != "" && val != filter.TagValue) {
			return false
		}
	}
	if filter.MinPriority > route.Priority {
		return false
	}
	if filter.MaxCost > 0 && route.Cost > filter.MaxCost {
		return false
	}
	return true
}

func (r *RouteRegistry) notify(event RouteEvent) {
	for _, ch := range r.watchers {
		select {
		case ch <- event:
		default:
			// Drop event if watcher is slow
		}
	}
}

// timeNow is overridable in tests.
var timeNow = func() time.Time { return time.Now() }
