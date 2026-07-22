package router

import (
	"encoding/gob"
	"fmt"
	"os"
	"sync"
)

func init() {
	// Register types for gob encoding
	gob.Register(&Route{})
	gob.Register(map[string]string{})
}

// Save persists the route registry to a file using gob encoding.
// Returns the number of routes saved.
func (r *RouteRegistry) Save(path string) (int, error) {
	r.mu.RLock()
	routes := make([]*Route, 0, len(r.routes))
	for _, route := range r.routes {
		routes = append(routes, route.Clone())
	}
	count := len(routes)
	r.mu.RUnlock()

	f, err := os.Create(path)
	if err != nil {
		return 0, fmt.Errorf("route save create: %w", err)
	}
	defer f.Close()

	enc := gob.NewEncoder(f)
	if err := enc.Encode(&routeRegistrySnapshot{
		Version: 1,
		Routes:  routes,
	}); err != nil {
		return 0, fmt.Errorf("route save encode: %w", err)
	}
	return count, nil
}

// Load restores the route registry from a gob-encoded file.
// Existing routes are preserved unless overwrite is true.
func (r *RouteRegistry) Load(path string, overwrite bool) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil // Not an error — file just doesn't exist yet
		}
		return 0, fmt.Errorf("route load open: %w", err)
	}
	defer f.Close()

	var snap routeRegistrySnapshot
	dec := gob.NewDecoder(f)
	if err := dec.Decode(&snap); err != nil {
		return 0, fmt.Errorf("route load decode: %w", err)
	}

	loaded := 0
	r.mu.Lock()
	for _, route := range snap.Routes {
		if _, exists := r.routes[route.ID]; exists && !overwrite {
			continue
		}
		r.routes[route.ID] = route
		for _, cap := range route.Capabilities {
			if r.byCap[cap] == nil {
				r.byCap[cap] = make(map[RouteID]struct{})
			}
			r.byCap[cap][route.ID] = struct{}{}
		}
		loaded++
	}
	r.mu.Unlock()
	return loaded, nil
}

// routeRegistrySnapshot is the serializable format for RouteRegistry.
type routeRegistrySnapshot struct {
	Version int
	Routes  []*Route
}

// Ensure sync is used.
var _ sync.Mutex
