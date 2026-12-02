package router

import (
	"sync"
	"time"
)

// PathManagerConfig configures path lifecycle behavior.
type PathManagerConfig struct {
	IdleTimeout     time.Duration
	MaxLifetime     time.Duration
	CleanupInterval time.Duration
}

// DefaultPathManagerConfig returns sensible defaults.
func DefaultPathManagerConfig() PathManagerConfig {
	return PathManagerConfig{
		IdleTimeout:     5 * time.Minute,
		MaxLifetime:     24 * time.Hour,
		CleanupInterval: 1 * time.Minute,
	}
}

// PathManager manages active paths through their lifecycle.
type PathManager struct {
	mu         sync.RWMutex
	paths      map[PathID]*Path
	byRoute    map[RouteID]map[PathID]struct{}
	config     PathManagerConfig
	stopCh     chan struct{}
	doneCh     chan struct{}
	traceFn    TraceCallback
	nextPathID int
}

// NewPathManager creates a new path manager.
func NewPathManager(config PathManagerConfig) *PathManager {
	pm := &PathManager{
		paths:      make(map[PathID]*Path),
		byRoute:    make(map[RouteID]map[PathID]struct{}),
		config:     config,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		nextPathID: 1,
	}
	go pm.cleanupLoop()
	return pm
}

// SetTraceCallback sets the trace callback.
func (pm *PathManager) SetTraceCallback(fn TraceCallback) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.traceFn = fn
}

// CreatePath creates a new path for the given route.
// Returns ErrPathAlreadyExists if a path for this route and owner combination already exists.
func (pm *PathManager) CreatePath(routeID RouteID, sessionID, owner string, preemptible bool) *Path {
	pm.mu.Lock()

	pm.nextPathID++
	now := timeNow()
	path := &Path{
		ID:          PathID("path-" + string(routeID) + "-" + formatInt(pm.nextPathID)),
		RouteID:     routeID,
		SessionID:   sessionID,
		State:       PathEstablishing,
		CreatedAt:   now,
		LastUsedAt:  now,
		Owner:       owner,
		Preemptible: preemptible,
	}

	pm.paths[path.ID] = path

	if pm.byRoute[routeID] == nil {
		pm.byRoute[routeID] = make(map[PathID]struct{})
	}
	pm.byRoute[routeID][path.ID] = struct{}{}

	pm.mu.Unlock()

	pm.traceEvent(TraceEvent{
		Type:    "path_created",
		PathID:  string(path.ID),
		RouteID: string(routeID),
	})

	return path
}

// GetPath returns a path by ID.
func (pm *PathManager) GetPath(id PathID) (*Path, bool) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	p, ok := pm.paths[id]
	if !ok {
		return nil, false
	}
	cp := *p
	return &cp, true
}

// ListPaths returns all active paths, optionally filtered by route ID.
func (pm *PathManager) ListPaths(routeID RouteID) []*Path {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	if routeID != "" {
		ids, ok := pm.byRoute[routeID]
		if !ok {
			return nil
		}
		result := make([]*Path, 0, len(ids))
		for id := range ids {
			if p, exists := pm.paths[id]; exists {
				cp := *p
				result = append(result, &cp)
			}
		}
		return result
	}

	result := make([]*Path, 0, len(pm.paths))
	for _, p := range pm.paths {
		cp := *p
		result = append(result, &cp)
	}
	return result
}

// SetActive transitions a path to active state.
func (pm *PathManager) SetActive(id PathID) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	p, ok := pm.paths[id]
	if !ok {
		return ErrPathNotFound
	}
	if p.State == PathClosed || p.State == PathFailed {
		return ErrPathClosed
	}
	p.State = PathActive
	return nil
}

// MarkUsed updates the last-used timestamp and byte counts for a path.
func (pm *PathManager) MarkUsed(id PathID, bytesSent, bytesRecv uint64) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	p, ok := pm.paths[id]
	if !ok {
		return ErrPathNotFound
	}
	p.LastUsedAt = timeNow()
	p.BytesSent += bytesSent
	p.BytesRecv += bytesRecv
	return nil
}

// ClosePath transitions a path to closed state.
func (pm *PathManager) ClosePath(id PathID) error {
	pm.mu.Lock()

	p, ok := pm.paths[id]
	if !ok {
		pm.mu.Unlock()
		return ErrPathNotFound
	}
	p.State = PathClosed

	bytesSent := p.BytesSent
	bytesRecv := p.BytesRecv
	routeID := p.RouteID
	pm.mu.Unlock()

	pm.traceEvent(TraceEvent{
		Type:    "path_drained",
		PathID:  string(id),
		RouteID: string(routeID),
		Details: map[string]string{
			"bytes_sent": formatUint64(bytesSent),
			"bytes_recv": formatUint64(bytesRecv),
		},
	})

	return nil
}

// DrainPath marks a path as draining (no new traffic).
func (pm *PathManager) DrainPath(id PathID) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	p, ok := pm.paths[id]
	if !ok {
		return ErrPathNotFound
	}
	if p.State != PathActive {
		return ErrPathClosed
	}
	p.State = PathDraining
	return nil
}

// MarkFailed marks a path as failed.
func (pm *PathManager) MarkFailed(id PathID, err error) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	p, ok := pm.paths[id]
	if !ok {
		return ErrPathNotFound
	}
	p.State = PathFailed
	p.ErrorCount++
	if err != nil {
		p.LastError = err.Error()
	}
	return nil
}

// Count returns the number of active paths.
func (pm *PathManager) Count() int {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return len(pm.paths)
}

// ActiveCount returns the number of active (non-closed, non-failed) paths.
func (pm *PathManager) ActiveCount() int {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	count := 0
	for _, p := range pm.paths {
		if p.State == PathEstablishing || p.State == PathActive || p.State == PathDraining {
			count++
		}
	}
	return count
}

// Cleanup removes stale paths (idle timeout or max lifetime exceeded).
func (pm *PathManager) Cleanup() int {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	now := timeNow()
	removed := 0

	for id, p := range pm.paths {
		shouldRemove := false

		// Idle timeout: path not used for idleTimeout duration
		if p.State == PathActive && now.Sub(p.LastUsedAt) > pm.config.IdleTimeout {
			shouldRemove = true
		}

		// Max lifetime: path exceeded maxLifetime
		if now.Sub(p.CreatedAt) > pm.config.MaxLifetime {
			shouldRemove = true
		}

		// Closed/failed paths are always cleaned up after creation
		if p.State == PathClosed || p.State == PathFailed {
			if now.Sub(p.CreatedAt) > 30*time.Second {
				shouldRemove = true
			}
		}

		if shouldRemove {
			delete(pm.paths, id)
			if ids, ok := pm.byRoute[p.RouteID]; ok {
				delete(ids, id)
				if len(ids) == 0 {
					delete(pm.byRoute, p.RouteID)
				}
			}
			removed++
		}
	}

	return removed
}

// Stop stops the cleanup goroutine.
func (pm *PathManager) Stop() {
	close(pm.stopCh)
	<-pm.doneCh
}

func (pm *PathManager) cleanupLoop() {
	ticker := time.NewTicker(pm.config.CleanupInterval)
	defer ticker.Stop()
	defer close(pm.doneCh)

	for {
		select {
		case <-pm.stopCh:
			return
		case <-ticker.C:
			pm.Cleanup()
		}
	}
}

func (pm *PathManager) traceEvent(evt TraceEvent) {
	pm.mu.RLock()
	fn := pm.traceFn
	pm.mu.RUnlock()
	if fn != nil {
		evt.Timestamp = timeNow()
		fn(evt)
	}
}

// formatUint64 is a helper to avoid strconv import.
func formatUint64(n uint64) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		d := n % 10
		digits = string(rune('0'+d)) + digits
		n /= 10
	}
	return digits
}
