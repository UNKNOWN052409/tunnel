package cognitive

import (
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// CognitiveMemory — in-memory ring buffer with categories
// ──────────────────────────────────────────────

// MemoryCategory classifies entries stored in cognitive memory.
type MemoryCategory int32

const (
	MemPolicyOutcome      MemoryCategory = iota // Policy evaluation results
	MemFailure                                  // Detected failures
	MemRecovery                                 // Recovery actions and outcomes
	MemOptimization                             // Optimization decisions
	MemTransportHistory                         // Transport selection history
	MemRouteHistory                             // Route selection history
	MemHotspotHistory                           // Hot/ cold spot history
	MemPerformanceHistory                       // Performance measurements
	MemThermalHistory                           // Thermal/power history
	MemResourceHistory                          // Resource usage history
	MemUserIntentHistory                        // Declared user intents
	MemPluginHistory                            // Plugin lifecycle events
)

func (mc MemoryCategory) String() string {
	switch mc {
	case MemPolicyOutcome:
		return "policy_outcome"
	case MemFailure:
		return "failure"
	case MemRecovery:
		return "recovery"
	case MemOptimization:
		return "optimization"
	case MemTransportHistory:
		return "transport_history"
	case MemRouteHistory:
		return "route_history"
	case MemHotspotHistory:
		return "hotspot_history"
	case MemPerformanceHistory:
		return "performance_history"
	case MemThermalHistory:
		return "thermal_history"
	case MemResourceHistory:
		return "resource_history"
	case MemUserIntentHistory:
		return "user_intent_history"
	case MemPluginHistory:
		return "plugin_history"
	default:
		return "unknown"
	}
}

// MemoryEntry is a single stored item in cognitive memory.
type MemoryEntry struct {
	ID        CognitiveID    `json:"id"`
	Category  MemoryCategory `json:"category"`
	Timestamp time.Time      `json:"timestamp"`
	Expiry    time.Time      `json:"expiry"`
	Data      interface{}    `json:"data"`
	Meta      *DecisionMeta  `json:"meta,omitempty"`
}

// CognitiveMemory provides persistent storage for CCF runtime memory.
// Uses in-memory ring buffers per category. No personal data is stored.
type CognitiveMemory struct {
	mu        sync.RWMutex
	entries   map[MemoryCategory]*memoryRing
	capacity  int
	retention time.Duration
	nextID    uint64
}

type memoryRing struct {
	buffer  []*MemoryEntry
	next    int
	count   int
	oldest  time.Time
}

func newMemoryRing(capacity int) *memoryRing {
	if capacity <= 0 {
		capacity = 1000
	}
	return &memoryRing{
		buffer: make([]*MemoryEntry, capacity),
	}
}

func (mr *memoryRing) add(entry *MemoryEntry) {
	mr.buffer[mr.next] = entry
	mr.next = (mr.next + 1) % len(mr.buffer)
	if mr.count < len(mr.buffer) {
		mr.count++
	}
	// Track oldest for GC
	if mr.oldest.IsZero() || entry.Timestamp.Before(mr.oldest) {
		mr.oldest = entry.Timestamp
	}
}

func (mr *memoryRing) query(filter MemoryFilter) []*MemoryEntry {
	var result []*MemoryEntry
	for i := 0; i < mr.count; i++ {
		pos := (mr.next - 1 - i + len(mr.buffer)) % len(mr.buffer)
		entry := mr.buffer[pos]
		if entry == nil {
			continue
		}
		if !filter.TimeRangeFrom.IsZero() && entry.Timestamp.Before(filter.TimeRangeFrom) {
			continue
		}
		if !filter.TimeRangeTo.IsZero() && entry.Timestamp.After(filter.TimeRangeTo) {
			continue
		}
		if filter.MinConfidence > 0 && entry.Meta != nil && entry.Meta.Confidence < filter.MinConfidence {
			continue
		}
		result = append(result, entry)
		if filter.Limit > 0 && len(result) >= filter.Limit {
			break
		}
	}
	return result
}

// MemoryFilter filters memory entries by various dimensions.
type MemoryFilter struct {
	Categories    []MemoryCategory
	TimeRangeFrom time.Time
	TimeRangeTo   time.Time
	MinConfidence float64
	Limit         int
}

// NewCognitiveMemory creates a new cognitive memory store.
func NewCognitiveMemory(capacity int, retention time.Duration) *CognitiveMemory {
	if capacity <= 0 {
		capacity = 10000
	}
	if retention <= 0 {
		retention = 24 * time.Hour
	}
	cm := &CognitiveMemory{
		entries:   make(map[MemoryCategory]*memoryRing),
		capacity:  capacity,
		retention: retention,
	}
	// Pre-allocate rings for all categories
	for i := MemPolicyOutcome; i <= MemPluginHistory; i++ {
		cm.entries[i] = newMemoryRing(capacity)
	}
	return cm
}

// Store adds an entry to cognitive memory.
func (cm *CognitiveMemory) Store(category MemoryCategory, data interface{}, meta *DecisionMeta) (CognitiveID, error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	id := CognitiveID(fmt.Sprintf("mem-%d-%d", category, cm.nextID))
	cm.nextID++

	entry := &MemoryEntry{
		ID:        id,
		Category:  category,
		Timestamp: time.Now(),
		Expiry:    time.Now().Add(cm.retention),
		Data:      data,
		Meta:      meta,
	}

	ring, ok := cm.entries[category]
	if !ok {
		ring = newMemoryRing(cm.capacity)
		cm.entries[category] = ring
	}
	ring.add(entry)
	return id, nil
}

// Query retrieves entries matching the filter.
func (cm *CognitiveMemory) Query(filter MemoryFilter) []*MemoryEntry {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	var results []*MemoryEntry
	if len(filter.Categories) == 0 {
		// Search all categories
		for _, ring := range cm.entries {
			results = append(results, ring.query(filter)...)
		}
	} else {
		for _, cat := range filter.Categories {
			if ring, ok := cm.entries[cat]; ok {
				results = append(results, ring.query(filter)...)
			}
		}
	}
	return results
}

// Size returns total entries across all categories.
func (cm *CognitiveMemory) Size() int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	total := 0
	for _, ring := range cm.entries {
		total += ring.count
	}
	return total
}

// CategorySize returns entries in a specific category.
func (cm *CognitiveMemory) CategorySize(cat MemoryCategory) int {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	if ring, ok := cm.entries[cat]; ok {
		return ring.count
	}
	return 0
}

// GC expired entries.
func (cm *CognitiveMemory) GC() int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	now := time.Now()
	removed := 0
	for _, ring := range cm.entries {
		for i := 0; i < ring.count; i++ {
			pos := (ring.next - 1 - i + len(ring.buffer)) % len(ring.buffer)
			if entry := ring.buffer[pos]; entry != nil && now.After(entry.Expiry) {
				ring.buffer[pos] = nil
				removed++
			}
		}
	}
	return removed
}
