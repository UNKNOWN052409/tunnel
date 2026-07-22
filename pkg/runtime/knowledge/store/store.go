// Package store implements the in-memory knowledge store with indexing, GC, and persistence.
package store

import (
	"container/heap"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// InMemoryKnowledgeStore implements knowledge.KnowledgeStore.
type InMemoryKnowledgeStore struct {
	mu       sync.RWMutex
	entries  map[knowledge.KnowledgeID]*knowledge.KnowledgeEntry
	byCat    map[knowledge.KnowledgeCategory]map[knowledge.KnowledgeID]struct{}
	bySrc    map[string]map[knowledge.KnowledgeID]struct{}
	expHeap  expiryHeap
}

// NewInMemoryKnowledgeStore creates a new in-memory knowledge store.
func NewInMemoryKnowledgeStore() *InMemoryKnowledgeStore {
	return &InMemoryKnowledgeStore{
		entries: make(map[knowledge.KnowledgeID]*knowledge.KnowledgeEntry),
		byCat:   make(map[knowledge.KnowledgeCategory]map[knowledge.KnowledgeID]struct{}),
		bySrc:   make(map[string]map[knowledge.KnowledgeID]struct{}),
	}
}

// Get retrieves a knowledge entry by ID.
func (s *InMemoryKnowledgeStore) Get(id knowledge.KnowledgeID) (*knowledge.KnowledgeEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[id]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}
	if !entry.Expiration.IsZero() && time.Now().After(entry.Expiration) {
		return nil, knowledge.ErrExpiredEntry
	}
	return entry, nil
}

// validate checks a knowledge entry's fields.
func validate(entry *knowledge.KnowledgeEntry) error {
	if entry.ID == "" {
		return &knowledge.KnowledgeError{Code: "INVALID_ID", Message: "knowledge entry ID must not be empty"}
	}
	if entry.Confidence < 0 || entry.Confidence > 1 {
		return knowledge.ErrInvalidConfidence
	}
	cat := entry.Category
	if cat < knowledge.CategoryPerformance || cat > knowledge.CategoryExperience {
		return knowledge.ErrInvalidCategory
	}
	return nil
}

// Set stores a knowledge entry.
func (s *InMemoryKnowledgeStore) Set(entry *knowledge.KnowledgeEntry) error {
	if err := validate(entry); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	id := entry.ID
	old, exists := s.entries[id]
	if exists {
		// Remove old index entries
		s.removeFromIndex(old)
	}

	s.entries[id] = entry

	// Update category index
	if _, ok := s.byCat[entry.Category]; !ok {
		s.byCat[entry.Category] = make(map[knowledge.KnowledgeID]struct{})
	}
	s.byCat[entry.Category][id] = struct{}{}

	// Update source index
	if entry.Source != "" {
		if _, ok := s.bySrc[entry.Source]; !ok {
			s.bySrc[entry.Source] = make(map[knowledge.KnowledgeID]struct{})
		}
		s.bySrc[entry.Source][id] = struct{}{}
	}

	// Update expiry heap for GC
	if !entry.Expiration.IsZero() {
		heap.Push(&s.expHeap, expiryItem{id: id, expiresAt: entry.Expiration})
	}

	return nil
}

// Query filters knowledge entries.
func (s *InMemoryKnowledgeStore) Query(filter knowledge.KnowledgeFilter) ([]*knowledge.KnowledgeEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*knowledge.KnowledgeEntry

	// If filtering by category, iterate over that category's entries
	if len(filter.Categories) > 0 {
		seen := make(map[knowledge.KnowledgeID]struct{})
		for _, cat := range filter.Categories {
			if ids, ok := s.byCat[cat]; ok {
				for id := range ids {
					if _, already := seen[id]; !already {
						if entry, exists := s.entries[id]; exists {
							if s.matchFilter(entry, filter) {
								result = append(result, entry)
							}
							seen[id] = struct{}{}
						}
					}
				}
			}
		}
	} else {
		for _, entry := range s.entries {
			if s.matchFilter(entry, filter) {
				result = append(result, entry)
			}
		}
	}

	// Sort by confidence descending, then by timestamp descending
	sort.Slice(result, func(i, j int) bool {
		if result[i].Confidence != result[j].Confidence {
			return result[i].Confidence > result[j].Confidence
		}
		return result[i].Timestamp.After(result[j].Timestamp)
	})

	return result, nil
}

func (s *InMemoryKnowledgeStore) matchFilter(entry *knowledge.KnowledgeEntry, filter knowledge.KnowledgeFilter) bool {
	// Category filter is handled before calling
	if !entry.Expiration.IsZero() && time.Now().After(entry.Expiration) {
		return false // expired entries excluded from queries
	}
	if len(filter.Sources) > 0 {
		found := false
		for _, src := range filter.Sources {
			if entry.Source == src {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if filter.MinConfidence > 0 && entry.Confidence < filter.MinConfidence {
		return false
	}
	if filter.MaxConfidence > 0 && entry.Confidence > filter.MaxConfidence {
		return false
	}
	if !filter.TimeRangeFrom.IsZero() && entry.Timestamp.Before(filter.TimeRangeFrom) {
		return false
	}
	if !filter.TimeRangeTo.IsZero() && entry.Timestamp.After(filter.TimeRangeTo) {
		return false
	}
	return true
}

// Delete removes a knowledge entry.
func (s *InMemoryKnowledgeStore) Delete(id knowledge.KnowledgeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	if !ok {
		return knowledge.ErrEntryNotFound
	}
	s.removeFromIndex(entry)
	delete(s.entries, id)
	return nil
}

func (s *InMemoryKnowledgeStore) removeFromIndex(entry *knowledge.KnowledgeEntry) {
	if ids, ok := s.byCat[entry.Category]; ok {
		delete(ids, entry.ID)
		if len(ids) == 0 {
			delete(s.byCat, entry.Category)
		}
	}
	if entry.Source != "" {
		if ids, ok := s.bySrc[entry.Source]; ok {
			delete(ids, entry.ID)
			if len(ids) == 0 {
				delete(s.bySrc, entry.Source)
			}
		}
	}
}

// List returns all knowledge entry IDs.
func (s *InMemoryKnowledgeStore) List() ([]knowledge.KnowledgeID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]knowledge.KnowledgeID, 0, len(s.entries))
	for id := range s.entries {
		ids = append(ids, id)
	}
	return ids, nil
}

// GetRelated performs a depth-limited DFS traversal of relationship links.
func (s *InMemoryKnowledgeStore) GetRelated(id knowledge.KnowledgeID, maxDepth int) ([]*knowledge.KnowledgeEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.entries[id]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}

	visited := make(map[knowledge.KnowledgeID]bool)
	visited[id] = true // mark start to avoid re-visiting
	var result []*knowledge.KnowledgeEntry
	s.dfsRelated(entry, visited, &result, 0, maxDepth)
	return result, nil
}

func (s *InMemoryKnowledgeStore) dfsRelated(entry *knowledge.KnowledgeEntry, visited map[knowledge.KnowledgeID]bool, result *[]*knowledge.KnowledgeEntry, depth, maxDepth int) {
	if depth >= maxDepth {
		return
	}
	for _, relID := range entry.Relationships {
		if relID == entry.ID {
			continue // skip self-references
		}
		if visited[relID] {
			continue
		}
		visited[relID] = true
		if rel, ok := s.entries[relID]; ok {
			*result = append(*result, rel)
			s.dfsRelated(rel, visited, result, depth+1, maxDepth)
		}
	}
}

// Size returns the number of entries in the store.
func (s *InMemoryKnowledgeStore) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.entries)
}

// GC removes all expired entries. Returns count of removed entries.
func (s *InMemoryKnowledgeStore) GC() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	var removed int
	for s.expHeap.Len() > 0 {
		item := s.expHeap[0]
		if item.expiresAt.After(now) {
			break
		}
		heap.Pop(&s.expHeap)
		if entry, ok := s.entries[item.id]; ok {
			if !entry.Expiration.IsZero() && entry.Expiration.Before(now) {
				s.removeFromIndex(entry)
				delete(s.entries, item.id)
				removed++
			}
		}
	}
	return removed
}

// SaveSnapshot saves the store to a JSON file atomically.
func (s *InMemoryKnowledgeStore) SaveSnapshot(path string) error {
	s.mu.RLock()
	entries := make([]*knowledge.KnowledgeEntry, 0, len(s.entries))
	for _, entry := range s.entries {
		entries = append(entries, entry)
	}
	s.mu.RUnlock()

	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	if dir != "" {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}

	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

// LoadSnapshot loads the store from a JSON file.
func (s *InMemoryKnowledgeStore) LoadSnapshot(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	var entries []*knowledge.KnowledgeEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Clear existing
	s.entries = make(map[knowledge.KnowledgeID]*knowledge.KnowledgeEntry)
	s.byCat = make(map[knowledge.KnowledgeCategory]map[knowledge.KnowledgeID]struct{})
	s.bySrc = make(map[string]map[knowledge.KnowledgeID]struct{})
	s.expHeap = nil

	for _, entry := range entries {
		id := entry.ID
		s.entries[id] = entry

		if _, ok := s.byCat[entry.Category]; !ok {
			s.byCat[entry.Category] = make(map[knowledge.KnowledgeID]struct{})
		}
		s.byCat[entry.Category][id] = struct{}{}

		if entry.Source != "" {
			if _, ok := s.bySrc[entry.Source]; !ok {
				s.bySrc[entry.Source] = make(map[knowledge.KnowledgeID]struct{})
			}
			s.bySrc[entry.Source][id] = struct{}{}
		}

		if !entry.Expiration.IsZero() {
			heap.Push(&s.expHeap, expiryItem{id: id, expiresAt: entry.Expiration})
		}
	}

	return nil
}

// expiryItem for the min-heap used for GC sweep.
type expiryItem struct {
	id        knowledge.KnowledgeID
	expiresAt time.Time
}

type expiryHeap []expiryItem

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].expiresAt.Before(h[j].expiresAt) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *expiryHeap) Push(x interface{}) {
	*h = append(*h, x.(expiryItem))
}

func (h *expiryHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[0 : n-1]
	return item
}
