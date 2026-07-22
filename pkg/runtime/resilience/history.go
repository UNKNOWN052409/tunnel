package resilience

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// HistoryStore implementation
// ──────────────────────────────────────────────

// historyStore is an append-only ring buffer with periodic GC and JSON persistence.
type historyStore struct {
	mu              sync.RWMutex
	failures        []*FailureRecord
	recoveries      []*RecoveryRecord
	maxRecords      int
	retention       time.Duration
	ticker          *time.Ticker
	done            chan struct{}
	persistPath     string // empty = no persistence
}

// NewHistoryStore creates a history store with the given capacity and retention.
func NewHistoryStore(maxRecords int, retention time.Duration) *historyStore {
	if maxRecords <= 0 {
		maxRecords = 10000
	}
	if retention <= 0 {
		retention = 7 * 24 * time.Hour
	}
	return &historyStore{
		failures:   make([]*FailureRecord, 0, maxRecords/2),
		recoveries: make([]*RecoveryRecord, 0, maxRecords/2),
		maxRecords: maxRecords,
		retention:  retention,
		done:       make(chan struct{}),
	}
}

// RecordFailure stores a failure record and returns its ID.
func (s *historyStore) RecordFailure(record *FailureRecord) string {
	if record.ID == "" {
		record.ID = generateHistoryID()
	}
	if record.Timestamp.IsZero() {
		record.Timestamp = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.failures = append(s.failures, record)
	if len(s.failures) > s.maxRecords {
		// Remove oldest
		s.failures = s.failures[len(s.failures)-s.maxRecords:]
	}

	return record.ID
}

// RecordRecovery stores a recovery record and returns its ID.
func (s *historyStore) RecordRecovery(record *RecoveryRecord) string {
	if record.ID == "" {
		record.ID = generateHistoryID()
	}
	if record.StartedAt.IsZero() {
		record.StartedAt = time.Now()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.recoveries = append(s.recoveries, record)
	if len(s.recoveries) > s.maxRecords {
		s.recoveries = s.recoveries[len(s.recoveries)-s.maxRecords:]
	}

	return record.ID
}

// QueryFailures returns failure records matching the filter.
func (s *historyStore) QueryFailures(filter HistoryFilter) []*FailureRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*FailureRecord, 0)
	for _, r := range s.failures {
		if !matchFilter(r, filter) {
			continue
		}
		result = append(result, r)
	}

	// Apply limit and offset
	if filter.Offset > 0 && filter.Offset < len(result) {
		result = result[filter.Offset:]
	}
	if filter.Limit > 0 && filter.Limit < len(result) {
		result = result[:filter.Limit]
	}

	return result
}

// QueryRecoveries returns recovery records matching the filter.
func (s *historyStore) QueryRecoveries(filter HistoryFilter) []*RecoveryRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]*RecoveryRecord, 0)
	for _, r := range s.recoveries {
		if filter.Component != "" && r.FailureID != filter.Component {
			continue
		}
		if !filter.TimeRangeFrom.IsZero() && r.StartedAt.Before(filter.TimeRangeFrom) {
			continue
		}
		if !filter.TimeRangeTo.IsZero() && r.StartedAt.After(filter.TimeRangeTo) {
			continue
		}
		result = append(result, r)
	}

	if filter.Offset > 0 && filter.Offset < len(result) {
		result = result[filter.Offset:]
	}
	if filter.Limit > 0 && filter.Limit < len(result) {
		result = result[:filter.Limit]
	}

	return result
}

func matchFilter(r *FailureRecord, f HistoryFilter) bool {
	if f.Component != "" && r.Component != f.Component {
		return false
	}
	if f.HasSeverity && r.Severity != f.Severity {
		return false
	}
	if f.HasCategory && r.Category != f.Category {
		return false
	}
	if !f.TimeRangeFrom.IsZero() && r.Timestamp.Before(f.TimeRangeFrom) {
		return false
	}
	if !f.TimeRangeTo.IsZero() && r.Timestamp.After(f.TimeRangeTo) {
		return false
	}
	return true
}

// GetFailureStats returns aggregated failure statistics.
func (s *historyStore) GetFailureStats() *FailureStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := &FailureStats{
		BySeverity:  make(map[FailureSeverity]int),
		ByCategory:  make(map[FailureCategory]int),
		ByComponent: make(map[string]int),
		RepeatCount: make(map[string]int),
	}

	for _, r := range s.failures {
		stats.TotalFailures++
		stats.BySeverity[r.Severity]++
		stats.ByCategory[r.Category]++
		stats.ByComponent[r.Component]++
		stats.RepeatCount[r.Component]++
	}

	return stats
}

// GetRecoveryStats returns aggregated recovery statistics.
func (s *historyStore) GetRecoveryStats() *RecoveryStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := &RecoveryStats{
		ByAction: make(map[string]int),
	}

	var totalDuration time.Duration
	for _, r := range s.recoveries {
		stats.TotalRecoveries++
		switch r.Status {
		case RecoverySucceeded:
			stats.SuccessCount++
		case RecoveryFailed:
			stats.FailedCount++
		case RecoveryEscalated:
			stats.EscalationCount++
		}
		totalDuration += r.Duration
		for _, action := range r.Actions {
			stats.ByAction[action]++
		}
	}

	if stats.TotalRecoveries > 0 {
		stats.SuccessRate = float64(stats.SuccessCount) / float64(stats.TotalRecoveries)
		stats.AvgDuration = totalDuration / time.Duration(stats.TotalRecoveries)
	}

	return stats
}

// Start begins periodic GC.
func (s *historyStore) Start(ctx context.Context) error {
	s.ticker = time.NewTicker(5 * time.Minute)
	go func() {
		for {
			select {
			case <-s.ticker.C:
				s.gc()
			case <-s.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

// Stop terminates periodic GC.
func (s *historyStore) Stop() error {
	if s.ticker != nil {
		s.ticker.Stop()
	}
	close(s.done)
	return nil
}

func (s *historyStore) gc() {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := time.Now().Add(-s.retention)

	// GC failures
	keep := 0
	for _, r := range s.failures {
		if r.Timestamp.After(cutoff) {
			s.failures[keep] = r
			keep++
		}
	}
	s.failures = s.failures[:keep]

	// GC recoveries
	keep = 0
	for _, r := range s.recoveries {
		if r.StartedAt.After(cutoff) {
			s.recoveries[keep] = r
			keep++
		}
	}
	s.recoveries = s.recoveries[:keep]
}

// SetPersistencePath enables snapshot persistence to the given path.
func (s *historyStore) SetPersistencePath(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.persistPath = path
}

// SaveSnapshot persists all records to a JSON file.
func (s *historyStore) SaveSnapshot() error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.persistPath == "" {
		return nil // persistence not enabled
	}

	snapshot := &historySnapshot{
		Failures:   s.failures,
		Recoveries: s.recoveries,
	}

	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("history snapshot marshal: %w", err)
	}

	// Atomic write via temp file + rename
	tmpPath := s.persistPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("history snapshot write: %w", err)
	}
	if err := os.Rename(tmpPath, s.persistPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("history snapshot rename: %w", err)
	}

	return nil
}

// LoadSnapshot loads records from a JSON file.
func (s *historyStore) LoadSnapshot(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // not an error
		}
		return fmt.Errorf("history snapshot read: %w", err)
	}

	var snapshot historySnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return fmt.Errorf("history snapshot unmarshal: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = snapshot.Failures
	s.recoveries = snapshot.Recoveries
	return nil
}

type historySnapshot struct {
	Failures   []*FailureRecord   `json:"failures"`
	Recoveries []*RecoveryRecord `json:"recoveries"`
}

// generateHistoryID creates a unique history record ID.
func generateHistoryID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("hist-%x-%d", b, time.Now().UnixNano())
}

// Sort helpers for stats presentation.
func sortStatsBySeverity(stats *FailureStats) []FailureSeverity {
	var severities []FailureSeverity
	for s := range stats.BySeverity {
		severities = append(severities, s)
	}
	sort.Slice(severities, func(i, j int) bool { return severities[i] < severities[j] })
	return severities
}

func sortStatsByCategory(stats *FailureStats) []FailureCategory {
	var categories []FailureCategory
	for c := range stats.ByCategory {
		categories = append(categories, c)
	}
	sort.Slice(categories, func(i, j int) bool { return categories[i] < categories[j] })
	return categories
}
