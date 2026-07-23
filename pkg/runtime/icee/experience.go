package icee

import (
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// ExperienceEngine — historical experience with trend analysis
// ──────────────────────────────────────────────

// ExperienceEngine records and queries historical runtime experience.
// Uses per-category ring buffers with configurable max records and TTL.
// Supports success rate tracking and average duration computation.
type ExperienceEngine struct {
	mu sync.Mutex

	cfg struct {
		maxRecords    int
		ttl           time.Duration
		defaultThresh float64
	}

	records map[ExperienceCategory][]*ExperienceRecord
	nextID  uint64
}

// NewExperienceEngine creates an ExperienceEngine.
func NewExperienceEngine(maxRecords int, ttl time.Duration, defaultThresh float64) *ExperienceEngine {
	if maxRecords <= 0 {
		maxRecords = 5000
	}
	if ttl <= 0 {
		ttl = 72 * time.Hour
	}
	if defaultThresh <= 0 {
		defaultThresh = 0.3
	}

	return &ExperienceEngine{
		records: make(map[ExperienceCategory][]*ExperienceRecord),
		cfg: struct {
			maxRecords    int
			ttl           time.Duration
			defaultThresh float64
		}{
			maxRecords:    maxRecords,
			ttl:           ttl,
			defaultThresh: defaultThresh,
		},
	}
}

// Record stores a new experience record.
func (ee *ExperienceEngine) Record(cat ExperienceCategory, description, action, outcome string,
	durationMs int64, before, after *ContextSnapshot, success bool, confidence float64) ExperienceID {

	ee.mu.Lock()
	defer ee.mu.Unlock()

	ee.nextID++
	id := ExperienceID("exp-" + itoa64(int64(ee.nextID)))

	rec := &ExperienceRecord{
		ID:          id,
		Category:    cat,
		Description: description,
		Action:      action,
		Outcome:     outcome,
		DurationMs:  durationMs,
		BeforeState: before,
		AfterState:  after,
		Success:     success,
		Confidence:  clamp(confidence, 0, 1),
		Timestamp:   time.Now(),
	}

	ee.records[cat] = append(ee.records[cat], rec)

	// Enforce max records per category via trimming oldest
	if len(ee.records[cat]) > ee.cfg.maxRecords {
		excess := len(ee.records[cat]) - ee.cfg.maxRecords
		ee.records[cat] = ee.records[cat][excess:]
	}

	return id
}

// Query retrieves experience records matching the given category and success filter.
// limit <= 0 means no limit.
func (ee *ExperienceEngine) Query(cat ExperienceCategory, successOnly bool, limit int) []*ExperienceRecord {
	ee.mu.Lock()
	defer ee.mu.Unlock()

	records := ee.records[cat]
	if len(records) == 0 {
		return nil
	}

	// Filter + collect in reverse chronological order (newest first)
	var result []*ExperienceRecord
	for i := len(records) - 1; i >= 0; i-- {
		r := records[i]
		if successOnly && !r.Success {
			continue
		}
		result = append(result, r)
		if limit > 0 && len(result) >= limit {
			break
		}
	}

	return result
}

// Stats returns aggregate statistics for a category.
func (ee *ExperienceEngine) Stats(cat ExperienceCategory) ExperienceStats {
	ee.mu.Lock()
	defer ee.mu.Unlock()

	records := ee.records[cat]
	if len(records) == 0 {
		return ExperienceStats{}
	}

	stats := ExperienceStats{
		TotalRecords: len(records),
	}

	totalDuration := int64(0)
	for _, r := range records {
		if r.Success {
			stats.SuccessCount++
		} else {
			stats.FailureCount++
		}
		totalDuration += r.DurationMs
	}

	if stats.TotalRecords > 0 {
		stats.SuccessRate = float64(stats.SuccessCount) / float64(stats.TotalRecords)
		stats.AvgDurationMs = float64(totalDuration) / float64(stats.TotalRecords)
	}

	return stats
}

// GC removes expired records (those beyond TTL) from all categories.
// Returns the total number of records removed.
func (ee *ExperienceEngine) GC() int {
	ee.mu.Lock()
	defer ee.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-ee.cfg.ttl)
	totalRemoved := 0

	for cat, records := range ee.records {
		var kept []*ExperienceRecord
		for _, r := range records {
			if r.Timestamp.After(cutoff) && !r.Timestamp.IsZero() {
				kept = append(kept, r)
			} else {
				totalRemoved++
			}
		}
		if len(kept) == 0 {
			delete(ee.records, cat)
		} else {
			ee.records[cat] = kept
		}
	}

	return totalRemoved
}

// TotalRecords returns the total number of records across all categories.
func (ee *ExperienceEngine) TotalRecords() int {
	ee.mu.Lock()
	defer ee.mu.Unlock()

	total := 0
	for _, records := range ee.records {
		total += len(records)
	}
	return total
}
