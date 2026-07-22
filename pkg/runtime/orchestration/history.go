package orchestration

import (
	"encoding/json"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Execution History Store
// ──────────────────────────────────────────────

// ExecutionHistory stores execution results with query capabilities.
type ExecutionHistory struct {
	mu           sync.RWMutex
	records      []*ExecutionResult
	capacity     int
	compacting   bool
}

// NewExecutionHistory creates a ring-buffer execution history.
func NewExecutionHistory(capacity int) *ExecutionHistory {
	if capacity <= 0 {
		capacity = 10000
	}
	return &ExecutionHistory{
		records:  make([]*ExecutionResult, 0, capacity),
		capacity: capacity,
	}
}

// Record adds an execution result to history.
func (h *ExecutionHistory) Record(result *ExecutionResult) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if len(h.records) >= h.capacity {
		// Compact: keep only the last 75%
		keep := h.capacity * 3 / 4
		if keep < 1 {
			keep = 1
		}
		copy(h.records, h.records[len(h.records)-keep:])
		h.records = h.records[:keep]
		h.compacting = true
	}

	h.records = append(h.records, result)
}

// Query returns execution results matching the filter.
func (h *ExecutionHistory) Query(filter HistoryFilter) []*ExecutionResult {
	h.mu.RLock()
	defer h.mu.RUnlock()

	var results []*ExecutionResult
	for _, r := range h.records {
		if filter.ID != "" && string(r.ExecutionID) != filter.ID {
			continue
		}
		if filter.Component != "" && string(r.WorkflowID) != filter.Component {
			continue
		}
		if filter.HasStatus && r.Status != filter.Status {
			continue
		}
		if !filter.TimeRangeFrom.IsZero() && r.StartedAt.Before(filter.TimeRangeFrom) {
			continue
		}
		if !filter.TimeRangeTo.IsZero() && r.StartedAt.After(filter.TimeRangeTo) {
			continue
		}
		if filter.Limit > 0 && len(results) >= filter.Limit {
			break
		}
		results = append(results, r)
	}
	return results
}

// Stats returns aggregated execution statistics.
func (h *ExecutionHistory) Stats() *ExecutionStats {
	h.mu.RLock()
	defer h.mu.RUnlock()

	stats := &ExecutionStats{
		ByStatus: make(map[WorkflowStatus]int),
	}
	totalDuration := time.Duration(0)
	completedCount := 0

	for _, r := range h.records {
		stats.Total++
		stats.ByStatus[r.Status]++
		if r.Status == WorkflowSucceeded {
			stats.Succeeded++
			totalDuration += r.Duration
			completedCount++
		} else if r.Status == WorkflowFailed {
			stats.Failed++
		} else if r.Status == WorkflowCancelled {
			stats.Cancelled++
		} else if r.Status == WorkflowTimedOut {
			stats.TimedOut++
		} else if r.Status == WorkflowRolledBack {
			stats.RolledBack++
		}
	}

	if completedCount > 0 {
		stats.AvgDuration = totalDuration / time.Duration(completedCount)
		stats.SuccessRate = float64(stats.Succeeded) / float64(stats.Total)
	}

	return stats
}

// ExecutionStats provides aggregated execution statistics.
type ExecutionStats struct {
	Total       int                      `json:"total"`
	Succeeded   int                      `json:"succeeded"`
	Failed      int                      `json:"failed"`
	Cancelled   int                      `json:"cancelled"`
	TimedOut    int                      `json:"timed_out"`
	RolledBack  int                      `json:"rolled_back"`
	SuccessRate float64                  `json:"success_rate"`
	AvgDuration time.Duration            `json:"avg_duration"`
	ByStatus    map[WorkflowStatus]int   `json:"by_status"`
}

// HistoryFilter filters execution history.
type HistoryFilter struct {
	ID         string
	Component  string
	Status     WorkflowStatus
	HasStatus  bool
	TimeRangeFrom time.Time
	TimeRangeTo   time.Time
	Limit      int
	Offset     int
}

// Snapshot returns a JSON-serializable snapshot of the history.
func (h *ExecutionHistory) Snapshot() ([]byte, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	type snapshotEntry struct {
		ExecutionID  ExecutionID    `json:"execution_id"`
		WorkflowID   WorkflowID     `json:"workflow_id"`
		Status       WorkflowStatus `json:"status"`
		StartedAt    time.Time      `json:"started_at"`
		Duration     time.Duration  `json:"duration"`
		Error        string         `json:"error,omitempty"`
	}

	entries := make([]snapshotEntry, len(h.records))
	for i, r := range h.records {
		entries[i] = snapshotEntry{
			ExecutionID: r.ExecutionID,
			WorkflowID:  r.WorkflowID,
			Status:      r.Status,
			StartedAt:   r.StartedAt,
			Duration:    r.Duration,
			Error:       r.Error,
		}
	}

	return json.Marshal(entries)
}
