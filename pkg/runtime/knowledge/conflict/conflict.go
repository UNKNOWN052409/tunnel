// Package conflict implements conflict detection and resolution.
package conflict

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// ResolverImpl implements the knowledge.ConflictResolver interface.
type ResolverImpl struct {
	mu      sync.Mutex
	records []knowledge.ConflictRecord
	nextID  uint64
}

// NewResolver creates a new conflict resolver.
func NewResolver() *ResolverImpl {
	return &ResolverImpl{}
}

// Resolve applies conflict resolution strategies and records the result.
func (r *ResolverImpl) Resolve(record *knowledge.ConflictRecord) (*knowledge.Resolution, error) {
	r.mu.Lock()
	r.nextID++
	id := knowledge.KnowledgeID(fmt.Sprintf("conflict-%d", r.nextID))
	r.mu.Unlock()

	record.ID = id
	record.Timestamp = time.Now()

	// Apply strategy
	resolution := r.applyStrategy(record)
	record.Resolution = resolution.Reason
	record.Confidence = resolution.Confidence

	// Record the conflict
	_ = r.Record(record)

	return resolution, nil
}

// Record stores a conflict record in the audit log.
func (r *ResolverImpl) Record(record *knowledge.ConflictRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, *record)
	return nil
}

// Query filters conflict records.
func (r *ResolverImpl) Query(filter knowledge.ConflictQuery) ([]*knowledge.ConflictRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var result []*knowledge.ConflictRecord
	for i := range r.records {
		entry := &r.records[i]
		if len(filter.Types) > 0 {
			found := false
			for _, t := range filter.Types {
				if entry.Type == t {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}
		if !filter.TimeRangeFrom.IsZero() && entry.Timestamp.Before(filter.TimeRangeFrom) {
			continue
		}
		if !filter.TimeRangeTo.IsZero() && entry.Timestamp.After(filter.TimeRangeTo) {
			continue
		}
		result = append(result, entry)
	}
	return result, nil
}

// Export returns all conflict records.
func (r *ResolverImpl) Export() []knowledge.ConflictRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]knowledge.ConflictRecord, len(r.records))
	copy(result, r.records)
	return result
}

func (r *ResolverImpl) applyStrategy(record *knowledge.ConflictRecord) *knowledge.Resolution {
	switch record.StrategyUsed {
	case "priority_wins":
		return r.priorityWins(record)
	case "specificity_wins":
		return r.specificityWins(record)
	case "timestamp_wins":
		return r.timestampWins(record)
	case "consensus":
		return r.consensus(record)
	case "escalate":
		return &knowledge.Resolution{
			Decision:   knowledge.VerdictEscalate,
			Reason:     "conflict escalated per strategy",
			Confidence: 1.0,
		}
	default:
		return &knowledge.Resolution{
			Decision:   knowledge.VerdictDefer,
			Reason:     fmt.Sprintf("unknown strategy %q, deferring", record.StrategyUsed),
			Confidence: 0.5,
		}
	}
}

func (r *ResolverImpl) priorityWins(record *knowledge.ConflictRecord) *knowledge.Resolution {
	if len(record.Sources) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no sources", Confidence: 1.0}
	}
	// Higher priority = lower index in Sources (assumes caller ordered by priority)
	winner := record.Sources[0]
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("priority wins: %s", winner),
		Confidence: 0.9,
	}
}

func (r *ResolverImpl) specificityWins(record *knowledge.ConflictRecord) *knowledge.Resolution {
	if len(record.Sources) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no sources", Confidence: 1.0}
	}
	// Most specific = longest source name (proxy for specificity)
	winner := record.Sources[0]
	for _, src := range record.Sources[1:] {
		if len(src) > len(winner) {
			winner = src
		}
	}
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("specificity wins: %s", winner),
		Confidence: 0.85,
	}
}

func (r *ResolverImpl) timestampWins(record *knowledge.ConflictRecord) *knowledge.Resolution {
	if len(record.Sources) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no sources", Confidence: 1.0}
	}
	// Most recent = last source in alphabetical sort (deterministic)
	sorted := sort.StringSlice(record.Sources)
	sorted.Sort()
	winner := sorted[len(sorted)-1]
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("timestamp wins: %s", winner),
		Confidence: 0.8,
	}
}

func (r *ResolverImpl) consensus(record *knowledge.ConflictRecord) *knowledge.Resolution {
	if len(record.Sources) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no sources", Confidence: 1.0}
	}
	// Majority vote; tie-break by alphabetical order
	votes := make(map[string]int)
	for _, src := range record.Sources {
		votes[src]++
	}

	sorted := sort.StringSlice(record.Sources)
	sorted.Sort()
	bestSrc := sorted[0]
	bestCount := votes[bestSrc]
	for _, src := range sorted {
		if votes[src] > bestCount {
			bestCount = votes[src]
			bestSrc = src
		}
	}

	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("consensus: %s (%d votes)", bestSrc, bestCount),
		Confidence: 0.75 + float64(bestCount)*0.05,
	}
}
