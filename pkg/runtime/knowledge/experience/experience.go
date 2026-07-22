// Package experience implements the experience database and confidence model.
package experience

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// DB implements the experience database.
type DB struct {
	mu       sync.RWMutex
	records  map[knowledge.KnowledgeID]*knowledge.ExperienceRecord
}

// NewDB creates a new experience database.
func NewDB() *DB {
	return &DB{
		records: make(map[knowledge.KnowledgeID]*knowledge.ExperienceRecord),
	}
}

// Record stores an experience record.
func (db *DB) Record(record *knowledge.ExperienceRecord) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	// Calculate confidence if needed
	if record.Confidence <= 0 {
		record.Confidence = CalculateConfidence(0, 1, record.Repeatability, 1, time.Now())
	}

	db.records[knowledge.KnowledgeID(fmt.Sprintf("exp-%d", len(db.records)+1))] = record
	return nil
}

// Query filters experience records.
func (db *DB) Query(query knowledge.ExperienceQuery) ([]*knowledge.ExperienceRecord, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var result []*knowledge.ExperienceRecord
	for _, record := range db.records {
		if !matchQuery(record, query) {
			continue
		}
		result = append(result, record)
	}

	// Sort by confidence descending
	sort.Slice(result, func(i, j int) bool {
		return result[i].Confidence > result[j].Confidence
	})

	if query.Limit > 0 && len(result) > query.Limit {
		result = result[:query.Limit]
	}

	return result, nil
}

func matchQuery(record *knowledge.ExperienceRecord, query knowledge.ExperienceQuery) bool {
	if query.SymptomPattern != "" {
		found := false
		for _, s := range record.ProblemObserved.Symptoms {
			if strings.Contains(s, query.SymptomPattern) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if query.SolutionType != "" && record.SolutionApplied.Action != query.SolutionType {
		return false
	}
	if query.Outcome != "" && record.ResultObserved.Outcome != query.Outcome {
		return false
	}
	if query.MinConfidence > 0 && record.Confidence < query.MinConfidence {
		return false
	}
	return true
}

// GetConfidence returns the integer confidence (0-1000) for a record.
func (db *DB) GetConfidence(id knowledge.KnowledgeID) (int, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	record, ok := db.records[id]
	if !ok {
		return 0, knowledge.ErrEntryNotFound
	}
	return record.Confidence, nil
}

// ExplainConfidence returns a human-readable breakdown of the confidence score.
func (db *DB) ExplainConfidence(id knowledge.KnowledgeID) (string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	record, ok := db.records[id]
	if !ok {
		return "", knowledge.ErrEntryNotFound
	}
	return FormatConfidenceExplanation(record), nil
}

// CalculateConfidence computes an integer confidence score (0-1000) using only integer arithmetic.
// This ensures deterministic results across all platforms (no floating-point variance).
// Algorithm:
//   - base: 500
//   - evidenceAdj: min(evidenceCount * 50, 200)
//   - repeatabilityAdj: min(repeatCount * 30, 150)
//   - successAdj: (successCount / totalCount) * 200, using integer arithmetic
//   - freshnessDecay: max(0, 100 - max(0, min(hoursSinceLastObs, 720)) * 100 / 720)
//   - Final: clamp(base + evidenceAdj + repeatabilityAdj + successAdj + freshnessDecay, 0, 1000)
func CalculateConfidence(evidenceCount, repeatCount, successCount, totalCount int, lastObservation time.Time) int {
	base := 500

	// evidence adjustment: min(evidenceCount * 50, 200)
	evidenceAdj := evidenceCount * 50
	if evidenceAdj > 200 {
		evidenceAdj = 200
	}

	// repeatability adjustment: min(repeatCount * 30, 150)
	repeatAdj := repeatCount * 30
	if repeatAdj > 150 {
		repeatAdj = 150
	}

	// success adjustment: (successCount / totalCount) * 200, integer
	successAdj := 0
	if totalCount > 0 {
		successAdj = (successCount * 200) / totalCount
	}
	if successAdj > 200 {
		successAdj = 200
	}

	// freshness decay: max(0, 100 - max(0, min(hoursSinceLastObs, 720)) * 100 / 720)
	hoursSince := int(time.Since(lastObservation).Hours())
	if hoursSince < 0 {
		hoursSince = 0
	}
	if hoursSince > 720 {
		hoursSince = 720
	}
	freshnessDecay := 100 - (hoursSince * 100 / 720)
	if freshnessDecay < 0 {
		freshnessDecay = 0
	}

	total := base + evidenceAdj + repeatAdj + successAdj + freshnessDecay

	// clamp to [0, 1000]
	if total < 0 {
		total = 0
	}
	if total > 1000 {
		total = 1000
	}

	return total
}

// FormatConfidenceExplanation returns a human-readable breakdown of confidence factors.
func FormatConfidenceExplanation(record *knowledge.ExperienceRecord) string {
	dc := record.Confidence
	var parts []string
	parts = append(parts, fmt.Sprintf("Confidence: %d/1000", dc))
	if dc >= 800 {
		parts = append(parts, "Rating: HIGH")
	} else if dc >= 500 {
		parts = append(parts, "Rating: MEDIUM")
	} else {
		parts = append(parts, "Rating: LOW")
	}
	parts = append(parts, fmt.Sprintf("Repeatability: %d occurrences", record.Repeatability))
	parts = append(parts, fmt.Sprintf("Outcome: %s", record.ResultObserved.Outcome))
	if len(record.FutureRecommendations) > 0 {
		parts = append(parts, fmt.Sprintf("Recommendations: %d", len(record.FutureRecommendations)))
	}
	return strings.Join(parts, "\n")
}

// Ensure math import is used.
var _ = math.MaxFloat64
