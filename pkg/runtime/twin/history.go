package twin

import (
	"math"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// HistoryPoint — a single time-series data point
// ──────────────────────────────────────────────

// HistoryPoint represents a single measurement at a point in time.
type HistoryPoint struct {
	Timestamp time.Time              `json:"timestamp"`
	Values    map[string]float64    `json:"values"`
}

// ──────────────────────────────────────────────
// Trend — computed trend for a metric
// ──────────────────────────────────────────────

// Trend represents the computed direction and magnitude of change.
type Trend struct {
	Metric       string  `json:"metric"`
	Slope        float64 `json:"slope"`         // change per second (positive = increasing)
	Direction    string  `json:"direction"`     // "increasing", "decreasing", "stable"
	MovingAvg    float64 `json:"moving_avg"`    // simple moving average
	Variance     float64 `json:"variance"`      // statistical variance
	StdDev       float64 `json:"std_dev"`       // standard deviation
	Min          float64 `json:"min"`
	Max          float64 `json:"max"`
	Confidence   float64 `json:"confidence"`    // 0.0-1.0 based on sample count
	Samples      int     `json:"samples"`
}

// ──────────────────────────────────────────────
// HistoryStore — ring-buffer time-series storage
// ──────────────────────────────────────────────

// HistoryStore retains time-series data for model entities.
// It uses a per-entity ring buffer with configurable retention.
// Stale entries are pruned during garbage collection.
type HistoryStore struct {
	mu sync.RWMutex

	// Per-entity history (entityID → ring buffer)
	data map[string][]HistoryPoint

	// Configuration
	ttl      time.Duration // maximum age of data points
	maxPoints int          // maximum points per entity
}

// NewHistoryStore creates a new HistoryStore.
func NewHistoryStore(ttl time.Duration, maxPoints int) *HistoryStore {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	if maxPoints <= 0 {
		maxPoints = 360
	}
	return &HistoryStore{
		data:      make(map[string][]HistoryPoint),
		ttl:       ttl,
		maxPoints: maxPoints,
	}
}

// Append adds a data point for an entity.
func (hs *HistoryStore) Append(entityID string, point HistoryPoint) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	hs.data[entityID] = append(hs.data[entityID], point)

	// Trim to maxPoints
	if len(hs.data[entityID]) > hs.maxPoints {
		hs.data[entityID] = hs.data[entityID][len(hs.data[entityID])-hs.maxPoints:]
	}
}

// History returns all history for an entity, ordered by timestamp.
func (hs *HistoryStore) History(entityID string) []HistoryPoint {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	points, ok := hs.data[entityID]
	if !ok {
		return nil
	}

	result := make([]HistoryPoint, len(points))
	copy(result, points)
	return result
}

// Range returns history points within a time range.
func (hs *HistoryStore) Range(entityID string, from, to time.Time) []HistoryPoint {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	points, ok := hs.data[entityID]
	if !ok {
		return nil
	}

	var result []HistoryPoint
	for _, p := range points {
		if (p.Timestamp.Equal(from) || p.Timestamp.After(from)) &&
			(p.Timestamp.Equal(to) || p.Timestamp.Before(to)) {
			result = append(result, p)
		}
	}
	return result
}

// Recent returns the N most recent history points for an entity.
func (hs *HistoryStore) Recent(entityID string, n int) []HistoryPoint {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	points, ok := hs.data[entityID]
	if !ok || len(points) == 0 {
		return nil
	}

	if n <= 0 || n > len(points) {
		n = len(points)
	}

	result := make([]HistoryPoint, n)
	copy(result, points[len(points)-n:])
	return result
}

// ComputeTrend computes the trend for a specific metric of an entity.
func (hs *HistoryStore) ComputeTrend(entityID, metric string) *Trend {
	hs.mu.RLock()
	defer hs.mu.RUnlock()

	points, ok := hs.data[entityID]
	if !ok || len(points) < 2 {
		return nil
	}

	// Extract values
	n := len(points)
	values := make([]float64, n)
	timestamps := make([]float64, n)
	baseTime := float64(points[0].Timestamp.UnixNano())

	var sum float64
	var minVal, maxVal float64 = math.MaxFloat64, -math.MaxFloat64

	for i, p := range points {
		v, exists := p.Values[metric]
		if !exists {
			return nil
		}
		values[i] = v
		timestamps[i] = float64(p.Timestamp.UnixNano()) - baseTime
		sum += v
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
	}

	mean := sum / float64(n)

	// Linear regression slope (per nanosecond → convert to per second scale)
	var sumX, sumY, sumXY, sumX2 float64
	for i := 0; i < n; i++ {
		// Use seconds for X to get meaningful slope values
		x := timestamps[i] / 1e9
		sumX += x
		sumY += values[i]
		sumXY += x * values[i]
		sumX2 += x * x
	}

	slope := 0.0
	denom := float64(n)*sumX2 - sumX*sumX
	if denom != 0 {
		slope = (float64(n)*sumXY - sumX*sumY) / denom
	}

	// Variance
	var variance float64
	for _, v := range values {
		diff := v - mean
		variance += diff * diff
	}
	variance /= float64(n)

	// Direction
	direction := "stable"
	if slope > 0.0001 {
		direction = "increasing"
	} else if slope < -0.0001 {
		direction = "decreasing"
	}

	// Confidence based on sample count
	confidence := 0.5
	if n >= 10 {
		confidence = 0.7
	}
	if n >= 50 {
		confidence = 0.85
	}
	if n >= 100 {
		confidence = 0.95
	}

	return &Trend{
		Metric:     metric,
		Slope:      slope,
		Direction:  direction,
		MovingAvg:  mean,
		Variance:   variance,
		StdDev:     math.Sqrt(variance),
		Min:        minVal,
		Max:        maxVal,
		Confidence: confidence,
		Samples:    n,
	}
}

// GC prunes entries older than the TTL.
func (hs *HistoryStore) GC() {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	cutoff := time.Now().Add(-hs.ttl)
	for id, points := range hs.data {
		var kept []HistoryPoint
		for _, p := range points {
			if p.Timestamp.After(cutoff) || p.Timestamp.Equal(cutoff) {
				kept = append(kept, p)
			}
		}
		if len(kept) == 0 {
			delete(hs.data, id)
		} else {
			hs.data[id] = kept
		}
	}
}

// EntityCount returns the number of entities with history.
func (hs *HistoryStore) EntityCount() int {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	return len(hs.data)
}

// TotalPoints returns the total number of history points across all entities.
func (hs *HistoryStore) TotalPoints() int {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	count := 0
	for _, points := range hs.data {
		count += len(points)
	}
	return count
}

// Clear removes all history data.
func (hs *HistoryStore) Clear() {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	hs.data = make(map[string][]HistoryPoint)
}

// Ensure sort and math are used.
var _ = sort.Strings
var _ = math.Pi
