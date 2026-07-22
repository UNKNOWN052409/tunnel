package twin

import (
	"math"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// PredictionEngine — future state estimation
// ──────────────────────────────────────────────

// PredictionEngine forecasts future network states based on historical trends
// and current observations. Every prediction exposes a Confidence score.
type PredictionEngine struct {
	mu sync.RWMutex

	// Reference to parent engine for model/history access
	engine *DigitalTwinEngine

	// Recent observations for short-term trend prediction
	recentObservations map[string][]Observation

	// Max observations to retain per entity
	maxObservations int
}

// PredictionKind categorizes the type of prediction.
type PredictionKind string

const (
	PredCongestion        PredictionKind = "congestion"
	PredRouteStability    PredictionKind = "route_stability"
	PredConnectionFailure PredictionKind = "connection_failure"
	PredBandwidth         PredictionKind = "bandwidth"
	PredLatency           PredictionKind = "latency"
	PredPacketLoss        PredictionKind = "packet_loss"
	PredThermalImpact     PredictionKind = "thermal_impact"
	PredRecovery          PredictionKind = "recovery"
)

// Prediction is the result of a prediction operation.
type Prediction struct {
	Kind       PredictionKind      `json:"kind"`
	EntityID   NodeID              `json:"entity_id"`
	Metric     string              `json:"metric"`
	Current    float64             `json:"current"`
	Forecast   float64             `json:"forecast"`    // predicted value after horizon
	Horizon    time.Duration       `json:"horizon"`
	Confidence Confidence          `json:"confidence"`
	Trend      string              `json:"trend"`       // "improving", "degrading", "stable", "unknown"
	Details    map[string]float64  `json:"details,omitempty"`
	Timestamp  int64               `json:"timestamp"`
}

// NewPredictionEngine creates a new PredictionEngine.
func NewPredictionEngine(engine *DigitalTwinEngine) *PredictionEngine {
	return &PredictionEngine{
		engine:            engine,
		recentObservations: make(map[string][]Observation),
		maxObservations:    50,
	}
}

// Name returns the engine name.
func (pe *PredictionEngine) Name() string { return "prediction.engine" }

// Ingest feeds an observation to the prediction engine for trend tracking.
func (pe *PredictionEngine) Ingest(obs Observation) {
	pe.mu.Lock()
	defer pe.mu.Unlock()

	key := string(obs.EntityID)
	pe.recentObservations[key] = append(pe.recentObservations[key], obs)

	// Trim
	if len(pe.recentObservations[key]) > pe.maxObservations {
		pe.recentObservations[key] = pe.recentObservations[key][len(pe.recentObservations[key])-pe.maxObservations:]
	}
}

// PredictCongestion estimates future congestion for an entity.
func (pe *PredictionEngine) PredictCongestion(entityID NodeID, horizon time.Duration) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	congestion, hasCong := state.Current["congestion"]
	latency, hasLat := state.Current["latency_ms"]
	loss, hasLoss := state.Current["packet_loss"]

	if !hasCong && !hasLat && !hasLoss {
		return nil
	}

	// Use history trends to extrapolate
	history := pe.engine.History()
	congTrend := history.ComputeTrend(string(entityID), "congestion")
	latTrend := history.ComputeTrend(string(entityID), "latency_ms")

	// Baseline: current congestion level
	baseline := 0.5
	if hasCong {
		baseline = congestion
	} else if hasLat && hasLoss {
		// Estimate congestion from latency + loss
		baseline = math.Min(1.0, (latency/500.0)+(loss*2.0))
	}

	// Adjust by trend slope
	adjustment := 0.0
	if congTrend != nil {
		adjustment = congTrend.Slope * horizon.Seconds()
	} else if latTrend != nil {
		adjustment = latTrend.Slope * horizon.Seconds() * 0.5 // latency → congestion weight
	}

	forecast := baseline + adjustment
	if forecast < 0 {
		forecast = 0
	}
	if forecast > 1.0 {
		forecast = 1.0
	}

	// Confidence
	confidence := NewConfidence(0.5, state.Confidence.Samples)
	if state.Confidence.Samples > 10 {
		confidence.Score = 0.65
	}
	if state.Confidence.Samples > 50 {
		confidence.Score = 0.8
	}
	confidence.Decay()

	trend := "stable"
	if forecast > baseline*1.1 {
		trend = "degrading"
	} else if forecast < baseline*0.9 {
		trend = "improving"
	}

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredCongestion,
		EntityID:   entityID,
		Metric:     "congestion",
		Current:    baseline,
		Forecast:   forecast,
		Horizon:    horizon,
		Confidence: confidence,
		Trend:      trend,
		Details: map[string]float64{
			"baseline":    baseline,
			"adjustment":  adjustment,
			"samples":     float64(state.Confidence.Samples),
		},
		Timestamp: time.Now().UnixNano(),
	}
}

// PredictRouteStability estimates route stability for an entity.
func (pe *PredictionEngine) PredictRouteStability(entityID NodeID, horizon time.Duration) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	stability, hasStab := state.Current["stability"]
	linkHealth, hasHealth := state.Current["link_health"]

	if !hasStab && !hasHealth {
		return nil
	}

	current := 0.5
	if hasStab {
		current = stability
	} else if hasHealth {
		current = linkHealth
	}

	// Compute future stability from trends
	history := pe.engine.History()
	trend := history.ComputeTrend(string(entityID), "stability")

	adjustment := 0.0
	if trend != nil {
		adjustment = trend.Slope * horizon.Seconds()
	}

	forecast := current + adjustment
	if forecast < 0 {
		forecast = 0
	}
	if forecast > 1.0 {
		forecast = 1.0
	}

	// Failure probability: inverse of stability
	failureProb := 1.0 - forecast

	confidence := NewConfidence(0.55, state.Confidence.Samples)
	confidence.Decay()

	trendStr := "stable"
	if forecast > current*1.05 {
		trendStr = "improving"
	} else if forecast < current*0.95 {
		trendStr = "degrading"
	}

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredRouteStability,
		EntityID:   entityID,
		Metric:     "stability",
		Current:    current,
		Forecast:   forecast,
		Horizon:    horizon,
		Confidence: confidence,
		Trend:      trendStr,
		Details: map[string]float64{
			"failure_probability": failureProb,
			"adjustment":          adjustment,
		},
		Timestamp: time.Now().UnixNano(),
	}
}

// PredictConnectionFailure estimates the probability of connection failure.
func (pe *PredictionEngine) PredictConnectionFailure(entityID NodeID, horizon time.Duration) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	// Collect factors that influence failure probability
	factors := make(map[string]float64)
	failureProb := 0.0

	if v, ok := state.Current["stability"]; ok {
		factors["stability"] = v
		failureProb += (1.0 - v) * 0.3
	}
	if v, ok := state.Current["packet_loss"]; ok {
		factors["packet_loss"] = v
		failureProb += v * 0.25
	}
	if v, ok := state.Current["congestion"]; ok {
		factors["congestion"] = v
		failureProb += v * 0.2
	}
	if v, ok := state.Current["retry_count"]; ok && v > 3 {
		factors["retry_count"] = v
		failureProb += math.Min(0.3, v*0.05)
	}
	if v, ok := state.Current["signal_quality"]; ok && v < 0.3 {
		factors["signal_quality"] = v
		failureProb += (1.0 - v) * 0.15
	}
	if v, ok := state.Current["link_health"]; ok && v < 0.5 {
		factors["link_health"] = v
		failureProb += (1.0 - v) * 0.1
	}

	// Cap at 0.95
	if failureProb > 0.95 {
		failureProb = 0.95
	}

	// Adjust by horizon — longer horizon = higher uncertainty
	horizonFactor := math.Min(1.0, horizon.Minutes()/10.0)
	failureProb = failureProb + (1.0-failureProb)*horizonFactor*0.2

	if failureProb > 0.95 {
		failureProb = 0.95
	}

	// Confidence decreases with horizon
	confidence := NewConfidence(0.6-horizonFactor*0.2, state.Confidence.Samples)
	if confidence.Score < 0.1 {
		confidence.Score = 0.1
	}
	confidence.Decay()

	trend := "stable"
	if failureProb > 0.5 {
		trend = "degrading"
	} else if failureProb < 0.2 {
		trend = "improving"
	}

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredConnectionFailure,
		EntityID:   entityID,
		Metric:     "failure_probability",
		Current:    failureProb * 0.8, // estimate of current (less certain)
		Forecast:   failureProb,
		Horizon:    horizon,
		Confidence: confidence,
		Trend:      trend,
		Details:    factors,
		Timestamp:  time.Now().UnixNano(),
	}
}

// PredictMetric predicts a single metric value for an entity using linear extrapolation.
func (pe *PredictionEngine) PredictMetric(entityID NodeID, metric string, horizon time.Duration) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	current, hasMetric := state.Current[metric]
	if !hasMetric {
		return nil
	}

	history := pe.engine.History()
	trend := history.ComputeTrend(string(entityID), metric)

	forecast := current
	confidence := NewConfidence(0.4, state.Confidence.Samples)

	if trend != nil {
		// Extrapolate using slope
		forecast = current + trend.Slope*horizon.Seconds()
		confidence.Score = math.Min(0.9, 0.3+float64(trend.Samples)*0.01)
	}

	trendStr := "stable"
	if forecast > current*1.05 {
		trendStr = "increasing"
	} else if forecast < current*0.95 {
		trendStr = "decreasing"
	}

	confidence.Decay()

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredictionKind("metric." + metric),
		EntityID:   entityID,
		Metric:     metric,
		Current:    current,
		Forecast:   forecast,
		Horizon:    horizon,
		Confidence: confidence,
		Trend:      trendStr,
		Details: map[string]float64{
			"samples": float64(state.Confidence.Samples),
		},
		Timestamp: time.Now().UnixNano(),
	}
}

// PredictThermalImpact forecasts thermal-related degradation.
func (pe *PredictionEngine) PredictThermalImpact(entityID NodeID, horizon time.Duration) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	temp, hasTemp := state.Current["temperature"]
	thermalThrottle, hasThrottle := state.Current["thermal_throttle"]

	if !hasTemp && !hasThrottle {
		return nil
	}

	thermalLoad := 0.0
	if hasTemp {
		thermalLoad = temp / 100.0 // normalize to 0-1
	}
	if hasThrottle {
		thermalLoad = math.Max(thermalLoad, thermalThrottle)
	}

	history := pe.engine.History()
	tempTrend := history.ComputeTrend(string(entityID), "temperature")

	adjustment := 0.0
	if tempTrend != nil {
		adjustment = tempTrend.Slope * horizon.Seconds() / 100.0
	}

	forecast := thermalLoad + adjustment
	if forecast < 0 {
		forecast = 0
	}
	if forecast > 1.0 {
		forecast = 1.0
	}

	confidence := NewConfidence(0.5, state.Confidence.Samples)
	confidence.Decay()

	trendStr := "stable"
	if forecast > thermalLoad*1.1 {
		trendStr = "degrading"
	} else if forecast < thermalLoad*0.9 {
		trendStr = "improving"
	}

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredThermalImpact,
		EntityID:   entityID,
		Metric:     "thermal_impact",
		Current:    thermalLoad,
		Forecast:   forecast,
		Horizon:    horizon,
		Confidence: confidence,
		Trend:      trendStr,
		Details: map[string]float64{
			"temperature":      temp,
			"thermal_throttle": thermalThrottle,
			"adjustment":       adjustment,
		},
		Timestamp: time.Now().UnixNano(),
	}
}

// PredictRecoveryProbability estimates the probability of successful recovery.
func (pe *PredictionEngine) PredictRecoveryProbability(entityID NodeID) *Prediction {
	state, ok := pe.engine.GetModel(entityID)
	if !ok {
		return nil
	}

	// Recovery probability based on current health indicators
	recoveryProb := 0.5 // default

	if v, ok := state.Current["stability"]; ok {
		recoveryProb = math.Min(1.0, recoveryProb+v*0.3)
	}
	if v, ok := state.Current["link_health"]; ok && v > 0.3 {
		recoveryProb = math.Min(1.0, recoveryProb+v*0.2)
	}
	if v, ok := state.Current["retry_count"]; ok && v > 5 {
		recoveryProb -= 0.2 // many retries → less likely
	}
	if v, ok := state.Current["signal_quality"]; ok && v > 0.5 {
		recoveryProb = math.Min(1.0, recoveryProb+v*0.2)
	}
	if v, ok := state.Current["power_level"]; ok && v < 0.2 {
		recoveryProb -= 0.3 // low power → less likely to recover
	}

	if recoveryProb < 0.05 {
		recoveryProb = 0.05
	}
	if recoveryProb > 0.95 {
		recoveryProb = 0.95
	}

	confidence := NewConfidence(0.45, state.Confidence.Samples)
	confidence.Decay()

	pe.engine.predictions.Add(1)

	return &Prediction{
		Kind:       PredRecovery,
		EntityID:   entityID,
		Metric:     "recovery_probability",
		Current:    recoveryProb,
		Forecast:   recoveryProb, // point-in-time estimate
		Horizon:    0,
		Confidence: confidence,
		Trend:      "stable",
		Timestamp:  time.Now().UnixNano(),
	}
}

// Stats returns prediction statistics.
func (pe *PredictionEngine) Stats() int {
	return len(pe.recentObservations)
}

// Ensure math and sort are used.
var _ = math.Pi
var _ = sort.Strings
