package genome

import (
	"fmt"
	"math"
	"time"
)

// ──────────────────────────────────────────────
// EvolutionEngine — evidence-driven genome evolution
// ──────────────────────────────────────────────

// EvolutionEngine evolves genomes using validated runtime observations.
// Every evolution is recorded, explainable, and reversible.
type EvolutionEngine struct {
	minConfidenceForPromotion float64
	defaultConfidenceThresh   float64
	enableAutoValidation      bool
	maxEvolutionHistory       int
}

// NewEvolutionEngine creates a new EvolutionEngine.
func NewEvolutionEngine(minConfidenceForPromotion, defaultConfidenceThresh float64, enableAutoValidation bool, maxEvolutionHistory int) *EvolutionEngine {
	if minConfidenceForPromotion <= 0 {
		minConfidenceForPromotion = 0.5
	}
	if defaultConfidenceThresh <= 0 {
		defaultConfidenceThresh = 0.3
	}
	if maxEvolutionHistory <= 0 {
		maxEvolutionHistory = 100
	}
	return &EvolutionEngine{
		minConfidenceForPromotion: minConfidenceForPromotion,
		defaultConfidenceThresh:   defaultConfidenceThresh,
		enableAutoValidation:      enableAutoValidation,
		maxEvolutionHistory:       maxEvolutionHistory,
	}
}

// ──────────────────────────────────────────────
// Flow learning
// ──────────────────────────────────────────────

// LearnFlow updates a flow genome with a new observation.
// Returns the updated genome, evolution entry (nil if no change), or error.
func (ee *EvolutionEngine) LearnFlow(reg *GenomeRegistry, id GenomeID, obs *FlowObservation) (*FlowGenome, *EvolutionEntry, error) {
	if obs == nil {
		return nil, nil, fmt.Errorf("genome: nil flow observation")
	}

	current, ok := reg.getFlow(id)
	if !ok {
		return nil, nil, fmt.Errorf("genome: flow %s not found", id)
	}

	// Compute new version number
	oldVersion := current.Version
	newVersion := oldVersion + 1

	// Build updated genome from observation
	updated := current.Clone()
	updated.Version = newVersion
	updated.UpdatedAt = time.Now()
	updated.ObservationCount++

	// Update latency statistics (running average)
	n := float64(updated.ObservationCount)
	prevLatencyMean := updated.LatencyMeanMs
	updated.LatencyMeanMs = prevLatencyMean + (obs.LatencyMs-prevLatencyMean)/n
	if obs.LatencyMs > updated.LatencyP99Ms {
		updated.LatencyP99Ms = obs.LatencyMs
	}

	// Update latency variance using Welford's online algorithm
	// Simpler approach: track deviation of latest observation
	if n > 1 {
		prevLatencyVariance := updated.LatencyVariance
		updated.LatencyVariance = prevLatencyVariance + ((obs.LatencyMs-prevLatencyMean)*(obs.LatencyMs-updated.LatencyMeanMs)-prevLatencyVariance)/n
	}
	if updated.LatencyVariance < 0 {
		updated.LatencyVariance = 0
	}

	// Update jitter statistics
	updated.JitterMeanMs = updated.JitterMeanMs + (obs.JitterMs-updated.JitterMeanMs)/n
	if obs.JitterMs > updated.JitterP99Ms {
		updated.JitterP99Ms = obs.JitterMs
	}

	// Update loss rate
	updated.LossRatePct = updated.LossRatePct + (obs.PacketLossPct-updated.LossRatePct)/n

	// Update congestion sensitivity (smoothed)
	if obs.CongestionLevel > 0 {
		updated.CongestionSensitivity = updated.CongestionSensitivity*0.9 + obs.CongestionLevel*0.1
	}

	// Update recovery statistics
	if obs.RecoveryTimeMs > 0 {
		updated.RecoveryTimeMs = updated.RecoveryTimeMs + (obs.RecoveryTimeMs-updated.RecoveryTimeMs)/n
	}
	if obs.RecoverySuccess {
		updated.RecoverySuccessRate = updated.RecoverySuccessRate + (1.0-updated.RecoverySuccessRate)/n
	} else {
		updated.RecoverySuccessRate = updated.RecoverySuccessRate * float64(n-1) / n
	}

	// Update retry behavior
	updated.RetryCount = updated.RetryCount + (obs.RetryCount-updated.RetryCount)/n
	if obs.RetryBackoffMs > 0 {
		updated.RetryBackoffMs = updated.RetryBackoffMs + (obs.RetryBackoffMs-updated.RetryBackoffMs)/n
	}

	// Recalculate confidence based on observation count and stability
	updated.Confidence = ee.recalculateConfidence(updated.Confidence, updated.ObservationCount, updated.LatencyVariance)

	// Build evidence
	evidence := []string{
		fmt.Sprintf("latency=%.1fms", obs.LatencyMs),
		fmt.Sprintf("jitter=%.1fms", obs.JitterMs),
		fmt.Sprintf("loss=%.2f%%", obs.PacketLossPct),
		fmt.Sprintf("congestion=%.2f", obs.CongestionLevel),
	}
	if obs.RecoverySuccess {
		evidence = append(evidence, "recovery=success")
	} else {
		evidence = append(evidence, "recovery=failure")
	}
	evidence = append(evidence, fmt.Sprintf("observation_count=%d", updated.ObservationCount))

	// Calculate change magnitude
	changeMagnitude := math.Abs(obs.LatencyMs-prevLatencyMean) / (prevLatencyMean + 0.001)
	action := "learned"
	if changeMagnitude > 0.5 {
		action = "adapted" // significant change
	}

	entry := &EvolutionEntry{
		Version:     newVersion,
		FromVersion: oldVersion,
		Action:      action,
		Reason:      fmt.Sprintf("learned from observation #%d", updated.ObservationCount),
		Evidence:    evidence,
		Confidence:  updated.Confidence,
		Timestamp:   time.Now(),
	}

	// Store updated genome
	if err := reg.storeFlow(updated); err != nil {
		return nil, nil, err
	}

	return updated.Clone(), entry, nil
}

// ──────────────────────────────────────────────
// Transport learning
// ──────────────────────────────────────────────

// LearnTransport updates a transport genome with a new observation.
func (ee *EvolutionEngine) LearnTransport(reg *GenomeRegistry, id GenomeID, obs *TransportObservation) (*TransportGenome, *EvolutionEntry, error) {
	if obs == nil {
		return nil, nil, fmt.Errorf("genome: nil transport observation")
	}

	current, ok := reg.getTransport(id)
	if !ok {
		return nil, nil, fmt.Errorf("genome: transport %s not found", id)
	}

	oldVersion := current.Version
	newVersion := oldVersion + 1

	updated := current.Clone()
	updated.Version = newVersion
	updated.UpdatedAt = time.Now()
	updated.ObservationCount++

	n := float64(updated.ObservationCount)

	// Update handshake statistics
	if obs.HandshakeTimeMs > 0 {
		updated.HandshakeTimeMs = updated.HandshakeTimeMs + (obs.HandshakeTimeMs-updated.HandshakeTimeMs)/n
	}
	if obs.HandshakeSuccess {
		updated.HandshakeSuccess = updated.HandshakeSuccess + (1.0-updated.HandshakeSuccess)/n
	} else {
		updated.HandshakeSuccess = updated.HandshakeSuccess * float64(n-1) / n
	}

	// Update recovery statistics
	if obs.RecoveryTimeMs > 0 {
		updated.RecoveryTimeMs = updated.RecoveryTimeMs + (obs.RecoveryTimeMs-updated.RecoveryTimeMs)/n
	}
	if obs.RecoverySuccess {
		updated.RecoverySuccessRate = updated.RecoverySuccessRate + (1.0-updated.RecoverySuccessRate)/n
	} else {
		updated.RecoverySuccessRate = updated.RecoverySuccessRate * float64(n-1) / n
	}

	// Update congestion sensitivity
	if obs.CongestionLevel > 0 {
		updated.CongestionSensitivity = updated.CongestionSensitivity*0.9 + obs.CongestionLevel*0.1
	}

	// Update throughput
	if obs.ThroughputBps > 0 {
		updated.ThroughputMeanBps = updated.ThroughputMeanBps + (obs.ThroughputBps-updated.ThroughputMeanBps)/n
	}

	// Update latency
	if obs.LatencyMs > 0 {
		updated.LatencyMeanMs = updated.LatencyMeanMs + (obs.LatencyMs-updated.LatencyMeanMs)/n
	}

	// Update success/failure counters
	if obs.Success {
		updated.SuccessCount++
	} else {
		updated.FailureCount++
	}

	// Update average duration
	if obs.DurationMs > 0 {
		updated.AvgDurationMs = updated.AvgDurationMs + (obs.DurationMs-updated.AvgDurationMs)/n
	}

	// Recalculate confidence
	updated.Confidence = ee.recalculateConfidence(updated.Confidence, updated.ObservationCount, 0)

	// Build evidence
	evidence := []string{
		fmt.Sprintf("handshake=%.1fms/%v", obs.HandshakeTimeMs, obs.HandshakeSuccess),
		fmt.Sprintf("recovery=%.1fms/%v", obs.RecoveryTimeMs, obs.RecoverySuccess),
		fmt.Sprintf("congestion=%.2f", obs.CongestionLevel),
		fmt.Sprintf("throughput=%.0fbps", obs.ThroughputBps),
		fmt.Sprintf("latency=%.1fms", obs.LatencyMs),
		fmt.Sprintf("success=%v", obs.Success),
	}

	entry := &EvolutionEntry{
		Version:     newVersion,
		FromVersion: oldVersion,
		Action:      "learned",
		Reason:      fmt.Sprintf("learned from observation #%d", updated.ObservationCount),
		Evidence:    evidence,
		Confidence:  updated.Confidence,
		Timestamp:   time.Now(),
	}

	if err := reg.storeTransport(updated); err != nil {
		return nil, nil, err
	}

	return updated.Clone(), entry, nil
}

// ──────────────────────────────────────────────
// State transitions
// ──────────────────────────────────────────────

// Promote transitions a genome to the next lifecycle state.
// Draft -> Validating -> Active (if confidence >= threshold).
func (ee *EvolutionEngine) Promote(record *GenomeRecord) (EvolutionEntry, error) {
	currentState := record.State

	var newState GenomeState
	var action string
	var reason string

	switch currentState {
	case GenomeDraft:
		newState = GenomeValidating
		action = "promoted_to_validating"
		reason = "submitted for validation"
	case GenomeValidating:
		if ee.getConfidence(record) < ee.minConfidenceForPromotion {
			return EvolutionEntry{}, fmt.Errorf("genome: confidence %.2f below promotion threshold %.2f",
				ee.getConfidence(record), ee.minConfidenceForPromotion)
		}
		newState = GenomeActive
		action = "promoted_to_active"
		reason = fmt.Sprintf("confidence %.2f meets threshold", ee.getConfidence(record))
	case GenomeActive:
		return EvolutionEntry{}, fmt.Errorf("genome: already active")
	case GenomeDeprecated:
		return EvolutionEntry{}, fmt.Errorf("genome: cannot promote from deprecated, use rollback")
	case GenomeRetired:
		return EvolutionEntry{}, fmt.Errorf("genome: cannot promote from retired, use rollback")
	default:
		return EvolutionEntry{}, fmt.Errorf("genome: unknown state %v", currentState)
	}

	// Update state on record
	record.State = newState
	if record.Flow != nil {
		record.Flow.State = newState
	}
	if record.Transport != nil {
		record.Transport.State = newState
	}

	return EvolutionEntry{
		Version:     record.Version,
		FromVersion: record.Version,
		Action:      action,
		Reason:      reason,
		Evidence:    []string{fmt.Sprintf("current_confidence=%.2f", ee.getConfidence(record))},
		Confidence:  ee.getConfidence(record),
		Timestamp:   time.Now(),
	}, nil
}

// Deprecate marks a genome as deprecated.
func (ee *EvolutionEngine) Deprecate(record *GenomeRecord, reason string) (EvolutionEntry, error) {
	if record.State != GenomeActive && record.State != GenomeValidating {
		return EvolutionEntry{}, fmt.Errorf("genome: can only deprecate active/validating genomes (state=%s)", record.State)
	}

	record.State = GenomeDeprecated
	if record.Flow != nil {
		record.Flow.State = GenomeDeprecated
	}
	if record.Transport != nil {
		record.Transport.State = GenomeDeprecated
	}

	return EvolutionEntry{
		Version:     record.Version,
		FromVersion: record.Version,
		Action:      "deprecated",
		Reason:      reason,
		Evidence:    []string{},
		Confidence:  ee.getConfidence(record),
		Timestamp:   time.Now(),
	}, nil
}

// Retire removes a genome from active consideration.
func (ee *EvolutionEngine) Retire(record *GenomeRecord, reason string) (EvolutionEntry, error) {
	if record.State != GenomeDeprecated {
		return EvolutionEntry{}, fmt.Errorf("genome: must deprecate before retire (state=%s)", record.State)
	}

	record.State = GenomeRetired
	if record.Flow != nil {
		record.Flow.State = GenomeRetired
	}
	if record.Transport != nil {
		record.Transport.State = GenomeRetired
	}

	return EvolutionEntry{
		Version:     record.Version,
		FromVersion: record.Version,
		Action:      "retired",
		Reason:      reason,
		Evidence:    []string{},
		Confidence:  ee.getConfidence(record),
		Timestamp:   time.Now(),
	}, nil
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

// recalculateConfidence adjusts confidence based on observation count and stability.
func (ee *EvolutionEngine) recalculateConfidence(current float64, observationCount int64, variance float64) float64 {
	// Base confidence from observation count (logistic approach)
	count := float64(observationCount)
	countConfidence := 1.0 - math.Exp(-count/20.0) // approaches 1.0 as count grows

	// Variance penalty: high variance reduces confidence
	variancePenalty := 0.0
	if variance > 100 {
		variancePenalty = math.Min(0.3, variance/1000.0)
	}

	// Combine: start with current, blend toward evidence-based score
	targetConfidence := countConfidence * (1.0 - variancePenalty)
	if targetConfidence < ee.defaultConfidenceThresh {
		targetConfidence = ee.defaultConfidenceThresh
	}
	if targetConfidence > 0.95 {
		targetConfidence = 0.95
	}

	// Smooth transition
	blended := current*0.7 + targetConfidence*0.3
	return blended
}

// getConfidence extracts confidence from a genome record.
func (ee *EvolutionEngine) getConfidence(record *GenomeRecord) float64 {
	if record.Flow != nil {
		if record.Flow.Confidence > 0 {
			return record.Flow.Confidence
		}
	}
	if record.Transport != nil {
		if record.Transport.Confidence > 0 {
			return record.Transport.Confidence
		}
	}
	return ee.defaultConfidenceThresh
}

// Ensure imports used
var _ = fmt.Sprintf
