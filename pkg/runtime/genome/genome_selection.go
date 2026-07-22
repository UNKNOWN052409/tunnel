package genome

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// ──────────────────────────────────────────────
// SelectorEngine — picks the best genome for context
// ──────────────────────────────────────────────

// SelectorEngine selects the most appropriate genome using context and scoring.
type SelectorEngine struct{}

// NewSelectorEngine creates a new SelectorEngine.
func NewSelectorEngine() *SelectorEngine {
	return &SelectorEngine{}
}

// SelectFlow picks the best flow genome for the given selection context.
func (se *SelectorEngine) SelectFlow(candidates []*GenomeRecord, ctx *SelectionContext) (*SelectionResult, *FlowGenome) {
	if len(candidates) == 0 {
		return nil, nil
	}

	type scored struct {
		record *GenomeRecord
		score  float64
		reason string
	}

	var scoredCandidates []scored
	for _, c := range candidates {
		if c.Flow == nil {
			continue
		}
		s, r := se.scoreFlow(c.Flow, ctx)
		scoredCandidates = append(scoredCandidates, scored{c, s, r})
	}

	if len(scoredCandidates) == 0 {
		// Fallback: return first candidate with default score
		return &SelectionResult{
			Kind:       KindFlow,
			Confidence: candidates[0].Flow.Confidence,
			Reason:     "no candidates scored — fallback to first",
			Timestamp:  time.Now(),
		}, candidates[0].Flow
	}

	// Sort descending by score
	sort.Slice(scoredCandidates, func(i, j int) bool {
		return scoredCandidates[i].score > scoredCandidates[j].score
	})

	best := scoredCandidates[0]

	var alternatives []GenomeID
	for i := 1; i < len(scoredCandidates) && i < 3; i++ {
		alternatives = append(alternatives, scoredCandidates[i].record.ID)
	}

	return &SelectionResult{
		Selected:     best.record.ID,
		Version:      best.record.Version,
		Kind:         KindFlow,
		Confidence:   best.score,
		Reason:       best.reason,
		Alternatives: alternatives,
		Factors:      []string{fmt.Sprintf("latency=%.1fms", ctx.LatencyMs), fmt.Sprintf("reliability_req=%.2f", ctx.ReliabilityReq)},
		Timestamp:    time.Now(),
	}, best.record.Flow
}

// SelectTransport picks the best transport genome for the given context.
func (se *SelectorEngine) SelectTransport(candidates []*GenomeRecord, ctx *SelectionContext) (*SelectionResult, *TransportGenome) {
	if len(candidates) == 0 {
		return nil, nil
	}

	type scored struct {
		record *GenomeRecord
		score  float64
		reason string
	}

	var scoredCandidates []scored
	for _, c := range candidates {
		if c.Transport == nil {
			continue
		}
		s, r := se.scoreTransport(c.Transport, ctx)
		scoredCandidates = append(scoredCandidates, scored{c, s, r})
	}

	if len(scoredCandidates) == 0 {
		return &SelectionResult{
			Kind:       KindTransport,
			Confidence: candidates[0].Transport.Confidence,
			Reason:     "no candidates scored — fallback to first",
			Timestamp:  time.Now(),
		}, candidates[0].Transport
	}

	sort.Slice(scoredCandidates, func(i, j int) bool {
		return scoredCandidates[i].score > scoredCandidates[j].score
	})

	best := scoredCandidates[0]

	var alternatives []GenomeID
	for i := 1; i < len(scoredCandidates) && i < 3; i++ {
		alternatives = append(alternatives, scoredCandidates[i].record.ID)
	}

	return &SelectionResult{
		Selected:     best.record.ID,
		Version:      best.record.Version,
		Kind:         KindTransport,
		Confidence:   best.score,
		Reason:       best.reason,
		Alternatives: alternatives,
		Factors:      []string{fmt.Sprintf("throughput=%.0fbps", ctx.BandwidthBps), fmt.Sprintf("latency=%.1fms", ctx.LatencyMs)},
		Timestamp:    time.Now(),
	}, best.record.Transport
}

// scoreFlow computes a match score for a flow genome against context.
func (se *SelectorEngine) scoreFlow(genome *FlowGenome, ctx *SelectionContext) (float64, string) {
	if genome == nil || ctx == nil {
		return 0, "nil input"
	}

	var score float64
	var factors []string

	// Latency match: lower latency requirement = higher score for low-latency genomes
	if ctx.LatencyMs > 0 && genome.LatencyMeanMs > 0 {
		ratio := ctx.LatencyMs / genome.LatencyMeanMs
		if ratio < 1.0 {
			score += 0.25 * ratio
			factors = append(factors, "latency_match")
		} else {
			score += 0.25 / math.Max(ratio, 1.0)
			factors = append(factors, "latency_mismatch")
		}
	} else {
		score += 0.15 // neutral
	}

	// Reliability requirement match
	sensitivity := 1.0 - genome.LatencyVariance/(genome.LatencyMeanMs+0.001)
	if sensitivity > 1.0 {
		sensitivity = 1.0
	}
	if sensitivity < 0 {
		sensitivity = 0
	}
	reliabilityScore := sensitivity * genome.ReliabilityProfile
	needed := ctx.ReliabilityReq
	if needed <= 0 {
		needed = 0.5
	}
	if reliabilityScore >= needed {
		score += 0.25
		factors = append(factors, "reliability_adequate")
	} else {
		score += 0.25 * reliabilityScore / math.Max(needed, 0.001)
		factors = append(factors, "reliability_marginal")
	}

	// Congestion resilience
	congestionScore := 1.0 - genome.CongestionSensitivity
	score += 0.15 * congestionScore
	factors = append(factors, fmt.Sprintf("congestion_resilience=%.2f", congestionScore))

	// Energy efficiency match
	if ctx.EnergyBudget > 0 {
		energyEfficiency := 1.0 - genome.EnergyProfile
		if energyEfficiency >= ctx.EnergyBudget {
			score += 0.10
			factors = append(factors, "energy_efficient")
		} else {
			score += 0.10 * energyEfficiency / math.Max(ctx.EnergyBudget, 0.001)
			factors = append(factors, "energy_inefficient")
		}
	} else {
		score += 0.10
	}

	// Confidence bonus
	score += 0.10 * genome.Confidence

	// Priority profile match
	if ctx.PolicyPriority > 0 && genome.PriorityProfile > 0 {
		priorityRatio := float64(ctx.PolicyPriority) / 100.0
		if genome.PriorityProfile >= priorityRatio {
			score += 0.15
			factors = append(factors, "priority_match")
		} else {
			score += 0.15 * genome.PriorityProfile / math.Max(priorityRatio, 0.001)
			factors = append(factors, "priority_lower")
		}
	} else {
		score += 0.10
	}

	// Normalize to 0.0-1.0
	if score > 1.0 {
		score = 1.0
	}

	reason := fmt.Sprintf("score=%.3f factors=%v", score, factors)
	return score, reason
}

// scoreTransport computes a match score for a transport genome against context.
func (se *SelectorEngine) scoreTransport(genome *TransportGenome, ctx *SelectionContext) (float64, string) {
	if genome == nil || ctx == nil {
		return 0, "nil input"
	}

	var score float64
	var factors []string

	// Latency match
	if ctx.LatencyMs > 0 && genome.LatencyMeanMs > 0 {
		ratio := ctx.LatencyMs / genome.LatencyMeanMs
		if ratio < 1.0 {
			score += 0.20 * ratio
		} else {
			score += 0.20 / math.Max(ratio, 1.0)
		}
		factors = append(factors, "latency_scored")
	} else {
		score += 0.15
	}

	// Reliability: recovery success rate
	score += 0.20 * genome.RecoverySuccessRate
	factors = append(factors, fmt.Sprintf("recovery_rate=%.2f", genome.RecoverySuccessRate))

	// Handshake speed
	if genome.HandshakeTimeMs > 0 {
		handshakeScore := 1.0 - math.Min(genome.HandshakeTimeMs/1000.0, 1.0)
		score += 0.15 * handshakeScore
		factors = append(factors, "handshake_scored")
	} else {
		score += 0.10
	}

	// Congestion resilience
	congestionScore := 1.0 - genome.CongestionSensitivity
	score += 0.15 * congestionScore
	factors = append(factors, fmt.Sprintf("congestion=%.2f", congestionScore))

	// Throughput match
	if ctx.BandwidthBps > 0 && genome.ThroughputMeanBps > 0 {
		ratio := ctx.BandwidthBps / genome.ThroughputMeanBps
		if ratio < 2.0 {
			score += 0.15
			factors = append(factors, "throughput_adequate")
		} else {
			score += 0.15 * genome.ThroughputMeanBps / math.Max(ctx.BandwidthBps, 0.001)
			factors = append(factors, "throughput_limited")
		}
	} else {
		score += 0.10
	}

	// Confidence bonus
	score += 0.15 * genome.Confidence

	// Normalize
	if score > 1.0 {
		score = 1.0
	}

	reason := fmt.Sprintf("score=%.3f factors=%v", score, factors)
	return score, reason
}

// ──────────────────────────────────────────────
// RollbackManager — safe genome rollback
// ──────────────────────────────────────────────

// RollbackManager handles genome version rollback operations.
type RollbackManager struct{}

// NewRollbackManager creates a new RollbackManager.
func NewRollbackManager() *RollbackManager {
	return &RollbackManager{}
}

// Rollback restores a genome to a previous version.
func (rm *RollbackManager) Rollback(reg *GenomeRegistry, record *GenomeRecord, targetVersion GenomeVersion) (*EvolutionEntry, error) {
	currentVersion := record.Version

	if targetVersion <= 0 {
		return nil, fmt.Errorf("genome: invalid target version %d", targetVersion)
	}
	if targetVersion >= currentVersion {
		return nil, fmt.Errorf("genome: target version %d is not older than current %d", targetVersion, currentVersion)
	}

	// Locate the target version in the registry
	var restoredVersion GenomeVersion
	var evidence []string

	switch record.Kind {
	case KindFlow:
		genome, ok := reg.GetFlowVersion(record.ID, targetVersion)
		if !ok {
			return nil, fmt.Errorf("genome: flow %s version %d not found", record.ID, targetVersion)
		}
		// Create new version that's a clone of the target
		restored := genome.Clone()
		restored.Version = currentVersion + 1
		restored.State = record.State // preserve current state
		restored.UpdatedAt = time.Now()
		restoredVersion = restored.Version

		if err := reg.storeFlow(restored); err != nil {
			return nil, err
		}
		evidence = []string{
			fmt.Sprintf("restored_from_version=%d", targetVersion),
			fmt.Sprintf("restored_to_version=%d", restored.Version),
		}
	case KindTransport:
		genome, ok := reg.GetTransportVersion(record.ID, targetVersion)
		if !ok {
			return nil, fmt.Errorf("genome: transport %s version %d not found", record.ID, targetVersion)
		}
		restored := genome.Clone()
		restored.Version = currentVersion + 1
		restored.State = record.State
		restored.UpdatedAt = time.Now()
		restoredVersion = restored.Version

		if err := reg.storeTransport(restored); err != nil {
			return nil, err
		}
		evidence = []string{
			fmt.Sprintf("restored_from_version=%d", targetVersion),
			fmt.Sprintf("restored_to_version=%d", restored.Version),
		}
	default:
		return nil, fmt.Errorf("genome: unknown kind %v", record.Kind)
	}

	return &EvolutionEntry{
		Version:     restoredVersion,
		FromVersion: currentVersion,
		Action:      "rolled_back",
		Reason:      fmt.Sprintf("rolled back from v%d to v%d", currentVersion, targetVersion),
		Evidence:    evidence,
		Confidence:  record.Flow.Confidence,
		Timestamp:   time.Now(),
	}, nil
}

// ──────────────────────────────────────────────
// CompatibilityEngine — genome x context compatibility verification
// ──────────────────────────────────────────────

// CompatibilityEngine checks genome compatibility with runtime conditions.
type CompatibilityEngine struct{}

// NewCompatibilityEngine creates a new CompatibilityEngine.
func NewCompatibilityEngine() *CompatibilityEngine {
	return &CompatibilityEngine{}
}

// Check verifies genome compatibility for a given context.
func (ce *CompatibilityEngine) Check(reg *GenomeRegistry, id GenomeID, ctx *CompatibilityContext) (*CompatibilityResult, error) {
	record := reg.get(id)
	if record == nil {
		return nil, fmt.Errorf("genome: not found: %s", id)
	}

	var issues []string
	var missingData []string

	switch record.Kind {
	case KindFlow:
		if record.Flow == nil {
			return nil, fmt.Errorf("genome: flow record %s has nil genome", id)
		}
		g := record.Flow

		// Latency bounds
		if ctx.MinLatency > 0 && ctx.MaxLatency > 0 {
			if g.LatencyMeanMs < ctx.MinLatency || g.LatencyMeanMs > ctx.MaxLatency {
				issues = append(issues, fmt.Sprintf("latency %.1fms outside range [%.1f, %.1f]",
					g.LatencyMeanMs, ctx.MinLatency, ctx.MaxLatency))
			}
		}
		if ctx.MinLatency > 0 && g.LatencyMeanMs == 0 {
			missingData = append(missingData, "latency_data")
		}

		// Reliability
		if ctx.MinReliability > 0 {
			reliability := g.ReliabilityProfile
			if reliability == 0 {
				missingData = append(missingData, "reliability_data")
			} else if reliability < ctx.MinReliability {
				issues = append(issues, fmt.Sprintf("reliability %.2f below minimum %.2f",
					reliability, ctx.MinReliability))
			}
		}

	case KindTransport:
		if record.Transport == nil {
			return nil, fmt.Errorf("genome: transport record %s has nil genome", id)
		}
		g := record.Transport

		// Transport ID match
		if ctx.TransportID != "" && string(ctx.TransportID) != "" {
			if g.TransportID != ctx.TransportID {
				issues = append(issues, fmt.Sprintf("transport mismatch: %s != %s",
					g.TransportID, ctx.TransportID))
			}
		}

		// Latency bounds
		if ctx.MinLatency > 0 && ctx.MaxLatency > 0 {
			if g.LatencyMeanMs < ctx.MinLatency || g.LatencyMeanMs > ctx.MaxLatency {
				issues = append(issues, fmt.Sprintf("latency %.1fms outside range [%.1f, %.1f]",
					g.LatencyMeanMs, ctx.MinLatency, ctx.MaxLatency))
			}
		}

		// Reliability
		if ctx.MinReliability > 0 {
			if g.RecoverySuccessRate < ctx.MinReliability {
				issues = append(issues, fmt.Sprintf("recovery_rate %.2f below minimum %.2f",
					g.RecoverySuccessRate, ctx.MinReliability))
			}
		}
	}

	compatible := len(issues) == 0

	confidence := 1.0
	if len(issues) > 0 {
		confidence = 1.0 - float64(len(issues))*0.2
	}
	if confidence < 0 {
		confidence = 0
	}
	if len(missingData) > 0 {
		confidence *= 0.8 // reduce confidence with missing data
	}

	return &CompatibilityResult{
		Compatible:  compatible,
		Confidence:  confidence,
		Issues:      issues,
		MissingData: missingData,
	}, nil
}

// ──────────────────────────────────────────────
// ComparisonEngine — genome comparison and diff
// ──────────────────────────────────────────────

// ComparisonEngine produces structured diffs between genomes.
type ComparisonEngine struct {
	comparisonID int64
}

// NewComparisonEngine creates a new ComparisonEngine.
func NewComparisonEngine() *ComparisonEngine {
	return &ComparisonEngine{}
}

// CompareFlow compares two flow genomes.
func (ce *ComparisonEngine) CompareFlow(reg *GenomeRegistry, a, b GenomeID) (*ComparisonResult, error) {
	recA := reg.get(a)
	recB := reg.get(b)

	if recA == nil {
		return nil, fmt.Errorf("genome: not found: %s", a)
	}
	if recB == nil {
		return nil, fmt.Errorf("genome: not found: %s", b)
	}
	if recA.Flow == nil || recB.Flow == nil {
		return nil, fmt.Errorf("genome: both must be flow genomes")
	}

	ga := recA.Flow
	gb := recB.Flow

	dimensions := []ComparisonDimension{
		ce.dimLatency(ga.LatencyMeanMs, gb.LatencyMeanMs, "latency_mean_ms"),
		ce.dimFloat(ga.ReliabilityProfile, gb.ReliabilityProfile, "reliability", true),
		ce.dimFloat(ga.RecoverySuccessRate, gb.RecoverySuccessRate, "recovery_success", true),
		ce.dimFloat(ga.CongestionSensitivity, gb.CongestionSensitivity, "congestion_resilience", false),
		ce.dimFloat(ga.PriorityProfile, gb.PriorityProfile, "priority", true),
		ce.dimFloat(ga.EnergyProfile, gb.EnergyProfile, "energy_efficiency", false),
		ce.dimFloat(ga.Confidence, gb.Confidence, "confidence", true),
	}

	return ce.buildResult(a, b, recA.Version, recB.Version, KindFlow, dimensions), nil
}

// CompareTransport compares two transport genomes.
func (ce *ComparisonEngine) CompareTransport(reg *GenomeRegistry, a, b GenomeID) (*ComparisonResult, error) {
	recA := reg.get(a)
	recB := reg.get(b)

	if recA == nil {
		return nil, fmt.Errorf("genome: not found: %s", a)
	}
	if recB == nil {
		return nil, fmt.Errorf("genome: not found: %s", b)
	}
	if recA.Transport == nil || recB.Transport == nil {
		return nil, fmt.Errorf("genome: both must be transport genomes")
	}

	ga := recA.Transport
	gb := recB.Transport

	dimensions := []ComparisonDimension{
		ce.dimLatency(ga.LatencyMeanMs, gb.LatencyMeanMs, "latency_mean_ms"),
		ce.dimFloat(ga.RecoverySuccessRate, gb.RecoverySuccessRate, "recovery_success", true),
		ce.dimFloat(ga.HandshakeSuccess, gb.HandshakeSuccess, "handshake_success", true),
		ce.dimFloat(ga.CongestionSensitivity, gb.CongestionSensitivity, "congestion_resilience", false),
		ce.dimFloat(ga.ThroughputMeanBps, gb.ThroughputMeanBps, "throughput", true),
		ce.dimFloat(ga.FairnessScore, gb.FairnessScore, "fairness", true),
		ce.dimFloat(ga.Confidence, gb.Confidence, "confidence", true),
	}

	return ce.buildResult(a, b, recA.Version, recB.Version, KindTransport, dimensions), nil
}

// dimLatency creates a comparison dimension for latency (lower is better).
func (ce *ComparisonEngine) dimLatency(a, b float64, name string) ComparisonDimension {
	var explanation string
	if a < b {
		explanation = fmt.Sprintf("A is %.1fms faster", b-a)
	} else if a > b {
		explanation = fmt.Sprintf("B is %.1fms faster", a-b)
	} else {
		explanation = "equal"
	}

	// Normalize: lower is better, so invert
	scoreA := 1.0 - math.Min(a/500.0, 1.0)
	scoreB := 1.0 - math.Min(b/500.0, 1.0)

	return ComparisonDimension{
		Name:        name,
		ScoreA:      scoreA,
		ScoreB:      scoreB,
		Delta:       scoreB - scoreA,
		Explanation: explanation,
	}
}

// dimFloat creates a comparison dimension for float metrics (higher is better).
func (ce *ComparisonEngine) dimFloat(a, b float64, name string, higherIsBetter bool) ComparisonDimension {
	maxVal := math.Max(a, b)
	if maxVal <= 0 {
		maxVal = 1
	}
	scoreA := a / maxVal
	scoreB := b / maxVal

	var delta float64
	if higherIsBetter {
		delta = scoreB - scoreA
	} else {
		delta = scoreA - scoreB
	}

	var explanation string
	if higherIsBetter {
		if a > b {
			explanation = fmt.Sprintf("A is better by %.3f", a-b)
		} else if b > a {
			explanation = fmt.Sprintf("B is better by %.3f", b-a)
		} else {
			explanation = "equal"
		}
	} else {
		if a < b {
			explanation = fmt.Sprintf("A is better by %.3f", b-a)
		} else if b < a {
			explanation = fmt.Sprintf("B is better by %.3f", a-b)
		} else {
			explanation = "equal"
		}
	}

	return ComparisonDimension{
		Name:        name,
		ScoreA:      scoreA,
		ScoreB:      scoreB,
		Delta:       delta,
		Explanation: explanation,
	}
}

func (ce *ComparisonEngine) buildResult(a, b GenomeID, va, vb GenomeVersion, kind GenomeKind, dims []ComparisonDimension) *ComparisonResult {
	totalDelta := 0.0
	for _, d := range dims {
		totalDelta += d.Delta
	}

	var overall string
	if totalDelta > 0.05 {
		overall = "b"
	} else if totalDelta < -0.05 {
		overall = "a"
	} else {
		overall = "tie"
	}

	summary := fmt.Sprintf("A wins %d dimensions, B wins %d dimensions, %d tied", ce.countWins(dims, true),
		ce.countWins(dims, false), ce.countTies(dims))

	ce.comparisonID++

	return &ComparisonResult{
		ID:            fmt.Sprintf("cmp-%d", ce.comparisonID),
		GenomeKind:    kind,
		GenomeA:       a,
		VersionA:      va,
		GenomeB:       b,
		VersionB:      vb,
		Dimensions:    dims,
		OverallBetter: overall,
		Summary:       summary,
		Timestamp:     time.Now(),
	}
}

func (ce *ComparisonEngine) countWins(dims []ComparisonDimension, aWins bool) int {
	count := 0
	for _, d := range dims {
		if aWins && d.Delta < -0.01 {
			count++
		} else if !aWins && d.Delta > 0.01 {
			count++
		}
	}
	return count
}

func (ce *ComparisonEngine) countTies(dims []ComparisonDimension) int {
	count := 0
	for _, d := range dims {
		if d.Delta >= -0.01 && d.Delta <= 0.01 {
			count++
		}
	}
	return count
}

// Ensure imports used
var _ = math.Max
