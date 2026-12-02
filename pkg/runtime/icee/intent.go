package icee

import (
	"math"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// intentScore — internal scoring type for intent classification
// ──────────────────────────────────────────────

type intentScore struct {
	kind     IntentKind
	score    float64
	evidence []IntentSignal
}

// ──────────────────────────────────────────────
// IntentEngine — heuristic intent classifier
// ──────────────────────────────────────────────

// IntentEngine classifies runtime intent from observable signals.
// Uses configurable thresholds per intent kind. Lightweight and deterministic.
type IntentEngine struct {
	mu sync.RWMutex

	// Per-kind threshold overrides (key = signal name, value = threshold)
	configs       map[IntentKind]map[string]float64
	defaultThresh float64
}

// NewIntentEngine creates an IntentEngine with default thresholds.
func NewIntentEngine(defaultConfidence float64) *IntentEngine {
	return &IntentEngine{
		configs:       make(map[IntentKind]map[string]float64),
		defaultThresh: defaultConfidence,
	}
}

// RegisterConfig sets custom thresholds for an intent kind.
func (ie *IntentEngine) RegisterConfig(kind IntentKind, thresholds map[string]float64) error {
	ie.mu.Lock()
	defer ie.mu.Unlock()
	ie.configs[kind] = thresholds
	return nil
}

// Classify runs intent classification against the given signals.
// Returns the best-matching intent with confidence and evidence.
func (ie *IntentEngine) Classify(signals []IntentSignal) *IntentClassification {
	if len(signals) == 0 {
		return &IntentClassification{
			Primary:    IntentCustom,
			Confidence: NewConfidence(0, nil, []string{"no signals available"}),
			Evidence:   nil,
			Timestamp:  time.Now(),
		}
	}

	// Build signal map for fast lookup
	sigMap := make(map[string]float64, len(signals))
	for _, s := range signals {
		sigMap[s.Name] = s.Value
	}

	ie.mu.RLock()
	defer ie.mu.RUnlock()

	// Score each intent kind against signals
	var results []intentScore

	for _, candidate := range allIntentKinds() {
		score, evidence := ie.scoreKind(candidate, sigMap)
		if score > 0 {
			results = append(results, intentScore{kind: candidate, score: score, evidence: evidence})
		}
	}

	if len(results) == 0 {
		return &IntentClassification{
			Primary:    IntentCustom,
			Confidence: NewConfidence(0.1, nil, []string{"no intent match found"}),
			Timestamp:  time.Now(),
		}
	}

	// Sort by score descending
	sortIntentScores(results)

	// Primary = best match
	primary := results[0]

	// Secondary = other matches above threshold
	var secondary []IntentKind
	for i := 1; i < len(results); i++ {
		if results[i].score >= ie.defaultThresh {
			secondary = append(secondary, results[i].kind)
		}
	}

	factors := []string{"matched " + primary.kind.String() + " pattern"}
	var degraders []string
	if len(secondary) > 0 {
		degraders = append(degraders, "ambiguous: "+secondary[0].String())
	}
	if primary.score < 0.5 {
		degraders = append(degraders, "low match score")
	}

	return &IntentClassification{
		Primary:    primary.kind,
		Secondary:  secondary,
		Confidence: NewConfidence(clamp(primary.score, 0, 1), factors, degraders),
		Evidence:   primary.evidence,
		Timestamp:  time.Now(),
	}
}

// scoreKind evaluates how well a single intent kind matches the current signals.
// Returns a normalized 0.0-1.0 score and contributing evidence signals.
func (ie *IntentEngine) scoreKind(kind IntentKind, sigMap map[string]float64) (float64, []IntentSignal) {
	thresholds := ie.getThresholds(kind)

	var evidence []IntentSignal
	totalContribution := 0.0
	maxPossible := 0.0

	for signalName, threshold := range thresholds {
		value, exists := sigMap[signalName]
		maxPossible += 1.0

		if !exists {
			continue
		}

		contribution := ie.matchSignal(kind, signalName, value, threshold)
		if contribution > 0 {
			evidence = append(evidence, IntentSignal{
				Name:        signalName,
				Value:       value,
				Threshold:   threshold,
				Contributes: contribution,
			})
		}
		totalContribution += contribution
	}

	if maxPossible == 0 {
		return 0, nil
	}

	score := totalContribution / maxPossible
	return clamp(score, 0, 1), evidence
}

// matchSignal determines how well a single signal matches an intent kind's thresholds.
// Returns 0.0 (no match) to 1.0 (strong match) based on how far the signal crosses threshold.
func (ie *IntentEngine) matchSignal(kind IntentKind, signal string, value, threshold float64) float64 {
	// Each intent kind defines expected signal direction
	switch kind {
	case IntentInteractiveSession:
		switch signal {
		case "avg_throughput":
			if value > 0 && value <= 1_000_000 {
				return 0.8
			}
		case "latency_sensitivity":
			if value > 0.5 {
				return 0.9
			}
		case "connection_count":
			if value <= 5 {
				return 0.6
			}
		}

	case IntentBulkTransfer:
		switch signal {
		case "avg_throughput":
			if value > 10_000_000 {
				return 0.8
			}
		case "duration_seconds":
			if value > 120 {
				return 0.6
			}
		case "throughput_variance":
			if value < 0.3 {
				return 0.7
			}
		}

	case IntentRealTimeCommunication:
		switch signal {
		case "latency_sensitivity":
			if value > 0.7 {
				return 1.0
			}
		case "avg_throughput":
			if value > 100_000 && value < 50_000_000 {
				return 0.7
			}
		case "jitter_sensitivity":
			if value > 0.6 {
				return 0.9
			}
		}

	case IntentSoftwareDevelopment:
		switch signal {
		case "connection_count":
			if value > 10 && value < 200 {
				return 0.7
			}
		case "avg_throughput":
			if value > 0 && value < 10_000_000 {
				return 0.5
			}
		case "connection_frequency":
			if value > 0.5 {
				return 0.6
			}
		}

	case IntentAIWorkloads:
		switch signal {
		case "avg_throughput":
			if value > 50_000_000 {
				return 0.8
			}
		case "duration_seconds":
			if value > 600 {
				return 0.7
			}
		case "latency_sensitivity":
			if value < 0.4 {
				return 0.5
			}
		}

	case IntentRemoteAdministration:
		switch signal {
		case "avg_throughput":
			if value > 0 && value < 500_000 {
				return 0.8
			}
		case "latency_sensitivity":
			if value > 0.4 {
				return 0.6
			}
		case "connection_count":
			if value <= 3 {
				return 0.7
			}
		case "duration_seconds":
			if value > 300 {
				return 0.5
			}
		}

	case IntentStreaming:
		switch signal {
		case "avg_throughput":
			if value > 1_000_000 && value < 100_000_000 {
				return 0.8
			}
		case "throughput_direction":
			if value > 0.8 {
				return 0.7
			}
		case "latency_sensitivity":
			if value > 0.3 && value < 0.7 {
				return 0.6
			}
		}

	case IntentBackgroundSync:
		switch signal {
		case "avg_throughput":
			if value > 0 && value < 2_000_000 {
				return 0.7
			}
		case "latency_sensitivity":
			if value < 0.3 {
				return 0.8
			}
		case "duration_seconds":
			if value < 60 {
				return 0.5
			}
		case "connection_frequency":
			if value < 0.3 {
				return 0.6
			}
		}

	case IntentLargeFileTransfer:
		switch signal {
		case "avg_throughput":
			if value > 100_000_000 {
				return 0.9
			}
		case "latency_sensitivity":
			if value < 0.2 {
				return 0.7
			}
		case "duration_seconds":
			if value > 30 && value < 3600 {
				return 0.6
			}
		}

	case IntentBackup:
		switch signal {
		case "avg_throughput":
			if value > 1_000_000 && value < 100_000_000 {
				return 0.7
			}
		case "latency_sensitivity":
			if value < 0.3 {
				return 0.8
			}
		case "duration_seconds":
			if value > 300 {
				return 0.6
			}
		case "connection_frequency":
			if value < 0.2 {
				return 0.5
			}
		}

	case IntentDisasterRecovery:
		switch signal {
		case "avg_throughput":
			if value > 10_000_000 {
				return 0.7
			}
		case "recovery_active":
			if value > 0.5 {
				return 1.0
			}
		case "connection_count":
			if value > 20 {
				return 0.6
			}
		case "urgency":
			if value > 0.7 {
				return 0.9
			}
		}

	case IntentCustom:
		if customThresh, ok := ie.configs[IntentCustom]; ok {
			if thresh, ok := customThresh[signal]; ok && value >= thresh {
				return 0.9
			}
		}
	}

	return 0
}

// getThresholds returns the thresholds for a given intent kind.
// Merges built-in defaults with any user-configured overrides.
func (ie *IntentEngine) getThresholds(kind IntentKind) map[string]float64 {
	defaults := defaultThresholds(kind)
	if overrides, ok := ie.configs[kind]; ok {
		for k, v := range overrides {
			defaults[k] = v
		}
	}
	return defaults
}

// defaultThresholds returns built-in threshold expectations per intent kind.
func defaultThresholds(kind IntentKind) map[string]float64 {
	switch kind {
	case IntentInteractiveSession:
		return map[string]float64{"avg_throughput": 1, "latency_sensitivity": 0.5, "connection_count": 1}
	case IntentBulkTransfer:
		return map[string]float64{"avg_throughput": 10_000_000, "duration_seconds": 120, "throughput_variance": 1}
	case IntentRealTimeCommunication:
		return map[string]float64{"latency_sensitivity": 0.7, "avg_throughput": 100_000, "jitter_sensitivity": 0.6}
	case IntentSoftwareDevelopment:
		return map[string]float64{"connection_count": 10, "avg_throughput": 1, "connection_frequency": 0.5}
	case IntentAIWorkloads:
		return map[string]float64{"avg_throughput": 50_000_000, "duration_seconds": 600, "latency_sensitivity": 1}
	case IntentRemoteAdministration:
		return map[string]float64{"avg_throughput": 1, "latency_sensitivity": 0.4, "connection_count": 1, "duration_seconds": 300}
	case IntentStreaming:
		return map[string]float64{"avg_throughput": 1_000_000, "throughput_direction": 0.8, "latency_sensitivity": 1}
	case IntentBackgroundSync:
		return map[string]float64{"avg_throughput": 1, "latency_sensitivity": 1, "duration_seconds": 1, "connection_frequency": 1}
	case IntentLargeFileTransfer:
		return map[string]float64{"avg_throughput": 100_000_000, "latency_sensitivity": 1, "duration_seconds": 30}
	case IntentBackup:
		return map[string]float64{"avg_throughput": 1_000_000, "latency_sensitivity": 1, "duration_seconds": 300, "connection_frequency": 1}
	case IntentDisasterRecovery:
		return map[string]float64{"avg_throughput": 10_000_000, "recovery_active": 0.5, "connection_count": 20, "urgency": 0.7}
	case IntentCustom:
		return map[string]float64{}
	default:
		return map[string]float64{}
	}
}

// allIntentKinds returns all intent kinds for scoring.
func allIntentKinds() []IntentKind {
	return []IntentKind{
		IntentInteractiveSession,
		IntentBulkTransfer,
		IntentRealTimeCommunication,
		IntentSoftwareDevelopment,
		IntentAIWorkloads,
		IntentRemoteAdministration,
		IntentStreaming,
		IntentBackgroundSync,
		IntentLargeFileTransfer,
		IntentBackup,
		IntentDisasterRecovery,
		IntentCustom,
	}
}

// sortIntentScores sorts intentScore slice by score descending.
func sortIntentScores(results []intentScore) {
	for i := 1; i < len(results); i++ {
		for j := i; j > 0 && results[j].score > results[j-1].score; j-- {
			results[j], results[j-1] = results[j-1], results[j]
		}
	}
}

// clamp ensures v is in [lo, hi].
func clamp(v, lo, hi float64) float64 {
	return math.Max(lo, math.Min(hi, v))
}
