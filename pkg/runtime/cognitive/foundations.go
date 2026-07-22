package cognitive

// ──────────────────────────────────────────────
// Hotspot Foundation — integration contracts for
// the future Adaptive Hotspot Overlay Engine.
// INTERFACE ONLY — no implementation in this phase.
// ──────────────────────────────────────────────

// HotspotID uniquely identifies a hotspot region.
type HotspotID string

// HotspotType classifies the kind of hotspot.
type HotspotType int32

const (
	HotspotLatency      HotspotType = iota // High-latency region
	HotspotCongestion                      // Network congestion area
	HotspotResource                        // Resource contention zone
	HotspotSecurity                        // Security threat region
	HotspotFailure                         // Failure-prone area
	HotspotThermal                         // Thermal/power hotspot
)

func (ht HotspotType) String() string {
	switch ht {
	case HotspotLatency:
		return "latency"
	case HotspotCongestion:
		return "congestion"
	case HotspotResource:
		return "resource"
	case HotspotSecurity:
		return "security"
	case HotspotFailure:
		return "failure"
	case HotspotThermal:
		return "thermal"
	default:
		return "unknown"
	}
}

// HotspotReport describes an observed hotspot region.
type HotspotReport struct {
	ID          HotspotID     `json:"id"`
	Type        HotspotType   `json:"type"`
	Region      string        `json:"region"`
	Severity    float64       `json:"severity"` // 0.0-1.0
	Duration    int64         `json:"duration"` // milliseconds observed
	Affected    []SubsystemID `json:"affected"`
	Meta        *DecisionMeta `json:"meta,omitempty"`
}

// HotspotDetector is the interface for hotspot detection.
// Implementations will be added in a future phase.
type HotspotDetector interface {
	// Detect checks for hotspots and returns reports.
	Detect() ([]*HotspotReport, error)
	// Name returns the detector name.
	Name() string
}

// ──────────────────────────────────────────────
// Digital Twin Foundation — integration contracts
// for the future Network Digital Twin.
// INTERFACE ONLY — no implementation in this phase.
// ──────────────────────────────────────────────

// TwinID uniquely identifies a digital twin instance.
type TwinID string

// TwinState represents the current state of a digital twin.
type TwinState struct {
	ID          TwinID                `json:"id"`
	Entity      string                `json:"entity"`
	State       map[string]float64    `json:"state"`
	LastUpdated int64                 `json:"last_updated"` // UnixNano
	Confidence  float64               `json:"confidence"`
}

// DigitalTwin is the interface for digital twin models.
// Implementations will be added in a future phase.
type DigitalTwin interface {
	// GetTwin returns the current twin state for an entity.
	GetTwin(entity string) (*TwinState, error)
	// Simulate runs a simulation on the twin.
	Simulate(entity string, actions []string, duration int64) (*TwinState, error)
	// Name returns the twin engine name.
	Name() string
}

// ──────────────────────────────────────────────
// Learning Foundation — integration contracts for
// Online Learning, Federated Learning, Knowledge Evolution.
// INTERFACE ONLY — no implementation in this phase.
// ──────────────────────────────────────────────

// OnlineLearner is the interface for online (streaming) learning.
type OnlineLearner interface {
	// Observe feeds a new observation to the model.
	Observe(features map[string]float64, label string) error
	// Predict produces a prediction from current model state.
	Predict(features map[string]float64) (string, float64, error)
	// Reset clears the model state.
	Reset() error
	// Name returns the learner name.
	Name() string
}

// FederatedLearningRound captures the configuration for a federated learning round.
type FederatedLearningRound struct {
	RoundID       string   `json:"round_id"`
	Participants  []string `json:"participants"`
	ModelVersion  string   `json:"model_version"`
	MinSamples    int      `json:"min_samples"`
	AggregationFn string   `json:"aggregation_fn"` // "fedavg", "weighted", "median"
}

// FederatedLearner is the interface for federated learning.
type FederatedLearner interface {
	// StartRound begins a federated learning round.
	StartRound(config *FederatedLearningRound) error
	// Contribute submits a local model update.
	Contribute(roundID string, update []byte) error
	// Aggregate combines all contributions for a round.
	Aggregate(roundID string) ([]byte, error)
	// Name returns the learner name.
	Name() string
}

// KnowledgeEvolutionTracker tracks how knowledge evolves over time.
type KnowledgeEvolutionTracker interface {
	// RecordChange records that a knowledge entry was updated.
	RecordChange(entryID string, oldContent string, newContent string)
	// EvolutionSummary returns an analysis of knowledge evolution.
	EvolutionSummary(since int64) map[string]interface{}
	// Name returns the tracker name.
	Name() string
}
