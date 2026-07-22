package icee

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
	"github.com/fabric/fabric-runtime/pkg/runtime/twin"
)

// ──────────────────────────────────────────────
// Core identifiers
// ──────────────────────────────────────────────

// IntentID uniquely identifies an intent classification.
type IntentID string

// ContextID uniquely identifies a context snapshot.
type ContextID string

// ExperienceID uniquely identifies a stored experience record.
type ExperienceID string

// RecommendationID uniquely identifies a recommendation.
type RecommendationID string

// ──────────────────────────────────────────────
// Confidence score
// ──────────────────────────────────────────────

// ConfidenceScore represents the confidence in a classification or recommendation.
// Range: 0.0 (no confidence) to 1.0 (certain). Immutable after creation.
type ConfidenceScore struct {
	Value       float64   `json:"value"`        // 0.0-1.0
	Factors     []string  `json:"factors"`      // what contributes to this confidence
	Degraders   []string  `json:"degraders"`    // what reduces confidence
	Timestamp   time.Time `json:"timestamp"`
}

// NewConfidence creates a confidence score with validation.
func NewConfidence(value float64, factors, degraders []string) ConfidenceScore {
	if value < 0 {
		value = 0
	}
	if value > 1.0 {
		value = 1.0
	}
	if factors == nil {
		factors = []string{}
	}
	if degraders == nil {
		degraders = []string{}
	}
	return ConfidenceScore{
		Value:     value,
		Factors:   factors,
		Degraders: degraders,
		Timestamp: time.Now(),
	}
}

// ──────────────────────────────────────────────
// Intent classification
// ──────────────────────────────────────────────

// IntentKind classifies the runtime's current operational intent.
type IntentKind int8

const (
	IntentInteractiveSession   IntentKind = iota // Interactive SSH, terminal, UI
	IntentBulkTransfer                           // Large data transfer, file sync
	IntentRealTimeCommunication                  // VoIP, video call, conferencing
	IntentSoftwareDevelopment                    // Git, build, test, IDE
	IntentAIWorkloads                            // ML training, inference
	IntentRemoteAdministration                   // Remote management, monitoring
	IntentStreaming                              // Audio/video streaming
	IntentBackgroundSync                         // Background data sync
	IntentLargeFileTransfer                      // Explicit large file transfer
	IntentBackup                                 // Backup operations
	IntentDisasterRecovery                       // Disaster recovery
	IntentCustom                                 // User-defined custom intent
)

func (k IntentKind) String() string {
	switch k {
	case IntentInteractiveSession:
		return "interactive_session"
	case IntentBulkTransfer:
		return "bulk_transfer"
	case IntentRealTimeCommunication:
		return "real_time_communication"
	case IntentSoftwareDevelopment:
		return "software_development"
	case IntentAIWorkloads:
		return "ai_workloads"
	case IntentRemoteAdministration:
		return "remote_administration"
	case IntentStreaming:
		return "streaming"
	case IntentBackgroundSync:
		return "background_sync"
	case IntentLargeFileTransfer:
		return "large_file_transfer"
	case IntentBackup:
		return "backup"
	case IntentDisasterRecovery:
		return "disaster_recovery"
	case IntentCustom:
		return "custom"
	default:
		return "unknown"
	}
}

// IntentClassification is the output of the IntentEngine.
type IntentClassification struct {
	Primary     IntentKind      `json:"primary"`
	Secondary   []IntentKind    `json:"secondary,omitempty"`  // alternative possibilities
	Confidence  ConfidenceScore `json:"confidence"`
	Evidence    []IntentSignal  `json:"evidence"`              // what signals triggered this
	Timestamp   time.Time       `json:"timestamp"`
}

// IntentSignal is a single observable signal used for classification.
type IntentSignal struct {
	Name       string  `json:"name"`       // e.g., "avg_throughput", "latency_sensitivity"
	Value      float64 `json:"value"`
	Threshold  float64 `json:"threshold"`  // threshold that triggered
	Contributes float64 `json:"contributes"` // contribution weight 0.0-1.0
}

// ──────────────────────────────────────────────
// Context snapshot
// ──────────────────────────────────────────────

// NetworkQualitySnapshot captures current network conditions.
type NetworkQualitySnapshot struct {
	LatencyMs       float64 `json:"latency_ms"`
	JitterMs        float64 `json:"jitter_ms"`
	PacketLossPct   float64 `json:"packet_loss_pct"`
	BandwidthBps    float64 `json:"bandwidth_bps"`
	CongestionLevel float64 `json:"congestion_level"` // 0.0-1.0
	LinkStability   float64 `json:"link_stability"`   // 0.0-1.0
	SignalStrength  float64 `json:"signal_strength"`  // 0.0-1.0
	Confidence      float64 `json:"confidence"`       // 0.0-1.0
}

// SystemResourceSnapshot captures current system resource state.
type SystemResourceSnapshot struct {
	CPULoadPct      float64 `json:"cpu_load_pct"`
	MemoryUsedPct   float64 `json:"memory_used_pct"`
	ThermalLevel    float64 `json:"thermal_level"`   // 0.0-1.0, 1.0 = throttling
	PowerAvailable  bool    `json:"power_available"`
	Confidence      float64 `json:"confidence"`
}

// RuntimeStateSnapshot captures runtime health and state.
type RuntimeStateSnapshot struct {
	Phase          string  `json:"phase"`           // runtime lifecycle phase
	RecoveryActive bool    `json:"recovery_active"`
	SecurityState  string  `json:"security_state"`  // "secure", "warning", "compromised"
	PluginCount    int     `json:"plugin_count"`
	HealthScore    float64 `json:"health_score"`    // 0.0-1.0
	Confidence     float64 `json:"confidence"`
}

// PolicyStateSnapshot captures active policy state.
type PolicyStateSnapshot struct {
	ActivePolicies    int      `json:"active_policies"`
	LastPolicyChange  string   `json:"last_policy_change"`
	DeploymentEnv     string   `json:"deployment_env"`  // "production", "staging", "development"
	Confidence        float64  `json:"confidence"`
}

// ContextSnapshot is a comprehensive point-in-time evaluation of runtime context.
type ContextSnapshot struct {
	ID            ContextID               `json:"id"`
	Timestamp     time.Time               `json:"timestamp"`
	Network       NetworkQualitySnapshot  `json:"network"`
	System        SystemResourceSnapshot  `json:"system"`
	Runtime       RuntimeStateSnapshot    `json:"runtime"`
	Policy        PolicyStateSnapshot     `json:"policy"`
}

// ──────────────────────────────────────────────
// Experience record
// ──────────────────────────────────────────────

// ExperienceCategory classifies the type of experience.
type ExperienceCategory int8

const (
	ExpOptimization  ExperienceCategory = iota // Optimization outcome
	ExpRecovery                                // Recovery outcome
	ExpTransport                               // Transport performance
	ExpHotspot                                 // Hotspot performance
	ExpNetworkStability                        // Network stability change
	ExpSystemStability                         // System stability change
	ExpResourceUsage                           // Resource utilization change
	ExpPolicyOutcome                           // Policy evaluation outcome
	ExpConfidenceTrend                         // Confidence trend observation
)

func (c ExperienceCategory) String() string {
	switch c {
	case ExpOptimization:
		return "optimization"
	case ExpRecovery:
		return "recovery"
	case ExpTransport:
		return "transport"
	case ExpHotspot:
		return "hotspot"
	case ExpNetworkStability:
		return "network_stability"
	case ExpSystemStability:
		return "system_stability"
	case ExpResourceUsage:
		return "resource_usage"
	case ExpPolicyOutcome:
		return "policy_outcome"
	case ExpConfidenceTrend:
		return "confidence_trend"
	default:
		return "unknown"
	}
}

// ExperienceRecord stores a single historical experience.
type ExperienceRecord struct {
	ID           ExperienceID        `json:"id"`
	Category     ExperienceCategory  `json:"category"`
	Description  string              `json:"description"`
	Action       string              `json:"action"`       // what was done
	Outcome      string              `json:"outcome"`      // "success", "failure", "partial"
	DurationMs   int64               `json:"duration_ms"`
	BeforeState  *ContextSnapshot    `json:"before_state,omitempty"`
	AfterState   *ContextSnapshot    `json:"after_state,omitempty"`
	Confidence   float64             `json:"confidence"`   // how reliable this record is
	Success      bool                `json:"success"`
	Timestamp    time.Time           `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Recommendation
// ──────────────────────────────────────────────

// RecommendationKind classifies the type of recommendation.
type RecommendationKind int8

const (
	RecTransportSelection    RecommendationKind = iota // Which transport to use
	RecOverlayConfig                                  // Overlay configuration change
	RecRecoveryStrategy                               // Recovery action strategy
	RecResourceAllocation                             // Resource allocation adjustment
	RecPolicySelection                                // Policy selection
	RecOptimizationStrategy                           // Optimization approach
	RecSecurityAction                                 // Security action
	RecRoutingPreference                              // Routing preference
	RecSchedulingPreference                           // Scheduling preference
)

func (k RecommendationKind) String() string {
	switch k {
	case RecTransportSelection:
		return "transport_selection"
	case RecOverlayConfig:
		return "overlay_config"
	case RecRecoveryStrategy:
		return "recovery_strategy"
	case RecResourceAllocation:
		return "resource_allocation"
	case RecPolicySelection:
		return "policy_selection"
	case RecOptimizationStrategy:
		return "optimization_strategy"
	case RecSecurityAction:
		return "security_action"
	case RecRoutingPreference:
		return "routing_preference"
	case RecSchedulingPreference:
		return "scheduling_preference"
	default:
		return "unknown"
	}
}

// AlternativeRecommendation represents an alternative approach considered.
type AlternativeRecommendation struct {
	Action    string  `json:"action"`
	Rationale string  `json:"rationale"`   // why this was considered
	Confidence float64 `json:"confidence"`
}

// Recommendation is the output of the RecommendationEngine.
type Recommendation struct {
	ID                RecommendationID           `json:"id"`
	Kind              RecommendationKind          `json:"kind"`
	Action            string                      `json:"action"`               // what to do
	Priority          int                         `json:"priority"`             // 0-100, higher = more urgent
	Confidence        ConfidenceScore             `json:"confidence"`
	Evidence          []RecommendationEvidence    `json:"evidence"`
	Alternatives      []AlternativeRecommendation `json:"alternatives"`         // alternatives considered
	ExpectedBenefit   string                      `json:"expected_benefit"`
	EstimatedRisk     string                      `json:"estimated_risk"`
	RollbackStrategy  string                      `json:"rollback_strategy"`
	UnknownFactors    []string                    `json:"unknown_factors"`
	Explainability    Explainability              `json:"explainability"`
	Timestamp         time.Time                   `json:"timestamp"`
	ExpiresAt         time.Time                   `json:"expires_at"`          // recommendation freshness
}

// RecommendationEvidence is a single piece of evidence for a recommendation.
type RecommendationEvidence struct {
	Type        string `json:"type"`        // "observation", "policy", "experience"
	Source      string `json:"source"`      // which subsystem/engine
	Description string `json:"description"`
	Confidence  float64 `json:"confidence"` // how reliable this evidence is
}

// Explainability provides transparency for every recommendation.
type Explainability struct {
	Why          string   `json:"why"`           // plain English reason
	Observations []string `json:"observations"`  // which signals contributed
	Policies     []string `json:"policies"`      // which policies influenced
	Evidence     []string `json:"evidence"`      // supporting evidence strings
	Assumptions  []string `json:"assumptions"`   // what's uncertain
}

// ──────────────────────────────────────────────
// ICEE — the master engine
// ──────────────────────────────────────────────

// ICEEPhase represents ICEE lifecycle state.
type ICEEPhase int32

const (
	ICEEPhaseCreated       ICEEPhase = iota
	ICEEPhaseInitializing
	ICEEPhaseRunning
	ICEEPhaseDraining
	ICEEPhaseStopped
	ICEEPhaseFailed
)

func (p ICEEPhase) String() string {
	switch p {
	case ICEEPhaseCreated:
		return "CREATED"
	case ICEEPhaseInitializing:
		return "INITIALIZING"
	case ICEEPhaseRunning:
		return "RUNNING"
	case ICEEPhaseDraining:
		return "DRAINING"
	case ICEEPhaseStopped:
		return "STOPPED"
	case ICEEPhaseFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// ICEEConfig configures the ICEE.
type ICEEConfig struct {
	IntentEvalInterval    time.Duration // how often to re-evaluate intent
	ContextEvalInterval   time.Duration // how often to capture context
	MaxExperienceRecords  int           // max experience records
	MaxRecommendations    int           // max stored recommendations
	MinRecommendPriority  int           // minimum priority to generate (0-100)
	DefaultConfidenceThresh float64     // minimum confidence to emit
	ExperienceTTL         time.Duration // how long to keep experience records
}

// DefaultICEEConfig returns sensible defaults.
func DefaultICEEConfig() ICEEConfig {
	return ICEEConfig{
		IntentEvalInterval:      5 * time.Second,
		ContextEvalInterval:     3 * time.Second,
		MaxExperienceRecords:    5000,
		MaxRecommendations:      500,
		MinRecommendPriority:    10,
		DefaultConfidenceThresh: 0.3,
		ExperienceTTL:           72 * time.Hour,
	}
}

// ICEE is the master Intent, Context & Experience Engine.
// It owns the IntentEngine, ContextEngine, ExperienceEngine, and
// RecommendationEngine. It manages lifecycle and provides the unified API.
type ICEE struct {
	mu    sync.Mutex
	phase atomic.Int32

	cfg ICEEConfig

	// Sub-engines (lazy-created in Init)
	intentEngine   *IntentEngine
	contextEngine  *ContextEngine
	experienceEng  *ExperienceEngine
	recEngine      *RecommendationEngine

	// Latest results
	lastIntent        atomic.Value // *IntentClassification
	lastContext       atomic.Value // *ContextSnapshot
	recommendationsMu sync.RWMutex
	recommendations   []*Recommendation
	nextRecID         uint64

	// Lifecycle
	stopCh chan struct{}
	doneCh chan struct{}

	// Stats
	intentsClassified  atomic.Int64
	contextsCaptured   atomic.Int64
	experiencesRecorded atomic.Int64
	recommendationsMade atomic.Int64

	logger func(string, ...interface{})

	// Injected dependencies (nil until wired via Set*)
	knowledge *knowledge.KnowledgeEngine
	twin      *twin.DigitalTwinEngine
}

// NewICEE creates a new ICEE with the given config.
func NewICEE(cfg ICEEConfig) *ICEE {
	if cfg.IntentEvalInterval <= 0 {
		cfg.IntentEvalInterval = 5 * time.Second
	}
	if cfg.ContextEvalInterval <= 0 {
		cfg.ContextEvalInterval = 3 * time.Second
	}
	if cfg.MaxExperienceRecords <= 0 {
		cfg.MaxExperienceRecords = 5000
	}
	if cfg.MaxRecommendations <= 0 {
		cfg.MaxRecommendations = 500
	}
	if cfg.MinRecommendPriority <= 0 {
		cfg.MinRecommendPriority = 10
	}
	if cfg.DefaultConfidenceThresh <= 0 {
		cfg.DefaultConfidenceThresh = 0.3
	}
	if cfg.ExperienceTTL <= 0 {
		cfg.ExperienceTTL = 72 * time.Hour
	}

	return &ICEE{
		cfg:    cfg,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		logger: func(format string, args ...interface{}) {},
	}
}

// Phase returns the current lifecycle phase.
func (ice *ICEE) Phase() ICEEPhase {
	return ICEEPhase(ice.phase.Load())
}

// SetLogger sets the ICEE logger.
func (ice *ICEE) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		ice.logger = logger
	}
}

// SetKnowledge wires a knowledge engine into ICEE for experience-backed
// intent classification and context-aware recommendations.
func (ice *ICEE) SetKnowledge(knowledge *knowledge.KnowledgeEngine) {
	if knowledge == nil {
		return
	}
	ice.knowledge = knowledge
	ice.logger("icee: knowledge engine wired")
}

// SetDigitalTwin wires the digital twin into ICEE for intent-driven
// twin simulation and experience recording.
func (ice *ICEE) SetDigitalTwin(twin *twin.DigitalTwinEngine) {
	if twin == nil {
		return
	}
	ice.twin = twin
	ice.logger("icee: digital twin wired")
}

// Init initializes all sub-engines.
func (ice *ICEE) Init() error {
	ice.mu.Lock()
	defer ice.mu.Unlock()

	if !ice.phase.CompareAndSwap(int32(ICEEPhaseCreated), int32(ICEEPhaseInitializing)) {
		return fmt.Errorf("icee: already initialized (phase=%s)", ice.Phase())
	}

	// Create sub-engines
	ice.intentEngine = NewIntentEngine(ice.cfg.DefaultConfidenceThresh)
	ice.contextEngine = NewContextEngine()
	ice.experienceEng = NewExperienceEngine(ice.cfg.MaxExperienceRecords, ice.cfg.ExperienceTTL, ice.cfg.DefaultConfidenceThresh)
	ice.recEngine = NewRecommendationEngine(ice.cfg.DefaultConfidenceThresh, ice.cfg.MinRecommendPriority)

	ice.logger("icee: initialized (intent interval=%v, context interval=%v)",
		ice.cfg.IntentEvalInterval, ice.cfg.ContextEvalInterval)

	return nil
}

// Start begins ICEE operation. Currently non-blocking — sub-engines run
// on-demand or via periodic evaluation triggered externally.
func (ice *ICEE) Start() error {
	ice.mu.Lock()
	defer ice.mu.Unlock()

	if ice.Phase() != ICEEPhaseInitializing {
		return fmt.Errorf("icee: cannot start, phase=%s", ice.Phase())
	}

	ice.phase.Store(int32(ICEEPhaseRunning))
	ice.logger("icee: started")
	return nil
}

// Stop gracefully stops the ICEE.
func (ice *ICEE) Stop() error {
	ice.mu.Lock()
	defer ice.mu.Unlock()

	if ice.Phase() != ICEEPhaseRunning {
		return nil
	}

	ice.phase.Store(int32(ICEEPhaseDraining))
	close(ice.stopCh)
	ice.phase.Store(int32(ICEEPhaseStopped))
	close(ice.doneCh)
	ice.logger("icee: stopped")
	return nil
}

// ──────────────────────────────────────────────
// Public API — Intent
// ──────────────────────────────────────────────

// ClassifyIntent runs intent classification on the given signals.
func (ice *ICEE) ClassifyIntent(signals []IntentSignal) *IntentClassification {
	result := ice.intentEngine.Classify(signals)
	ice.lastIntent.Store(result)
	ice.intentsClassified.Add(1)
	return result
}

// CurrentIntent returns the last classified intent, or nil if none.
func (ice *ICEE) CurrentIntent() *IntentClassification {
	v := ice.lastIntent.Load()
	if v == nil {
		return nil
	}
	return v.(*IntentClassification)
}

// RegisterIntentConfig allows adding or overriding intent classification rules.
func (ice *ICEE) RegisterIntentConfig(kind IntentKind, thresholds map[string]float64) error {
	ice.mu.Lock()
	defer ice.mu.Unlock()
	return ice.intentEngine.RegisterConfig(kind, thresholds)
}

// ──────────────────────────────────────────────
// Public API — Context
// ──────────────────────────────────────────────

// CaptureContext creates a context snapshot from the given inputs.
// Each input is optional — use nil to indicate unavailable data.
func (ice *ICEE) CaptureContext(network *NetworkQualitySnapshot, system *SystemResourceSnapshot,
	runtime *RuntimeStateSnapshot, policy *PolicyStateSnapshot) *ContextSnapshot {

	snapshot := ice.contextEngine.Capture(network, system, runtime, policy)
	ice.lastContext.Store(snapshot)
	ice.contextsCaptured.Add(1)
	return snapshot
}

// CurrentContext returns the last captured context, or nil if none.
func (ice *ICEE) CurrentContext() *ContextSnapshot {
	v := ice.lastContext.Load()
	if v == nil {
		return nil
	}
	return v.(*ContextSnapshot)
}

// ──────────────────────────────────────────────
// Public API — Experience
// ──────────────────────────────────────────────

// RecordExperience stores a new experience record.
func (ice *ICEE) RecordExperience(cat ExperienceCategory, description, action, outcome string,
	durationMs int64, before, after *ContextSnapshot, success bool, confidence float64) ExperienceID {

	ice.mu.Lock()
	defer ice.mu.Unlock()

	id := ice.experienceEng.Record(cat, description, action, outcome, durationMs, before, after, success, confidence)
	ice.experiencesRecorded.Add(1)
	return id
}

// QueryExperience retrieves experience records matching the given category and success filter.
// limit <= 0 means no limit.
func (ice *ICEE) QueryExperience(cat ExperienceCategory, successOnly bool, limit int) []*ExperienceRecord {
	ice.mu.Lock()
	defer ice.mu.Unlock()
	return ice.experienceEng.Query(cat, successOnly, limit)
}

// ExperienceStats returns aggregate statistics for a category.
func (ice *ICEE) ExperienceStats(cat ExperienceCategory) ExperienceStats {
	ice.mu.Lock()
	defer ice.mu.Unlock()
	return ice.experienceEng.Stats(cat)
}

// ──────────────────────────────────────────────
// Public API — Recommendations
// ──────────────────────────────────────────────

// GenerateRecommendations produces recommendations based on the current
// intent, context, and experience.
func (ice *ICEE) GenerateRecommendations() []*Recommendation {
	ice.mu.Lock()
	defer ice.mu.Unlock()

	intent := ice.CurrentIntent()
	context := ice.CurrentContext()

	if intent == nil && context == nil {
		return nil
	}

	recs := ice.recEngine.Generate(intent, context, ice.experienceEng)

	// Assign IDs and store
	for _, rec := range recs {
		ice.nextRecID++
		rec.ID = RecommendationID(fmt.Sprintf("rec-%d", ice.nextRecID))
		rec.Timestamp = time.Now()
		rec.ExpiresAt = time.Now().Add(30 * time.Second) // 30s default freshness
	}

	ice.recommendationsMu.Lock()
	ice.recommendations = append(ice.recommendations, recs...)
	if len(ice.recommendations) > ice.cfg.MaxRecommendations {
		// Trim oldest
		excess := len(ice.recommendations) - ice.cfg.MaxRecommendations
		ice.recommendations = ice.recommendations[excess:]
	}
	ice.recommendationsMu.Unlock()

	ice.recommendationsMade.Add(int64(len(recs)))
	return recs
}

// RecentRecommendations returns the N most recent recommendations.
func (ice *ICEE) RecentRecommendations(n int) []*Recommendation {
	ice.recommendationsMu.RLock()
	defer ice.recommendationsMu.RUnlock()

	if n <= 0 || n > len(ice.recommendations) {
		n = len(ice.recommendations)
	}
	if n == 0 {
		return nil
	}
	result := make([]*Recommendation, n)
	copy(result, ice.recommendations[len(ice.recommendations)-n:])
	return result
}

// ──────────────────────────────────────────────
// Stats
// ──────────────────────────────────────────────

// Stats returns operational statistics.
func (ice *ICEE) Stats() (intents, contexts, experiences, recs int64) {
	return ice.intentsClassified.Load(),
		ice.contextsCaptured.Load(),
		ice.experiencesRecorded.Load(),
		ice.recommendationsMade.Load()
}

// ──────────────────────────────────────────────
// Error sentinels
// ──────────────────────────────────────────────

var (
	ErrNotInitialized = &ICEEError{Code: "ICEE_NOT_INIT", Message: "ICEE not initialized"}
	ErrAlreadyRunning  = &ICEEError{Code: "ICEE_ALREADY_RUNNING", Message: "ICEE already running"}
	ErrNotRunning      = &ICEEError{Code: "ICEE_NOT_RUNNING", Message: "ICEE not running"}
)

// ICEEError is a structured error from the ICEE subsystem.
type ICEEError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *ICEEError) Error() string {
	return fmt.Sprintf("icee: %s — %s", e.Code, e.Message)
}

// ──────────────────────────────────────────────
// ExperienceStats — aggregate statistics
// ──────────────────────────────────────────────

// ExperienceStats contains aggregate statistics for a category.
type ExperienceStats struct {
	TotalRecords  int     `json:"total_records"`
	SuccessCount  int     `json:"success_count"`
	FailureCount  int     `json:"failure_count"`
	SuccessRate   float64 `json:"success_rate"`   // 0.0-1.0
	AvgDurationMs float64 `json:"avg_duration_ms"`
}

// ──────────────────────────────────────────────
// unused import silencer
// ──────────────────────────────────────────────
var _ = sort.Strings
