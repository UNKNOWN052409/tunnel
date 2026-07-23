package genome

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/twin"
)

// ──────────────────────────────────────────────
// Core identifiers
// ──────────────────────────────────────────────

// GenomeID uniquely identifies a genome instance across versions.
type GenomeID string

// GenomeVersion identifies a specific version of a genome.
type GenomeVersion int64

// FlowID identifies a traffic flow (compatible with twin.FlowID).
type FlowID string

// TransportID identifies a transport protocol (compatible with twin.Transport).
type TransportID string

// ──────────────────────────────────────────────
// GenomeState — lifecycle state machine
// ──────────────────────────────────────────────

// GenomeState represents the lifecycle state of a genome.
type GenomeState int8

const (
	GenomeDraft      GenomeState = iota // Initial, being populated
	GenomeValidating                    // Undergoing validation
	GenomeActive                        // Ready for selection
	GenomeDeprecated                    // Superseded but available
	GenomeRetired                       // Removed from selection
)

func (s GenomeState) String() string {
	switch s {
	case GenomeDraft:
		return "draft"
	case GenomeValidating:
		return "validating"
	case GenomeActive:
		return "active"
	case GenomeDeprecated:
		return "deprecated"
	case GenomeRetired:
		return "retired"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// GenomeKind — what type of genome
// ──────────────────────────────────────────────

// GenomeKind identifies whether a genome is for flows or transports.
type GenomeKind int8

const (
	KindFlow      GenomeKind = iota // Flow Genome
	KindTransport                   // Transport Genome
)

func (k GenomeKind) String() string {
	switch k {
	case KindFlow:
		return "flow"
	case KindTransport:
		return "transport"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// FlowGenome — behavioral profile for a traffic flow
// ──────────────────────────────────────────────

// FlowGenome represents the behavioral characteristics of individual traffic flows.
// It is a versioned profile used to guide optimization decisions.
type FlowGenome struct {
	// Identity
	ID      GenomeID      `json:"id"`
	FlowID  FlowID        `json:"flow_id"`
	Version GenomeVersion `json:"version"`
	State   GenomeState   `json:"state"`

	// Latency pattern
	LatencyMeanMs   float64 `json:"latency_mean_ms"`
	LatencyP99Ms    float64 `json:"latency_p99_ms"`
	LatencyVariance float64 `json:"latency_variance"`

	// Jitter pattern
	JitterMeanMs float64 `json:"jitter_mean_ms"`
	JitterP99Ms  float64 `json:"jitter_p99_ms"`

	// Loss pattern
	LossRatePct  float64 `json:"loss_rate_pct"`
	BurstLossLen float64 `json:"burst_loss_len"` // average burst loss length

	// Congestion pattern
	CongestionSensitivity float64 `json:"congestion_sensitivity"` // 0.0-1.0
	CongestionReactionMs  float64 `json:"congestion_reaction_ms"`

	// Recovery pattern
	RecoveryTimeMs      float64 `json:"recovery_time_ms"`
	RecoverySuccessRate float64 `json:"recovery_success_rate"` // 0.0-1.0

	// Retry behavior
	RetryCount     float64 `json:"retry_count"`
	RetryBackoffMs float64 `json:"retry_backoff_ms"`

	// Profiles (0.0-1.0 preference scales)
	SchedulingPreference float64 `json:"scheduling_preference"` // 0=defer, 1=urgent
	QoSPreference        float64 `json:"qos_preference"`        // 0=best_effort, 1=guaranteed
	BandwidthProfile     float64 `json:"bandwidth_profile"`     // 0=low_bw, 1=high_bw
	ReliabilityProfile   float64 `json:"reliability_profile"`   // 0=loss_tolerant, 1=loss_intolerant
	PriorityProfile      float64 `json:"priority_profile"`      // 0=low_priority, 1=critical
	EnergyProfile        float64 `json:"energy_profile"`        // 0=power_save, 1=max_perf

	// Metadata
	ObservationCount int64     `json:"observation_count"`
	Confidence       float64   `json:"confidence"` // 0.0-1.0
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// Clone returns a deep copy of the FlowGenome.
func (fg *FlowGenome) Clone() *FlowGenome {
	if fg == nil {
		return nil
	}
	c := *fg
	return &c
}

// ──────────────────────────────────────────────
// TransportGenome — behavioral profile for a transport protocol
// ──────────────────────────────────────────────

// TransportGenome represents behavioral knowledge about a specific transport
// protocol instance (e.g., TCP, QUIC, HTTP/3) under observed conditions.
type TransportGenome struct {
	// Identity
	ID          GenomeID      `json:"id"`
	TransportID TransportID   `json:"transport_id"`
	Version     GenomeVersion `json:"version"`
	State       GenomeState   `json:"state"`

	// Handshake characteristics
	HandshakeTimeMs  float64 `json:"handshake_time_ms"`
	HandshakeSuccess float64 `json:"handshake_success_rate"` // 0.0-1.0

	// Recovery characteristics
	RecoveryTimeMs      float64 `json:"recovery_time_ms"`
	RecoverySuccessRate float64 `json:"recovery_success_rate"` // 0.0-1.0
	RecoveryStrategy    string  `json:"recovery_strategy"`     // e.g., "fast_retransmit", "fec", "reconnect"

	// Congestion characteristics
	CongestionAlgo        string  `json:"congestion_algo"`        // e.g., "cubic", "bbr", "new_reno"
	CongestionSensitivity float64 `json:"congestion_sensitivity"` // 0.0-1.0
	FairnessScore         float64 `json:"fairness_score"`         // 0.0-1.0

	// Reliability profile
	ReliabilityProfile float64 `json:"reliability_profile"` // 0.0-1.0
	ThroughputMeanBps  float64 `json:"throughput_mean_bps"`
	LatencyMeanMs      float64 `json:"latency_mean_ms"`

	// Performance history (rolling stats)
	SuccessCount  int64   `json:"success_count"`
	FailureCount  int64   `json:"failure_count"`
	AvgDurationMs float64 `json:"avg_duration_ms"`

	// Compatibility profile
	CompatibleTransports []string `json:"compatible_transports,omitempty"` // other transport IDs this works with
	CompatibleFlows      []string `json:"compatible_flows,omitempty"`      // flow patterns this suits

	// Fallback strategy
	FallbackStrategy string `json:"fallback_strategy"` // e.g., "degrade_to_tcp", "switch_to_quic"

	// Metadata
	ObservationCount int64     `json:"observation_count"`
	Confidence       float64   `json:"confidence"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// Clone returns a deep copy of the TransportGenome.
func (tg *TransportGenome) Clone() *TransportGenome {
	if tg == nil {
		return nil
	}
	c := *tg
	if tg.CompatibleTransports != nil {
		c.CompatibleTransports = make([]string, len(tg.CompatibleTransports))
		copy(c.CompatibleTransports, tg.CompatibleTransports)
	}
	if tg.CompatibleFlows != nil {
		c.CompatibleFlows = make([]string, len(tg.CompatibleFlows))
		copy(c.CompatibleFlows, tg.CompatibleFlows)
	}
	return &c
}

// ──────────────────────────────────────────────
// GenomeRecord — wrapper for registry storage
// ──────────────────────────────────────────────

// GenomeRecord wraps either a FlowGenome or TransportGenome with metadata.
type GenomeRecord struct {
	ID      GenomeID      `json:"id"`
	Kind    GenomeKind    `json:"kind"`
	Version GenomeVersion `json:"version"`
	State   GenomeState   `json:"state"`

	Flow      *FlowGenome      `json:"flow,omitempty"`
	Transport *TransportGenome `json:"transport,omitempty"`

	// Ancestry
	ParentVersion GenomeVersion    `json:"parent_version,omitempty"` // previous version
	EvolutionLog  []EvolutionEntry `json:"evolution_log,omitempty"`  // full change history
}

// ──────────────────────────────────────────────
// Evolution entry
// ──────────────────────────────────────────────

// EvolutionEntry records a single genome evolution step.
type EvolutionEntry struct {
	Version     GenomeVersion `json:"version"`      // new version number
	FromVersion GenomeVersion `json:"from_version"` // previous version (0 = creation)
	Action      string        `json:"action"`       // "created", "learned", "promoted", "deprecated", "retired", "rolled_back"
	Reason      string        `json:"reason"`       // why this evolution occurred
	Evidence    []string      `json:"evidence"`     // what evidence supported it
	Confidence  float64       `json:"confidence"`   // confidence at time of evolution
	Timestamp   time.Time     `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Version info
// ──────────────────────────────────────────────

// VersionInfo tracks version metadata for a genome lineage.
type VersionInfo struct {
	ID             GenomeID                        `json:"id"`
	Kind           GenomeKind                      `json:"kind"`
	CurrentVersion GenomeVersion                   `json:"current_version"`
	Versions       []GenomeVersion                 `json:"versions"` // all versions, sorted
	Ancestry       map[GenomeVersion]GenomeVersion `json:"ancestry"` // version -> parent version
	CreatedAt      time.Time                       `json:"created_at"`
	UpdatedAt      time.Time                       `json:"updated_at"`
}

// ──────────────────────────────────────────────
// Compatibility result
// ──────────────────────────────────────────────

// CompatibilityResult represents a genome compatibility check outcome.
type CompatibilityResult struct {
	Compatible  bool     `json:"compatible"`
	Confidence  float64  `json:"confidence"`
	Issues      []string `json:"issues,omitempty"`
	MissingData []string `json:"missing_data,omitempty"`
}

// ──────────────────────────────────────────────
// Selection result
// ──────────────────────────────────────────────

// SelectionResult describes the outcome of a genome selection.
type SelectionResult struct {
	Selected     GenomeID      `json:"selected_genome_id"`
	Version      GenomeVersion `json:"version"`
	Kind         GenomeKind    `json:"kind"`
	Confidence   float64       `json:"confidence"`
	Reason       string        `json:"reason"`
	Alternatives []GenomeID    `json:"alternatives,omitempty"` // candidates considered
	Factors      []string      `json:"factors,omitempty"`      // what influenced selection
	Timestamp    time.Time     `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Comparison result
// ──────────────────────────────────────────────

// ComparisonDimension scores one aspect of a genome comparison.
type ComparisonDimension struct {
	Name        string  `json:"name"`    // e.g., "latency", "reliability"
	ScoreA      float64 `json:"score_a"` // 0.0-1.0 normalized
	ScoreB      float64 `json:"score_b"`
	Delta       float64 `json:"delta"`       // scoreB - scoreA
	Explanation string  `json:"explanation"` // why this difference exists
}

// ComparisonResult represents a structured diff between two genomes.
type ComparisonResult struct {
	ID            string                `json:"id"` // auto-generated
	GenomeKind    GenomeKind            `json:"genome_kind"`
	GenomeA       GenomeID              `json:"genome_a"`
	VersionA      GenomeVersion         `json:"version_a"`
	GenomeB       GenomeID              `json:"genome_b"`
	VersionB      GenomeVersion         `json:"version_b"`
	Dimensions    []ComparisonDimension `json:"dimensions"`
	OverallBetter string                `json:"overall_better"` // "a", "b", "tie"
	Summary       string                `json:"summary"`
	Timestamp     time.Time             `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Registry config
// ──────────────────────────────────────────────

// GenomeConfig configures the Genome engine.
type GenomeConfig struct {
	MaxGenomeVersions         int     // max versions to retain per genome lineage
	MinConfidenceForPromotion float64 // minimum confidence to promote to Active
	DefaultConfidenceThresh   float64 // default confidence threshold
	MaxEvolutionHistory       int     // max evolution entries to keep per genome
	EnableAutoValidation      bool    // automatically validate on learn
}

// DefaultGenomeConfig returns sensible defaults.
func DefaultGenomeConfig() GenomeConfig {
	return GenomeConfig{
		MaxGenomeVersions:         20,
		MinConfidenceForPromotion: 0.5,
		DefaultConfidenceThresh:   0.3,
		MaxEvolutionHistory:       100,
		EnableAutoValidation:      true,
	}
}

// ──────────────────────────────────────────────
// Engine — master Genome engine
// ──────────────────────────────────────────────

// EnginePhase represents the lifecycle phase of the Genome Engine.
type EnginePhase int32

const (
	EnginePhaseCreated EnginePhase = iota
	EnginePhaseInitializing
	EnginePhaseRunning
	EnginePhaseDraining
	EnginePhaseStopped
	EnginePhaseFailed
)

func (p EnginePhase) String() string {
	switch p {
	case EnginePhaseCreated:
		return "CREATED"
	case EnginePhaseInitializing:
		return "INITIALIZING"
	case EnginePhaseRunning:
		return "RUNNING"
	case EnginePhaseDraining:
		return "DRAINING"
	case EnginePhaseStopped:
		return "STOPPED"
	case EnginePhaseFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// Engine is the master genome engine, wrapping all sub-engines.
type Engine struct {
	mu    sync.Mutex
	phase atomic.Int32
	cfg   GenomeConfig

	// Sub-engines
	registry      *GenomeRegistry
	evolution     *EvolutionEngine
	selector      *SelectorEngine
	comparison    *ComparisonEngine
	rollbackMgr   *RollbackManager
	versionMgr    *VersionManager
	compatibility *CompatibilityEngine

	// Lifecycle
	stopCh chan struct{}
	doneCh chan struct{}

	// Stats
	genomesCreated     atomic.Int64
	evolutionsRun      atomic.Int64
	selectionsMade     atomic.Int64
	comparisonsRun     atomic.Int64
	rollbacksPerformed atomic.Int64

	logger func(string, ...interface{})

	// Injected dependencies (nil until wired via Set*)
	twin *twin.DigitalTwinEngine
}

// NewEngine creates a new Genome Engine with the given config.
func NewEngine(cfg GenomeConfig) *Engine {
	if cfg.MaxGenomeVersions <= 0 {
		cfg.MaxGenomeVersions = 20
	}
	if cfg.MinConfidenceForPromotion <= 0 {
		cfg.MinConfidenceForPromotion = 0.5
	}
	if cfg.DefaultConfidenceThresh <= 0 {
		cfg.DefaultConfidenceThresh = 0.3
	}
	if cfg.MaxEvolutionHistory <= 0 {
		cfg.MaxEvolutionHistory = 100
	}

	return &Engine{
		cfg:    cfg,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		logger: func(format string, args ...interface{}) {},
	}
}

// Phase returns the current lifecycle phase.
func (e *Engine) Phase() EnginePhase { return EnginePhase(e.phase.Load()) }

// SetLogger sets the engine logger.
func (e *Engine) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		e.logger = logger
	}
}

// SetDigitalTwin wires the digital twin into the genome engine for
// transport genome evolution driven by twin observations.
func (e *Engine) SetDigitalTwin(twin *twin.DigitalTwinEngine) {
	if twin == nil {
		return
	}
	e.twin = twin
	e.logger("genome: digital twin wired")
}

// Init initializes all sub-engines.
func (e *Engine) Init() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.phase.CompareAndSwap(int32(EnginePhaseCreated), int32(EnginePhaseInitializing)) {
		return fmt.Errorf("genome: already initialized (phase=%s)", e.Phase())
	}

	e.registry = NewGenomeRegistry(e.cfg.MaxGenomeVersions, e.cfg.DefaultConfidenceThresh)
	e.evolution = NewEvolutionEngine(e.cfg.MinConfidenceForPromotion, e.cfg.DefaultConfidenceThresh, e.cfg.EnableAutoValidation, e.cfg.MaxEvolutionHistory)
	e.selector = NewSelectorEngine()
	e.comparison = NewComparisonEngine()
	e.rollbackMgr = NewRollbackManager()
	e.versionMgr = NewVersionManager()
	e.compatibility = NewCompatibilityEngine()

	e.logger("genome: initialized")
	return nil
}

// Start begins genome engine operation.
func (e *Engine) Start() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Phase() != EnginePhaseInitializing {
		return fmt.Errorf("genome: cannot start, phase=%s", e.Phase())
	}

	e.phase.Store(int32(EnginePhaseRunning))
	e.logger("genome: started")
	return nil
}

// Stop gracefully stops the genome engine.
func (e *Engine) Stop() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Phase() != EnginePhaseRunning {
		return nil
	}

	e.phase.Store(int32(EnginePhaseDraining))
	close(e.stopCh)
	e.phase.Store(int32(EnginePhaseStopped))
	close(e.doneCh)
	e.logger("genome: stopped")
	return nil
}

// ──────────────────────────────────────────────
// Public API — Flow Genome
// ──────────────────────────────────────────────

// CreateFlowGenome creates a new flow genome with the given ID and initial values.
func (e *Engine) CreateFlowGenome(id GenomeID, flowID FlowID) (*FlowGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Phase() != EnginePhaseRunning && e.Phase() != EnginePhaseInitializing {
		return nil, fmt.Errorf("genome: engine not running (phase=%s)", e.Phase())
	}

	genome := &FlowGenome{
		ID:         id,
		FlowID:     flowID,
		Version:    1,
		State:      GenomeDraft,
		Confidence: e.cfg.DefaultConfidenceThresh,
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
	}

	// Set defaults
	genome.LatencyMeanMs = 0
	genome.JitterMeanMs = 0
	genome.LossRatePct = 0
	genome.CongestionSensitivity = 0.5
	genome.SchedulingPreference = 0.5
	genome.QoSPreference = 0.5
	genome.BandwidthProfile = 0.5
	genome.ReliabilityProfile = 0.5
	genome.PriorityProfile = 0.5
	genome.EnergyProfile = 0.5

	err := e.registry.storeFlow(genome)
	if err != nil {
		return nil, err
	}

	e.versionMgr.Register(id, e.cfg.MaxGenomeVersions)
	e.registry.addEvolution(id, EvolutionEntry{
		Version:     1,
		FromVersion: 0,
		Action:      "created",
		Reason:      "initial creation",
		Confidence:  e.cfg.DefaultConfidenceThresh,
		Timestamp:   time.Now(),
	})

	e.genomesCreated.Add(1)
	e.logger("genome: created flow genome %s (flow=%s, v1)", id, flowID)
	return genome.Clone(), nil
}

// GetFlowGenome retrieves a flow genome by ID.
func (e *Engine) GetFlowGenome(id GenomeID) (*FlowGenome, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.getFlow(id)
}

// UpdateFlowGenome replaces the current flow genome (creates new version in registry).
func (e *Engine) UpdateFlowGenome(genome *FlowGenome) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.updateFlow(genome)
}

// ──────────────────────────────────────────────
// Public API — Transport Genome
// ──────────────────────────────────────────────

// CreateTransportGenome creates a new transport genome with the given ID.
func (e *Engine) CreateTransportGenome(id GenomeID, transportID TransportID) (*TransportGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Phase() != EnginePhaseRunning && e.Phase() != EnginePhaseInitializing {
		return nil, fmt.Errorf("genome: engine not running (phase=%s)", e.Phase())
	}

	genome := &TransportGenome{
		ID:             id,
		TransportID:    transportID,
		Version:        1,
		State:          GenomeDraft,
		Confidence:     e.cfg.DefaultConfidenceThresh,
		CongestionAlgo: "unknown",
		CreatedAt:      time.Now(),
		UpdatedAt:      time.Now(),
	}

	err := e.registry.storeTransport(genome)
	if err != nil {
		return nil, err
	}

	e.versionMgr.Register(id, e.cfg.MaxGenomeVersions)
	e.registry.addEvolution(id, EvolutionEntry{
		Version:     1,
		FromVersion: 0,
		Action:      "created",
		Reason:      "initial creation",
		Confidence:  e.cfg.DefaultConfidenceThresh,
		Timestamp:   time.Now(),
	})

	e.genomesCreated.Add(1)
	e.logger("genome: created transport genome %s (transport=%s, v1)", id, transportID)
	return genome.Clone(), nil
}

// GetTransportGenome retrieves a transport genome by ID.
func (e *Engine) GetTransportGenome(id GenomeID) (*TransportGenome, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.getTransport(id)
}

// UpdateTransportGenome replaces the current transport genome (creates new version in registry).
func (e *Engine) UpdateTransportGenome(genome *TransportGenome) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.updateTransport(genome)
}

// ──────────────────────────────────────────────
// Public API — Registry
// ──────────────────────────────────────────────

// ListFlowGenomes returns all flow genome records.
func (e *Engine) ListFlowGenomes() []*GenomeRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.listFlows()
}

// ListTransportGenomes returns all transport genome records.
func (e *Engine) ListTransportGenomes() []*GenomeRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.listTransports()
}

// ListGenomesByState returns genome records filtered by state.
func (e *Engine) ListGenomesByState(state GenomeState) []*GenomeRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.listByState(state)
}

// GetEvolutionHistory returns the evolution log for a genome.
func (e *Engine) GetEvolutionHistory(id GenomeID) []EvolutionEntry {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registry.getEvolutionHistory(id)
}

// ──────────────────────────────────────────────
// Public API — Evolution
// ──────────────────────────────────────────────

// LearnFlow updates a flow genome with new observations.
func (e *Engine) LearnFlow(id GenomeID, obs *FlowObservation) (*FlowGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	result, entry, err := e.evolution.LearnFlow(e.registry, id, obs)
	if err != nil {
		return nil, err
	}
	if entry != nil {
		e.registry.addEvolution(id, *entry)
		e.evolutionsRun.Add(1)
	}
	return result, nil
}

// LearnTransport updates a transport genome with new observations.
func (e *Engine) LearnTransport(id GenomeID, obs *TransportObservation) (*TransportGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	result, entry, err := e.evolution.LearnTransport(e.registry, id, obs)
	if err != nil {
		return nil, err
	}
	if entry != nil {
		e.registry.addEvolution(id, *entry)
		e.evolutionsRun.Add(1)
	}
	return result, nil
}

// Promote attempts to promote a genome to the next lifecycle state.
func (e *Engine) Promote(id GenomeID) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.registry.get(id)
	if record == nil {
		return fmt.Errorf("genome: not found: %s", id)
	}

	entry, err := e.evolution.Promote(record)
	if err != nil {
		return err
	}
	e.registry.addEvolution(id, entry)
	e.evolutionsRun.Add(1)
	return nil
}

// Deprecate marks a genome as deprecated.
func (e *Engine) Deprecate(id GenomeID, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.registry.get(id)
	if record == nil {
		return fmt.Errorf("genome: not found: %s", id)
	}

	entry, err := e.evolution.Deprecate(record, reason)
	if err != nil {
		return err
	}
	e.registry.addEvolution(id, entry)
	e.evolutionsRun.Add(1)
	return nil
}

// Retire removes a genome from active consideration.
func (e *Engine) Retire(id GenomeID, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.registry.get(id)
	if record == nil {
		return fmt.Errorf("genome: not found: %s", id)
	}

	entry, err := e.evolution.Retire(record, reason)
	if err != nil {
		return err
	}
	e.registry.addEvolution(id, entry)
	e.evolutionsRun.Add(1)
	return nil
}

// ──────────────────────────────────────────────
// Public API — Selection
// ──────────────────────────────────────────────

// SelectFlow picks the best flow genome for the given context.
// context provides runtime state (latency, jitter, etc.) for scoring.
func (e *Engine) SelectFlow(context *SelectionContext) (*SelectionResult, *FlowGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	activeFlows := e.registry.listActiveFlows()
	if len(activeFlows) == 0 {
		return nil, nil, fmt.Errorf("genome: no active flow genomes available")
	}

	result, genome := e.selector.SelectFlow(activeFlows, context)
	e.selectionsMade.Add(1)
	return result, genome, nil
}

// SelectTransport picks the best transport genome for the given context.
func (e *Engine) SelectTransport(context *SelectionContext) (*SelectionResult, *TransportGenome, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	activeTransports := e.registry.listActiveTransports()
	if len(activeTransports) == 0 {
		return nil, nil, fmt.Errorf("genome: no active transport genomes available")
	}

	result, genome := e.selector.SelectTransport(activeTransports, context)
	e.selectionsMade.Add(1)
	return result, genome, nil
}

// ──────────────────────────────────────────────
// Public API — Comparison
// ──────────────────────────────────────────────

// CompareFlow compares two flow genomes.
func (e *Engine) CompareFlow(a, b GenomeID) (*ComparisonResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.comparison.CompareFlow(e.registry, a, b)
}

// CompareTransport compares two transport genomes.
func (e *Engine) CompareTransport(a, b GenomeID) (*ComparisonResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.comparison.CompareTransport(e.registry, a, b)
}

// ──────────────────────────────────────────────
// Public API — Rollback
// ──────────────────────────────────────────────

// Rollback restores a genome to a previous version.
func (e *Engine) Rollback(id GenomeID, targetVersion GenomeVersion) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	record := e.registry.get(id)
	if record == nil {
		return fmt.Errorf("genome: not found: %s", id)
	}

	entry, err := e.rollbackMgr.Rollback(e.registry, record, targetVersion)
	if err != nil {
		return err
	}
	if entry != nil {
		e.registry.addEvolution(id, *entry)
		e.rollbacksPerformed.Add(1)
	}
	return nil
}

// ──────────────────────────────────────────────
// Public API — Version
// ──────────────────────────────────────────────

// CurrentVersion returns the current version info for a genome.
func (e *Engine) CurrentVersion(id GenomeID) (*VersionInfo, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.versionMgr.Get(id)
}

// ListVersions returns all versions for a genome.
func (e *Engine) ListVersions(id GenomeID) []GenomeVersion {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.versionMgr.List(id)
}

// ──────────────────────────────────────────────
// Public API — Compatibility
// ──────────────────────────────────────────────

// CheckCompatibility verifies genome compatibility for a given context.
func (e *Engine) CheckCompatibility(id GenomeID, context *CompatibilityContext) (*CompatibilityResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.compatibility.Check(e.registry, id, context)
}

// ──────────────────────────────────────────────
// Stats
// ──────────────────────────────────────────────

// Stats returns operational statistics.
func (e *Engine) Stats() (created, evolutions, selections, comparisons, rollbacks int64) {
	return e.genomesCreated.Load(),
		e.evolutionsRun.Load(),
		e.selectionsMade.Load(),
		e.comparisonsRun.Load(),
		e.rollbacksPerformed.Load()
}

// ──────────────────────────────────────────────
// Error sentinels
// ──────────────────────────────────────────────

var (
	ErrNotInitialized = &GenomeError{Code: "GENOME_NOT_INIT", Message: "Genome engine not initialized"}
	ErrNotFound       = &GenomeError{Code: "GENOME_NOT_FOUND", Message: "Genome not found"}
	ErrAlreadyExists  = &GenomeError{Code: "GENOME_ALREADY_EXISTS", Message: "Genome already exists"}
	ErrInvalidState   = &GenomeError{Code: "GENOME_INVALID_STATE", Message: "Invalid genome state transition"}
	ErrIncompatible   = &GenomeError{Code: "GENOME_INCOMPATIBLE", Message: "Genome incompatible"}
	ErrRollbackFailed = &GenomeError{Code: "GENOME_ROLLBACK_FAILED", Message: "Genome rollback failed"}
)

// GenomeError is a structured error from the Genome subsystem.
type GenomeError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *GenomeError) Error() string {
	return fmt.Sprintf("genome: %s — %s", e.Code, e.Message)
}

// ──────────────────────────────────────────────
// Observation types (inputs for evolution)
// ──────────────────────────────────────────────

// FlowObservation captures runtime metrics about a traffic flow.
type FlowObservation struct {
	FlowID          FlowID    `json:"flow_id"`
	LatencyMs       float64   `json:"latency_ms"`
	JitterMs        float64   `json:"jitter_ms"`
	PacketLossPct   float64   `json:"packet_loss_pct"`
	CongestionLevel float64   `json:"congestion_level"` // 0.0-1.0
	RecoveryTimeMs  float64   `json:"recovery_time_ms"`
	RecoverySuccess bool      `json:"recovery_success"`
	RetryCount      float64   `json:"retry_count"`
	RetryBackoffMs  float64   `json:"retry_backoff_ms"`
	Timestamp       time.Time `json:"timestamp"`
}

// TransportObservation captures runtime metrics about a transport protocol.
type TransportObservation struct {
	TransportID      TransportID `json:"transport_id"`
	HandshakeTimeMs  float64     `json:"handshake_time_ms"`
	HandshakeSuccess bool        `json:"handshake_success"`
	RecoveryTimeMs   float64     `json:"recovery_time_ms"`
	RecoverySuccess  bool        `json:"recovery_success"`
	CongestionLevel  float64     `json:"congestion_level"` // 0.0-1.0
	ThroughputBps    float64     `json:"throughput_bps"`
	LatencyMs        float64     `json:"latency_ms"`
	Success          bool        `json:"success"`
	DurationMs       float64     `json:"duration_ms"`
	Timestamp        time.Time   `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Selection context
// ──────────────────────────────────────────────

// SelectionContext provides runtime state for genome selection.
type SelectionContext struct {
	Intent          string  `json:"intent"` // from ICEE
	LatencyMs       float64 `json:"latency_ms"`
	JitterMs        float64 `json:"jitter_ms"`
	PacketLossPct   float64 `json:"packet_loss_pct"`
	BandwidthBps    float64 `json:"bandwidth_bps"`
	CongestionLevel float64 `json:"congestion_level"`
	ReliabilityReq  float64 `json:"reliability_req"` // 0.0-1.0
	EnergyBudget    float64 `json:"energy_budget"`   // 0.0-1.0
	PolicyPriority  int     `json:"policy_priority"` // 0-100
}

// ──────────────────────────────────────────────
// Compatibility context
// ──────────────────────────────────────────────

// CompatibilityContext provides inputs for compatibility checking.
type CompatibilityContext struct {
	TransportID    TransportID `json:"transport_id,omitempty"`
	FlowID         FlowID      `json:"flow_id,omitempty"`
	MinLatency     float64     `json:"min_latency_ms"`
	MaxLatency     float64     `json:"max_latency_ms"`
	MinReliability float64     `json:"min_reliability"`
}

// ──────────────────────────────────────────────
// GenomeRegistry — in-memory genome store
// ──────────────────────────────────────────────

// GenomeRegistry stores all genomes with versioning.
type GenomeRegistry struct {
	mu               sync.RWMutex
	flows            map[GenomeID][]*FlowGenome      // ID -> all versions (newest last)
	transports       map[GenomeID][]*TransportGenome // ID -> all versions (newest last)
	latest           map[GenomeID]GenomeVersion      // ID -> latest version number
	evolutions       map[GenomeID][]EvolutionEntry   // ID -> evolution history
	maxVersions      int
	confidenceThresh float64
}

// NewGenomeRegistry creates a new registry.
func NewGenomeRegistry(maxVersions int, confidenceThresh float64) *GenomeRegistry {
	if maxVersions <= 0 {
		maxVersions = 20
	}
	if confidenceThresh <= 0 {
		confidenceThresh = 0.3
	}
	return &GenomeRegistry{
		flows:            make(map[GenomeID][]*FlowGenome),
		transports:       make(map[GenomeID][]*TransportGenome),
		latest:           make(map[GenomeID]GenomeVersion),
		evolutions:       make(map[GenomeID][]EvolutionEntry),
		maxVersions:      maxVersions,
		confidenceThresh: confidenceThresh,
	}
}

func (r *GenomeRegistry) storeFlow(g *FlowGenome) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	versions := r.flows[g.ID]
	// Check for duplicate version
	for _, v := range versions {
		if v.Version == g.Version {
			return fmt.Errorf("genome: flow %s version %d already exists", g.ID, g.Version)
		}
	}

	versions = append(versions, g)
	if len(versions) > r.maxVersions {
		versions = versions[len(versions)-r.maxVersions:]
	}
	r.flows[g.ID] = versions
	if g.Version > r.latest[g.ID] {
		r.latest[g.ID] = g.Version
	}
	return nil
}

func (r *GenomeRegistry) storeTransport(g *TransportGenome) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	versions := r.transports[g.ID]
	for _, v := range versions {
		if v.Version == g.Version {
			return fmt.Errorf("genome: transport %s version %d already exists", g.ID, g.Version)
		}
	}

	versions = append(versions, g)
	if len(versions) > r.maxVersions {
		versions = versions[len(versions)-r.maxVersions:]
	}
	r.transports[g.ID] = versions
	if g.Version > r.latest[g.ID] {
		r.latest[g.ID] = g.Version
	}
	return nil
}

func (r *GenomeRegistry) getFlow(id GenomeID) (*FlowGenome, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions := r.flows[id]
	if len(versions) == 0 {
		return nil, false
	}
	return versions[len(versions)-1], true
}

func (r *GenomeRegistry) getTransport(id GenomeID) (*TransportGenome, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions := r.transports[id]
	if len(versions) == 0 {
		return nil, false
	}
	return versions[len(versions)-1], true
}

func (r *GenomeRegistry) updateFlow(updated *FlowGenome) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	old := updated.Clone()
	old.Version++

	versions := r.flows[updated.ID]
	if len(versions) == 0 {
		return fmt.Errorf("genome: flow %s not found", updated.ID)
	}

	// Push new version
	versions = append(versions, updated)
	if len(versions) > r.maxVersions {
		versions = versions[len(versions)-r.maxVersions:]
	}
	r.flows[updated.ID] = versions
	if updated.Version > r.latest[updated.ID] {
		r.latest[updated.ID] = updated.Version
	}
	return nil
}

func (r *GenomeRegistry) updateTransport(updated *TransportGenome) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	versions := r.transports[updated.ID]
	if len(versions) == 0 {
		return fmt.Errorf("genome: transport %s not found", updated.ID)
	}

	versions = append(versions, updated)
	if len(versions) > r.maxVersions {
		versions = versions[len(versions)-r.maxVersions:]
	}
	r.transports[updated.ID] = versions
	if updated.Version > r.latest[updated.ID] {
		r.latest[updated.ID] = updated.Version
	}
	return nil
}

func (r *GenomeRegistry) get(id GenomeID) *GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if versions, ok := r.flows[id]; ok && len(versions) > 0 {
		latest := versions[len(versions)-1]
		return &GenomeRecord{
			ID:           id,
			Kind:         KindFlow,
			Version:      latest.Version,
			State:        latest.State,
			Flow:         latest,
			EvolutionLog: r.evolutions[id],
		}
	}
	if versions, ok := r.transports[id]; ok && len(versions) > 0 {
		latest := versions[len(versions)-1]
		return &GenomeRecord{
			ID:           id,
			Kind:         KindTransport,
			Version:      latest.Version,
			State:        latest.State,
			Transport:    latest,
			EvolutionLog: r.evolutions[id],
		}
	}
	return nil
}

func (r *GenomeRegistry) listFlows() []*GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]*GenomeRecord, 0, len(r.flows))
	for id, versions := range r.flows {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			result = append(result, &GenomeRecord{
				ID:           id,
				Kind:         KindFlow,
				Version:      latest.Version,
				State:        latest.State,
				Flow:         latest,
				EvolutionLog: r.evolutions[id],
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

func (r *GenomeRegistry) listTransports() []*GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]*GenomeRecord, 0, len(r.transports))
	for id, versions := range r.transports {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			result = append(result, &GenomeRecord{
				ID:           id,
				Kind:         KindTransport,
				Version:      latest.Version,
				State:        latest.State,
				Transport:    latest,
				EvolutionLog: r.evolutions[id],
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

func (r *GenomeRegistry) listByState(state GenomeState) []*GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*GenomeRecord
	for id, versions := range r.flows {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			if latest.State == state {
				result = append(result, &GenomeRecord{
					ID:      id,
					Kind:    KindFlow,
					Version: latest.Version,
					State:   latest.State,
					Flow:    latest,
				})
			}
		}
	}
	for id, versions := range r.transports {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			if latest.State == state {
				result = append(result, &GenomeRecord{
					ID:        id,
					Kind:      KindTransport,
					Version:   latest.Version,
					State:     latest.State,
					Transport: latest,
				})
			}
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

func (r *GenomeRegistry) listActiveFlows() []*GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*GenomeRecord
	for id, versions := range r.flows {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			if latest.State == GenomeActive {
				result = append(result, &GenomeRecord{
					ID:      id,
					Kind:    KindFlow,
					Version: latest.Version,
					State:   latest.State,
					Flow:    latest,
				})
			}
		}
	}
	return result
}

func (r *GenomeRegistry) listActiveTransports() []*GenomeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*GenomeRecord
	for id, versions := range r.transports {
		if len(versions) > 0 {
			latest := versions[len(versions)-1]
			if latest.State == GenomeActive {
				result = append(result, &GenomeRecord{
					ID:        id,
					Kind:      KindTransport,
					Version:   latest.Version,
					State:     latest.State,
					Transport: latest,
				})
			}
		}
	}
	return result
}

func (r *GenomeRegistry) addEvolution(id GenomeID, entry EvolutionEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.evolutions[id] = append(r.evolutions[id], entry)
}

func (r *GenomeRegistry) getEvolutionHistory(id GenomeID) []EvolutionEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entries := r.evolutions[id]
	result := make([]EvolutionEntry, len(entries))
	copy(result, entries)
	return result
}

// GetFlowVersion retrieves a specific version of a flow genome.
func (r *GenomeRegistry) GetFlowVersion(id GenomeID, version GenomeVersion) (*FlowGenome, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions := r.flows[id]
	for _, g := range versions {
		if g.Version == version {
			return g.Clone(), true
		}
	}
	return nil, false
}

// GetTransportVersion retrieves a specific version of a transport genome.
func (r *GenomeRegistry) GetTransportVersion(id GenomeID, version GenomeVersion) (*TransportGenome, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	versions := r.transports[id]
	for _, g := range versions {
		if g.Version == version {
			return g.Clone(), true
		}
	}
	return nil, false
}

// ──────────────────────────────────────────────
// VersionManager — version tracking & ancestry
// ──────────────────────────────────────────────

// VersionManager tracks genome version numbers and ancestry.
type VersionManager struct {
	mu   sync.RWMutex
	info map[GenomeID]*VersionInfo
}

func NewVersionManager() *VersionManager {
	return &VersionManager{
		info: make(map[GenomeID]*VersionInfo),
	}
}

func (vm *VersionManager) Register(id GenomeID, maxVersions int) {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	if _, exists := vm.info[id]; !exists {
		vm.info[id] = &VersionInfo{
			ID:             id,
			CurrentVersion: 1,
			Versions:       []GenomeVersion{1},
			Ancestry:       make(map[GenomeVersion]GenomeVersion),
			CreatedAt:      time.Now(),
			UpdatedAt:      time.Now(),
		}
	}
}

func (vm *VersionManager) NextVersion(id GenomeID) GenomeVersion {
	vm.mu.Lock()
	defer vm.mu.Unlock()

	info, exists := vm.info[id]
	if !exists {
		vm.mu.Unlock()
		vm.Register(id, 20)
		vm.mu.Lock()
		info = vm.info[id]
	}

	// Only lock later
	info.CurrentVersion++
	info.Versions = append(info.Versions, info.CurrentVersion)
	info.UpdatedAt = time.Now()
	return info.CurrentVersion
}

func (vm *VersionManager) RecordAncestry(id GenomeID, child, parent GenomeVersion) {
	vm.mu.Lock()
	defer vm.mu.Unlock()

	info, exists := vm.info[id]
	if !exists {
		return
	}
	info.Ancestry[child] = parent
}

func (vm *VersionManager) Get(id GenomeID) (*VersionInfo, bool) {
	vm.mu.RLock()
	defer vm.mu.RUnlock()
	info, ok := vm.info[id]
	if !ok {
		return nil, false
	}
	// Return copy
	c := *info
	c.Versions = make([]GenomeVersion, len(info.Versions))
	copy(c.Versions, info.Versions)
	c.Ancestry = make(map[GenomeVersion]GenomeVersion, len(info.Ancestry))
	for k, v := range info.Ancestry {
		c.Ancestry[k] = v
	}
	return &c, true
}

func (vm *VersionManager) List(id GenomeID) []GenomeVersion {
	vm.mu.RLock()
	defer vm.mu.RUnlock()
	info, ok := vm.info[id]
	if !ok {
		return nil
	}
	result := make([]GenomeVersion, len(info.Versions))
	copy(result, info.Versions)
	return result
}

// ──────────────────────────────────────────────
// unused-import silencer
// ──────────────────────────────────────────────
