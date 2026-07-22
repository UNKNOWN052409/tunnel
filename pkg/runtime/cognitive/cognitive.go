// Package cognitive implements the Cognitive Connectivity Fabric (CCF) for FCTR.
//
// The CCF is the runtime nervous system — a master coordination layer that
// continuously observes, learns, coordinates, predicts, optimizes, and orchestrates
// every runtime engine. It is NOT another networking protocol, transport, or tunnel.
//
// Architecture pattern: MAPE-K (Monitor-Analyze-Plan-Execute over a Knowledge base)
// with CCF-specific extensions: Correlation, Normalization, Simulation, and Record.
//
// The CCF does NOT replace any existing subsystem. Every bus is a coordination
// wrapper around existing subsystem interfaces (knowledge, optimize, observability,
// resilience, etc.) that adds:
//   - Cross-subsystem routing
//   - Explainability metadata (Reason, Evidence, Confidence, Affected Components, Rollback Strategy)
//   - Safety validation before execution
//   - Mandatory audit trail
package cognitive

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Ensure no unused imports.
var _ context.Context

// ──────────────────────────────────────────────
// Core type definitions
// ──────────────────────────────────────────────

// CognitiveID uniquely identifies a CCF entity (decision, intent, memory entry, etc.).
type CognitiveID string

// CognitivePhase represents the lifecycle phase of the CCF runtime.
type CognitivePhase int32

const (
	CogPhaseCreated       CognitivePhase = iota // Allocated, not started
	CogPhaseInitializing                        // Bus wiring in progress
	CogPhaseRunning                             // CognitiveLoop active
	CogPhaseDraining                            // Loop stopping, draining in-flight cycles
	CogPhaseStopped                             // Clean shutdown complete
	CogPhaseFailed                              // Unrecoverable CCF error
)

func (p CognitivePhase) String() string {
	switch p {
	case CogPhaseCreated:
		return "CREATED"
	case CogPhaseInitializing:
		return "INITIALIZING"
	case CogPhaseRunning:
		return "RUNNING"
	case CogPhaseDraining:
		return "DRAINING"
	case CogPhaseStopped:
		return "STOPPED"
	case CogPhaseFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// CognitivePriority represents the priority of a CCF operation.
type CognitivePriority int8

const (
	CogPriorityEmergency  CognitivePriority = -3 // System-level emergency response
	CogPriorityCritical   CognitivePriority = -2 // Lifecycle, health escalation
	CogPriorityHigh       CognitivePriority = -1 // Failure response, security events
	CogPriorityNormal     CognitivePriority = 0  // Standard cognitive loop cycle
	CogPriorityLow        CognitivePriority = 1  // Background optimization
	CogPriorityBackground CognitivePriority = 2  // Maintenance, periodic GC
)

func (p CognitivePriority) String() string {
	switch p {
	case CogPriorityEmergency:
		return "EMERGENCY"
	case CogPriorityCritical:
		return "CRITICAL"
	case CogPriorityHigh:
		return "HIGH"
	case CogPriorityNormal:
		return "NORMAL"
	case CogPriorityLow:
		return "LOW"
	case CogPriorityBackground:
		return "BACKGROUND"
	default:
		return "UNKNOWN"
	}
}

// CognitiveStatus represents the status of a cognitive operation.
type CognitiveStatus int32

const (
	CogStatusPending    CognitiveStatus = iota // Created, not started
	CogStatusRunning                           // In progress
	CogStatusSucceeded                         // Completed successfully
	CogStatusFailed                            // Completed with error
	CogStatusCancelled                         // Cancelled before/during execution
	CogStatusRolledBack                        // Changes rolled back
	CogStatusDeferred                          // Deferred to later cycle
)

func (s CognitiveStatus) String() string {
	switch s {
	case CogStatusPending:
		return "PENDING"
	case CogStatusRunning:
		return "RUNNING"
	case CogStatusSucceeded:
		return "SUCCEEDED"
	case CogStatusFailed:
		return "FAILED"
	case CogStatusCancelled:
		return "CANCELLED"
	case CogStatusRolledBack:
		return "ROLLED_BACK"
	case CogStatusDeferred:
		return "DEFERRED"
	default:
		return "UNKNOWN"
	}
}

// SubsystemID identifies a managed subsystem within the CCF.
type SubsystemID string

const (
	SubRuntimeKernel     SubsystemID = "runtime.kernel"
	SubTransportLayer    SubsystemID = "transport.layer"
	SubTunnelLayer       SubsystemID = "tunnel.layer"
	SubRoutingEngine     SubsystemID = "routing.engine"
	SubPerformanceEngine SubsystemID = "performance.engine"
	SubKnowledgeEngine   SubsystemID = "knowledge.engine"
	SubLearningEngine    SubsystemID = "learning.engine"
	SubSecurityEngine    SubsystemID = "security.engine"
	SubSelfHealingEngine SubsystemID = "selfhealing.engine"
	SubExecutionEngine   SubsystemID = "execution.engine"
	SubDistributedEngine SubsystemID = "distributed.engine"
	SubPluginEngine      SubsystemID = "plugin.engine"
	SubObservability     SubsystemID = "observability"
	SubControlPlane      SubsystemID = "control.plane"
	SubDeployment        SubsystemID = "deployment"
	SubCrossPlatform     SubsystemID = "crossplatform.runtime"
	SubHotspotOverlay    SubsystemID = "hotspot.overlay"
	SubDigitalTwin       SubsystemID = "digital.twin"
	SubICEE              SubsystemID = "icee"
	SubFGTGE             SubsystemID = "fgtge"
)

// ──────────────────────────────────────────────
// Explainability — every decision exposes these
// ──────────────────────────────────────────────

// DecisionMeta carries the explainability metadata required for every decision.
type DecisionMeta struct {
	Reason            string         `json:"reason"`
	Evidence          string         `json:"evidence"`          // source file/line or reference
	Confidence        float64        `json:"confidence"`        // 0.0-1.0
	AffectedComponents []SubsystemID `json:"affected_components"`
	RollbackStrategy  string         `json:"rollback_strategy"`
	Timestamp         time.Time      `json:"timestamp"`
	Decider           string         `json:"decider"`           // which bus/engine made the decision
}

// NewDecisionMeta creates a DecisionMeta with required fields.
func NewDecisionMeta(reason, evidence string, confidence float64, affected []SubsystemID, rollback string) *DecisionMeta {
	if confidence < 0 {
		confidence = 0
	}
	if confidence > 1.0 {
		confidence = 1.0
	}
	if affected == nil {
		affected = []SubsystemID{}
	}
	return &DecisionMeta{
		Reason:             reason,
		Evidence:           evidence,
		Confidence:         confidence,
		AffectedComponents: affected,
		RollbackStrategy:   rollback,
		Timestamp:          time.Now(),
		Decider:            "ccf",
	}
}

// ──────────────────────────────────────────────
// Safety — every optimization supports these
// ──────────────────────────────────────────────

// OptimizationGuard is returned by optimization validation.
type OptimizationGuard struct {
	Validated     bool     `json:"validated"`
	PolicyChecked bool     `json:"policy_checked"`
	AuditTrailID  string   `json:"audit_trail_id"`
	Warnings      []string `json:"warnings,omitempty"`
}

// ──────────────────────────────────────────────
// Error sentinels
// ──────────────────────────────────────────────

var (
	ErrCognitiveNotInitialized = &CognitiveError{Code: "COG_NOT_INITIALIZED", Message: "cognitive fabric not initialized"}
	ErrCognitiveAlreadyStarted = &CognitiveError{Code: "COG_ALREADY_STARTED", Message: "cognitive fabric already started"}
	ErrCognitiveNotRunning     = &CognitiveError{Code: "COG_NOT_RUNNING", Message: "cognitive fabric not running"}
	ErrBusNotFound             = &CognitiveError{Code: "BUS_NOT_FOUND", Message: "bus not found in registry"}
	ErrBusAlreadyRegistered    = &CognitiveError{Code: "BUS_ALREADY_REGISTERED", Message: "bus already registered"}
	ErrPipelineStageNotFound   = &CognitiveError{Code: "PIPELINE_STAGE_NOT_FOUND", Message: "pipeline stage not found"}
	ErrMemoryFull              = &CognitiveError{Code: "MEMORY_FULL", Message: "cognitive memory capacity exceeded"}
	ErrUnsupportedIntent       = &CognitiveError{Code: "UNSUPPORTED_INTENT", Message: "intent type not supported by any subsystem"}
	ErrCoordinationTimeout     = &CognitiveError{Code: "COORDINATION_TIMEOUT", Message: "cross-subsystem coordination timed out"}
	ErrExplainabilityRequired  = &CognitiveError{Code: "EXPLAINABILITY_REQUIRED", Message: "decision missing required explainability metadata"}
)

// CognitiveError is a structured error from the CCF subsystem.
type CognitiveError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Meta    *DecisionMeta `json:"meta,omitempty"`
}

func (e *CognitiveError) Error() string {
	if e.Meta != nil {
		return fmt.Sprintf("cognitive: %s — %s (reason: %s)", e.Code, e.Message, e.Meta.Reason)
	}
	return fmt.Sprintf("cognitive: %s — %s", e.Code, e.Message)
}

// ──────────────────────────────────────────────
// CognitiveRuntime — the central CCF orchestrator
// ──────────────────────────────────────────────

// CognitiveRuntime is the master coordination layer for the Fabric runtime.
// It manages bus wiring, runs the CognitiveLoop, and coordinates all subsystems.
type CognitiveRuntime struct {
	mu      sync.Mutex
	phase   atomic.Int32
	running bool

	// Buses (set during Init, used during Run)
	buses *BusRegistry

	// Loop control
	loop    *CognitiveLoop
	memory  *CognitiveMemory
	pipeline *CognitivePipeline

	// Configuration
	cfg Config

	// Subsystem connector
	connector *SubsystemConnector

	// Event channel for cross-subsystem coordination
	coordinationCh chan *CoordinationRequest

	// Lifecycle
	stopCh chan struct{}
	doneCh chan struct{}

	// Metrics / observability hooks
	cyclesCompleted  atomic.Int64
	cyclesFailed     atomic.Int64
	lastCycleStart   atomic.Int64 // UnixNano
	lastCycleEnd     atomic.Int64

	logger func(format string, args ...interface{})
}

// Config configures the CCF.
type Config struct {
	LoopInterval       time.Duration // interval between cognitive loop iterations
	MemoryCapacity     int           // max entries in cognitive memory
	PipelineTimeout    time.Duration // max time for a single pipeline execution
	EnableSimulation   bool          // enable the optional simulation stage
	RetentionDuration  time.Duration // how long to retain memory entries
	LogLevel           string        // "debug", "info", "warn", "error"
}

// DefaultConfig returns sensible defaults for the CCF.
func DefaultConfig() Config {
	return Config{
		LoopInterval:      1 * time.Second,
		MemoryCapacity:    10000,
		PipelineTimeout:   5 * time.Second,
		EnableSimulation:  false,
		RetentionDuration: 24 * time.Hour,
		LogLevel:          "info",
	}
}

// NewCognitiveRuntime creates a new CCF orchestrator.
func NewCognitiveRuntime(cfg Config) *CognitiveRuntime {
	if cfg.LoopInterval <= 0 {
		cfg.LoopInterval = 1 * time.Second
	}
	if cfg.MemoryCapacity <= 0 {
		cfg.MemoryCapacity = 10000
	}
	if cfg.PipelineTimeout <= 0 {
		cfg.PipelineTimeout = 5 * time.Second
	}
	if cfg.RetentionDuration <= 0 {
		cfg.RetentionDuration = 24 * time.Hour
	}

	return &CognitiveRuntime{
		phase:          atomic.Int32{},
		cfg:            cfg,
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
		coordinationCh: make(chan *CoordinationRequest, 100),
		logger:         func(format string, args ...interface{}) {},
	}
}

// SetLogger sets the CCF logger.
func (cr *CognitiveRuntime) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		cr.logger = logger
	}
}

// Phase returns the current CCF lifecycle phase.
func (cr *CognitiveRuntime) Phase() CognitivePhase {
	return CognitivePhase(cr.phase.Load())
}

// Init initializes the CCF: creates buses, memory, pipeline, and the connector.
func (cr *CognitiveRuntime) Init(ctx context.Context) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if !cr.phase.CompareAndSwap(int32(CogPhaseCreated), int32(CogPhaseInitializing)) {
		return ErrCognitiveAlreadyStarted
	}

	cr.logger("ccf: initializing cognitive connectivity fabric")

	// Create bus registry
	cr.buses = NewBusRegistry()

	// Create cognitive memory
	cr.memory = NewCognitiveMemory(cr.cfg.MemoryCapacity, cr.cfg.RetentionDuration)

	// Create pipeline
	cr.pipeline = NewCognitivePipeline(cr.cfg.PipelineTimeout, cr.cfg.EnableSimulation)

	// Create loop
	cr.loop = NewCognitiveLoop(cr.cfg.LoopInterval, cr.logger)

	// Create subsystem connector (wiring)
	cr.connector = NewSubsystemConnector()

	cr.logger("ccf: initialized with %d buses, capacity=%d, interval=%v",
		cr.buses.Count(), cr.cfg.MemoryCapacity, cr.cfg.LoopInterval)

	return nil
}

// RegisterBus adds a bus to the CCF. Buses must be registered before Start().
func (cr *CognitiveRuntime) RegisterBus(name string, bus Bus) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if cr.Phase() != CogPhaseInitializing {
		return fmt.Errorf("ccf: buses can only be registered during initialization phase")
	}
	return cr.buses.Register(name, bus)
}

// Bus returns a registered bus by name.
func (cr *CognitiveRuntime) Bus(name string) (Bus, error) {
	return cr.buses.Get(name)
}

// Memory returns the cognitive memory store.
func (cr *CognitiveRuntime) Memory() *CognitiveMemory {
	return cr.memory
}

// Pipeline returns the cognitive processing pipeline.
func (cr *CognitiveRuntime) Pipeline() *CognitivePipeline {
	return cr.pipeline
}

// Connector returns the subsystem connector.
func (cr *CognitiveRuntime) Connector() *SubsystemConnector {
	return cr.connector
}

// Start begins the CognitiveLoop. Blocks until the loop stops.
func (cr *CognitiveRuntime) Start(ctx context.Context) error {
	cr.mu.Lock()
	if cr.Phase() != CogPhaseInitializing {
		cr.mu.Unlock()
		return ErrCognitiveNotInitialized
	}
	cr.running = true
	cr.phase.Store(int32(CogPhaseRunning))
	cr.mu.Unlock()

	cr.logger("ccf: cognitive loop started (interval=%v)", cr.cfg.LoopInterval)

	// Run the cognitive loop
	err := cr.loop.Run(ctx, cr)

	cr.mu.Lock()
	cr.phase.Store(int32(CogPhaseStopped))
	cr.running = false
	close(cr.doneCh)
	cr.mu.Unlock()

	return err
}

// Stop gracefully stops the CCF.
func (cr *CognitiveRuntime) Stop(ctx context.Context) error {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if cr.Phase() != CogPhaseRunning {
		return nil
	}

	cr.logger("ccf: stopping cognitive fabric")
	cr.phase.Store(int32(CogPhaseDraining))
	close(cr.stopCh)

	// Wait for loop to finish or timeout
	select {
	case <-cr.doneCh:
		cr.logger("ccf: stopped cleanly")
	case <-ctx.Done():
		cr.logger("ccf: stop timed out")
	}

	cr.phase.Store(int32(CogPhaseStopped))
	return nil
}

// SendCoordinationRequest sends a cross-subsystem coordination request.
func (cr *CognitiveRuntime) SendCoordinationRequest(req *CoordinationRequest) error {
	select {
	case cr.coordinationCh <- req:
		return nil
	default:
		return ErrCoordinationTimeout
	}
}

// Stats returns operational statistics.
func (cr *CognitiveRuntime) Stats() (cyclesOK, cyclesFail int64) {
	return cr.cyclesCompleted.Load(), cr.cyclesFailed.Load()
}

// LastCycleDuration returns the duration of the last cognitive loop cycle.
func (cr *CognitiveRuntime) LastCycleDuration() time.Duration {
	start := cr.lastCycleStart.Load()
	end := cr.lastCycleEnd.Load()
	if start == 0 || end == 0 {
		return 0
	}
	return time.Duration(end - start)
}

// Ensure unused import silencer.
var _ = core.PhaseRunning
