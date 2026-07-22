// Package resilience implements the Self-Healing, Fault Recovery & Resilience Engine (SHFRE)
// for the Fabric Cognitive Transport Runtime. It provides deterministic failure detection,
// classification, circuit breaking, isolation, recovery planning/execution/validation,
// and historical tracking — all with zero external dependencies.
//
// Architecture pattern: supervision tree inspired by Erlang OTP, adapted for Go's
// concurrency model. Each subsystem is independently composable and testable.
package resilience

import (
	"context"
	"errors"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// ──────────────────────────────────────────────
// Enums
// ──────────────────────────────────────────────

// FailureSeverity classifies the impact of a detected failure.
type FailureSeverity int32

const (
	SeverityLow      FailureSeverity = iota // Non-critical, no user impact
	SeverityMedium                          // Partial degradation
	SeverityHigh                            // Major functionality affected
	SeverityCritical                        // System-level outage
)

func (s FailureSeverity) String() string {
	switch s {
	case SeverityLow:
		return "LOW"
	case SeverityMedium:
		return "MEDIUM"
	case SeverityHigh:
		return "HIGH"
	case SeverityCritical:
		return "CRITICAL"
	default:
		return "UNKNOWN"
	}
}

// FailureCategory classifies the nature of a failure for recovery planning.
type FailureCategory int32

const (
	CategoryTransient      FailureCategory = iota // Temporary, self-correcting
	CategoryPermanent                              // Will not recover without action
	CategoryRecoverable                            // Can be recovered automatically
	CategoryNonRecoverable                         // Requires manual intervention
	CategoryConfigError                            // Configuration mistake
	CategoryBug                                    // Software defect
	CategoryExternal                               // External dependency failure
	CategoryInternal                               // Internal component failure
	CategorySecurity                               // Security policy violation
	CategoryResource                               // Memory, FD, CPU exhaustion
	CategoryNetwork                                // Network connectivity failure
	CategoryPolicy                                 // Policy evaluation rejection
)

func (c FailureCategory) String() string {
	switch c {
	case CategoryTransient:
		return "TRANSIENT"
	case CategoryPermanent:
		return "PERMANENT"
	case CategoryRecoverable:
		return "RECOVERABLE"
	case CategoryNonRecoverable:
		return "NON_RECOVERABLE"
	case CategoryConfigError:
		return "CONFIG_ERROR"
	case CategoryBug:
		return "BUG"
	case CategoryExternal:
		return "EXTERNAL"
	case CategoryInternal:
		return "INTERNAL"
	case CategorySecurity:
		return "SECURITY"
	case CategoryResource:
		return "RESOURCE"
	case CategoryNetwork:
		return "NETWORK"
	case CategoryPolicy:
		return "POLICY"
	default:
		return "UNKNOWN"
	}
}

// FailureState tracks the lifecycle stage of a failure.
type FailureState int32

const (
	StateDetected     FailureState = iota // Failure observed but not yet classified
	StateClassified                       // Category assigned
	StateContained                        // Isolation measures applied
	StateRecovering                       // Recovery in progress
	StateRecovered                        // Recovery confirmed successful
	StateEscalated                        // Escalated to higher authority
	StateUnrecoverable                    // Cannot be recovered, requires manual intervention
)

func (s FailureState) String() string {
	switch s {
	case StateDetected:
		return "DETECTED"
	case StateClassified:
		return "CLASSIFIED"
	case StateContained:
		return "CONTAINED"
	case StateRecovering:
		return "RECOVERING"
	case StateRecovered:
		return "RECOVERED"
	case StateEscalated:
		return "ESCALATED"
	case StateUnrecoverable:
		return "UNRECOVERABLE"
	default:
		return "UNKNOWN"
	}
}

// CircuitState represents the state of a circuit breaker.
type CircuitState int32

const (
	CircuitClosed   CircuitState = iota // Normal operation, requests pass through
	CircuitOpen                         // Failure threshold exceeded, requests rejected
	CircuitHalfOpen                     // Probing: limited requests allowed to test recovery
)

func (c CircuitState) String() string {
	switch c {
	case CircuitClosed:
		return "CLOSED"
	case CircuitOpen:
		return "OPEN"
	case CircuitHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// IsolationLevel controls the degree of isolation applied to a component.
type IsolationLevel int32

const (
	IsolationNone       IsolationLevel = iota // No isolation
	IsolationSoft                              // Reduce priority, rate-limit
	IsolationHard                              // Block new requests, complete in-flight
	IsolationTerminate                         // Force-stop, release all resources
)

func (l IsolationLevel) String() string {
	switch l {
	case IsolationNone:
		return "NONE"
	case IsolationSoft:
		return "SOFT"
	case IsolationHard:
		return "HARD"
	case IsolationTerminate:
		return "TERMINATE"
	default:
		return "UNKNOWN"
	}
}

// RecoveryAction enumerates possible recovery steps.
type RecoveryAction int32

const (
	ActionRetry             RecoveryAction = iota // Retry the failed operation
	ActionReconnect                                // Re-establish a connection
	ActionRestart                                  // Restart the component
	ActionReloadPlugin                             // Reload a plugin
	ActionReloadConfig                             // Reload configuration
	ActionReplaceRoute                             // Replace the active route
	ActionReplaceRelay                             // Replace the active relay
	ActionReplaceTransport                         // Replace the active transport
	ActionFallback                                 // Use fallback component
	ActionIsolate                                  // Isolate the failing component
	ActionEscalate                                 // Escalate to higher-level handler
	ActionGracefulShutdown                         // Gracefully shut down
	ActionSafeTermination                          // Force-terminate safely
	ActionNoop                                     // No action needed
)

func (a RecoveryAction) String() string {
	switch a {
	case ActionRetry:
		return "RETRY"
	case ActionReconnect:
		return "RECONNECT"
	case ActionRestart:
		return "RESTART"
	case ActionReloadPlugin:
		return "RELOAD_PLUGIN"
	case ActionReloadConfig:
		return "RELOAD_CONFIG"
	case ActionReplaceRoute:
		return "REPLACE_ROUTE"
	case ActionReplaceRelay:
		return "REPLACE_RELAY"
	case ActionReplaceTransport:
		return "REPLACE_TRANSPORT"
	case ActionFallback:
		return "FALLBACK"
	case ActionIsolate:
		return "ISOLATE"
	case ActionEscalate:
		return "ESCALATE"
	case ActionGracefulShutdown:
		return "GRACEFUL_SHUTDOWN"
	case ActionSafeTermination:
		return "SAFE_TERMINATION"
	case ActionNoop:
		return "NOOP"
	default:
		return "UNKNOWN"
	}
}

// RecoveryStatus tracks the lifecycle of a recovery plan execution.
type RecoveryStatus int32

const (
	RecoveryPending     RecoveryStatus = iota // Plan created, not yet started
	RecoveryInProgress                        // Execution ongoing
	RecoverySucceeded                         // All steps completed successfully
	RecoveryFailed                            // All steps exhausted without success
	RecoveryRolledBack                        // Changes rolled back
	RecoveryEscalated                         // Escalated to higher authority
)

func (s RecoveryStatus) String() string {
	switch s {
	case RecoveryPending:
		return "PENDING"
	case RecoveryInProgress:
		return "IN_PROGRESS"
	case RecoverySucceeded:
		return "SUCCEEDED"
	case RecoveryFailed:
		return "FAILED"
	case RecoveryRolledBack:
		return "ROLLED_BACK"
	case RecoveryEscalated:
		return "ESCALATED"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Error sentinels
// ──────────────────────────────────────────────

var (
	ErrCircuitOpen          = errors.New("resilience: circuit breaker is open")
	ErrIsolationActive      = errors.New("resilience: component is isolated")
	ErrRecoveryInProgress   = errors.New("resilience: recovery already in progress")
	ErrRecoveryFailed       = errors.New("resilience: recovery failed")
	ErrInvalidRecoveryPlan  = errors.New("resilience: invalid recovery plan")
	ErrEscalationRequired   = errors.New("resilience: escalation required")
	ErrComponentNotMonitored = errors.New("resilience: component is not monitored")
	ErrIsolationNotActive   = errors.New("resilience: isolation not active for target")
	ErrCircuitNotFound      = errors.New("resilience: circuit breaker not found for endpoint")
)

// ──────────────────────────────────────────────
// Core types
// ──────────────────────────────────────────────

// FailureReport captures all details of a detected failure.
type FailureReport struct {
	ID             string                 `json:"id"`
	Timestamp      time.Time              `json:"timestamp"`
	Component      string                 `json:"component"`
	Severity       FailureSeverity        `json:"severity"`
	Category       FailureCategory        `json:"category"`
	State          FailureState           `json:"state"`
	Symptoms       []string               `json:"symptoms"`
	RootCause      string                 `json:"root_cause"`
	ContextSnapshot map[string]string     `json:"context_snapshot"`
	RepeatCount    int                    `json:"repeat_count"`
}

// RecoveryPlan defines a sequence of steps to recover from a failure.
type RecoveryPlan struct {
	ID               string          `json:"id"`
	FailureID        string          `json:"failure_id"`
	Steps            []RecoveryStep  `json:"steps"`
	Created          time.Time       `json:"created"`
	EstimatedDuration time.Duration  `json:"estimated_duration"`
}

// RecoveryStep is a single action within a recovery plan.
type RecoveryStep struct {
	Action   RecoveryAction `json:"action"`
	Target   string         `json:"target"`
	Timeout  time.Duration  `json:"timeout"`
	Priority int            `json:"priority"`
}

// RecoveryResult captures the outcome of executing a recovery plan.
type RecoveryResult struct {
	PlanID      string         `json:"plan_id"`
	Status      RecoveryStatus `json:"status"`
	StartedAt   time.Time      `json:"started_at"`
	CompletedAt time.Time      `json:"completed_at"`
	Duration    time.Duration  `json:"duration"`
	Error       string         `json:"error"`
	StepResults []StepResult   `json:"step_results"`
}

// StepResult captures the outcome of a single recovery step.
type StepResult struct {
	Action   RecoveryAction `json:"action"`
	Target   string         `json:"target"`
	Success  bool           `json:"success"`
	Duration time.Duration  `json:"duration"`
	Error    string         `json:"error"`
}

// CircuitStateChange records a transition in circuit breaker state.
type CircuitStateChange struct {
	Endpoint  string       `json:"endpoint"`
	From      CircuitState `json:"from"`
	To        CircuitState `json:"to"`
	Reason    string       `json:"reason"`
	Timestamp time.Time    `json:"timestamp"`
}

// IsolationState tracks the isolation status of a target.
type IsolationState struct {
	Target string         `json:"target"`
	Level  IsolationLevel `json:"level"`
	Reason string         `json:"reason"`
	Since  time.Time      `json:"since"`
}

// HealthProbeResult captures the outcome of a single health probe.
type HealthProbeResult struct {
	Component string           `json:"component"`
	Status    core.HealthStatus `json:"status"`
	Latency   time.Duration    `json:"latency"`
	Error     string           `json:"error"`
	Details   map[string]string `json:"details"`
}

// FailureRecord is a persisted failure history entry.
type FailureRecord struct {
	ID               string            `json:"id"`
	Timestamp        time.Time         `json:"timestamp"`
	Component        string            `json:"component"`
	Severity         FailureSeverity   `json:"severity"`
	Category         FailureCategory   `json:"category"`
	Symptoms         []string          `json:"symptoms"`
	RootCause        string            `json:"root_cause"`
	ContextSnapshot  map[string]string `json:"context_snapshot"`
	RepeatCount      int               `json:"repeat_count"`
}

// RecoveryRecord is a persisted recovery history entry.
type RecoveryRecord struct {
	ID                string         `json:"id"`
	FailureID         string         `json:"failure_id"`
	PlanID            string         `json:"plan_id"`
	Actions           []string       `json:"actions"`
	Status            RecoveryStatus `json:"status"`
	StartedAt         time.Time      `json:"started_at"`
	CompletedAt       time.Time      `json:"completed_at"`
	Duration          time.Duration  `json:"duration"`
	Error             string         `json:"error"`
	VerificationResult string        `json:"verification_result"`
}

// FailureStats provides aggregated failure statistics.
type FailureStats struct {
	TotalFailures   int                        `json:"total_failures"`
	BySeverity      map[FailureSeverity]int    `json:"by_severity"`
	ByCategory      map[FailureCategory]int    `json:"by_category"`
	ByComponent     map[string]int             `json:"by_component"`
	RepeatCount     map[string]int             `json:"repeat_count"` // component → count
}

// RecoveryStats provides aggregated recovery statistics.
type RecoveryStats struct {
	TotalRecoveries   int            `json:"total_recoveries"`
	SuccessCount      int            `json:"success_count"`
	FailedCount       int            `json:"failed_count"`
	EscalationCount   int            `json:"escalation_count"`
	SuccessRate       float64        `json:"success_rate"`
	AvgDuration       time.Duration  `json:"avg_duration"`
	ByAction          map[string]int `json:"by_action"`
}

// HealthScore represents the computed health of a component on a 0.0-1.0 scale.
type HealthScore struct {
	Component string  `json:"component"`
	Score     float64 `json:"score"`
	Status    core.HealthStatus `json:"status"`
	Timestamp time.Time `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Interfaces
// ──────────────────────────────────────────────

// FailureDetector detects failures in monitored components.
type FailureDetector interface {
	// Register adds a component for failure monitoring.
	Register(component string, config interface{}) error
	// Unregister removes a component from monitoring.
	Unregister(component string)
	// ReportFailure submits an observed failure report.
	ReportFailure(report *FailureReport)
	// Subscribe returns a channel that receives failure reports.
	Subscribe() <-chan *FailureReport
	// Start begins periodic detection checks.
	Start(ctx context.Context) error
	// Stop terminates detection.
	Stop() error
}

// FailureClassifier classifies failures by category and recoverability.
type FailureClassifier interface {
	// Classify determines the category of a failure based on symptoms.
	Classify(symptoms []string, context map[string]string) (FailureCategory, float64, string)
	// IsRecoverable determines whether a failure of the given category can be recovered.
	IsRecoverable(category FailureCategory, repeatCount int) bool
	// ResetRepeatCount clears the repeat counter for a component.
	ResetRepeatCount(component string)
}

// CircuitBreaker provides per-endpoint circuit breaking.
type CircuitBreaker interface {
	// Execute wraps a function with circuit breaker protection.
	Execute(endpoint string, fn func() error) error
	// State returns the current circuit state for an endpoint.
	State(endpoint string) (CircuitState, bool)
	// States returns all circuit states.
	States() map[string]CircuitState
	// OnStateChange registers a callback for state transitions.
	OnStateChange(fn func(CircuitStateChange))
}

// IsolationManager manages component isolation.
type IsolationManager interface {
	// Isolate applies an isolation level to a target.
	Isolate(target string, level IsolationLevel, reason string) error
	// Release removes isolation from a target.
	Release(target string) error
	// GetState returns the isolation state of a target.
	GetState(target string) (IsolationState, error)
	// List returns all isolated targets.
	List() []IsolationState
	// Start begins periodic rule evaluation.
	Start(ctx context.Context) error
	// Stop terminates rule evaluation.
	Stop() error
}

// RecoveryPlanner creates recovery plans for failures.
type RecoveryPlanner interface {
	// Plan creates a recovery plan for a given failure report.
	Plan(report *FailureReport) (*RecoveryPlan, error)
}

// RecoveryExecutor executes recovery plans.
type RecoveryExecutor interface {
	// Execute runs a recovery plan, returning the result.
	Execute(ctx context.Context, plan *RecoveryPlan) *RecoveryResult
}

// RecoveryValidator verifies that recovery was successful.
type RecoveryValidator interface {
	// Validate checks whether recovery succeeded for the given plan.
	Validate(ctx context.Context, plan *RecoveryPlan, result *RecoveryResult) error
	// SetEscalationHandler registers a callback for validation failures.
	SetEscalationHandler(fn func(report *FailureReport))
}

// HistoryStore persists failure and recovery records.
type HistoryStore interface {
	// RecordFailure stores a failure record and returns its ID.
	RecordFailure(record *FailureRecord) string
	// RecordRecovery stores a recovery record and returns its ID.
	RecordRecovery(record *RecoveryRecord) string
	// QueryFailures returns failure records matching the filter.
	QueryFailures(filter HistoryFilter) []*FailureRecord
	// QueryRecoveries returns recovery records matching the filter.
	QueryRecoveries(filter HistoryFilter) []*RecoveryRecord
	// GetFailureStats returns aggregated failure statistics.
	GetFailureStats() *FailureStats
	// GetRecoveryStats returns aggregated recovery statistics.
	GetRecoveryStats() *RecoveryStats
	// Start begins periodic GC.
	Start(ctx context.Context) error
	// Stop terminates periodic GC.
	Stop() error
}

// HealthMonitor performs health probes on registered components.
type HealthMonitor interface {
	// RegisterProbe adds a probe for a component.
	RegisterProbe(component string, probe Probe) error
	// UnregisterProbe removes a probe from a component.
	UnregisterProbe(component string)
	// Health returns the aggregate health status.
	Health() core.HealthStatus
	// HealthScores returns health scores for all monitored components.
	HealthScores() map[string]HealthScore
	// Start begins periodic probing.
	Start(ctx context.Context) error
	// Stop terminates periodic probing.
	Stop() error
}

// Probe defines a single health check.
type Probe interface {
	// Name returns the probe name.
	Name() string
	// Probe executes the check and returns the result.
	Probe(ctx context.Context) *HealthProbeResult
}

// ProbeType classifies the depth of a health probe.
type ProbeType int32

const (
	ProbeLiveness  ProbeType = iota // Is the process alive? <10ms
	ProbeReadiness                  // Can it handle requests? <50ms
	ProbeDeep                      // Full capability verification? <500ms
)

// HistoryFilter filters history records by various dimensions.
type HistoryFilter struct {
	Component      string
	Severity       FailureSeverity
	HasSeverity    bool // true if Severity is explicitly set (0 is a valid value)
	Category       FailureCategory
	HasCategory    bool // true if Category is explicitly set
	TimeRangeFrom  time.Time
	TimeRangeTo    time.Time
	Limit          int
	Offset         int
}

// Config configures the resilience subsystem.
type Config struct {
	Enabled              bool          `json:"enabled"`
	DetectInterval       time.Duration `json:"detect_interval"`
	ClassifyMaxRepeats   int           `json:"classify_max_repeats"`
	CircuitThreshold     int           `json:"circuit_threshold"`
	CircuitTimeout       time.Duration `json:"circuit_timeout"`
	IsolateMaxLevel      IsolationLevel `json:"isolate_max_level"`
	HistoryRetention     time.Duration `json:"history_retention"`
	RecoveryMaxConcurrent int          `json:"recovery_max_concurrent"`
	ProbeInterval        time.Duration `json:"probe_interval"`
}

// DefaultConfig returns sensible defaults for the resilience subsystem.
func DefaultConfig() Config {
	return Config{
		Enabled:               true,
		DetectInterval:        5 * time.Second,
		ClassifyMaxRepeats:    3,
		CircuitThreshold:      5,
		CircuitTimeout:        30 * time.Second,
		IsolateMaxLevel:       IsolationHard,
		HistoryRetention:      7 * 24 * time.Hour,
		RecoveryMaxConcurrent: 4,
		ProbeInterval:         10 * time.Second,
	}
}

// ResilienceManager is the top-level facade for the SHFRE system.
type ResilienceManager interface {
	// ReportFailure submits a failure for automatic detection/classification/recovery.
	ReportFailure(report *FailureReport) (*RecoveryResult, error)
	// Health returns the aggregate system health.
	Health() core.HealthStatus
	// GetStats returns failure and recovery statistics.
	GetStats() (*FailureStats, *RecoveryStats)
	// GetHistory returns failure and recovery history.
	GetHistory(filter HistoryFilter) ([]*FailureRecord, []*RecoveryRecord)
	// CircuitBreaker returns the circuit breaker manager.
	CircuitBreaker() CircuitBreaker
	// Isolation returns the isolation manager.
	Isolation() IsolationManager
	// Detector returns the failure detector.
	Detector() FailureDetector
	// ModeManager returns the system mode manager.
	ModeManager() *ModeManager
	// Quarantine returns the quarantine manager.
	Quarantine() *QuarantineManager
	// PolicyAdapter returns the resilience policy adapter.
	PolicyAdapter() *ResiliencePolicyAdapter
	// Security returns the security manager.
	Security() *SecurityManager
	// Mode returns the current system mode.
	Mode() SystemMode
	// Start begins the resilience manager lifecycle.
	Start(ctx context.Context) error
	// Stop terminates the resilience manager.
	Stop() error
	// Config returns the current configuration.
	Config() Config
	// SetActionInjector wires runtime component references into recovery actions.
	// Must be called before Start().
	SetActionInjector(inj *RecoveryActionInjector)
	// SetKnowledge wires the knowledge engine into resilience for policy-driven
	// fault detection, classification, and recovery decisions.
	// Must be called before Start().
	SetKnowledge(knowledge *knowledge.KnowledgeEngine)
}

// Compile-time checks for interface implementations.
var _ FailureDetector = (*noopDetector)(nil)
var _ FailureClassifier = (*noopClassifier)(nil)
var _ CircuitBreaker = (*noopCircuitBreaker)(nil)
var _ IsolationManager = (*noopIsolation)(nil)
var _ RecoveryPlanner = (*noopPlanner)(nil)
var _ RecoveryExecutor = (*noopExecutor)(nil)
var _ RecoveryValidator = (*noopValidator)(nil)
var _ HistoryStore = (*noopHistoryStore)(nil)
var _ HealthMonitor = (*noopHealthMonitor)(nil)

// noopDetector is a no-op implementation of FailureDetector.
type noopDetector struct{}

func (n *noopDetector) Register(component string, config interface{}) error { return nil }
func (n *noopDetector) Unregister(component string)                        {}
func (n *noopDetector) ReportFailure(report *FailureReport)                {}
func (n *noopDetector) Subscribe() <-chan *FailureReport                   { return nil }
func (n *noopDetector) Start(ctx context.Context) error                     { return nil }
func (n *noopDetector) Stop() error                                         { return nil }

// noopClassifier is a no-op implementation of FailureClassifier.
type noopClassifier struct{}

func (n *noopClassifier) Classify(symptoms []string, ctx map[string]string) (FailureCategory, float64, string) {
	return CategoryTransient, 0.5, "noop classifier"
}
func (n *noopClassifier) IsRecoverable(category FailureCategory, repeatCount int) bool { return true }
func (n *noopClassifier) ResetRepeatCount(component string)                           {}

// noopCircuitBreaker is a no-op implementation of CircuitBreaker.
type noopCircuitBreaker struct{}

func (n *noopCircuitBreaker) Execute(endpoint string, fn func() error) error { return fn() }
func (n *noopCircuitBreaker) State(endpoint string) (CircuitState, bool)     { return CircuitClosed, true }
func (n *noopCircuitBreaker) States() map[string]CircuitState                 { return nil }
func (n *noopCircuitBreaker) OnStateChange(fn func(CircuitStateChange))      {}

// noopIsolation is a no-op implementation of IsolationManager.
type noopIsolation struct{}

func (n *noopIsolation) Isolate(target string, level IsolationLevel, reason string) error { return nil }
func (n *noopIsolation) Release(target string) error                                       { return nil }
func (n *noopIsolation) GetState(target string) (IsolationState, error) {
	return IsolationState{Target: target, Level: IsolationNone}, nil
}
func (n *noopIsolation) List() []IsolationState               { return nil }
func (n *noopIsolation) Start(ctx context.Context) error       { return nil }
func (n *noopIsolation) Stop() error                           { return nil }

// noopPlanner is a no-op implementation of RecoveryPlanner.
type noopPlanner struct{}

func (n *noopPlanner) Plan(report *FailureReport) (*RecoveryPlan, error) {
	return &RecoveryPlan{
		ID:        "noop",
		FailureID: report.ID,
	}, nil
}

// noopExecutor is a no-op implementation of RecoveryExecutor.
type noopExecutor struct{}

func (n *noopExecutor) Execute(ctx context.Context, plan *RecoveryPlan) *RecoveryResult {
	return &RecoveryResult{
		PlanID: plan.ID,
		Status: RecoverySucceeded,
	}
}

// noopValidator is a no-op implementation of RecoveryValidator.
type noopValidator struct{}

func (n *noopValidator) Validate(ctx context.Context, plan *RecoveryPlan, result *RecoveryResult) error {
	return nil
}
func (n *noopValidator) SetEscalationHandler(fn func(report *FailureReport)) {}

// noopHistoryStore is a no-op implementation of HistoryStore.
type noopHistoryStore struct{}

func (n *noopHistoryStore) RecordFailure(record *FailureRecord) string        { return "" }
func (n *noopHistoryStore) RecordRecovery(record *RecoveryRecord) string      { return "" }
func (n *noopHistoryStore) QueryFailures(filter HistoryFilter) []*FailureRecord { return nil }
func (n *noopHistoryStore) QueryRecoveries(filter HistoryFilter) []*RecoveryRecord { return nil }
func (n *noopHistoryStore) GetFailureStats() *FailureStats {
	return &FailureStats{
		BySeverity:  make(map[FailureSeverity]int),
		ByCategory:  make(map[FailureCategory]int),
		ByComponent: make(map[string]int),
		RepeatCount: make(map[string]int),
	}
}
func (n *noopHistoryStore) GetRecoveryStats() *RecoveryStats {
	return &RecoveryStats{
		ByAction: make(map[string]int),
	}
}
func (n *noopHistoryStore) Start(ctx context.Context) error { return nil }
func (n *noopHistoryStore) Stop() error                     { return nil }

// noopHealthMonitor is a no-op implementation of HealthMonitor.
type noopHealthMonitor struct{}

func (n *noopHealthMonitor) RegisterProbe(component string, probe Probe) error { return nil }
func (n *noopHealthMonitor) UnregisterProbe(component string)                   {}
func (n *noopHealthMonitor) Health() core.HealthStatus                          { return core.HealthOK }
func (n *noopHealthMonitor) HealthScores() map[string]HealthScore               { return nil }
func (n *noopHealthMonitor) Start(ctx context.Context) error                    { return nil }
func (n *noopHealthMonitor) Stop() error                                        { return nil }

// Ensure core import is used.
var _ = core.HealthOK
