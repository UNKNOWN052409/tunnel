// Package knowledge implements the Knowledge, Policy & Decision Engine (KPDE) for FCTR.
// It provides a deterministic, no-external-dependency knowledge representation,
// policy evaluation, rule execution, decision pipeline, experience tracking,
// and conflict resolution system.
//
// Architecture comparison:
//   - Drools: rete network with forward chaining — optimized for large rule sets
//     but heavy (JVM, ~15MB). KPDE avoids rete; uses priority-ordered linear scan
//     with early exit, suitable for <5000 rules.
//   - OPA/Rego: partial evaluation with JSON doc-driven policies — strong for
//     cloud-native authz but requires sidecar process. KPDE embeds in-process
//     with zero IPC overhead.
//   - Casbin: RBAC/ABAC with PERM model — excellent for access control but not
//     designed for performance/routing policies. KPDE generalizes to any domain.
//   - Zanzibar: relationship tuples with zookies — Google-scale consistency but
//     requires Spanner. KPDE is single-node, in-memory, sub-millisecond.
//
// KPDE design: prioritized linear policy evaluation with deny-wins semantics,
// integer-arithmetic confidence (0-1000, deterministic across platforms),
// and append-only decision registry with periodic snapshots.
package knowledge

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
)

// KnowledgeID is a unique identifier for a knowledge entry.
type KnowledgeID string

// KnowledgeCategory categorizes knowledge entries by domain.
type KnowledgeCategory int32

const (
	CategoryPerformance KnowledgeCategory = iota
	CategorySecurity
	CategoryRouting
	CategoryResource
	CategoryTransport
	CategoryConfig
	CategoryExperience
)

func (kc KnowledgeCategory) String() string {
	switch kc {
	case CategoryPerformance:
		return "performance"
	case CategorySecurity:
		return "security"
	case CategoryRouting:
		return "routing"
	case CategoryResource:
		return "resource"
	case CategoryTransport:
		return "transport"
	case CategoryConfig:
		return "config"
	case CategoryExperience:
		return "experience"
	default:
		return "unknown"
	}
}

// KnowledgeEntry represents a single piece of learned knowledge.
type KnowledgeEntry struct {
	ID                KnowledgeID       `json:"id"`
	Category          KnowledgeCategory `json:"category"`
	Context           string            `json:"context"`
	Conditions        string            `json:"conditions"`
	ObservedBehaviour string            `json:"observed_behaviour"`
	Evidence          []Evidence        `json:"evidence"`
	Decision          string            `json:"decision"`
	Outcome           string            `json:"outcome"`
	Confidence        float64           `json:"confidence"`
	Timestamp         time.Time         `json:"timestamp"`
	Version           int               `json:"version"`
	Source            string            `json:"source"`
	Validity          time.Time         `json:"validity"`
	Expiration        time.Time         `json:"expiration"`
	Relationships     []KnowledgeID     `json:"relationships"`
}

// Evidence is a single piece of supporting evidence for a knowledge entry.
type Evidence struct {
	Type      string           `json:"type"`
	Value     json.RawMessage  `json:"value"`
	Source    string           `json:"source"`
	Timestamp time.Time        `json:"timestamp"`
}

// Error sentinels for the knowledge package.
var (
	ErrEntryNotFound          = &KnowledgeError{Code: "ENTRY_NOT_FOUND", Message: "knowledge entry not found"}
	ErrInvalidConfidence      = &KnowledgeError{Code: "INVALID_CONFIDENCE", Message: "confidence must be 0.0-1.0"}
	ErrExpiredEntry           = &KnowledgeError{Code: "EXPIRED_ENTRY", Message: "knowledge entry has expired"}
	ErrPolicyConflict         = &KnowledgeError{Code: "POLICY_CONFLICT", Message: "policy conflict detected"}
	ErrRuleCircularDependency = &KnowledgeError{Code: "RULE_CIRCULAR_DEP", Message: "circular rule dependency detected"}
	ErrInvalidCategory        = &KnowledgeError{Code: "INVALID_CATEGORY", Message: "invalid knowledge category"}
	ErrEngineNotStarted       = &KnowledgeError{Code: "ENGINE_NOT_STARTED", Message: "knowledge engine not started"}
	ErrEngineAlreadyStarted   = &KnowledgeError{Code: "ENGINE_ALREADY_STARTED", Message: "knowledge engine already started"}
)

// KnowledgeError is a structured error for the knowledge package.
type KnowledgeError struct {
	Code    string
	Message string
}

func (e *KnowledgeError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// DecisionVerdict represents the final decision outcome.
type DecisionVerdict int32

const (
	VerdictAllow    DecisionVerdict = iota // Allow the action
	VerdictDeny                            // Deny the action
	VerdictDefer                           // Defer to caller
	VerdictEscalate                        // Escalate to higher authority
	VerdictNoop                            // No action needed
	VerdictReject                          // Reject (stronger than deny, unchangeable)
)

func (dv DecisionVerdict) String() string {
	switch dv {
	case VerdictAllow:
		return "ALLOW"
	case VerdictDeny:
		return "DENY"
	case VerdictDefer:
		return "DEFER"
	case VerdictEscalate:
		return "ESCALATE"
	case VerdictNoop:
		return "NOOP"
	case VerdictReject:
		return "REJECT"
	default:
		return "UNKNOWN"
	}
}

// KnowledgeFilter filters knowledge entries by various dimensions.
type KnowledgeFilter struct {
	Categories    []KnowledgeCategory
	Sources       []string
	MinConfidence float64
	MaxConfidence float64
	TimeRangeFrom time.Time
	TimeRangeTo   time.Time
	Decision      string
}

// KnowledgeStore is the interface for persistent knowledge storage.
type KnowledgeStore interface {
	Get(id KnowledgeID) (*KnowledgeEntry, error)
	Set(entry *KnowledgeEntry) error
	Query(filter KnowledgeFilter) ([]*KnowledgeEntry, error)
	Delete(id KnowledgeID) error
	List() ([]KnowledgeID, error)
	GetRelated(id KnowledgeID, maxDepth int) ([]*KnowledgeEntry, error)
	Size() int
}

// PolicyEvaluator is the interface for policy evaluation.
type PolicyEvaluator interface {
	Evaluate(ctx *PolicyContext) (*PolicyResult, error)
}

// RuleEngine is the interface for rule management and execution.
type RuleEngine interface {
	Register(rule *Rule) error
	Unregister(name string)
	Evaluate(ctx *RuleContext) ([]*RuleMatch, error)
	Get(name string) (*Rule, error)
	List() ([]string, error)
}

// DecisionEngine is the interface for the decision pipeline.
type DecisionEngine interface {
	Evaluate(ctx *DecisionContext) (*Decision, error)
	Registry() *DecisionRegistry
}

// PolicyContext carries runtime state for policy evaluation.
type PolicyContext struct {
	RuntimePhase    core.RuntimePhase
	Capabilities    map[string]bool
	ConfigSnapshot  interface{}
	KnowledgeStore  KnowledgeStore
	Source          string
	Destination     string
	Action          string
}

// PolicyResult is the result of a single policy evaluation.
type PolicyResult struct {
	Decision     DecisionVerdict
	Reason       string
	Confidence   float64
	MatchedRules []string
}

// Rule represents a single evaluation rule.
type Rule struct {
	Name         string
	Version      string
	Priority     int // 1 = highest
	Description  string
	Dependencies []string // rule names this depends on
	State        RuleState
}

// RuleState represents the lifecycle state of a rule.
type RuleState int32

const (
	RuleDraft     RuleState = iota
	RuleActive
	RuleDeprecated
	RuleArchived
)

func (rs RuleState) String() string {
	switch rs {
	case RuleDraft:
		return "draft"
	case RuleActive:
		return "active"
	case RuleDeprecated:
		return "deprecated"
	case RuleArchived:
		return "archived"
	default:
		return "unknown"
	}
}

// RuleAction represents the action a rule takes when its condition matches.
type RuleAction int32

const (
	RuleActionAllow    RuleAction = iota
	RuleActionDeny
	RuleActionEscalate
	RuleActionLog
	RuleActionDefer
)

func (ra RuleAction) String() string {
	switch ra {
	case RuleActionAllow:
		return "ALLOW"
	case RuleActionDeny:
		return "DENY"
	case RuleActionEscalate:
		return "ESCALATE"
	case RuleActionLog:
		return "LOG"
	case RuleActionDefer:
		return "DEFER"
	default:
		return "UNKNOWN"
	}
}

// RuleContext carries runtime state for rule evaluation.
type RuleContext struct {
	Phase          core.RuntimePhase
	Capabilities   map[string]bool
	MetricsSnapshot map[string]float64
	Source         string
	Destination    string
	Action         string
}

// RuleMatch records a matched rule during evaluation.
type RuleMatch struct {
	RuleName    string
	Version     string
	Action      RuleAction
	Priority    int
	Explanation string
}

// DecisionContext carries runtime state for decision pipeline evaluation.
type DecisionContext struct {
	Trigger        string
	Phase          core.RuntimePhase
	Capabilities   map[string]bool
	MetricsSnapshot map[string]float64
	Source         string
	Destination    string
	Action         string
}

// Decision is the output of the decision pipeline.
type Decision struct {
	ID              KnowledgeID
	Timestamp       time.Time
	Trigger         string
	ContextSnapshot map[string]float64
	PoliciesEvaluated []PolicyResult
	RulesMatched      []RuleMatch
	FinalVerdict    DecisionVerdict
	Reason          string
	Confidence      float64
}

// DecisionRegistry is a ring buffer of recent decisions.
type DecisionRegistry struct {
	mu       sync.RWMutex
	entries  []*Decision
	capacity int
	next     int
	count    int
}

// NewDecisionRegistry creates a ring-buffer decision registry.
func NewDecisionRegistry(capacity int) *DecisionRegistry {
	if capacity <= 0 {
		capacity = 1024
	}
	return &DecisionRegistry{
		entries:  make([]*Decision, capacity),
		capacity: capacity,
	}
}

// Append adds a decision to the registry.
func (dr *DecisionRegistry) Append(d *Decision) {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	dr.entries[dr.next] = d
	dr.next = (dr.next + 1) % dr.capacity
	if dr.count < dr.capacity {
		dr.count++
	}
}

// Get retrieves a decision by index (0 = oldest, count-1 = newest).
func (dr *DecisionRegistry) Get(index int) *Decision {
	dr.mu.RLock()
	defer dr.mu.RUnlock()
	if index < 0 || index >= dr.count {
		return nil
	}
	// Convert from absolute index to ring buffer position
	pos := (dr.next - dr.count + index + dr.capacity) % dr.capacity
	return dr.entries[pos]
}

// List returns all decisions in the registry (newest first).
func (dr *DecisionRegistry) List() []*Decision {
	dr.mu.RLock()
	defer dr.mu.RUnlock()
	result := make([]*Decision, dr.count)
	for i := 0; i < dr.count; i++ {
		pos := (dr.next - 1 - i + dr.capacity) % dr.capacity
		result[i] = dr.entries[pos]
	}
	return result
}

// Size returns the number of decisions in the registry.
func (dr *DecisionRegistry) Size() int {
	dr.mu.RLock()
	defer dr.mu.RUnlock()
	return dr.count
}

// Capacity returns the maximum capacity of the registry.
func (dr *DecisionRegistry) Capacity() int { return dr.capacity }

// ExperienceDB is the interface for the experience database.
type ExperienceDB interface {
	Record(record *ExperienceRecord) error
	Query(filter ExperienceQuery) ([]*ExperienceRecord, error)
	GetConfidence(id KnowledgeID) (int, error)
	ExplainConfidence(id KnowledgeID) (string, error)
}

// ExperienceRecord stores a complete experience observation.
type ExperienceRecord struct {
	ProblemObserved   ProblemObservation   `json:"problem_observed"`
	SolutionApplied   SolutionApplication  `json:"solution_applied"`
	ResultObserved    ResultObservation    `json:"result_observed"`
	Confidence        int                  `json:"confidence"` // 0-1000 integer scale
	Cost              ExperienceCost       `json:"cost"`
	SideEffects       []string             `json:"side_effects"`
	Repeatability     int                  `json:"repeatability"`
	FutureRecommendations []SuggestedAction `json:"future_recommendations"`
}

// ProblemObservation captures the observed problem context.
type ProblemObservation struct {
	ContextSnapshot map[string]float64 `json:"context_snapshot"`
	Symptoms        []string           `json:"symptoms"`
	EvidenceRef     KnowledgeID        `json:"evidence_ref"`
}

// SolutionApplication captures what was done to address the problem.
type SolutionApplication struct {
	Action    string      `json:"action"`
	PolicyRef string      `json:"policy_ref"`
	RuleRef   string      `json:"rule_ref"`
}

// ResultObservation captures the outcome of the solution.
type ResultObservation struct {
	Outcome      string             `json:"outcome"` // success, failure, partial
	MetricsDelta map[string]float64 `json:"metrics_delta"`
}

// ExperienceCost captures resource cost of a decision.
type ExperienceCost struct {
	Duration      time.Duration `json:"duration"`
	ResourceUnits int           `json:"resource_units"`
}

// SuggestedAction is a recommendation for future similar situations.
type SuggestedAction struct {
	Description     string  `json:"description"`
	Confidence      float64 `json:"confidence"`
	ExpectedImpact  string  `json:"expected_impact"`
}

// ExperienceQuery filters experience records.
type ExperienceQuery struct {
	SymptomPattern string
	SolutionType   string
	Outcome        string
	MinConfidence  int // 0-1000
	TimeRangeFrom  time.Time
	TimeRangeTo    time.Time
	Limit          int
}

// ConflictResolver is the interface for conflict resolution.
type ConflictResolver interface {
	Resolve(record *ConflictRecord) (*Resolution, error)
	Record(record *ConflictRecord) error
	Query(filter ConflictQuery) ([]*ConflictRecord, error)
}

// ConflictType categorizes conflicts.
type ConflictType int32

const (
	ConflictPolicy        ConflictType = iota
	ConflictRule
	ConflictPriority
	ConflictCapability
	ConflictConfiguration
	ConflictRecovery
)

func (ct ConflictType) String() string {
	switch ct {
	case ConflictPolicy:
		return "policy_conflict"
	case ConflictRule:
		return "rule_conflict"
	case ConflictPriority:
		return "priority_conflict"
	case ConflictCapability:
		return "capability_conflict"
	case ConflictConfiguration:
		return "configuration_conflict"
	case ConflictRecovery:
		return "recovery_conflict"
	default:
		return "unknown_conflict"
	}
}

// ConflictRecord stores a single conflict event.
type ConflictRecord struct {
	ID           KnowledgeID  `json:"id"`
	Timestamp    time.Time    `json:"timestamp"`
	Type         ConflictType `json:"type"`
	Sources      []string     `json:"sources"`
	StrategyUsed string       `json:"strategy_used"`
	Resolution   string       `json:"resolution"`
	Confidence   float64      `json:"confidence"`
}

// Resolution is the output of conflict resolution.
type Resolution struct {
	Decision   DecisionVerdict
	Reason     string
	Confidence float64
}

// ConflictQuery filters conflict records.
type ConflictQuery struct {
	Types      []ConflictType
	TimeRangeFrom time.Time
	TimeRangeTo   time.Time
}

// KnowledgeEngine is the top-level facade for the KPDE system.
type KnowledgeEngine struct {
	mu         sync.RWMutex
	running    bool
	Store      KnowledgeStore
	Policies   PolicyEvaluator
	Rules      RuleEngine
	Decisions  DecisionEngine
	Experience ExperienceDB
	Conflicts  ConflictResolver

	metrics  *observability.MetricsRegistry
	logger   *observability.Logger
	cfg      Config

	stopCh chan struct{}
}

// Config configures the KnowledgeEngine.
type Config struct {
	Retention   time.Duration
	GCInterval  time.Duration
	Persistence string // path for snapshot persistence (empty = no persistence)
	Enabled     bool
}

// DefaultConfig returns a sensible default configuration.
func DefaultConfig() Config {
	return Config{
		Retention:  24 * time.Hour,
		GCInterval: 5 * time.Minute,
		Enabled:    true,
	}
}

// NewKnowledgeEngine creates a new KPDE engine.
func NewKnowledgeEngine(cfg Config, metrics *observability.MetricsRegistry, logger *observability.Logger) *KnowledgeEngine {
	return &KnowledgeEngine{
		cfg:     cfg,
		metrics: metrics,
		logger:  logger,
		stopCh:  make(chan struct{}),
	}
}

// SetStore sets the knowledge store.
func (ke *KnowledgeEngine) SetStore(s KnowledgeStore) { ke.Store = s }

// SetPolicies sets the policy evaluator.
func (ke *KnowledgeEngine) SetPolicies(p PolicyEvaluator) { ke.Policies = p }

// SetRules sets the rule engine.
func (ke *KnowledgeEngine) SetRules(r RuleEngine) { ke.Rules = r }

// SetDecisions sets the decision engine.
func (ke *KnowledgeEngine) SetDecisions(d DecisionEngine) { ke.Decisions = d }

// SetExperience sets the experience database.
func (ke *KnowledgeEngine) SetExperience(e ExperienceDB) { ke.Experience = e }

// SetConflicts sets the conflict resolver.
func (ke *KnowledgeEngine) SetConflicts(c ConflictResolver) { ke.Conflicts = c }

// Start begins the KPDE engine lifecycle.
func (ke *KnowledgeEngine) Start() error {
	ke.mu.Lock()
	defer ke.mu.Unlock()
	if ke.running {
		return ErrEngineAlreadyStarted
	}
	ke.running = true
	if ke.logger != nil {
		ke.logger.Info("knowledge engine started",
			"retention", ke.cfg.Retention,
			"gc_interval", ke.cfg.GCInterval,
		)
	}
	return nil
}

// Stop gracefully stops the KPDE engine.
func (ke *KnowledgeEngine) Stop() error {
	ke.mu.Lock()
	defer ke.mu.Unlock()
	if !ke.running {
		return nil
	}
	ke.running = false
	if ke.logger != nil {
		ke.logger.Info("knowledge engine stopped")
	}
	return nil
}

// IsRunning returns whether the engine is running.
func (ke *KnowledgeEngine) IsRunning() bool {
	ke.mu.RLock()
	defer ke.mu.RUnlock()
	return ke.running
}

// Config returns a copy of the engine config.
func (ke *KnowledgeEngine) Config() Config { return ke.cfg }

// Metrics returns the metrics registry.
func (ke *KnowledgeEngine) Metrics() *observability.MetricsRegistry { return ke.metrics }

// Ensure unused import silencer.
var _ = core.PhaseRunning
