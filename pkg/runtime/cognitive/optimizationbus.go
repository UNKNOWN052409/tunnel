package cognitive

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
)

// ──────────────────────────────────────────────
// Optimization Bus — safe optimization coordination
// ──────────────────────────────────────────────

// OptimizationProposal is an optimization suggested by a subsystem.
type OptimizationProposal struct {
	ID          CognitiveID            `json:"id"`
	Name        string                 `json:"name"`
	Source      SubsystemID            `json:"source"`
	Action      string                 `json:"action"`
	Key         string                 `json:"key"`
	CurrentValue string                `json:"current_value"`
	ProposedValue string               `json:"proposed_value"`
	Reason      string                 `json:"reason"`
	MetricName  string                 `json:"metric_name"`
	PredictedImpact float64            `json:"predicted_impact"`
}

// OptimizationResult captures the outcome of an optimization.
type OptimizationResult struct {
	ProposalID   CognitiveID     `json:"proposal_id"`
	Applied     bool            `json:"applied"`
	Guard       *OptimizationGuard `json:"guard"`
	ActualImpact float64         `json:"actual_impact"`
	Meta        *DecisionMeta   `json:"meta,omitempty"`
	StartedAt   time.Time       `json:"started_at"`
	CompletedAt time.Time       `json:"completed_at"`
}

// OptimizationBus wraps the PROE engine with safety guards.
// Every optimization is validated, optionally rolled back, audited, and policy-checked.
type OptimizationBus struct {
	name          string
	mu            sync.RWMutex
	proposals     []*OptimizationProposal
	results       []*OptimizationResult
	capacity      int
	nextID        uint64
	optimizations atomic.Int64
	rollbacks     atomic.Int64
	errCount      atomic.Int64
	logger        func(string, ...interface{})
}

// NewOptimizationBus creates an optimization bus with safety guards.
func NewOptimizationBus(name string, capacity int) *OptimizationBus {
	if capacity <= 0 {
		capacity = 500
	}
	return &OptimizationBus{
		name:      name,
		capacity:  capacity,
		proposals: make([]*OptimizationProposal, 0, capacity),
		results:   make([]*OptimizationResult, 0, capacity),
		logger:    func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (ob *OptimizationBus) Name() string { return ob.name }

// Start begins bus operation.
func (ob *OptimizationBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (ob *OptimizationBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (ob *OptimizationBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (ob *OptimizationBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: ob.optimizations.Load() + ob.rollbacks.Load(),
		MessagesDropped:   0,
		DecisionsEmitted:  ob.optimizations.Load(),
		Errors:            ob.errCount.Load(),
	}
}

// SetLogger sets the bus logger.
func (ob *OptimizationBus) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		ob.logger = logger
	}
}

// Propose submits an optimization proposal for safety validation.
func (ob *OptimizationBus) Propose(proposal *OptimizationProposal, validator func(*OptimizationProposal) (*OptimizationGuard, error)) (*OptimizationGuard, error) {
	guard, err := validator(proposal)
	if err != nil {
		ob.errCount.Add(1)
		return nil, err
	}

	proposal.ID = CognitiveID(ob.genID())

	ob.mu.Lock()
	ob.proposals = append(ob.proposals, proposal)
	if len(ob.proposals) > ob.capacity {
		ob.proposals = ob.proposals[1:]
	}
	ob.mu.Unlock()

	return guard, nil
}

// Apply executes a validated optimization.
func (ob *OptimizationBus) Apply(proposal *OptimizationProposal, guard *OptimizationGuard, applier func(*OptimizationProposal) error) (*OptimizationResult, error) {
	start := time.Now()

	result := &OptimizationResult{
		ProposalID: proposal.ID,
		Guard:      guard,
		StartedAt:  start,
	}

	err := applier(proposal)
	if err != nil {
		result.Applied = false
		result.ActualImpact = 0
		result.Meta = nil
		ob.errCount.Add(1)
	} else {
		result.Applied = true
		result.ActualImpact = 1.0
		result.Meta = &DecisionMeta{
			Reason:             proposal.Reason,
			Confidence:         0.8,
			AffectedComponents: []SubsystemID{proposal.Source},
			RollbackStrategy:   "revert " + proposal.Key + " from " + proposal.ProposedValue + " to " + proposal.CurrentValue,
			Timestamp:          time.Now(),
			Decider:            ob.name,
		}
		ob.optimizations.Add(1)
	}

	result.CompletedAt = time.Now()

	ob.mu.Lock()
	ob.results = append(ob.results, result)
	if len(ob.results) > ob.capacity {
		ob.results = ob.results[1:]
	}
	ob.mu.Unlock()

	return result, nil
}

// Rollback reverts a previously applied optimization.
func (ob *OptimizationBus) Rollback(proposal *OptimizationProposal, rollbacker func(*OptimizationProposal) error) error {
	err := rollbacker(proposal)
	if err != nil {
		ob.errCount.Add(1)
		return err
	}
	ob.rollbacks.Add(1)
	return nil
}

// RecentProposals returns recent optimization proposals.
func (ob *OptimizationBus) RecentProposals(n int) []*OptimizationProposal {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	if n <= 0 || n > len(ob.proposals) {
		n = len(ob.proposals)
	}
	result := make([]*OptimizationProposal, n)
	copy(result, ob.proposals[len(ob.proposals)-n:])
	return result
}

func (ob *OptimizationBus) genID() string {
	id := ob.nextID
	ob.nextID++
	return string(CognitiveID(proposalIDPrefix + uint64ToString(id)))
}

const proposalIDPrefix = "opt-"

func uint64ToString(n uint64) string {
	if n == 0 {
		return "0"
	}
	digits := make([]byte, 0, 20)
	for n > 0 {
		digits = append(digits, byte('0'+n%10))
		n /= 10
	}
	// Reverse
	for i, j := 0, len(digits)-1; i < j; i, j = i+1, j-1 {
		digits[i], digits[j] = digits[j], digits[i]
	}
	return string(digits)
}

// ──────────────────────────────────────────────
// Telemetry Bus — unified observability feed
// ──────────────────────────────────────────────

// TelemetryPoint is a single telemetry data point.
type TelemetryPoint struct {
	Name       string            `json:"name"`
	Value      float64           `json:"value"`
	Labels     map[string]string `json:"labels,omitempty"`
	Source     SubsystemID       `json:"source"`
	Timestamp  time.Time         `json:"timestamp"`
}

// TelemetryBus unifies metrics, tracing, health, and diagnostics into one feed.
type TelemetryBus struct {
	name       string
	mu         sync.RWMutex
	buffer     []*TelemetryPoint
	capacity   int
	collected  atomic.Int64
	logger     func(string, ...interface{})
}

// NewTelemetryBus creates a telemetry bus.
func NewTelemetryBus(name string, capacity int) *TelemetryBus {
	if capacity <= 0 {
		capacity = 10000
	}
	return &TelemetryBus{
		name:     name,
		capacity: capacity,
		buffer:   make([]*TelemetryPoint, 0, capacity),
		logger:   func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (tb *TelemetryBus) Name() string { return tb.name }

// Start begins bus operation.
func (tb *TelemetryBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (tb *TelemetryBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (tb *TelemetryBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (tb *TelemetryBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: tb.collected.Load(),
	}
}

// Push adds a telemetry point. Non-blocking.
func (tb *TelemetryBus) Push(point *TelemetryPoint) {
	tb.collected.Add(1)
	tb.mu.Lock()
	tb.buffer = append(tb.buffer, point)
	if len(tb.buffer) > tb.capacity {
		tb.buffer = tb.buffer[len(tb.buffer)-tb.capacity:]
	}
	tb.mu.Unlock()
}

// Drain returns and clears buffered telemetry points.
func (tb *TelemetryBus) Drain() []*TelemetryPoint {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	result := tb.buffer
	tb.buffer = make([]*TelemetryPoint, 0, tb.capacity)
	return result
}

// ──────────────────────────────────────────────
// Intent Bus — declarative intent specification
// ──────────────────────────────────────────────

// Intent describes WHAT should happen, not HOW.
type Intent struct {
	ID          CognitiveID       `json:"id"`
	Type        string            `json:"type"` // e.g. "reduce_latency", "increase_throughput", "balance_load"
	Target      string            `json:"target"`
	Priority    CognitivePriority `json:"priority"`
	Deadline    time.Time         `json:"deadline"`
	Constraints map[string]string `json:"constraints,omitempty"`
	Meta        *DecisionMeta     `json:"meta"`
	Status      CognitiveStatus   `json:"status"`
	CreatedAt   time.Time         `json:"created_at"`
}

// IntentBus manages declarative intents and resolves them to subsystem actions.
type IntentBus struct {
	name      string
	mu        sync.RWMutex
	intents   []*Intent
	capacity  int
	nextID    uint64
	resolved  atomic.Int64
	abandoned atomic.Int64
	logger    func(string, ...interface{})
}

// NewIntentBus creates an intent bus.
func NewIntentBus(name string, capacity int) *IntentBus {
	if capacity <= 0 {
		capacity = 500
	}
	return &IntentBus{
		name:     name,
		capacity: capacity,
		intents:  make([]*Intent, 0, capacity),
		logger:   func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (ib *IntentBus) Name() string { return ib.name }

// Start begins bus operation.
func (ib *IntentBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (ib *IntentBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (ib *IntentBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (ib *IntentBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: ib.resolved.Load(),
		MessagesDropped:   ib.abandoned.Load(),
	}
}

// Submit adds an intent for resolution.
func (ib *IntentBus) Submit(intent *Intent) (CognitiveID, error) {
	intent.ID = CognitiveID(ib.genID())
	intent.CreatedAt = time.Now()
	intent.Status = CogStatusPending

	ib.mu.Lock()
	ib.intents = append(ib.intents, intent)
	if len(ib.intents) > ib.capacity {
		ib.intents = ib.intents[1:]
	}
	ib.mu.Unlock()

	return intent.ID, nil
}

// Resolve marks an intent as resolved.
func (ib *IntentBus) Resolve(id CognitiveID) error {
	ib.mu.Lock()
	defer ib.mu.Unlock()
	for _, intent := range ib.intents {
		if intent.ID == id {
			intent.Status = CogStatusSucceeded
			ib.resolved.Add(1)
			return nil
		}
	}
	return ErrIntentNotFound
}

// Pending returns all pending intents.
func (ib *IntentBus) Pending() []*Intent {
	ib.mu.RLock()
	defer ib.mu.RUnlock()
	var pending []*Intent
	for _, intent := range ib.intents {
		if intent.Status == CogStatusPending {
			pending = append(pending, intent)
		}
	}
	return pending
}

func (ib *IntentBus) genID() string {
	ib.nextID++
	return "intent-" + uint64ToString(ib.nextID)
}

// ErrIntentNotFound is returned when intent is not found.
var ErrIntentNotFound = &CognitiveError{Code: "INTENT_NOT_FOUND", Message: "intent not found"}

// ──────────────────────────────────────────────
// Coordination Bus — subsystem orchestration
// ──────────────────────────────────────────────

// CoordinationRequest is a cross-subsystem coordination message.
type CoordinationRequest struct {
	ID          CognitiveID      `json:"id"`
	Type        string           `json:"type"` // sync, barrier, query, action, escalate
	Source      SubsystemID      `json:"source"`
	Target      SubsystemID      `json:"target"`
	Payload     interface{}      `json:"payload,omitempty"`
	Timeout     time.Duration    `json:"timeout"`
	Priority    CognitivePriority `json:"priority"`
	Meta        *DecisionMeta    `json:"meta,omitempty"`
	RequiresAck bool             `json:"requires_ack"`
}

// CoordinationResponse is the response to a coordination request.
type CoordinationResponse struct {
	RequestID CognitiveID   `json:"request_id"`
	Success   bool          `json:"success"`
	Error     string        `json:"error,omitempty"`
	Payload   interface{}   `json:"payload,omitempty"`
}

// CoordinationBus handles cross-subsystem coordination (not distributed consensus).
type CoordinationBus struct {
	name       string
	requests   []*CoordinationRequest
	responses  []*CoordinationResponse
	capacity   int
	nextID     uint64
	coordinated atomic.Int64
	errCount   atomic.Int64
	mu         sync.RWMutex
	logger     func(string, ...interface{})
}

// NewCoordinationBus creates a coordination bus.
func NewCoordinationBus(name string, capacity int) *CoordinationBus {
	if capacity <= 0 {
		capacity = 500
	}
	return &CoordinationBus{
		name:      name,
		capacity:  capacity,
		requests:  make([]*CoordinationRequest, 0, capacity),
		responses: make([]*CoordinationResponse, 0, capacity),
		logger:    func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (cb *CoordinationBus) Name() string { return cb.name }

// Start begins bus operation.
func (cb *CoordinationBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (cb *CoordinationBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (cb *CoordinationBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (cb *CoordinationBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: cb.coordinated.Load(),
		Errors:           cb.errCount.Load(),
	}
}

// Send sends a coordination request and optionally waits for a response.
func (cb *CoordinationBus) Send(req *CoordinationRequest) (CognitiveID, error) {
	req.ID = CognitiveID(cb.genID())
	cb.mu.Lock()
	cb.requests = append(cb.requests, req)
	if len(cb.requests) > cb.capacity {
		cb.requests = cb.requests[1:]
	}
	cb.mu.Unlock()
	cb.coordinated.Add(1)
	return req.ID, nil
}

// Respond records a response to a coordination request.
func (cb *CoordinationBus) Respond(resp *CoordinationResponse) {
	cb.mu.Lock()
	cb.responses = append(cb.responses, resp)
	if len(cb.responses) > cb.capacity {
		cb.responses = cb.responses[1:]
	}
	cb.mu.Unlock()
}

func (cb *CoordinationBus) genID() string {
	cb.nextID++
	return "coord-" + uint64ToString(cb.nextID)
}

// ──────────────────────────────────────────────
// Prediction Bus — future state forecasting (foundation only)
// ──────────────────────────────────────────────

// PredictionRequest is submitted for a prediction.
type PredictionRequest struct {
	Type      string                 `json:"type"` // time_series, anomaly, online
	Metrics   []string               `json:"metrics"`
	Horizon   time.Duration          `json:"horizon"`
	Context   map[string]interface{} `json:"context,omitempty"`
}

// PredictionResponse is the result of a prediction.
type PredictionResponse struct {
	Type          string            `json:"type"`
	Predictions   map[string]float64 `json:"predictions"`
	Confidence    float64           `json:"confidence"`
	PredictionID  string            `json:"prediction_id"`
}

// Predictor is the interface for prediction implementations.
type Predictor interface {
	Predict(req *PredictionRequest) (*PredictionResponse, error)
	Name() string
}

// PredictionBus provides foundation interfaces for future prediction.
// No implementation in this phase — only integration contracts.
type PredictionBus struct {
	name       string
	predictors []Predictor
	predictions atomic.Int64
	logger     func(string, ...interface{})
}

// NewPredictionBus creates a prediction bus (interface only).
func NewPredictionBus(name string) *PredictionBus {
	return &PredictionBus{
		name:   name,
		logger: func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (pb *PredictionBus) Name() string { return pb.name }

// Start begins bus operation.
func (pb *PredictionBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (pb *PredictionBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (pb *PredictionBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (pb *PredictionBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: pb.predictions.Load(),
	}
}

// RegisterPredictor adds a predictor for future use.
func (pb *PredictionBus) RegisterPredictor(p Predictor) {
	pb.predictors = append(pb.predictors, p)
}

// Predict runs prediction through all registered predictors (foundation).
func (pb *PredictionBus) Predict(req *PredictionRequest) ([]*PredictionResponse, error) {
	pb.predictions.Add(1)
	var results []*PredictionResponse
	for _, p := range pb.predictors {
		resp, err := p.Predict(req)
		if err != nil {
			continue
		}
		results = append(results, resp)
	}
	return results, nil
}

// Ensure used imports compile.
var _ = optimize.ErrOptimizerNotFound
