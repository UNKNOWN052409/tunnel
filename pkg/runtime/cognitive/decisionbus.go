package cognitive

import (
	"sync"
	"sync/atomic"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// ──────────────────────────────────────────────
// Decision Bus — centralizes runtime decisions
// ──────────────────────────────────────────────

// DecisionRequest is submitted to the decision bus for evaluation.
type DecisionRequest struct {
	ID           CognitiveID            `json:"id"`
	Type         string                 `json:"type"` // policy, optimization, recovery, routing, scheduling, security, deployment, plugin
	Trigger      string                 `json:"trigger"`
	Source       SubsystemID            `json:"source"`
	Context      map[string]interface{} `json:"context"`
	RequiredMeta *DecisionMeta          `json:"required_meta"`
}

// DecisionResponse is the result of a decision bus evaluation.
type DecisionResponse struct {
	RequestID CognitiveID          `json:"request_id"`
	Verdict   string               `json:"verdict"` // allow, deny, defer, escalate
	Reason    string               `json:"reason"`
	Meta      *DecisionMeta        `json:"meta"`
	Decisions []interface{} `json:"decisions,omitempty"`
}

// DecisionBus centralizes runtime decisions and enforces explainability.
type DecisionBus struct {
	name      string
	mu        sync.RWMutex
	responses []*DecisionResponse
	capacity  int
	nextID    uint64
	decisions atomic.Int64
	dropped   atomic.Int64
	errCount  atomic.Int64
	logger    func(string, ...interface{})
}

// NewDecisionBus creates a decision bus.
func NewDecisionBus(name string, capacity int) *DecisionBus {
	if capacity <= 0 {
		capacity = 1000
	}
	return &DecisionBus{
		name:      name,
		capacity:  capacity,
		responses: make([]*DecisionResponse, 0, capacity),
		logger:    func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (db *DecisionBus) Name() string { return db.name }

// Start begins bus operation.
func (db *DecisionBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (db *DecisionBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (db *DecisionBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (db *DecisionBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed:  db.decisions.Load(),
		MessagesDropped:    db.dropped.Load(),
		DecisionsEmitted:   db.decisions.Load(),
		ExplainabilityMiss: 0,
		Errors:             db.errCount.Load(),
	}
}

// SetLogger sets the bus logger.
func (db *DecisionBus) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		db.logger = logger
	}
}

// Evaluate processes a decision request and returns a response.
// Every decision is checked for required explainability metadata.
func (db *DecisionBus) Evaluate(req *DecisionRequest, decider func(req *DecisionRequest) (*DecisionResponse, error)) (*DecisionResponse, error) {
	if req.RequiredMeta == nil || req.RequiredMeta.Reason == "" {
		db.dropped.Add(1)
		return nil, ErrExplainabilityRequired
	}

	resp, err := decider(req)
	if err != nil {
		db.errCount.Add(1)
		return nil, err
	}

	if resp.Meta == nil {
		resp.Meta = req.RequiredMeta
	}

	db.decisions.Add(1)

	db.mu.Lock()
	db.responses = append(db.responses, resp)
	if len(db.responses) > db.capacity {
		db.responses = db.responses[1:]
	}
	db.mu.Unlock()

	return resp, nil
}

// Recent returns recent decision responses.
func (db *DecisionBus) Recent(n int) []*DecisionResponse {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if n <= 0 || n > len(db.responses) {
		n = len(db.responses)
	}
	result := make([]*DecisionResponse, n)
	copy(result, db.responses[len(db.responses)-n:])
	return result
}

// ──────────────────────────────────────────────
// Policy Bus — policy evaluation coordination
// ──────────────────────────────────────────────

// PolicyRequest is submitted for policy evaluation.
type PolicyRequest struct {
	Name    string                 `json:"name"`
	Action  string                 `json:"action"`
	Context map[string]interface{} `json:"context"`
	Meta    *DecisionMeta          `json:"meta"`
}

// PolicyResponse is the result of policy evaluation.
type PolicyResponse struct {
	RequestName string      `json:"request_name"`
	Decision    string      `json:"decision"` // allow, deny, defer
	Reason      string      `json:"reason"`
	Confidence  float64     `json:"confidence"`
	Meta        *DecisionMeta `json:"meta,omitempty"`
}

// PolicyBus wraps the existing knowledge/policy evaluator with coordination.
type PolicyBus struct {
	mu        sync.Mutex
	name      string
	responses []*PolicyResponse
	capacity  int
	evaluated atomic.Int64
	logger    func(string, ...interface{})
}

// NewPolicyBus creates a policy bus.
func NewPolicyBus(name string, capacity int) *PolicyBus {
	if capacity <= 0 {
		capacity = 1000
	}
	return &PolicyBus{
		name:      name,
		capacity:  capacity,
		responses: make([]*PolicyResponse, 0, capacity),
		logger:    func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (pb *PolicyBus) Name() string { return pb.name }

// Start begins bus operation.
func (pb *PolicyBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (pb *PolicyBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (pb *PolicyBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (pb *PolicyBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: pb.evaluated.Load(),
		MessagesDropped:   0,
		DecisionsEmitted:  pb.evaluated.Load(),
		Errors:           0,
	}
}

// Evaluate runs a policy request through the evaluator.
func (pb *PolicyBus) Evaluate(req *PolicyRequest, evaluator func(req *PolicyRequest) (*PolicyResponse, error)) (*PolicyResponse, error) {
	resp, err := evaluator(req)
	if err != nil {
		return nil, err
	}
	pb.evaluated.Add(1)
	pb.mu.Lock()
	pb.responses = append(pb.responses, resp)
	if len(pb.responses) > pb.capacity {
		pb.responses = pb.responses[1:]
	}
	pb.mu.Unlock()
	return resp, nil
}

// ──────────────────────────────────────────────
// Knowledge Bus — knowledge store coordination
// ──────────────────────────────────────────────

// KnowledgeQuery is submitted to the knowledge bus.
type KnowledgeQuery struct {
	Category string                 `json:"category"`
	Filter   map[string]interface{} `json:"filter"`
	Meta     *DecisionMeta          `json:"meta,omitempty"`
}

// KnowledgeResult is returned from the knowledge bus.
type KnowledgeResult struct {
	Entries []*knowledge.KnowledgeEntry `json:"entries"`
	Count   int                         `json:"count"`
	Meta    *DecisionMeta               `json:"meta,omitempty"`
}

// KnowledgeBus wraps knowledge store with cross-subsystem routing.
type KnowledgeBus struct {
	name      string
	queries   atomic.Int64
	logger    func(string, ...interface{})
}

// NewKnowledgeBus creates a knowledge bus.
func NewKnowledgeBus(name string) *KnowledgeBus {
	return &KnowledgeBus{
		name:   name,
		logger: func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (kb *KnowledgeBus) Name() string { return kb.name }

// Start begins bus operation.
func (kb *KnowledgeBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (kb *KnowledgeBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (kb *KnowledgeBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (kb *KnowledgeBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: kb.queries.Load(),
	}
}

// Query runs a knowledge query.
func (kb *KnowledgeBus) Query(q *KnowledgeQuery, querier func(q *KnowledgeQuery) (*KnowledgeResult, error)) (*KnowledgeResult, error) {
	kb.queries.Add(1)
	return querier(q)
}

// ──────────────────────────────────────────────
// Experience Bus — experience record coordination
// ──────────────────────────────────────────────

// ExperienceRequest captures an experience for recording.
type ExperienceRequest struct {
	Observation string                 `json:"observation"`
	Action      string                 `json:"action"`
	Outcome     string                 `json:"outcome"`
	Meta        *DecisionMeta          `json:"meta,omitempty"`
}

// ExperienceBus wraps the experience database with coordination.
type ExperienceBus struct {
	name      string
	recorded  atomic.Int64
	logger    func(string, ...interface{})
}

// NewExperienceBus creates an experience bus.
func NewExperienceBus(name string) *ExperienceBus {
	return &ExperienceBus{
		name:   name,
		logger: func(format string, args ...interface{}) {},
	}
}

// Name returns the bus name.
func (eb *ExperienceBus) Name() string { return eb.name }

// Start begins bus operation.
func (eb *ExperienceBus) Start(ctx interface{}) error { return nil }

// Stop terminates bus operation.
func (eb *ExperienceBus) Stop(ctx interface{}) error { return nil }

// IsRunning returns whether the bus is active.
func (eb *ExperienceBus) IsRunning() bool { return true }

// Stats returns operational statistics.
func (eb *ExperienceBus) Stats() BusStats {
	return BusStats{
		MessagesProcessed: eb.recorded.Load(),
	}
}

// Record stores an experience.
func (eb *ExperienceBus) Record(req *ExperienceRequest, recorder func(req *ExperienceRequest) error) error {
	eb.recorded.Add(1)
	return recorder(req)
}

// Ensure used imports compile.
var _ = knowledge.ErrEntryNotFound
