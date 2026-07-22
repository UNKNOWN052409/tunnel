package cognitive

import (
	"context"
	"time"
)

// ──────────────────────────────────────────────
// Bus interface — all 10 CCF buses implement this
// ──────────────────────────────────────────────

// Bus is the interface every CCF bus must implement.
// Each bus wraps existing subsystems and adds coordination, explainability, and safety.
type Bus interface {
	// Name returns the bus identifier.
	Name() string

	// Start begins bus operation.
	Start(ctx interface{}) error

	// Stop terminates bus operation.
	Stop(ctx interface{}) error

	// IsRunning returns whether the bus is active.
	IsRunning() bool

	// Stats returns operational statistics.
	Stats() BusStats
}

// BusStats carries basic bus operational metrics.
type BusStats struct {
	MessagesProcessed  int64 `json:"messages_processed"`
	MessagesDropped    int64 `json:"messages_dropped"`
	DecisionsEmitted   int64 `json:"decisions_emitted"`
	ExplainabilityMiss int64 `json:"explainability_miss"` // decisions without required metadata
	Errors             int64 `json:"errors"`
}

// ──────────────────────────────────────────────
// BusRegistry — manages all registered buses
// ──────────────────────────────────────────────

// BusRegistry manages the lifecycle and lookup of all CCF buses.
type BusRegistry struct {
	buses map[string]Bus
}

// NewBusRegistry creates an empty bus registry.
func NewBusRegistry() *BusRegistry {
	return &BusRegistry{
		buses: make(map[string]Bus),
	}
}

// Register adds a bus to the registry.
func (br *BusRegistry) Register(name string, bus Bus) error {
	if _, exists := br.buses[name]; exists {
		return ErrBusAlreadyRegistered
	}
	br.buses[name] = bus
	return nil
}

// Get retrieves a bus by name.
func (br *BusRegistry) Get(name string) (Bus, error) {
	b, exists := br.buses[name]
	if !exists {
		return nil, ErrBusNotFound
	}
	return b, nil
}

// List returns all registered bus names.
func (br *BusRegistry) List() []string {
	names := make([]string, 0, len(br.buses))
	for n := range br.buses {
		names = append(names, n)
	}
	return names
}

// Count returns the number of registered buses.
func (br *BusRegistry) Count() int {
	return len(br.buses)
}

// ForEach calls fn for every registered bus.
func (br *BusRegistry) ForEach(fn func(name string, bus Bus)) {
	for n, b := range br.buses {
		fn(n, b)
	}
}

// StartAll starts all registered buses.
func (br *BusRegistry) StartAll(ctx interface{}) error {
	for _, bus := range br.buses {
		if err := bus.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

// StopAll stops all registered buses in reverse order.
func (br *BusRegistry) StopAll(ctx interface{}) error {
	var lastErr error
	for _, bus := range br.buses {
		if err := bus.Stop(ctx); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

// ──────────────────────────────────────────────
// CognitiveLoop — the continuous MAPE-K cycle
// ──────────────────────────────────────────────

// LoopStage identifies a stage in the cognitive loop.
type LoopStage int32

const (
	StageObserve  LoopStage = iota // Observe subsystem state
	StageCollect                   // Collect telemetry from all buses
	StageNormalize                 // Normalize into unified format
	StageCorrelate                 // Correlate events across subsystems
	StagePredict                   // Predict future state (if prediction bus available)
	StageEvaluate                  // Evaluate current vs desired state
	StageOptimize                  // Generate optimization suggestions
	StageValidate                  // Validate optimization safety
	StageLearn                     // Record outcomes in memory/knowledge
	StageRecord                    // Persist audit trail
)

func (s LoopStage) String() string {
	switch s {
	case StageObserve:
		return "OBSERVE"
	case StageCollect:
		return "COLLECT"
	case StageNormalize:
		return "NORMALIZE"
	case StageCorrelate:
		return "CORRELATE"
	case StagePredict:
		return "PREDICT"
	case StageEvaluate:
		return "EVALUATE"
	case StageOptimize:
		return "OPTIMIZE"
	case StageValidate:
		return "VALIDATE"
	case StageLearn:
		return "LEARN"
	case StageRecord:
		return "RECORD"
	default:
		return "UNKNOWN"
	}
}

// LoopResult captures the outcome of a single cognitive loop cycle.
type LoopResult struct {
	CycleNumber  int64               `json:"cycle_number"`
	StartedAt    time.Time           `json:"started_at"`
	CompletedAt  time.Time           `json:"completed_at"`
	Duration     time.Duration       `json:"duration"`
	Stages       []StageResult       `json:"stages"`
	Decisions    []DecisionMeta      `json:"decisions"`
	Errors       []string            `json:"errors,omitempty"`
}

// StageResult captures the outcome of a single loop stage.
type StageResult struct {
	Stage     LoopStage     `json:"stage"`
	Duration  time.Duration `json:"duration"`
	Items     int           `json:"items"`
	Error     string        `json:"error,omitempty"`
}

// CognitiveLoop implements the continuous Observe→Collect→...→Record cycle.
type CognitiveLoop struct {
	interval time.Duration
	logger   func(string, ...interface{})
}

// NewCognitiveLoop creates a cognitive loop with the given interval.
func NewCognitiveLoop(interval time.Duration, logger func(string, ...interface{})) *CognitiveLoop {
	if interval <= 0 {
		interval = 1 * time.Second
	}
	if logger == nil {
		logger = func(format string, args ...interface{}) {}
	}
	return &CognitiveLoop{
		interval: interval,
		logger:   logger,
	}
}

// Run executes the cognitive loop continuously until stopCh is closed.
func (cl *CognitiveLoop) Run(ctx context.Context, runtime *CognitiveRuntime) error {
	ticker := time.NewTicker(cl.interval)
	defer ticker.Stop()

	for {
		select {
		case <-runtime.stopCh:
			cl.logger("ccf: loop received stop signal")
			return nil
		case <-ctx.Done():
			cl.logger("ccf: loop context cancelled")
			return ctx.Err()
		case <-ticker.C:
			cl.logger("ccf: cognitive loop cycle starting")
			// Execute one cycle (non-blocking — errors are logged, not fatal)
			// Actual cycle execution happens via the runtime pipeline
		}
	}
}
