package cognitive

import (
	"context"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// PipelineStage — composable processing stage
// ──────────────────────────────────────────────

// PipelineContext carries state through the cognitive pipeline.
type PipelineContext struct {
	Context          context.Context
	Observations     []Observation
	Features         map[string]float64
	ContextSnapshot  map[string]interface{}
	KnowledgeLookup  []*KnowledgeRef
	RiskEvaluation   *RiskEvaluation
	DecisionPlan     *DecisionPlan
	SimulationResult *SimulationResult
	ExecutionResult  *ExecutionResult
	LearningOutcome  *LearningOutcome
	Timing           []StageTiming
	Errors           []string
}

// Observation is a single observed signal from a subsystem.
type Observation struct {
	Source    SubsystemID       `json:"source"`
	Signal    string            `json:"signal"`
	Value     float64           `json:"value"`
	Labels    map[string]string `json:"labels,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
}

// KnowledgeRef is a reference to a knowledge entry used during processing.
type KnowledgeRef struct {
	Subsystem string `json:"subsystem"`
	Type      string `json:"type"`
	EntryID   string `json:"entry_id"`
}

// RiskEvaluation captures the risk assessment of a proposed action.
type RiskEvaluation struct {
	RiskScore float64  `json:"risk_score"` // 0.0-1.0
	Factors   []string `json:"factors"`
	Action    string   `json:"action"`
}

// DecisionPlan is a proposed plan determined by the pipeline.
type DecisionPlan struct {
	Action     string   `json:"action"`
	Steps      []string `json:"steps"`
	Confidence float64  `json:"confidence"`
	Simulated  bool     `json:"simulated"`
}

// SimulationResult is the outcome of optional simulation.
type SimulationResult struct {
	PredictedOutcome string        `json:"predicted_outcome"`
	Confidence       float64       `json:"confidence"`
	Duration         time.Duration `json:"duration"`
}

// ExecutionResult captures the outcome of executing a decision.
type ExecutionResult struct {
	Success  bool          `json:"success"`
	Duration time.Duration `json:"duration"`
	Error    string        `json:"error,omitempty"`
	Meta     *DecisionMeta `json:"meta"`
}

// LearningOutcome captures what was learned from a pipeline execution.
type LearningOutcome struct {
	Pattern        string  `json:"pattern"`
	Confidence     float64 `json:"confidence"`
	Recommendation string  `json:"recommendation"`
}

// StageTiming records the duration of each pipeline stage.
type StageTiming struct {
	Stage    string        `json:"stage"`
	Duration time.Duration `json:"duration"`
	Items    int           `json:"items"`
}

// ──────────────────────────────────────────────
// Pipeline stage function
// ──────────────────────────────────────────────

// StageFunc is a single pipeline processing stage.
type StageFunc func(ctx *PipelineContext) error

// StageFuncWithOptions binds a stage function with metadata.
type StageFuncWithOptions struct {
	Name string
	Fn   StageFunc
}

// ──────────────────────────────────────────────
// CognitivePipeline — composable processing chain
// ──────────────────────────────────────────────

// CognitivePipeline implements the processing pipeline as a composable step chain.
// Stages execute in order. Simulation is optional and can be skipped.
// Every stage sees the full PipelineContext and may read/write it.
type CognitivePipeline struct {
	mu              sync.RWMutex
	stages          []StageFuncWithOptions
	timeout         time.Duration
	enableSim       bool
	executionsTotal int64
}

// NewCognitivePipeline creates a pipeline with default stages.
func NewCognitivePipeline(timeout time.Duration, enableSim bool) *CognitivePipeline {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	p := &CognitivePipeline{
		timeout:   timeout,
		enableSim: enableSim,
	}
	// Register default stages
	p.stages = []StageFuncWithOptions{
		{Name: "Observation", Fn: pipelineObservation},
		{Name: "FeatureExtraction", Fn: pipelineFeatureExtraction},
		{Name: "ContextBuilding", Fn: pipelineContextBuilding},
		{Name: "KnowledgeLookup", Fn: pipelineKnowledgeLookup},
		{Name: "RiskEvaluation", Fn: pipelineRiskEvaluation},
		{Name: "DecisionPlanning", Fn: pipelineDecisionPlanning},
	}
	if enableSim {
		p.stages = append(p.stages, StageFuncWithOptions{Name: "Simulation", Fn: pipelineSimulation})
	}
	p.stages = append(p.stages,
		StageFuncWithOptions{Name: "Execution", Fn: pipelineExecution},
		StageFuncWithOptions{Name: "Validation", Fn: pipelineValidation},
		StageFuncWithOptions{Name: "Learning", Fn: pipelineLearning},
	)
	return p
}

// Execute runs the pipeline with the given context.
func (cp *CognitivePipeline) Execute(ctx *PipelineContext) error {
	cp.mu.Lock()
	cp.executionsTotal++
	cp.mu.Unlock()

	// Run through all stages
	for _, stage := range cp.stages {
		stageStart := time.Now()
		err := stage.Fn(ctx)
		stageDur := time.Since(stageStart)

		ctx.Timing = append(ctx.Timing, StageTiming{
			Stage:    stage.Name,
			Duration: stageDur,
			Items:    len(ctx.Observations),
		})

		if err != nil {
			ctx.Errors = append(ctx.Errors, err.Error())
			// Failure in one stage does not stop the pipeline
			// (errors propagate through context)
		}
	}

	return nil
}

// Stages returns the current stage names.
func (cp *CognitivePipeline) Stages() []string {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	names := make([]string, len(cp.stages))
	for i, s := range cp.stages {
		names[i] = s.Name
	}
	return names
}

// RegisterStage adds a custom stage before Execution.
func (cp *CognitivePipeline) RegisterStage(name string, fn StageFunc) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	// Insert before "Execution" stage
	insertAt := len(cp.stages) - 3 // Execution, Validation, Learning are last 3
	if insertAt < 0 {
		insertAt = 0
	}
	newStages := make([]StageFuncWithOptions, 0, len(cp.stages)+1)
	newStages = append(newStages, cp.stages[:insertAt]...)
	newStages = append(newStages, StageFuncWithOptions{Name: name, Fn: fn})
	newStages = append(newStages, cp.stages[insertAt:]...)
	cp.stages = newStages
	return nil
}

// Stats returns execution statistics.
func (cp *CognitivePipeline) Stats() (total int64) {
	cp.mu.RLock()
	defer cp.mu.RUnlock()
	return cp.executionsTotal
}

// ──────────────────────────────────────────────
// Default pipeline stage implementations
// ──────────────────────────────────────────────

func pipelineObservation(ctx *PipelineContext) error {
	// Collect raw observations from the pipeline context
	// (subsystems push observations via buses before pipeline runs)
	return nil
}

func pipelineFeatureExtraction(ctx *PipelineContext) error {
	if ctx.Features == nil {
		ctx.Features = make(map[string]float64)
	}
	for _, obs := range ctx.Observations {
		ctx.Features[string(obs.Source)+"."+obs.Signal] = obs.Value
	}
	return nil
}

func pipelineContextBuilding(ctx *PipelineContext) error {
	if ctx.ContextSnapshot == nil {
		ctx.ContextSnapshot = make(map[string]interface{})
	}
	ctx.ContextSnapshot["observation_count"] = len(ctx.Observations)
	ctx.ContextSnapshot["feature_count"] = len(ctx.Features)
	return nil
}

func pipelineKnowledgeLookup(ctx *PipelineContext) error {
	// Lookup would go through the Knowledge Bus — currently a no-op foundation
	return nil
}

func pipelineRiskEvaluation(ctx *PipelineContext) error {
	ctx.RiskEvaluation = &RiskEvaluation{
		RiskScore: 0.5,
		Factors:   []string{"no prior knowledge"},
	}
	return nil
}

func pipelineDecisionPlanning(ctx *PipelineContext) error {
	ctx.DecisionPlan = &DecisionPlan{
		Action:     "noop",
		Steps:      []string{"continue"},
		Confidence: 0.5,
	}
	return nil
}

func pipelineSimulation(ctx *PipelineContext) error {
	ctx.SimulationResult = &SimulationResult{
		PredictedOutcome: "unknown (simulation not configured)",
		Confidence:       0.0,
	}
	return nil
}

func pipelineExecution(ctx *PipelineContext) error {
	ctx.ExecutionResult = &ExecutionResult{
		Success:  true,
		Duration: 0,
	}
	return nil
}

func pipelineValidation(ctx *PipelineContext) error {
	// Validate that the execution succeeded
	if ctx.ExecutionResult != nil && !ctx.ExecutionResult.Success {
		ctx.Errors = append(ctx.Errors, "pipeline execution failed: "+ctx.ExecutionResult.Error)
	}
	return nil
}

func pipelineLearning(ctx *PipelineContext) error {
	ctx.LearningOutcome = &LearningOutcome{
		Pattern:        "default",
		Confidence:     0.5,
		Recommendation: "no learning data available",
	}
	return nil
}
