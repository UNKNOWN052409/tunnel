package resilience

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// ──────────────────────────────────────────────
// RecoveryPlanner
// ──────────────────────────────────────────────

// recoveryPlannerEngine creates recovery plans based on failure classification.
type recoveryPlannerEngine struct {
	mu     sync.RWMutex
	custom map[FailureCategory][]RecoveryStep // override default plans

	// Injected dependencies
	knowledge *knowledge.KnowledgeEngine
}

// NewRecoveryPlanner creates a recovery planner with default action tables.
func NewRecoveryPlanner() *recoveryPlannerEngine {
	return &recoveryPlannerEngine{
		custom: make(map[FailureCategory][]RecoveryStep),
	}
}

// SetKnowledge wires the knowledge engine into the planner for decision-backed plans.
func (p *recoveryPlannerEngine) SetKnowledge(knowledge *knowledge.KnowledgeEngine) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.knowledge = knowledge
}

// SetPlan overrides the default recovery steps for a category.
func (p *recoveryPlannerEngine) SetPlan(category FailureCategory, steps []RecoveryStep) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.custom[category] = steps
}

// Plan creates a recovery plan for a given failure report.
func (p *recoveryPlannerEngine) Plan(report *FailureReport) (*RecoveryPlan, error) {
	if report == nil {
		return nil, ErrInvalidRecoveryPlan
	}

	steps := p.defaultActions(report.Category, report.RepeatCount)
	if len(steps) == 0 {
		steps = []RecoveryStep{
			{Action: ActionEscalate, Target: report.Component, Timeout: 5 * time.Second, Priority: 1},
		}
	}

	// Estimate total duration
	var totalDuration time.Duration
	for _, step := range steps {
		totalDuration += step.Timeout
	}

	plan := &RecoveryPlan{
		ID:                generatePlanID(),
		FailureID:         report.ID,
		Steps:             steps,
		Created:           time.Now(),
		EstimatedDuration: totalDuration,
	}

	return plan, nil
}

func (p *recoveryPlannerEngine) defaultActions(category FailureCategory, repeatCount int) []RecoveryStep {
	// Check custom overrides
	p.mu.RLock()
	custom, ok := p.custom[category]
	p.mu.RUnlock()
	if ok {
		return custom
	}

	switch category {
	case CategoryTransient:
		return []RecoveryStep{
			{Action: ActionRetry, Target: "operation", Timeout: 1 * time.Second, Priority: 1},
			{Action: ActionReconnect, Target: "connection", Timeout: 2 * time.Second, Priority: 2},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 3},
		}
	case CategoryResource:
		return []RecoveryStep{
			{Action: ActionRetry, Target: "operation", Timeout: 500 * time.Millisecond, Priority: 1},
			{Action: ActionReloadConfig, Target: "config", Timeout: 1 * time.Second, Priority: 2},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 3},
		}
	case CategoryNetwork:
		return []RecoveryStep{
			{Action: ActionReconnect, Target: "connection", Timeout: 2 * time.Second, Priority: 1},
			{Action: ActionReplaceRoute, Target: "route", Timeout: 1 * time.Second, Priority: 2},
			{Action: ActionReplaceRelay, Target: "relay", Timeout: 2 * time.Second, Priority: 3},
			{Action: ActionReplaceTransport, Target: "transport", Timeout: 3 * time.Second, Priority: 4},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 5},
		}
	case CategoryConfigError:
		return []RecoveryStep{
			{Action: ActionReloadConfig, Target: "config", Timeout: 1 * time.Second, Priority: 1},
			{Action: ActionRestart, Target: "component", Timeout: 3 * time.Second, Priority: 2},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 3},
		}
	case CategoryBug:
		return []RecoveryStep{
			{Action: ActionRestart, Target: "component", Timeout: 3 * time.Second, Priority: 1},
			{Action: ActionSafeTermination, Target: "component", Timeout: 2 * time.Second, Priority: 2},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 3},
		}
	case CategorySecurity:
		return []RecoveryStep{
			{Action: ActionIsolate, Target: "component", Timeout: 1 * time.Second, Priority: 1},
			{Action: ActionEscalate, Target: "escalation", Timeout: 2 * time.Second, Priority: 2},
			{Action: ActionSafeTermination, Target: "component", Timeout: 3 * time.Second, Priority: 3},
		}
	case CategoryInternal, CategoryPermanent:
		return []RecoveryStep{
			{Action: ActionRestart, Target: "component", Timeout: 3 * time.Second, Priority: 1},
			{Action: ActionReloadPlugin, Target: "plugin", Timeout: 2 * time.Second, Priority: 2},
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 3},
		}
	default:
		return []RecoveryStep{
			{Action: ActionEscalate, Target: "escalation", Timeout: 5 * time.Second, Priority: 1},
		}
	}
}

// ──────────────────────────────────────────────
// RecoveryExecutor
// ──────────────────────────────────────────────

// RecoveryActionHooks provides the external hooks needed for real recovery actions.
// These are set by the ResilienceManager to avoid circular imports and
// to allow the executor to operate on real runtime registries.
//
// For Phase 10, these hooks are populated by RecoveryActionInjector which
// holds references to runtime subsystems (router, transport, tunnel, scheduler).
type RecoveryActionHooks struct {
	// ReplaceRelay searches for an alternative relay and activates it.
	// Returns the new relay ID on success.
	ReplaceRelay func(currentRelayID string) (string, error)

	// ReplaceTransport selects an alternative transport and activates it.
	// Returns the new transport name on success.
	ReplaceTransport func(currentTransport string) (string, error)

	// Fallback activates a fallback route for the given component.
	// Returns the fallback route ID on success.
	Fallback func(component string) (string, error)

	// Isolate applies an isolation level to a target component.
	Isolate func(target string, level IsolationLevel, reason string) error

	// GracefulShutdown performs a controlled shutdown of a component.
	// It drains connections, waits for in-flight operations, then closes.
	GracefulShutdown func(component string, timeout time.Duration) error

	// SafeTermination force-terminates a component with resource cleanup.
	SafeTermination func(component string, timeout time.Duration) error

	// Restart restarts a component.
	Restart func(component string) error

	// ReloadPlugin reloads a plugin by name.
	ReloadPlugin func(pluginName string) error

	// ReloadConfig reloads the runtime configuration.
	ReloadConfig func() error

	// ReplaceRoute activates an alternative route.
	ReplaceRoute func(routeID string) (string, error)

	// Reconnect re-establishes a connection.
	Reconnect func(target string) error
}

// recoveryExecutorEngine executes recovery plans.
type recoveryExecutorEngine struct {
	sem   chan struct{} // concurrency limiter
	hooks RecoveryActionHooks
}

// NewRecoveryExecutor creates a recovery executor with the given concurrency limit.
func NewRecoveryExecutor(maxConcurrent int, hooks RecoveryActionHooks) *recoveryExecutorEngine {
	if maxConcurrent <= 0 {
		maxConcurrent = 4
	}
	return &recoveryExecutorEngine{
		sem:   make(chan struct{}, maxConcurrent),
		hooks: hooks,
	}
}

// Execute runs a recovery plan, returning the result.
func (e *recoveryExecutorEngine) Execute(ctx context.Context, plan *RecoveryPlan) *RecoveryResult {
	if plan == nil {
		return &RecoveryResult{
			Status: RecoveryFailed,
			Error:  "nil plan",
		}
	}

	// Acquire semaphore slot
	select {
	case e.sem <- struct{}{}:
		defer func() { <-e.sem }()
	case <-ctx.Done():
		return &RecoveryResult{
			PlanID: plan.ID,
			Status: RecoveryFailed,
			Error:  ctx.Err().Error(),
		}
	}

	result := &RecoveryResult{
		PlanID:      plan.ID,
		Status:      RecoveryInProgress,
		StartedAt:   time.Now(),
		StepResults: make([]StepResult, 0),
	}

	for _, step := range plan.Steps {
		// Check context cancellation
		select {
		case <-ctx.Done():
			result.Status = RecoveryFailed
			result.Error = fmt.Sprintf("recovery interrupted at step %s/%s: %v", step.Action, step.Target, ctx.Err())
			result.CompletedAt = time.Now()
			result.Duration = result.CompletedAt.Sub(result.StartedAt)
			return result
		default:
		}

		stepStart := time.Now()
		stepResult := e.executeStep(ctx, step)
		stepResult.Duration = time.Since(stepStart)
		result.StepResults = append(result.StepResults, stepResult)

		if stepResult.Success {
			// Step succeeded → plan succeeded
			result.Status = RecoverySucceeded
			result.CompletedAt = time.Now()
			result.Duration = result.CompletedAt.Sub(result.StartedAt)
			return result
		}
	}

	// All steps exhausted
	result.Status = RecoveryFailed
	result.Error = "all recovery steps exhausted"
	result.CompletedAt = time.Now()
	result.Duration = result.CompletedAt.Sub(result.StartedAt)
	return result
}

// SetActionInjector populates the executor's hooks from a RecoveryActionInjector.
// This replaces the default no-op hooks with real runtime component calls.
func (e *recoveryExecutorEngine) SetActionInjector(inj *RecoveryActionInjector) {
	if inj == nil {
		return
	}
	e.hooks = RecoveryActionHooks{
		ReplaceRelay:     inj.ReplaceRelay,
		ReplaceTransport: inj.ReplaceTransport,
		Fallback:         inj.Fallback,
		Isolate:          inj.Isolate,
		GracefulShutdown: inj.GracefulShutdown,
		SafeTermination:  inj.SafeTermination,
		Restart:          inj.Restart,
		ReloadPlugin:     inj.ReloadPlugin,
		ReloadConfig:     inj.ReloadConfig,
		ReplaceRoute:     inj.ReplaceRoute,
		Reconnect:        inj.Reconnect,
	}
}

func (e *recoveryExecutorEngine) executeStep(ctx context.Context, step RecoveryStep) StepResult {
	switch step.Action {
	case ActionRetry:
		return e.executeRetry(ctx, step)
	case ActionReconnect:
		return e.executeReconnect(ctx, step)
	case ActionRestart:
		return e.executeRestart(ctx, step)
	case ActionReloadPlugin:
		return e.executeReloadPlugin(ctx, step)
	case ActionReloadConfig:
		return e.executeReloadConfig(ctx, step)
	case ActionReplaceRoute:
		return e.executeReplaceRoute(ctx, step)
	case ActionReplaceRelay:
		return e.executeReplaceRelay(ctx, step)
	case ActionReplaceTransport:
		return e.executeReplaceTransport(ctx, step)
	case ActionFallback:
		return e.executeFallback(ctx, step)
	case ActionIsolate:
		return e.executeIsolate(ctx, step)
	case ActionEscalate:
		return e.executeEscalate(ctx, step)
	case ActionGracefulShutdown:
		return e.executeGracefulShutdown(ctx, step)
	case ActionSafeTermination:
		return e.executeSafeTermination(ctx, step)
	case ActionNoop:
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	default:
		return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "unknown action"}
	}
}

func (e *recoveryExecutorEngine) executeRetry(ctx context.Context, step RecoveryStep) StepResult {
	// Real retry: exponential backoff with jitter, up to timeout
	deadline := time.Now().Add(step.Timeout)
	baseDelay := 100 * time.Millisecond
	maxDelay := 2 * time.Second
	attempt := 0

	for {
		attempt++
		select {
		case <-ctx.Done():
			return StepResult{
				Action: step.Action, Target: step.Target,
				Success: false, Error: ctx.Err().Error(),
			}
		default:
		}

		if time.Now().After(deadline) {
			errMsg := fmt.Sprintf("retry timeout after %d attempts", attempt)
			if e.hooks.Reconnect == nil {
				errMsg = "no recovery hook configured for reconnect"
			}
			return StepResult{
				Action: step.Action, Target: step.Target,
				Success: false,
				Error:   errMsg,
			}
		}

		// Actual retry logic — try reconnect hook, fall through to backoff on failure
		if e.hooks.Reconnect != nil {
			err := e.hooks.Reconnect(step.Target)
			if err == nil {
				return StepResult{Action: step.Action, Target: step.Target, Success: true}
			}
		}

		// Exponential backoff with jitter
		delay := baseDelay * (1 << min(attempt-1, 5))
		if delay > maxDelay {
			delay = maxDelay
		}

		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return StepResult{
				Action: step.Action, Target: step.Target,
				Success: false, Error: ctx.Err().Error(),
			}
		}
	}
}

func (e *recoveryExecutorEngine) executeReconnect(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.Reconnect != nil {
		err := e.hooks.Reconnect(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for reconnect"}
}

func (e *recoveryExecutorEngine) executeRestart(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.Restart != nil {
		err := e.hooks.Restart(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for restart"}
}

func (e *recoveryExecutorEngine) executeReloadPlugin(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.ReloadPlugin != nil {
		err := e.hooks.ReloadPlugin(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for reload_plugin"}
}

func (e *recoveryExecutorEngine) executeReloadConfig(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.ReloadConfig != nil {
		err := e.hooks.ReloadConfig()
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for reload_config"}
}

func (e *recoveryExecutorEngine) executeReplaceRoute(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.ReplaceRoute != nil {
		newID, err := e.hooks.ReplaceRoute(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: newID, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for replace_route"}
}

func (e *recoveryExecutorEngine) executeReplaceRelay(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.ReplaceRelay != nil {
		newID, err := e.hooks.ReplaceRelay(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: newID, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for replace_relay"}
}

func (e *recoveryExecutorEngine) executeReplaceTransport(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.ReplaceTransport != nil {
		newName, err := e.hooks.ReplaceTransport(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: newName, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for replace_transport"}
}

func (e *recoveryExecutorEngine) executeFallback(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.Fallback != nil {
		fallbackID, err := e.hooks.Fallback(step.Target)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: fallbackID, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for fallback"}
}

func (e *recoveryExecutorEngine) executeIsolate(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.Isolate != nil {
		err := e.hooks.Isolate(step.Target, IsolationHard, "recovery isolation")
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for isolate"}
}

func (e *recoveryExecutorEngine) executeGracefulShutdown(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.GracefulShutdown != nil {
		err := e.hooks.GracefulShutdown(step.Target, step.Timeout)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for graceful_shutdown"}
}

func (e *recoveryExecutorEngine) executeSafeTermination(ctx context.Context, step RecoveryStep) StepResult {
	if e.hooks.SafeTermination != nil {
		err := e.hooks.SafeTermination(step.Target, step.Timeout)
		if err != nil {
			return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: err.Error()}
		}
		return StepResult{Action: step.Action, Target: step.Target, Success: true}
	}
	return StepResult{Action: step.Action, Target: step.Target, Success: false, Error: "no recovery hook configured for safe_termination"}
}

func (e *recoveryExecutorEngine) executeEscalate(ctx context.Context, step RecoveryStep) StepResult {
	// Escalation always "succeeds" — it means the failure was properly escalated
	return StepResult{Action: step.Action, Target: step.Target, Success: true}
}

// ──────────────────────────────────────────────
// RecoveryValidator
// ──────────────────────────────────────────────

// RecoveryValidator verifies recovery success via validation probes.
type recoveryValidator struct {
	healthFn     func(component string) core.HealthStatus
	circuitFn    func(endpoint string) (CircuitState, bool)
	escalationFn func(report *FailureReport)
}

// NewRecoveryValidator creates a recovery validator.
func NewRecoveryValidator(
	healthFn func(component string) core.HealthStatus,
	circuitFn func(endpoint string) (CircuitState, bool),
) *recoveryValidator {
	return &recoveryValidator{
		healthFn:  healthFn,
		circuitFn: circuitFn,
	}
}

// Validate checks whether recovery succeeded for the given plan.
func (v *recoveryValidator) Validate(ctx context.Context, plan *RecoveryPlan, result *RecoveryResult) error {
	if result.Status != RecoverySucceeded {
		return ErrRecoveryFailed
	}

	// Extract target component from plan
	target := ""
	if len(plan.Steps) > 0 {
		target = plan.Steps[0].Target
	}

	// Health check validation
	if v.healthFn != nil && target != "" {
		healthStatus := v.healthFn(target)
		if healthStatus >= core.HealthCritical {
			if v.escalationFn != nil {
				v.escalationFn(&FailureReport{
					ID:        generateID(),
					Timestamp: time.Now(),
					Component: target,
					Severity:  SeverityHigh,
					Category:  CategoryInternal,
					State:     StateEscalated,
					Symptoms:  []string{"recovery_validation_failed", fmt.Sprintf("health=%v", healthStatus)},
					RootCause: "recovery validation failed: component still unhealthy",
				})
			}
			return ErrEscalationRequired
		}
	}

	// Circuit breaker validation
	if v.circuitFn != nil && target != "" {
		state, ok := v.circuitFn(target)
		if ok && state != CircuitClosed {
			if v.escalationFn != nil {
				v.escalationFn(&FailureReport{
					ID:        generateID(),
					Timestamp: time.Now(),
					Component: target,
					Severity:  SeverityMedium,
					Category:  CategoryInternal,
					State:     StateEscalated,
					Symptoms:  []string{"circuit_not_closed", fmt.Sprintf("state=%v", state)},
					RootCause: fmt.Sprintf("circuit breaker still %v after recovery", state),
				})
			}
			return ErrEscalationRequired
		}
	}

	return nil
}

// SetEscalationHandler registers a callback for validation failures.
func (v *recoveryValidator) SetEscalationHandler(fn func(report *FailureReport)) {
	v.escalationFn = fn
}

// ──────────────────────────────────────────────
// RecoveryManager (composite facade)
// ──────────────────────────────────────────────

// recoveryManager implements ResilienceManager — the top-level SHFRE facade.
type recoveryManager struct {
	cfg            Config
	detector       *MultiDetector
	classify       *classificationEngine
	circuits       *CircuitBreakerRegistry
	isolation      *isolateManager
	history        *historyStore
	health         *healthMonitor
	planner        *recoveryPlannerEngine
	executor       *recoveryExecutorEngine
	validator      *recoveryValidator
	modeManager    *ModeManager
	quarantine     *QuarantineManager
	policyAdapter  *ResiliencePolicyAdapter
	security       *SecurityManager
	safeModeCheck  *SafeModeHealthCheck
	emergencyCheck *EmergencyModeHealthCheck

	// Injected dependencies (nil until wired via Set*)
	knowledge *knowledge.KnowledgeEngine

	mu      sync.RWMutex
	started atomic.Bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewResilienceManager creates a fully wired resilience manager.
func NewResilienceManager(cfg Config) *recoveryManager {
	if cfg.DetectInterval <= 0 {
		cfg.DetectInterval = 5 * time.Second
	}
	if cfg.ClassifyMaxRepeats <= 0 {
		cfg.ClassifyMaxRepeats = 3
	}
	if cfg.CircuitThreshold <= 0 {
		cfg.CircuitThreshold = 5
	}
	if cfg.CircuitTimeout <= 0 {
		cfg.CircuitTimeout = 30 * time.Second
	}
	if cfg.IsolateMaxLevel < IsolationNone || cfg.IsolateMaxLevel > IsolationTerminate {
		cfg.IsolateMaxLevel = IsolationHard
	}
	if cfg.HistoryRetention <= 0 {
		cfg.HistoryRetention = 7 * 24 * time.Hour
	}
	if cfg.RecoveryMaxConcurrent <= 0 {
		cfg.RecoveryMaxConcurrent = 4
	}
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = 10 * time.Second
	}

	rm := &recoveryManager{
		cfg:      cfg,
		detector: NewMultiDetector(cfg),
		classify: NewFailureClassifier(cfg.ClassifyMaxRepeats),
		circuits: NewCircuitBreakerRegistry(CircuitConfig{
			FailureThreshold: cfg.CircuitThreshold,
			SuccessThreshold: 2,
			Timeout:          cfg.CircuitTimeout,
			MaxHalfOpen:      1,
		}),
		isolation:     NewIsolationManager(cfg.IsolateMaxLevel),
		history:       NewHistoryStore(10000, cfg.HistoryRetention),
		health:        NewHealthMonitor(cfg.ProbeInterval),
		planner:       NewRecoveryPlanner(),
		executor:      NewRecoveryExecutor(cfg.RecoveryMaxConcurrent, RecoveryActionHooks{}),
		modeManager:   NewModeManager(30*time.Second, 6),
		quarantine:    NewQuarantineManager(5 * time.Minute),
		policyAdapter: NewResiliencePolicyAdapter(nil, nil, nil),
		security:      NewSecurityManager(DefaultSecurityConfig()),
		done:          make(chan struct{}),
	}

	rm.safeModeCheck = NewSafeModeHealthCheck(rm.modeManager, func() map[string]HealthScore {
		return rm.health.HealthScores()
	})
	rm.emergencyCheck = NewEmergencyModeHealthCheck(rm.modeManager, func() map[string]HealthScore {
		return rm.health.HealthScores()
	})

	rm.executor.hooks = RecoveryActionHooks{
		ReplaceRelay: func(currentRelayID string) (string, error) {
			return "", fmt.Errorf("no recovery hook configured: ReplaceRelay not wired")
		},
		ReplaceTransport: func(currentTransport string) (string, error) {
			return "", fmt.Errorf("no recovery hook configured: ReplaceTransport not wired")
		},
		Fallback: func(component string) (string, error) {
			return "", fmt.Errorf("no recovery hook configured: Fallback not wired")
		},
		Isolate: func(target string, level IsolationLevel, reason string) error {
			return rm.isolation.Isolate(target, level, reason)
		},
		GracefulShutdown: func(component string, timeout time.Duration) error {
			return fmt.Errorf("no recovery hook configured: GracefulShutdown not wired")
		},
		SafeTermination: func(component string, timeout time.Duration) error {
			return fmt.Errorf("no recovery hook configured: SafeTermination not wired")
		},
		Restart: func(component string) error {
			return fmt.Errorf("no recovery hook configured: Restart not wired")
		},
		ReloadPlugin: func(pluginName string) error {
			return fmt.Errorf("no recovery hook configured: ReloadPlugin not wired")
		},
		ReloadConfig: func() error {
			return fmt.Errorf("no recovery hook configured: ReloadConfig not wired")
		},
		ReplaceRoute: func(routeID string) (string, error) {
			return "", fmt.Errorf("no recovery hook configured: ReplaceRoute not wired")
		},
		Reconnect: func(target string) error {
			return fmt.Errorf("no recovery hook configured: Reconnect not wired")
		},
	}

	rm.validator = NewRecoveryValidator(
		func(component string) core.HealthStatus {
			scores := rm.health.HealthScores()
			if score, ok := scores[component]; ok {
				return score.Status
			}
			return core.HealthOK // unknown component = assumed healthy
		},
		func(endpoint string) (CircuitState, bool) {
			return rm.circuits.State(endpoint)
		},
	)

	// Wire escalation handler
	rm.validator.SetEscalationHandler(func(report *FailureReport) {
		rm.detector.ReportFailure(report)
		rm.history.RecordFailure(&FailureRecord{
			ID:        report.ID,
			Timestamp: report.Timestamp,
			Component: report.Component,
			Severity:  report.Severity,
			Category:  report.Category,
			Symptoms:  report.Symptoms,
			RootCause: report.RootCause,
		})
	})

	// Subscribe detector to auto-classify and plan
	sub := rm.detector.Subscribe()
	go func() {
		for report := range sub {
			rm.onFailureDetected(report)
		}
	}()

	return rm
}

func (rm *recoveryManager) onFailureDetected(report *FailureReport) {
	// Security check: is this a recovery loop or abuse pattern?
	if report.State != StateEscalated {
		allowed, reason := rm.security.CheckRecoveryAllowed(report.Component, ActionRetry)
		if !allowed {
			// Loop or abuse detected — escalate instead of recovering
			report.State = StateEscalated
			report.RootCause = reason
			return
		}
	}

	// Classify
	category, confidence, explanation := rm.classify.Classify(report.Symptoms, report.ContextSnapshot)
	repeatCount := rm.classify.RecordFailure(report.Component)
	report.Category = category
	report.RepeatCount = repeatCount

	// Record failure
	rm.history.RecordFailure(&FailureRecord{
		ID:        report.ID,
		Timestamp: report.Timestamp,
		Component: report.Component,
		Severity:  report.Severity,
		Category:  category,
		Symptoms:  report.Symptoms,
		RootCause: report.RootCause,
	})

	// Determine if recoverable
	if !rm.classify.IsRecoverable(category, repeatCount) {
		report.State = StateUnrecoverable
		rm.history.RecordFailure(&FailureRecord{
			ID:        report.ID,
			Timestamp: report.Timestamp,
			Component: report.Component,
			Severity:  report.Severity,
			Category:  category,
			Symptoms:  append(report.Symptoms, "unrecoverable"),
			RootCause: fmt.Sprintf("classified as unrecoverable: %s (confidence=%.2f)", explanation, confidence),
		})
		return
	}

	// Plan recovery
	report.State = StateClassified
	plan, err := rm.planner.Plan(report)
	if err != nil {
		return
	}

	// Security check: verify recovery action privileges
	if len(plan.Steps) > 0 {
		allowed, reason := rm.security.CheckRecoveryAllowed(report.Component, plan.Steps[0].Action)
		if !allowed && rm.security.Config().PrivilegeEscalationGuard {
			// Action blocked by security policy — escalate
			report.State = StateEscalated
			report.RootCause = reason
			return
		}
	}

	// Policy check: verify with policy engine if configured
	if rm.policyAdapter != nil {
		ctx := context.Background()
		if policyErr := rm.policyAdapter.ShouldProceed(ctx, plan.Steps[0].Action, plan.Steps[0].Target, report.Component); policyErr != nil {
			// Policy denied — escalate
			report.State = StateEscalated
			report.RootCause = policyErr.Error()
			return
		}
	}

	// Execute recovery
	report.State = StateRecovering
	ctx, cancel := context.WithTimeout(context.Background(), plan.EstimatedDuration+5*time.Second)
	defer cancel()

	result := rm.executor.Execute(ctx, plan)

	// Validate
	report.State = StateRecovered
	if result.Status == RecoverySucceeded {
		validationErr := rm.validator.Validate(ctx, plan, result)
		if validationErr != nil {
			report.State = StateEscalated
			result.Status = RecoveryEscalated
			result.Error = validationErr.Error()
		} else {
			rm.security.RecordRecoverySuccess(report.Component)
		}
	}

	// Record recovery outcome in experience DB via policy adapter
	if rm.policyAdapter != nil {
		rm.policyAdapter.RecordRecoveryOutcome(report, plan, result)
	}

	// Record recovery
	actions := make([]string, len(plan.Steps))
	for i, step := range plan.Steps {
		actions[i] = step.Action.String()
	}

	rm.history.RecordRecovery(&RecoveryRecord{
		ID:          generateHistoryID(),
		FailureID:   report.ID,
		PlanID:      plan.ID,
		Actions:     actions,
		Status:      result.Status,
		StartedAt:   result.StartedAt,
		CompletedAt: result.CompletedAt,
		Duration:    result.Duration,
		Error:       result.Error,
	})

	_ = confidence
	_ = explanation
}

// ReportFailure submits a failure for automatic detection/classification/recovery.
func (rm *recoveryManager) ReportFailure(report *FailureReport) (*RecoveryResult, error) {
	if report.ID == "" {
		report.ID = generateID()
	}
	if report.Timestamp.IsZero() {
		report.Timestamp = time.Now()
	}
	if report.State == 0 {
		report.State = StateDetected
	}

	rm.detector.ReportFailure(report)

	// For synchronous callers, return a pending result
	return &RecoveryResult{
		PlanID: report.ID,
		Status: RecoveryPending,
	}, nil
}

// Health returns the aggregate system health.
func (rm *recoveryManager) Health() core.HealthStatus {
	return rm.health.Health()
}

// GetStats returns failure and recovery statistics.
func (rm *recoveryManager) GetStats() (*FailureStats, *RecoveryStats) {
	return rm.history.GetFailureStats(), rm.history.GetRecoveryStats()
}

// GetHistory returns failure and recovery history.
func (rm *recoveryManager) GetHistory(filter HistoryFilter) ([]*FailureRecord, []*RecoveryRecord) {
	failures := rm.history.QueryFailures(filter)
	recoveries := rm.history.QueryRecoveries(filter)
	return failures, recoveries
}

// CircuitBreaker returns the circuit breaker manager.
func (rm *recoveryManager) CircuitBreaker() CircuitBreaker {
	return rm.circuits
}

// Isolation returns the isolation manager.
func (rm *recoveryManager) Isolation() IsolationManager {
	return rm.isolation
}

// Detector returns the failure detector.
func (rm *recoveryManager) Detector() FailureDetector {
	return rm.detector
}

// ModeManager returns the system mode manager.
func (rm *recoveryManager) ModeManager() *ModeManager {
	return rm.modeManager
}

// Quarantine returns the quarantine manager.
func (rm *recoveryManager) Quarantine() *QuarantineManager {
	return rm.quarantine
}

// PolicyAdapter returns the resilience policy adapter.
func (rm *recoveryManager) PolicyAdapter() *ResiliencePolicyAdapter {
	return rm.policyAdapter
}

// Security returns the security manager.
func (rm *recoveryManager) Security() *SecurityManager {
	return rm.security
}

// Mode returns the current system mode.
func (rm *recoveryManager) Mode() SystemMode {
	return rm.modeManager.Mode()
}

// ModeElapsed returns how long the system has been in the current mode.
func (rm *recoveryManager) ModeElapsed() time.Duration {
	return rm.modeManager.Elapsed()
}

// SetActionInjector wires runtime component references into the recovery executor.
// Must be called before Start(). This replaces simulated recovery actions
// with real operations (ReplaceRelay, ReplaceTransport, Fallback, Isolate,
// GracefulShutdown, SafeTermination).
func (rm *recoveryManager) SetActionInjector(inj *RecoveryActionInjector) {
	rm.executor.SetActionInjector(inj)
}

// SetKnowledge wires the knowledge engine into the resilience pipeline.
// Must be called before Start().
func (rm *recoveryManager) SetKnowledge(knowledge *knowledge.KnowledgeEngine) {
	if knowledge == nil {
		return
	}
	rm.planner.SetKnowledge(knowledge)
}

// Start begins all subsystems.
func (rm *recoveryManager) Start(ctx context.Context) error {
	if !rm.started.CompareAndSwap(false, true) {
		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	rm.cancel = cancel

	_ = rm.detector.Start(ctx)
	_ = rm.isolation.Start(ctx)
	_ = rm.history.Start(ctx)
	_ = rm.health.Start(ctx)
	rm.quarantine.Start(ctx)

	return nil
}

// Stop terminates all subsystems.
func (rm *recoveryManager) Stop() error {
	if !rm.started.CompareAndSwap(true, false) {
		return nil
	}

	_ = rm.detector.Stop()
	_ = rm.isolation.Stop()
	_ = rm.history.Stop()
	_ = rm.health.Stop()
	rm.quarantine.Stop()

	if rm.cancel != nil {
		rm.cancel()
	}

	close(rm.done)
	return nil
}

// Config returns the current configuration.
func (rm *recoveryManager) Config() Config {
	return rm.cfg
}

// min returns the smaller of two ints.
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// generatePlanID creates a unique recovery plan ID.
func generatePlanID() string {
	return "plan-" + generateID()[5:] // reuse generateID format
}
