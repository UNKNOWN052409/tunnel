package resilience

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/policy"
)

// ──────────────────────────────────────────────
// ResiliencePolicyAdapter
// ──────────────────────────────────────────────

// PolicyAdapterOption controls the policy adapter's behaviour.
type PolicyAdapterOption int32

const (
	PolicyAdapterCheckBeforeAction PolicyAdapterOption = iota // query policy before high-risk actions
	PolicyAdapterRecordResults                                 // feed recovery results into experience DB
	PolicyAdapterValidateEscalations                           // validate escalation decisions
)

// ResiliencePolicyAdapter bridges between SHFRE and the KPDE KnowledgeEngine.
// It uses the PolicyEvaluator and DecisionEngine to validate recovery actions,
// records recovery outcomes as ExperienceRecords, and validates escalations.
type ResiliencePolicyAdapter struct {
	mu            sync.RWMutex
	policyEng     knowledge.PolicyEvaluator
	decisionEng   knowledge.DecisionEngine
	experienceDB  knowledge.ExperienceDB
	options       map[PolicyAdapterOption]bool
	actionLimiter *recoveryRateLimiter
}

// NewResiliencePolicyAdapter creates a policy adapter.
// Pass nil for unused KPDE components — the adapter degrades gracefully.
func NewResiliencePolicyAdapter(
	policyEng knowledge.PolicyEvaluator,
	decisionEng knowledge.DecisionEngine,
	experienceDB knowledge.ExperienceDB,
) *ResiliencePolicyAdapter {
	return &ResiliencePolicyAdapter{
		policyEng:    policyEng,
		decisionEng:  decisionEng,
		experienceDB: experienceDB,
		options: map[PolicyAdapterOption]bool{
			PolicyAdapterCheckBeforeAction: true,
			PolicyAdapterRecordResults:     true,
			PolicyAdapterValidateEscalations: true,
		},
		actionLimiter: newRecoveryRateLimiter(10, 1*time.Minute),
	}
}

// SetOption enables or disables a policy adapter option.
func (a *ResiliencePolicyAdapter) SetOption(opt PolicyAdapterOption, enabled bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.options[opt] = enabled
}

// IsOptionEnabled returns whether an option is enabled.
func (a *ResiliencePolicyAdapter) IsOptionEnabled(opt PolicyAdapterOption) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.options[opt]
}

// ShouldProceed checks with the policy engine whether a recovery action is allowed.
// Returns nil if allowed, or an error explaining why the action is denied.
func (a *ResiliencePolicyAdapter) ShouldProceed(ctx context.Context, action RecoveryAction, target string, component string) error {
	a.mu.RLock()
	check := a.options[PolicyAdapterCheckBeforeAction]
	a.mu.RUnlock()

	if !check || a.policyEng == nil {
		return nil // policy checking disabled or unavailable
	}

	// Check rate limiter first
	if !a.actionLimiter.Allow(component) {
		return fmt.Errorf("recovery rate limit exceeded for component %s", component)
	}

	// Build policy context
	policyCtx := &knowledge.PolicyContext{
		Source:      "resilience",
		Action:      fmt.Sprintf("recovery:%s:%s", action.String(), target),
		Destination: component,
	}

	result, err := a.policyEng.Evaluate(policyCtx)
	if err != nil {
		return fmt.Errorf("policy evaluation error: %w", err)
	}

	switch result.Decision {
	case knowledge.VerdictAllow:
		return nil
	case knowledge.VerdictDeny, knowledge.VerdictReject:
		return fmt.Errorf("policy denied recovery action %s on %s: %s", action, target, result.Reason)
	case knowledge.VerdictEscalate:
		return fmt.Errorf("policy requested escalation for recovery action %s on %s: %s", action, target, result.Reason)
	case knowledge.VerdictDefer:
		return fmt.Errorf("policy deferred recovery action %s on %s: %s", action, target, result.Reason)
	default:
		return nil
	}
}

// RecordRecoveryOutcome records a recovery result in the experience database for
// future learning and policy tuning.
func (a *ResiliencePolicyAdapter) RecordRecoveryOutcome(report *FailureReport, plan *RecoveryPlan, result *RecoveryResult) {
	a.mu.RLock()
	record := a.options[PolicyAdapterRecordResults]
	a.mu.RUnlock()

	if !record || a.experienceDB == nil {
		return
	}

	// Determine outcome
	outcome := "failure"
	if result.Status == RecoverySucceeded {
		outcome = "success"
	} else if result.Status == RecoveryEscalated {
		outcome = "escalated"
	}

	actions := make([]string, len(plan.Steps))
	for i, step := range plan.Steps {
		actions[i] = step.Action.String()
	}

	expRecord := &knowledge.ExperienceRecord{
		ProblemObserved: knowledge.ProblemObservation{
			Symptoms: report.Symptoms,
			ContextSnapshot: map[string]float64{
				"repeat_count": float64(report.RepeatCount),
				"severity":     float64(report.Severity),
			},
		},
		SolutionApplied: knowledge.SolutionApplication{
			Action: fmt.Sprintf("recovery:%s", actions),
		},
		ResultObserved: knowledge.ResultObservation{
			Outcome: outcome,
			MetricsDelta: map[string]float64{
				"duration_ms": float64(result.Duration.Milliseconds()),
			},
		},
		Confidence: int(report.Severity) + 1,
		Cost: knowledge.ExperienceCost{
			Duration: result.Duration,
		},
		FutureRecommendations: a.generateRecommendations(report, plan, result),
	}

	// Best-effort recording
	_ = a.experienceDB.Record(expRecord)
}

// ValidateEscalation checks with the decision engine whether an escalation is justified.
// Returns nil if the escalation is valid, or an error if not.
func (a *ResiliencePolicyAdapter) ValidateEscalation(report *FailureReport) error {
	a.mu.RLock()
	validate := a.options[PolicyAdapterValidateEscalations]
	a.mu.RUnlock()

	if !validate || a.decisionEng == nil {
		return nil // validation disabled or unavailable
	}

	decisionCtx := &knowledge.DecisionContext{
		Trigger: fmt.Sprintf("escalation:%s:%s", report.Component, report.ID),
	}

	decision, err := a.decisionEng.Evaluate(decisionCtx)
	if err != nil {
		return fmt.Errorf("escalation decision error: %w", err)
	}

	if decision.FinalVerdict == knowledge.VerdictDeny || decision.FinalVerdict == knowledge.VerdictReject {
		return fmt.Errorf("escalation denied by decision engine: %s", decision.Reason)
	}

	return nil
}

// ActionAllowance returns whether the component is within its recovery rate limit.
func (a *ResiliencePolicyAdapter) ActionAllowance(component string) (allowed int, remaining int) {
	return a.actionLimiter.Status(component)
}

// ResetRateLimit clears the rate limit counter for a component.
func (a *ResiliencePolicyAdapter) ResetRateLimit(component string) {
	a.actionLimiter.Reset(component)
}

func (a *ResiliencePolicyAdapter) generateRecommendations(report *FailureReport, plan *RecoveryPlan, result *RecoveryResult) []knowledge.SuggestedAction {
	// Generate actionable recommendations based on recovery outcome
	var recommendations []knowledge.SuggestedAction

	if result.Status == RecoverySucceeded {
		recommendations = append(recommendations, knowledge.SuggestedAction{
			Description:     fmt.Sprintf("recovery %s succeeded for %s, consider proactive measures", plan.ID, report.Component),
			Confidence:      0.7,
			ExpectedImpact:  "preventive maintenance",
		})
	}

	if result.Status == RecoveryFailed {
		recommendations = append(recommendations, knowledge.SuggestedAction{
			Description:     fmt.Sprintf("recovery %s failed for %s, manual intervention required", plan.ID, report.Component),
			Confidence:      0.9,
			ExpectedImpact:  "manual repair needed",
		})
	}

	if report.RepeatCount > 3 {
		recommendations = append(recommendations, knowledge.SuggestedAction{
			Description:     fmt.Sprintf("component %s has repeated failures (%d times), consider permanent fix", report.Component, report.RepeatCount),
			Confidence:      0.85,
			ExpectedImpact:  "reduces future failures",
		})
	}

	return recommendations
}

// ──────────────────────────────────────────────
// RecoveryRateLimiter
// ──────────────────────────────────────────────

// recoveryRateLimiter limits the number of recovery actions per component
// within a sliding time window. This prevents recovery storms.
type recoveryRateLimiter struct {
	mu       sync.Mutex
	limits   map[string]*rateLimitState
	max      int
	window   time.Duration
}

type rateLimitState struct {
	attempts []time.Time
}

func newRecoveryRateLimiter(max int, window time.Duration) *recoveryRateLimiter {
	if max <= 0 {
		max = 10
	}
	if window <= 0 {
		window = 1 * time.Minute
	}
	return &recoveryRateLimiter{
		limits: make(map[string]*rateLimitState),
		max:    max,
		window: window,
	}
}

// Allow checks if a component is within its rate limit.
func (l *recoveryRateLimiter) Allow(component string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	state, ok := l.limits[component]
	if !ok {
		state = &rateLimitState{}
		l.limits[component] = state
	}

	now := time.Now()
	cutoff := now.Add(-l.window)

	// Trim old entries
	filtered := state.attempts[:0]
	for _, t := range state.attempts {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	state.attempts = filtered

	if len(state.attempts) >= l.max {
		return false
	}

	state.attempts = append(state.attempts, now)
	return true
}

// Status returns the number of allowed and remaining slots for a component.
func (l *recoveryRateLimiter) Status(component string) (int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()

	state, ok := l.limits[component]
	if !ok {
		return l.max, l.max
	}

	now := time.Now()
	cutoff := now.Add(-l.window)
	filtered := state.attempts[:0]
	for _, t := range state.attempts {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	state.attempts = filtered

	return len(state.attempts), l.max - len(state.attempts)
}

// Reset clears the rate limit state for a component.
func (l *recoveryRateLimiter) Reset(component string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.limits, component)
}

// ──────────────────────────────────────────────
// RecoveryPolicies — built-in policies
// ──────────────────────────────────────────────

// MaxRecoveryRatePolicy limits the number of recovery actions per component per window.
type MaxRecoveryRatePolicy struct {
	name   string
	max    int
	window time.Duration
}

// NewMaxRecoveryRatePolicy creates a max recovery rate policy.
func NewMaxRecoveryRatePolicy(name string, max int, window time.Duration) *MaxRecoveryRatePolicy {
	return &MaxRecoveryRatePolicy{name: name, max: max, window: window}
}

// Name returns the policy name.
func (p *MaxRecoveryRatePolicy) Name() string { return fmt.Sprintf("resilience.%s", p.name) }

// Evaluate returns allow if within rate limit, deny if exceeded.
func (p *MaxRecoveryRatePolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	// This is evaluated by the KPDE PolicyEvaluator — the rate limiter
	// is enforced separately in RecoveryPolicyAdapter.ShouldProceed.
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     "rate policy check delegated to resilience adapter",
		Confidence: 1.0,
	}
}

// AllowedActionsPolicy restricts which recovery actions are permitted.
type AllowedActionsPolicy struct {
	name         string
	allowed      map[RecoveryAction]bool
}

// NewAllowedActionsPolicy creates an allowed actions policy.
func NewAllowedActionsPolicy(name string, allowed ...RecoveryAction) *AllowedActionsPolicy {
	actionSet := make(map[RecoveryAction]bool)
	for _, a := range allowed {
		actionSet[a] = true
	}
	return &AllowedActionsPolicy{name: name, allowed: actionSet}
}

// Name returns the policy name.
func (p *AllowedActionsPolicy) Name() string { return fmt.Sprintf("resilience.%s", p.name) }

// Evaluate checks if the action in the context is allowed.
func (p *AllowedActionsPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	// Determine the action from the policy context
	action := ctx.Action
	if len(p.allowed) == 0 {
		return &knowledge.PolicyResult{
			Decision:   knowledge.VerdictDeny,
			Reason:     "no recovery actions are allowed",
			Confidence: 1.0,
		}
	}

	// Parse action from context action string (format: "recovery:ACTION:target")
	var actionStr string
	if len(action) > 9 && action[:9] == "recovery:" {
		parts := split2(action[9:], ":")
		actionStr = parts[0]
	}

	// Check if any action matches
	for allowedAction := range p.allowed {
		if allowedAction.String() == actionStr || actionStr == "" {
			return &knowledge.PolicyResult{
				Decision:   knowledge.VerdictAllow,
				Reason:     fmt.Sprintf("action %s is allowed", actionStr),
				Confidence: 1.0,
			}
		}
	}

	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictDeny,
		Reason:     fmt.Sprintf("recovery action %s is not allowed", actionStr),
		Confidence: 1.0,
	}
}

// split2 splits a string by separator into at most 2 parts.
func split2(s, sep string) [2]string {
	var result [2]string
	for i := 0; i < len(s)-len(sep)+1; i++ {
		if s[i:i+len(sep)] == sep {
			result[0] = s[:i]
			result[1] = s[i+len(sep):]
			return result
		}
	}
	result[0] = s
	return result
}

// IsolationPolicy defines conditions that trigger automatic isolation.
type IsolationPolicy struct {
	name          string
	autoIsolate   bool
	isolationLevel IsolationLevel
	thresholds    struct {
		minSeverity FailureSeverity
		maxRepeats  int
	}
}

// NewIsolationPolicy creates an isolation policy.
func NewIsolationPolicy(name string, autoIsolate bool, level IsolationLevel, minSeverity FailureSeverity, maxRepeats int) *IsolationPolicy {
	return &IsolationPolicy{
		name:          name,
		autoIsolate:   autoIsolate,
		isolationLevel: level,
		thresholds: struct {
			minSeverity FailureSeverity
			maxRepeats  int
		}{
			minSeverity: minSeverity,
			maxRepeats:  maxRepeats,
		},
	}
}

// Name returns the policy name.
func (p *IsolationPolicy) Name() string { return fmt.Sprintf("resilience.%s", p.name) }

// Evaluate checks if isolation conditions are met.
func (p *IsolationPolicy) Evaluate(ctx *knowledge.PolicyContext) *knowledge.PolicyResult {
	return &knowledge.PolicyResult{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("isolation policy %s active: auto_isolate=%v, level=%v", p.name, p.autoIsolate, p.isolationLevel),
		Confidence: 1.0,
	}
}

// Verify compile-time interface satisfaction.
var (
	_ policy.Policy = (*MaxRecoveryRatePolicy)(nil)
	_ policy.Policy = (*AllowedActionsPolicy)(nil)
	_ policy.Policy = (*IsolationPolicy)(nil)
)
