// Package decision implements the 8-stage decision pipeline.
package decision

import (
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// Pipeline implements the 8-stage decision pipeline.
type Pipeline struct {
	mu         sync.Mutex
	lastID     uint64
	registry   *knowledge.DecisionRegistry
	knowledge  knowledge.KnowledgeStore
	policies   knowledge.PolicyEvaluator
	rules      knowledge.RuleEngine
	experience knowledge.ExperienceDB
}

// NewPipeline creates a new decision pipeline.
func NewPipeline(registry *knowledge.DecisionRegistry, store knowledge.KnowledgeStore,
	policies knowledge.PolicyEvaluator, rules knowledge.RuleEngine,
	experience knowledge.ExperienceDB) *Pipeline {
	return &Pipeline{
		registry:   registry,
		knowledge:  store,
		policies:   policies,
		rules:      rules,
		experience: experience,
	}
}

// Registry returns the decision registry.
func (p *Pipeline) Registry() *knowledge.DecisionRegistry {
	return p.registry
}

// Evaluate runs the full 8-stage decision pipeline.
func (p *Pipeline) Evaluate(ctx *knowledge.DecisionContext) (*knowledge.Decision, error) {
	// Stage 1: Observe — capture runtime state snapshot
	snapshot := make(map[string]float64)
	if ctx.MetricsSnapshot != nil {
		for k, v := range ctx.MetricsSnapshot {
			snapshot[k] = v
		}
	}

	// Stage 2: CollectEvidence — gather from available sources
	policyCtx := &knowledge.PolicyContext{
		RuntimePhase: ctx.Phase,
		Capabilities: ctx.Capabilities,
		Source:       ctx.Source,
		Destination:  ctx.Destination,
		Action:       ctx.Action,
	}

	// Stage 3: EvaluatePolicies
	var policiesEvaluated []knowledge.PolicyResult
	if p.policies != nil {
		policyResult, err := p.policies.Evaluate(policyCtx)
		if err == nil && policyResult != nil {
			policiesEvaluated = append(policiesEvaluated, *policyResult)
		}
	}

	// Stage 4: ApplyRules
	ruleCtx := &knowledge.RuleContext{
		Phase:           ctx.Phase,
		Capabilities:    ctx.Capabilities,
		MetricsSnapshot: ctx.MetricsSnapshot,
		Source:          ctx.Source,
		Destination:     ctx.Destination,
		Action:          ctx.Action,
	}
	var rulesMatched []knowledge.RuleMatch
	if p.rules != nil {
		matches, err := p.rules.Evaluate(ruleCtx)
		if err == nil {
			for _, m := range matches {
				rulesMatched = append(rulesMatched, *m)
			}
		}
	}

	// Stage 5: GenerateDecision — aggregate into single verdict
	finalVerdict, reason, confidence := p.aggregate(policiesEvaluated, rulesMatched)

	// Stage 6: RecordOutcome — append to registry
	p.mu.Lock()
	p.lastID++
	id := knowledge.KnowledgeID(fmt.Sprintf("dec-%d", p.lastID))
	p.mu.Unlock()

	decision := &knowledge.Decision{
		ID:                id,
		Timestamp:         time.Now(),
		Trigger:           ctx.Trigger,
		ContextSnapshot:   snapshot,
		PoliciesEvaluated: policiesEvaluated,
		RulesMatched:      rulesMatched,
		FinalVerdict:      finalVerdict,
		Reason:            reason,
		Confidence:        confidence,
	}

	p.registry.Append(decision)

	// Stage 7: UpdateKnowledge — create knowledge entry
	if p.knowledge != nil {
		entry := &knowledge.KnowledgeEntry{
			ID:         id,
			Category:   knowledge.CategoryPerformance,
			Context:    ctx.Trigger,
			Decision:   finalVerdict.String(),
			Outcome:    reason,
			Confidence: confidence,
			Timestamp:  time.Now(),
			Version:    1,
			Source:     "decision_pipeline",
		}
		_ = p.knowledge.Set(entry) // non-blocking; ignore errors
	}

	return decision, nil
}

// aggregate combines policy results and rule matches into a single verdict.
func (p *Pipeline) aggregate(policies []knowledge.PolicyResult, rules []knowledge.RuleMatch) (knowledge.DecisionVerdict, string, float64) {
	// Deny-wins: if any policy or rule says deny/reject, that wins
	for _, pr := range policies {
		if pr.Decision == knowledge.VerdictDeny || pr.Decision == knowledge.VerdictReject {
			return pr.Decision, pr.Reason, pr.Confidence
		}
	}

	for _, rm := range rules {
		if rm.Action == knowledge.RuleActionDeny {
			return knowledge.VerdictDeny, fmt.Sprintf("rule %s denied", rm.RuleName), 0.9
		}
	}

	// Escalate overrides allow
	for _, pr := range policies {
		if pr.Decision == knowledge.VerdictEscalate {
			return pr.Decision, pr.Reason, pr.Confidence
		}
	}

	// If all allow, return allow
	reasons := ""
	for _, pr := range policies {
		if pr.Decision == knowledge.VerdictAllow {
			if reasons != "" {
				reasons += "; "
			}
			reasons += pr.Reason
		}
	}
	if reasons != "" {
		return knowledge.VerdictAllow, reasons, 0.9
	}

	// Default noop
	return knowledge.VerdictNoop, "no policies or rules evaluated", 0.5
}
