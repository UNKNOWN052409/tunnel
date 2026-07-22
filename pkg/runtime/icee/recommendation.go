package icee

import (
	"fmt"
	"sync"
)

// ──────────────────────────────────────────────
// RecommendationEngine — generates typed recommendations
// ──────────────────────────────────────────────

// RecommendationEngine produces recommendations based on current intent,
// context, and historical experience. Every recommendation includes
// confidence, evidence, alternatives, benefit, risk, and rollback info.
// The engine recommends — it does not execute.
type RecommendationEngine struct {
	mu               sync.RWMutex
	defaultThresh    float64
	minPriority      int
}

// NewRecommendationEngine creates a RecommendationEngine.
func NewRecommendationEngine(defaultThresh float64, minPriority int) *RecommendationEngine {
	if defaultThresh <= 0 {
		defaultThresh = 0.3
	}
	if minPriority <= 0 {
		minPriority = 10
	}
	return &RecommendationEngine{
		defaultThresh: defaultThresh,
		minPriority:   minPriority,
	}
}

// Generate produces recommendations based on intent, context, and experience.
// Returns nil if no recommendations meet the confidence threshold.
func (re *RecommendationEngine) Generate(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) []*Recommendation {
	var recs []*Recommendation

	if intent == nil && context == nil {
		return nil
	}

	// 1. Transport selection recommendations
	if r := re.evalTransportSelection(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 2. Overlay configuration recommendations
	if r := re.evalOverlayConfig(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 3. Recovery strategy recommendations
	if r := re.evalRecoveryStrategy(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 4. Resource allocation recommendations
	if r := re.evalResourceAllocation(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 5. Policy selection recommendations
	if r := re.evalPolicySelection(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 6. Optimization strategy recommendations
	if r := re.evalOptimizationStrategy(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 7. Security action recommendations
	if r := re.evalSecurityAction(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 8. Routing preference recommendations
	if r := re.evalRoutingPreference(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	// 9. Scheduling preference recommendations
	if r := re.evalSchedulingPreference(intent, context, exp); r != nil {
		recs = append(recs, r)
	}

	return recs
}

// ──────────────────────────────────────────────
// Transport selection
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalTransportSelection(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil || context.Network.Confidence < re.defaultThresh {
		return nil
	}

	n := context.Network
	var action string
	var evidence []RecommendationEvidence
	var alternatives []AlternativeRecommendation

	// Check experience for transport performance
	expRecs := exp.Query(ExpTransport, false, 5)
	if len(expRecs) > 0 {
		successCount := 0
		for _, r := range expRecs {
			if r.Success {
				successCount++
			}
		}
		if successCount < len(expRecs)/2 {
			evidence = append(evidence, RecommendationEvidence{
				Type: "experience", Source: "icee", Description: "recent transport failures",
				Confidence: 0.6,
			})
		}
	}

	// Intent-based transport routing
	if intent != nil {
		switch intent.Primary {
		case IntentRealTimeCommunication, IntentInteractiveSession:
			// Low latency required
			if n.LatencyMs > 150 {
				action = "switch_to_low_latency_transport"
				alternatives = append(alternatives, AlternativeRecommendation{
					Action: "apply_qos", Rationale: "prioritize real-time packets", Confidence: 0.7,
				})
				evidence = append(evidence, RecommendationEvidence{
					Type: "observation", Source: "context.network", Description: fmt.Sprintf("latency %.0fms exceeds 150ms threshold", n.LatencyMs),
					Confidence: 0.8,
				})
			} else {
				action = "maintain_current_transport"
				evidence = append(evidence, RecommendationEvidence{
					Type: "observation", Source: "context.network", Description: "latency within acceptable range",
					Confidence: 0.7,
				})
			}

		case IntentBulkTransfer, IntentLargeFileTransfer, IntentBackup:
			// Throughput matters more than latency
			if n.BandwidthBps < 10_000_000 {
				action = "switch_to_high_bandwidth_transport"
				alternatives = append(alternatives, AlternativeRecommendation{
					Action: "enable_compression", Rationale: "reduce data transferred", Confidence: 0.5,
				})
				evidence = append(evidence, RecommendationEvidence{
					Type: "observation", Source: "context.network", Description: fmt.Sprintf("bandwidth %.0f bps below 10Mbps threshold", n.BandwidthBps),
					Confidence: 0.8,
				})
			} else {
				action = "maintain_current_transport"
			}

		case IntentDisasterRecovery:
			action = "use_all_available_transports"
			evidence = append(evidence, RecommendationEvidence{
				Type: "observation", Source: "icee.intent", Description: "disaster recovery active — maximize throughput",
				Confidence: 0.9,
			})

		case IntentStreaming:
			if n.BandwidthBps < 5_000_000 || n.JitterMs > 30 {
				action = "adjust_transport_for_streaming"
				alternatives = append(alternatives, AlternativeRecommendation{
					Action: "reduce_quality", Rationale: "maintain stream with lower bandwidth", Confidence: 0.8,
				})
				evidence = append(evidence, RecommendationEvidence{
					Type: "observation", Source: "context.network", Description: "bandwidth or jitter suboptimal for streaming",
					Confidence: 0.7,
				})
			}

		case IntentAIWorkloads:
			if n.BandwidthBps < 50_000_000 {
				action = "allocate_dedicated_bandwidth"
				evidence = append(evidence, RecommendationEvidence{
					Type: "observation", Source: "context.network", Description: "AI workload requires high bandwidth",
					Confidence: 0.7,
				})
			}

		default:
			action = "maintain_current_transport"
		}
	} else {
		action = "maintain_current_transport"
	}

	if action == "maintain_current_transport" {
		return nil
	}

	return re.buildRecommendation(RecTransportSelection, action, 50, evidence, alternatives,
		"optimized transport for current intent and network conditions",
		"transport switch may cause brief connectivity disruption",
		"revert_to_previous_transport",
		[]string{"network conditions may change before switch completes"},
		intent, context)
}

// ──────────────────────────────────────────────
// Overlay configuration
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalOverlayConfig(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil || context.Network.Confidence < re.defaultThresh {
		return nil
	}

	n := context.Network
	if n.CongestionLevel > 0.7 {
		return re.buildRecommendation(RecOverlayConfig, "reduce_overlay_redundancy", 60,
			[]RecommendationEvidence{{Type: "observation", Source: "context.network", Description: fmt.Sprintf("congestion %.0f%% — reduce overlay overhead", n.CongestionLevel*100), Confidence: 0.8}},
			[]AlternativeRecommendation{{Action: "increase_overlay_redundancy", Rationale: "maintain resilience despite congestion", Confidence: 0.3}},
			"reduce overlay overhead during congestion", "may reduce fault tolerance",
			"restore_overlay_redundancy", []string{"congestion may clear before reconfiguration completes"},
			intent, context)
	}

	if intent != nil && intent.Primary == IntentRealTimeCommunication && (n.JitterMs > 20 || n.LatencyMs > 100) {
		return re.buildRecommendation(RecOverlayConfig, "enable_overlay_qos", 70,
			[]RecommendationEvidence{{Type: "observation", Source: "context.network", Description: fmt.Sprintf("RTC with jitter=%.0fms latency=%.0fms — enable QoS", n.JitterMs, n.LatencyMs), Confidence: 0.9}},
			nil,
			"prioritize real-time traffic over overlay", "QoS may deprioritize other traffic",
			"disable_overlay_qos", []string{"QoS configuration takes effect on next overlay update"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Recovery strategy
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalRecoveryStrategy(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil {
		return nil
	}

	// Check if recovery is active or was recently needed
	recoveryActive := context.Runtime.RecoveryActive
	expRecs := exp.Query(ExpRecovery, false, 5)
	recentFailureCount := 0
	for _, r := range expRecs {
		if !r.Success {
			recentFailureCount++
		}
	}

	if recoveryActive {
		return re.buildRecommendation(RecRecoveryStrategy, "execute_recovery_plan", 90,
			[]RecommendationEvidence{{Type: "observation", Source: "context.runtime", Description: "recovery is active", Confidence: 0.9}},
			[]AlternativeRecommendation{{Action: "wait_for_auto_recovery", Rationale: "let existing recovery mechanisms work", Confidence: 0.4}},
			"active recovery needs orchestrated response", "aggressive recovery may destabilize",
			"abort_recovery_and_monitor", []string{"recovery may complete naturally without intervention"},
			intent, context)
	}

	if recentFailureCount >= 3 {
		return re.buildRecommendation(RecRecoveryStrategy, "proactive_recovery_check", 70,
			[]RecommendationEvidence{{Type: "experience", Source: "icee.experience", Description: fmt.Sprintf("%d recent recovery failures", recentFailureCount), Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "reduce_operation_intensity", Rationale: "prevent further failures", Confidence: 0.5}},
			"recent recovery failures suggest instability", "unnecessary check overhead",
			"resume_normal_operation", []string{"failures may be unrelated to current conditions"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Resource allocation
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalResourceAllocation(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil || context.System.Confidence < re.defaultThresh {
		return nil
	}

	sys := context.System
	if sys.CPULoadPct > 80 {
		return re.buildRecommendation(RecResourceAllocation, "reduce_cpu_intensive_operations", 75,
			[]RecommendationEvidence{{Type: "observation", Source: "context.system", Description: fmt.Sprintf("CPU at %.0f%% — reduce load", sys.CPULoadPct), Confidence: 0.8}},
			[]AlternativeRecommendation{{Action: "increase_cpu_allocation", Rationale: "give more resources to current tasks", Confidence: 0.3}},
			"high CPU load may impact runtime performance", "reducing operations delays work",
			"restore_operations", []string{"CPU spike may be transient"},
			intent, context)
	}

	if sys.MemoryUsedPct > 85 {
		return re.buildRecommendation(RecResourceAllocation, "release_memory", 80,
			[]RecommendationEvidence{{Type: "observation", Source: "context.system", Description: fmt.Sprintf("memory at %.0f%% — trigger GC or release caches", sys.MemoryUsedPct), Confidence: 0.8}},
			[]AlternativeRecommendation{{Action: "increase_memory_limit", Rationale: "allow more memory usage", Confidence: 0.2}},
			"high memory pressure may cause OOM", "releasing memory reduces cache performance",
			"increase_memory_limit", []string{"memory leak may be present"},
			intent, context)
	}

	if !sys.PowerAvailable && sys.ThermalLevel > 0.7 {
		return re.buildRecommendation(RecResourceAllocation, "throttle_operations", 85,
			[]RecommendationEvidence{
				{Type: "observation", Source: "context.system", Description: "no power and high thermal — throttle", Confidence: 0.9},
			},
			[]AlternativeRecommendation{{Action: "enter_low_power_mode", Rationale: "preserve battery", Confidence: 0.7}},
			"thermal throttling needed to prevent damage", "reduced performance",
			"resume_full_operations", []string{"thermal condition may improve with throttling"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Policy selection
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalPolicySelection(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if intent == nil {
		return nil
	}

	expRecs := exp.Query(ExpPolicyOutcome, false, 10)
	policyFailureRate := 0.0
	if len(expRecs) > 0 {
		failures := 0
		for _, r := range expRecs {
			if !r.Success {
				failures++
			}
		}
		policyFailureRate = float64(failures) / float64(len(expRecs))
	}

	if policyFailureRate > 0.5 {
		return re.buildRecommendation(RecPolicySelection, "review_active_policies", 65,
			[]RecommendationEvidence{{Type: "experience", Source: "icee.experience", Description: fmt.Sprintf("policy failure rate %.0f%%", policyFailureRate*100), Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "disable_failing_policies", Rationale: "stop applying known-bad policies", Confidence: 0.6}},
			"high policy failure rate indicates misconfiguration", "policy review is manual",
			"restore_previous_policies", []string{"failures may be unrelated to policy correctness"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Optimization strategy
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalOptimizationStrategy(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if intent == nil || context == nil {
		return nil
	}

	// Check optimization experience
	optRecs := exp.Query(ExpOptimization, false, 5)
	optSuccess := 0
	for _, r := range optRecs {
		if r.Success {
			optSuccess++
		}
	}

	if len(optRecs) >= 3 && optSuccess < len(optRecs)/2 {
		return re.buildRecommendation(RecOptimizationStrategy, "reduce_optimization_aggression", 55,
			[]RecommendationEvidence{{Type: "experience", Source: "icee.experience", Description: fmt.Sprintf("%d/%d recent optimizations failed", len(optRecs)-optSuccess, len(optRecs)), Confidence: 0.6}},
			[]AlternativeRecommendation{{Action: "try_different_optimization", Rationale: "current strategy not working", Confidence: 0.5}},
			"optimizations failing — reduce aggression", "slower convergence to optimal state",
			"restore_optimization_aggression", []string{"failures may be transient"},
			intent, context)
	}

	// Intent-based optimization
	switch intent.Primary {
	case IntentRealTimeCommunication:
		return re.buildRecommendation(RecOptimizationStrategy, "optimize_for_latency", 60,
			[]RecommendationEvidence{{Type: "observation", Source: "icee.intent", Description: "RTC intent — optimize for low latency", Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "optimize_for_bandwidth", Rationale: "may improve throughput at latency cost", Confidence: 0.3}},
			"latency optimization matches RTC requirements", "may reduce throughput",
			"optimize_for_bandwidth", []string{"user may prefer throughput over latency"},
			intent, context)

	case IntentBulkTransfer, IntentLargeFileTransfer, IntentBackup:
		return re.buildRecommendation(RecOptimizationStrategy, "optimize_for_throughput", 60,
			[]RecommendationEvidence{{Type: "observation", Source: "icee.intent", Description: "bulk transfer intent — maximize throughput", Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "optimize_for_efficiency", Rationale: "reduce resource usage", Confidence: 0.4}},
			"throughput optimization matches transfer requirements", "may increase resource usage",
			"optimize_for_efficiency", nil,
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Security action
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalSecurityAction(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil || context.Runtime.Confidence < re.defaultThresh {
		return nil
	}

	rs := context.Runtime
	if rs.SecurityState == "compromised" || rs.SecurityState == "warning" {
		return re.buildRecommendation(RecSecurityAction, "escalate_security", 95,
			[]RecommendationEvidence{{Type: "observation", Source: "context.runtime", Description: fmt.Sprintf("security state: %s", rs.SecurityState), Confidence: 0.9}},
			[]AlternativeRecommendation{{Action: "isolate_affected_components", Rationale: "limit blast radius", Confidence: 0.8}},
			"security issue detected — immediate action needed", "may disrupt legitimate traffic",
			"restore_normal_security", []string{"may be false positive — verify before escalating"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Routing preference
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalRoutingPreference(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if context == nil || context.Network.Confidence < re.defaultThresh {
		return nil
	}

	n := context.Network
	if n.PacketLossPct > 5 {
		return re.buildRecommendation(RecRoutingPreference, "prefer_stable_routes", 65,
			[]RecommendationEvidence{{Type: "observation", Source: "context.network", Description: fmt.Sprintf("packet loss %.1f%% — prefer stable routes", n.PacketLossPct), Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "use_redundant_paths", Rationale: "compensate for loss with diversity", Confidence: 0.5}},
			"high packet loss indicates route instability", "reduced path diversity",
			"use_fastest_routes", []string{"packet loss may be localized to specific paths"},
			intent, context)
	}

	if intent != nil && intent.Primary == IntentRemoteAdministration {
		return re.buildRecommendation(RecRoutingPreference, "prefer_low_latency_routes", 50,
			[]RecommendationEvidence{{Type: "observation", Source: "icee.intent", Description: "remote admin — prefer low latency", Confidence: 0.6}},
			nil,
			"remote administration benefits from responsive connections", "may reduce available bandwidth",
			"use_balanced_routes", []string{"latency may be adequate on current routes"},
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Scheduling preference
// ──────────────────────────────────────────────

func (re *RecommendationEngine) evalSchedulingPreference(intent *IntentClassification, context *ContextSnapshot, exp *ExperienceEngine) *Recommendation {
	if intent == nil {
		return nil
	}

	switch intent.Primary {
	case IntentInteractiveSession:
		return re.buildRecommendation(RecSchedulingPreference, "prioritize_interactive_tasks", 55,
			[]RecommendationEvidence{{Type: "observation", Source: "icee.intent", Description: "interactive session — prioritize responsiveness", Confidence: 0.7}},
			[]AlternativeRecommendation{{Action: "fair_scheduling", Rationale: "treat all tasks equally", Confidence: 0.4}},
			"interactive tasks need priority for responsiveness", "background tasks may be delayed",
			"use_fair_scheduling", nil,
			intent, context)

	case IntentBackgroundSync, IntentBackup:
		return re.buildRecommendation(RecSchedulingPreference, "schedule_during_low_activity", 50,
			[]RecommendationEvidence{{Type: "observation", Source: "icee.intent", Description: "background operation — defer to off-peak", Confidence: 0.6}},
			[]AlternativeRecommendation{{Action: "run_immediately", Rationale: "complete sooner", Confidence: 0.5}},
			"background tasks should not impact foreground performance", "task completion delayed",
			"run_immediately", nil,
			intent, context)
	}

	return nil
}

// ──────────────────────────────────────────────
// Recommendation builder
// ──────────────────────────────────────────────

func (re *RecommendationEngine) buildRecommendation(
	kind RecommendationKind, action string, priority int,
	evidence []RecommendationEvidence, alternatives []AlternativeRecommendation,
	benefit, risk, rollback string, unknown []string,
	intent *IntentClassification, context *ContextSnapshot,
) *Recommendation {
	if evidence == nil {
		evidence = []RecommendationEvidence{}
	}
	if alternatives == nil {
		alternatives = []AlternativeRecommendation{}
	}
	if unknown == nil {
		unknown = []string{}
	}

	// Compute confidence from contributing evidence
	confidence := re.computeConfidence(evidence, intent, context)

	// Build explainability
	explainability := Explainability{
		Why:          benefit,
		Observations: extractObservations(evidence),
		Evidence:     extractEvidenceStrings(evidence),
	}

	if intent != nil {
		explainability.Policies = append(explainability.Policies,
			"intent: "+intent.Primary.String())
	}
	if context != nil {
		if context.Network.Confidence > 0 {
			explainability.Policies = append(explainability.Policies, "context: network quality")
		}
		if context.System.Confidence > 0 {
			explainability.Policies = append(explainability.Policies, "context: system resources")
		}
	}

	explainability.Assumptions = unknown

	return &Recommendation{
		Kind:             kind,
		Action:           action,
		Priority:         priority,
		Confidence:       confidence,
		Evidence:         evidence,
		Alternatives:     alternatives,
		ExpectedBenefit:  benefit,
		EstimatedRisk:    risk,
		RollbackStrategy: rollback,
		UnknownFactors:   unknown,
		Explainability:   explainability,
	}
}

// computeConfidence computes a confidence score from evidence, intent, and context.
func (re *RecommendationEngine) computeConfidence(evidence []RecommendationEvidence,
	intent *IntentClassification, context *ContextSnapshot) ConfidenceScore {
	if len(evidence) == 0 {
		return NewConfidence(re.defaultThresh, []string{"no evidence"}, []string{"low confidence"})
	}

	// Average evidence confidence, boosted by intent/context quality
	total := 0.0
	reliableCount := 0
	var factors []string
	var degraders []string

	for _, e := range evidence {
		total += e.Confidence
		if e.Confidence >= 0.7 {
			reliableCount++
		}
	}
	avgEvidence := total / float64(len(evidence))

	// Boost if intent and context are both available and confident
	boost := 1.0
	if intent != nil && intent.Confidence.Value > 0.5 {
		boost += 0.1
		factors = append(factors, "confident intent classification")
	}
	if context != nil {
		netConf := context.Network.Confidence
		sysConf := context.System.Confidence
		if netConf > 0.5 || sysConf > 0.5 {
			boost += 0.1
			factors = append(factors, "confident context snapshot")
		}
	}

	confidence := clamp(avgEvidence*boost, 0, 1)

	if reliableCount == 0 && len(evidence) > 0 {
		degraders = append(degraders, "no high-confidence evidence")
	}

	return NewConfidence(confidence, factors, degraders)
}

// extractObservations extracts unique observation descriptions from evidence.
func extractObservations(evidence []RecommendationEvidence) []string {
	seen := make(map[string]bool)
	var result []string
	for _, e := range evidence {
		if e.Type == "observation" && !seen[e.Description] {
			result = append(result, e.Description)
			seen[e.Description] = true
		}
	}
	return result
}

// extractEvidenceStrings extracts evidence descriptions.
func extractEvidenceStrings(evidence []RecommendationEvidence) []string {
	var result []string
	for _, e := range evidence {
		result = append(result, fmt.Sprintf("[%s] %s (%.0f%%)", e.Source, e.Description, e.Confidence*100))
	}
	return result
}
