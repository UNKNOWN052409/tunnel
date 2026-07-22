package resilience

import (
	"fmt"
	"sync"
	"time"
)

// ClassificationRule maps symptom patterns to failure categories.
type ClassificationRule struct {
	Pattern     string          // symptom substring to match
	Category    FailureCategory
	Confidence  float64         // 0.0-1.0
	Description string
}

// ClassifierResult holds the output of classification.
type ClassifierResult struct {
	Category    FailureCategory
	Confidence  float64
	Explanation string
	Recoverable bool
}

// classificationEngine classifies failures by symptom pattern matching.
type classificationEngine struct {
	mu           sync.RWMutex
	rules        []ClassificationRule
	repeatCount  map[string]int        // component → consecutive failure count
	maxRepeats   int                   // auto-downgrade after this many repeats
	maxEntries   int                   // max entries in repeatCount to prevent leak
}

// NewFailureClassifier creates a classifier with default rules.
func NewFailureClassifier(maxRepeats int) *classificationEngine {
	if maxRepeats <= 0 {
		maxRepeats = 3
	}
	c := &classificationEngine{
		rules:       defaultRules(),
		repeatCount: make(map[string]int),
		maxRepeats:  maxRepeats,
		maxEntries:  10000,
	}
	return c
}

func defaultRules() []ClassificationRule {
	return []ClassificationRule{
		{Pattern: "timeout", Category: CategoryTransient, Confidence: 0.9, Description: "operation timed out, likely transient"},
		{Pattern: "connection_refused", Category: CategoryTransient, Confidence: 0.8, Description: "connection refused, may be temporary"},
		{Pattern: "handshake_failed", Category: CategoryTransient, Confidence: 0.7, Description: "handshake failed, may be transient"},
		{Pattern: "protocol_error", Category: CategoryPermanent, Confidence: 0.9, Description: "protocol violation, likely permanent"},
		{Pattern: "memory_pressure", Category: CategoryResource, Confidence: 0.9, Description: "memory pressure detected"},
		{Pattern: "oom", Category: CategoryResource, Confidence: 0.95, Description: "out of memory condition"},
		{Pattern: "deadlock", Category: CategoryBug, Confidence: 0.95, Description: "deadlock detected, software defect"},
		{Pattern: "livelock", Category: CategoryBug, Confidence: 0.9, Description: "livelock detected, software defect"},
		{Pattern: "permission_denied", Category: CategorySecurity, Confidence: 0.9, Description: "permission denied, security violation"},
		{Pattern: "unauthorized", Category: CategorySecurity, Confidence: 0.9, Description: "unauthorized access attempt"},
		{Pattern: "config_mismatch", Category: CategoryConfigError, Confidence: 0.9, Description: "configuration mismatch"},
		{Pattern: "invalid_config", Category: CategoryConfigError, Confidence: 0.9, Description: "invalid configuration value"},
		{Pattern: "plugin_crash", Category: CategoryInternal, Confidence: 0.8, Description: "plugin crashed, internal failure"},
		{Pattern: "internal_error", Category: CategoryInternal, Confidence: 0.7, Description: "internal error"},
		{Pattern: "network_partition", Category: CategoryNetwork, Confidence: 0.9, Description: "network partition detected"},
		{Pattern: "no_route", Category: CategoryNetwork, Confidence: 0.8, Description: "no route available"},
		{Pattern: "policy_deny", Category: CategoryPolicy, Confidence: 0.95, Description: "policy denied the action"},
		{Pattern: "policy_reject", Category: CategoryPolicy, Confidence: 0.95, Description: "policy rejected the action"},
		{Pattern: "starvation", Category: CategoryResource, Confidence: 0.85, Description: "resource starvation"},
		{Pattern: "panic", Category: CategoryBug, Confidence: 0.99, Description: "panic recovered, software defect"},
	}
}

// AddRule adds a custom classification rule.
func (c *classificationEngine) AddRule(rule ClassificationRule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rules = append(c.rules, rule)
}

// Classify determines the category of a failure based on symptoms.
func (c *classificationEngine) Classify(symptoms []string, context map[string]string) (FailureCategory, float64, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if len(symptoms) == 0 {
		return CategoryInternal, 0.5, "no symptoms provided, defaulting to internal"
	}

	bestCategory := CategoryInternal
	bestConfidence := 0.0
	bestExplanation := "no matching rule"

	for _, symptom := range symptoms {
		for _, rule := range c.rules {
			if containsIgnoreCase(symptom, rule.Pattern) {
				if rule.Confidence > bestConfidence {
					bestCategory = rule.Category
					bestConfidence = rule.Confidence
					bestExplanation = rule.Description
				}
			}
		}
	}

	// If no rules matched, use context hints
	if bestConfidence == 0 {
		if source, ok := context["source"]; ok {
			switch source {
			case "network", "transport":
				bestCategory = CategoryNetwork
				bestConfidence = 0.6
				bestExplanation = "inferred network failure from source context"
			case "config", "configuration":
				bestCategory = CategoryConfigError
				bestConfidence = 0.6
				bestExplanation = "inferred configuration error from source context"
			case "security", "auth":
				bestCategory = CategorySecurity
				bestConfidence = 0.6
				bestExplanation = "inferred security failure from source context"
			}
		}
	}

	return bestCategory, bestConfidence, bestExplanation
}

// IsRecoverable determines whether a failure of the given category can be recovered.
func (c *classificationEngine) IsRecoverable(category FailureCategory, repeatCount int) bool {
	switch category {
	case CategoryTransient, CategoryNetwork, CategoryResource:
		return true
	case CategoryInternal, CategoryPermanent:
		return false
	case CategoryBug, CategorySecurity, CategoryConfigError, CategoryPolicy:
		// Conditional: downgrade to non-recoverable if repeated too many times
		return repeatCount < c.maxRepeats
	case CategoryNonRecoverable, CategoryExternal:
		return false
	default:
		return true
	}
}

// RecordFailure increments the repeat counter for a component and returns the count.
func (c *classificationEngine) RecordFailure(component string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Prune if map grows too large (simple eviction: clear 25%)
	if len(c.repeatCount) >= c.maxEntries {
		for k := range c.repeatCount {
			delete(c.repeatCount, k)
			if len(c.repeatCount) <= c.maxEntries*3/4 {
				break
			}
		}
	}

	c.repeatCount[component]++
	return c.repeatCount[component]
}

// ResetRepeatCount clears the repeat counter for a component.
func (c *classificationEngine) ResetRepeatCount(component string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.repeatCount, component)
}

// GetRepeatCount returns the repeat count for a component.
func (c *classificationEngine) GetRepeatCount(component string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.repeatCount[component]
}

// ClassifyWithRecoverability performs classification and recoverability check in one call.
func (c *classificationEngine) ClassifyWithRecoverability(symptoms []string, context map[string]string, component string) *ClassifierResult {
	category, confidence, explanation := c.Classify(symptoms, context)
	repeat := c.RecordFailure(component)
	recoverable := c.IsRecoverable(category, repeat)

	return &ClassifierResult{
		Category:    category,
		Confidence:  confidence,
		Explanation: explanation,
		Recoverable: recoverable,
	}
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func containsIgnoreCase(s, substr string) bool {
	if len(s) < len(substr) {
		return false
	}
	// Simple O(n*m) but fine for small symptom strings
	sLower := toLower(s)
	subLower := toLower(substr)
	return stringsContains(sLower, subLower)
}

// stringsContains checks if s contains substr.
func stringsContains(s, substr string) bool {
	if len(s) < len(substr) {
		return false
	}
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func toLower(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 32
		}
		b[i] = c
	}
	return string(b)
}

// Ensure time import is used.
var _ = time.Now
var _ = fmt.Sprintf
