// Package rule implements the rule engine with lifecycle management, circular dependency detection, and conflict resolution.
package rule

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

// RuleConditionEvaluator is a function that evaluates whether a rule's condition is met.
type RuleConditionEvaluator func(ctx *knowledge.RuleContext) bool

// RuleActionExecutor is a function that executes a rule's action.
type RuleActionExecutor func(ctx *knowledge.RuleContext) knowledge.RuleAction

// RuleInstance is a live rule with evaluator functions.
type RuleInstance struct {
	Meta      *knowledge.Rule
	Condition RuleConditionEvaluator
	Action    RuleActionExecutor
}

// RuleEngineImpl implements knowledge.RuleEngine.
type RuleEngineImpl struct {
	mu       sync.RWMutex
	rules    map[string]*RuleInstance
	versions map[string]map[string]*RuleInstance // name → version → instance
}

// NewRuleEngine creates a new rule engine.
func NewRuleEngine() *RuleEngineImpl {
	return &RuleEngineImpl{
		rules:    make(map[string]*RuleInstance),
		versions: make(map[string]map[string]*RuleInstance),
	}
}

// Register adds a rule with validation including circular dependency detection.
func (re *RuleEngineImpl) Register(rule *knowledge.Rule) error {
	re.mu.Lock()
	defer re.mu.Unlock()

	// Check for existing rule
	if existing, ok := re.rules[rule.Name]; ok {
		// Deprecate the old version
		existing.Meta.State = knowledge.RuleDeprecated
	}

	// Circular dependency detection via DFS
	if len(rule.Dependencies) > 0 {
		if re.hasCircularDep(rule.Name, rule.Dependencies, make(map[string]bool)) {
			return knowledge.ErrRuleCircularDependency
		}
	}

	inst := &RuleInstance{
		Meta:      rule,
		Condition: func(ctx *knowledge.RuleContext) bool { return true },
		Action:    func(ctx *knowledge.RuleContext) knowledge.RuleAction { return knowledge.RuleActionAllow },
	}

	re.rules[rule.Name] = inst
	rule.State = knowledge.RuleActive

	// Track version
	if re.versions[rule.Name] == nil {
		re.versions[rule.Name] = make(map[string]*RuleInstance)
	}
	re.versions[rule.Name][rule.Version] = inst

	return nil
}

// SetCondition sets the condition evaluator for a rule.
func (re *RuleEngineImpl) SetCondition(name string, fn RuleConditionEvaluator) error {
	re.mu.Lock()
	defer re.mu.Unlock()
	inst, ok := re.rules[name]
	if !ok {
		return knowledge.ErrEntryNotFound
	}
	inst.Condition = fn
	return nil
}

// SetAction sets the action executor for a rule.
func (re *RuleEngineImpl) SetAction(name string, fn RuleActionExecutor) error {
	re.mu.Lock()
	defer re.mu.Unlock()
	inst, ok := re.rules[name]
	if !ok {
		return knowledge.ErrEntryNotFound
	}
	inst.Action = fn
	return nil
}

func (re *RuleEngineImpl) hasCircularDep(name string, deps []string, visited map[string]bool) bool {
	if visited[name] {
		return true
	}
	visited[name] = true
	for _, dep := range deps {
		if dep == name {
			return true
		}
		if inst, ok := re.rules[dep]; ok {
			if re.hasCircularDep(dep, inst.Meta.Dependencies, visited) {
				return true
			}
		}
	}
	visited[name] = false
	return false
}

// Unregister removes a rule.
func (re *RuleEngineImpl) Unregister(name string) {
	re.mu.Lock()
	defer re.mu.Unlock()
	delete(re.rules, name)
}

// Evaluate runs all active rules in priority order.
func (re *RuleEngineImpl) Evaluate(ctx *knowledge.RuleContext) ([]*knowledge.RuleMatch, error) {
	re.mu.RLock()
	active := make([]*RuleInstance, 0, len(re.rules))
	for _, inst := range re.rules {
		if inst.Meta.State == knowledge.RuleActive {
			active = append(active, inst)
		}
	}
	re.mu.RUnlock()

	// Sort by priority (1 = highest)
	sort.Slice(active, func(i, j int) bool {
		return active[i].Meta.Priority < active[j].Meta.Priority
	})

	var matches []*knowledge.RuleMatch
	for _, inst := range active {
		if inst.Condition(ctx) {
			action := inst.Action(ctx)
			matches = append(matches, &knowledge.RuleMatch{
				RuleName:    inst.Meta.Name,
				Version:     inst.Meta.Version,
				Action:      action,
				Priority:    inst.Meta.Priority,
				Explanation: fmt.Sprintf("rule %s priority %d fired action %s", inst.Meta.Name, inst.Meta.Priority, action),
			})
		}
	}

	return matches, nil
}

// Get retrieves a rule by name.
func (re *RuleEngineImpl) Get(name string) (*knowledge.Rule, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	inst, ok := re.rules[name]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}
	return inst.Meta, nil
}

// List returns all rule names.
func (re *RuleEngineImpl) List() ([]string, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	names := make([]string, 0, len(re.rules))
	for name := range re.rules {
		names = append(names, name)
	}
	return names, nil
}

// GetVersion retrieves a specific version of a rule.
func (re *RuleEngineImpl) GetVersion(name, version string) (*knowledge.Rule, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	versions, ok := re.versions[name]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}
	inst, ok := versions[version]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}
	return inst.Meta, nil
}

// ListVersions returns all versions of a rule.
func (re *RuleEngineImpl) ListVersions(name string) ([]string, error) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	versions, ok := re.versions[name]
	if !ok {
		return nil, knowledge.ErrEntryNotFound
	}
	vers := make([]string, 0, len(versions))
	for v := range versions {
		vers = append(vers, v)
	}
	return vers, nil
}

// RuleConflictResolver implements conflict resolution strategies.
type RuleConflictResolver struct{}

// NewRuleConflictResolver creates a new conflict resolver.
func NewRuleConflictResolver() *RuleConflictResolver {
	return &RuleConflictResolver{}
}

// Resolve applies the specified strategy to resolve conflicts.
func (r *RuleConflictResolver) Resolve(conflict *knowledge.ConflictRecord, rules []*knowledge.Rule) *knowledge.Resolution {
	switch conflict.StrategyUsed {
	case "priority_wins":
		return r.priorityWins(rules)
	case "specificity_wins":
		return r.specificityWins(rules)
	case "timestamp_wins":
		return r.timestampWins(rules)
	case "consensus":
		return r.consensus(conflict.Sources)
	case "escalate":
		return &knowledge.Resolution{
			Decision:   knowledge.VerdictEscalate,
			Reason:     "conflict escalated per strategy",
			Confidence: 1.0,
		}
	default:
		return &knowledge.Resolution{
			Decision:   knowledge.VerdictDefer,
			Reason:     fmt.Sprintf("unknown strategy %s, deferring", conflict.StrategyUsed),
			Confidence: 0.5,
		}
	}
}

func (r *RuleConflictResolver) priorityWins(rules []*knowledge.Rule) *knowledge.Resolution {
	if len(rules) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no rules to resolve", Confidence: 1.0}
	}
	winner := rules[0]
	for _, rule := range rules[1:] {
		if rule.Priority < winner.Priority {
			winner = rule
		}
	}
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("priority wins: rule %s (priority %d)", winner.Name, winner.Priority),
		Confidence: 0.9,
	}
}

func (r *RuleConflictResolver) specificityWins(rules []*knowledge.Rule) *knowledge.Resolution {
	if len(rules) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no rules to resolve", Confidence: 1.0}
	}
	winner := rules[0]
	for _, rule := range rules[1:] {
		if len(rule.Dependencies) > len(winner.Dependencies) {
			winner = rule
		}
	}
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("specificity wins: rule %s (deps: %v)", winner.Name, winner.Dependencies),
		Confidence: 0.85,
	}
}

func (r *RuleConflictResolver) timestampWins(rules []*knowledge.Rule) *knowledge.Resolution {
	// Use Priority as a proxy for recency (higher priority = more recent)
	if len(rules) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no rules to resolve", Confidence: 1.0}
	}
	winner := rules[0]
	for _, rule := range rules[1:] {
		if rule.Priority < winner.Priority {
			winner = rule
		}
	}
	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("timestamp wins (via priority): rule %s (priority %d)", winner.Name, winner.Priority),
		Confidence: 0.8,
	}
}

func (r *RuleConflictResolver) consensus(sources []string) *knowledge.Resolution {
	if len(sources) == 0 {
		return &knowledge.Resolution{Decision: knowledge.VerdictNoop, Reason: "no sources for consensus", Confidence: 1.0}
	}
	// Majority vote with alphabetical tie-break
	votes := make(map[string]int)
	for _, s := range sources {
		votes[s]++
	}

	bestSrc := ""
	bestCount := 0
	for _, s := range sortStrings(sources) {
		if votes[s] > bestCount {
			bestCount = votes[s]
			bestSrc = s
		}
	}

	return &knowledge.Resolution{
		Decision:   knowledge.VerdictAllow,
		Reason:     fmt.Sprintf("consensus: source %s won with %d votes", bestSrc, bestCount),
		Confidence: 0.75 + float64(bestCount)*0.05,
	}
}

func sortStrings(s []string) []string {
	sorted := make([]string, len(s))
	copy(sorted, s)
	sort.Strings(sorted)
	return sorted
}

// AuditLog stores conflict resolution history.
type AuditLog struct {
	mu      sync.Mutex
	entries []knowledge.ConflictRecord
}

// NewAuditLog creates a new audit log.
func NewAuditLog() *AuditLog {
	return &AuditLog{}
}

// Record appends a conflict record.
func (al *AuditLog) Record(record knowledge.ConflictRecord) {
	al.mu.Lock()
	defer al.mu.Unlock()
	record.Timestamp = time.Now()
	al.entries = append(al.entries, record)
}

// Query filters audit log entries.
func (al *AuditLog) Query(filter knowledge.ConflictQuery) []knowledge.ConflictRecord {
	al.mu.Lock()
	defer al.mu.Unlock()

	var result []knowledge.ConflictRecord
	for _, entry := range al.entries {
		if len(filter.Types) > 0 {
			found := false
			for _, t := range filter.Types {
				if entry.Type == t {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}
		if !filter.TimeRangeFrom.IsZero() && entry.Timestamp.Before(filter.TimeRangeFrom) {
			continue
		}
		if !filter.TimeRangeTo.IsZero() && entry.Timestamp.After(filter.TimeRangeTo) {
			continue
		}
		result = append(result, entry)
	}
	return result
}

// Export returns all entries.
func (al *AuditLog) Export() []knowledge.ConflictRecord {
	al.mu.Lock()
	defer al.mu.Unlock()
	result := make([]knowledge.ConflictRecord, len(al.entries))
	copy(result, al.entries)
	return result
}
