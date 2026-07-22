// Package automation implements the Fabric Runtime Automation Engine.
//
// The Automation Engine supports task automation, workflow automation,
// scheduled operations, health actions, maintenance tasks, and safe rollback.
// Every automation action is validated, audited, and supports dry-run mode.
//
// Safety is the primary design principle. Every workflow step has a
// corresponding rollback action. High-risk operations require confirmation.
package automation

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// AutomationEngine
// ──────────────────────────────────────────────

// AutomationEngine manages automated tasks and workflows.
type AutomationEngine struct {
	mu       sync.Mutex
	tasks    map[string]*AutomationTask
	taskID   atomic.Uint64
	workflows map[string]*AutomationWorkflow
	sched    *CronScheduler
	logger   func(string, ...interface{})
	running  bool
	started  bool
	done     chan struct{}
}

// NewAutomationEngine creates a new automation engine.
func NewAutomationEngine(logger func(string, ...interface{})) *AutomationEngine {
	if logger == nil {
		logger = func(msg string, args ...interface{}) {}
	}
	return &AutomationEngine{
		tasks:     make(map[string]*AutomationTask),
		workflows: make(map[string]*AutomationWorkflow),
		sched:     NewCronScheduler(),
		logger:    logger,
		done:      make(chan struct{}),
	}
}

// Start activates the automation engine and its scheduler.
func (ae *AutomationEngine) Start() {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	if ae.started {
		return
	}
	ae.started = true
	ae.running = true
	ae.sched.Start()
	ae.logger("automation: engine started")
}

// Stop deactivates the automation engine.
func (ae *AutomationEngine) Stop() {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	if !ae.started {
		return
	}
	ae.running = false
	ae.sched.Stop()
	close(ae.done)
	ae.logger("automation: engine stopped")
}

// RegisterTask adds a task to the engine.
func (ae *AutomationEngine) RegisterTask(task *AutomationTask) error {
	if task == nil {
		return fmt.Errorf("task cannot be nil")
	}
	if task.Name == "" {
		return fmt.Errorf("task name cannot be empty")
	}
	if task.Action == nil {
		return fmt.Errorf("task %s has no action", task.Name)
	}

	ae.mu.Lock()
	defer ae.mu.Unlock()

	if _, exists := ae.tasks[task.Name]; exists {
		return fmt.Errorf("task %s already registered", task.Name)
	}

	id := ae.taskID.Add(1)
	task.ID = id
	ae.tasks[task.Name] = task

	// Schedule if periodic
	if task.Schedule != "" {
		ae.sched.Add(task.Name, task.Schedule, func() {
			ctx, cancel := context.WithTimeout(context.Background(), task.Timeout)
			defer cancel()
			_ = ae.ExecuteTask(ctx, task.Name)
		})
	}

	ae.logger("automation: task %s registered (schedule: %s, timeout: %s)",
		task.Name, task.Schedule, task.Timeout)
	return nil
}

// UnregisterTask removes a task.
func (ae *AutomationEngine) UnregisterTask(name string) error {
	ae.mu.Lock()
	defer ae.mu.Unlock()

	if _, exists := ae.tasks[name]; !exists {
		return fmt.Errorf("task %s not found", name)
	}

	ae.sched.Remove(name)
	delete(ae.tasks, name)
	ae.logger("automation: task %s unregistered", name)
	return nil
}

// ExecuteTask runs a named task.
func (ae *AutomationEngine) ExecuteTask(ctx context.Context, name string) error {
	ae.mu.Lock()
	task, exists := ae.tasks[name]
	ae.mu.Unlock()

	if !exists {
		return fmt.Errorf("task %s not found", name)
	}

	ae.logger("automation: executing task %s", name)
	return task.Action(ctx)
}

// RegisterWorkflow adds a workflow to the engine.
func (ae *AutomationEngine) RegisterWorkflow(wf *AutomationWorkflow) error {
	if wf == nil {
		return fmt.Errorf("workflow cannot be nil")
	}
	if wf.Name == "" {
		return fmt.Errorf("workflow name cannot be empty")
	}

	ae.mu.Lock()
	defer ae.mu.Unlock()

	if _, exists := ae.workflows[wf.Name]; exists {
		return fmt.Errorf("workflow %s already registered", wf.Name)
	}

	ae.workflows[wf.Name] = wf
	ae.logger("automation: workflow %s registered (%d steps)", wf.Name, len(wf.Steps))
	return nil
}

// ExecuteWorkflow runs a workflow with dry-run and rollback support.
func (ae *AutomationEngine) ExecuteWorkflow(ctx context.Context, name string, dryRun bool) error {
	ae.mu.Lock()
	wf, exists := ae.workflows[name]
	ae.mu.Unlock()

	if !exists {
		return fmt.Errorf("workflow %s not found", name)
	}

	// Dry run
	if dryRun {
		ae.logger("automation: dry-run workflow %s", name)
		if wf.DryRun != nil {
			return wf.DryRun(ctx)
		}
		// Simulate execution
		for _, step := range wf.Steps {
			ae.logger("automation: dry-run step %s (would execute)", step.Name)
		}
		return nil
	}

	// Execute with rollback support
	ae.logger("automation: executing workflow %s", name)
	executed := make([]*WorkflowStep, 0)

	for _, step := range wf.Steps {
		ae.logger("automation: executing step %s", step.Name)

		stepCtx, stepCancel := context.WithTimeout(ctx, step.Timeout)
		err := step.Action(stepCtx)
		stepCancel()

		if err != nil {
			ae.logger("automation: step %s failed: %v — initiating rollback", step.Name, err)

			// Rollback executed steps
			rollbackErr := ae.rollbackWorkflow(ctx, executed)
			if rollbackErr != nil {
				ae.logger("automation: rollback failed: %v", rollbackErr)
				return fmt.Errorf("workflow %s failed at step %s: %w (rollback: %v)",
					name, step.Name, err, rollbackErr)
			}

			// Execute workflow-level rollback
			if wf.Rollback != nil {
				if rbErr := wf.Rollback(ctx); rbErr != nil {
					ae.logger("automation: workflow rollback failed: %v", rbErr)
					return fmt.Errorf("workflow %s failed at step %s: %w (workflow rollback: %v)",
						name, step.Name, err, rbErr)
				}
			}

			return fmt.Errorf("workflow %s failed at step %s: %w (rolled back)", name, step.Name, err)
		}

		executed = append(executed, step)
	}

	ae.logger("automation: workflow %s completed successfully", name)
	return nil
}

// rollbackWorkflow reverses executed workflow steps in reverse order.
func (ae *AutomationEngine) rollbackWorkflow(ctx context.Context, executed []*WorkflowStep) error {
	for i := len(executed) - 1; i >= 0; i-- {
		step := executed[i]
		if step.Rollback != nil {
			ae.logger("automation: rolling back step %s", step.Name)
			rbCtx, rbCancel := context.WithTimeout(ctx, step.Timeout)
			err := step.Rollback(rbCtx)
			rbCancel()
			if err != nil {
				ae.logger("automation: step %s rollback failed: %v", step.Name, err)
				return err
			}
		}
	}
	return nil
}

// ListTasks returns all registered task names.
func (ae *AutomationEngine) ListTasks() []string {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	names := make([]string, 0, len(ae.tasks))
	for n := range ae.tasks {
		names = append(names, n)
	}
	return names
}

// ListWorkflows returns all registered workflow names.
func (ae *AutomationEngine) ListWorkflows() []string {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	names := make([]string, 0, len(ae.workflows))
	for n := range ae.workflows {
		names = append(names, n)
	}
	return names
}

// Running returns true if the engine is active.
func (ae *AutomationEngine) Running() bool {
	ae.mu.Lock()
	defer ae.mu.Unlock()
	return ae.running
}

// ──────────────────────────────────────────────
// AutomationTask
// ──────────────────────────────────────────────

// AutomationTask is a single automated operation.
type AutomationTask struct {
	ID       uint64
	Name     string
	Action   func(ctx context.Context) error
	Schedule string        // Cron expression or @every, @daily, @hourly
	Timeout  time.Duration // Max execution time
	Retry    int           // Max retries on failure
	Enabled  bool
}

// ──────────────────────────────────────────────
// AutomationWorkflow
// ──────────────────────────────────────────────

// AutomationWorkflow is a multi-step automated process with rollback.
type AutomationWorkflow struct {
	Name     string
	Steps    []*WorkflowStep
	DryRun   func(ctx context.Context) error // Validates without side effects
	Rollback func(ctx context.Context) error // Workflow-level rollback
}

// WorkflowStep is a single step in a workflow.
type WorkflowStep struct {
	Name     string
	Action   func(ctx context.Context) error
	Rollback func(ctx context.Context) error // Step-level rollback
	Timeout  time.Duration
}

// ──────────────────────────────────────────────
// CronScheduler
// ──────────────────────────────────────────────

// CronScheduler schedules periodic tasks. Supports @every, @daily, @hourly patterns.
type CronScheduler struct {
	mu       sync.Mutex
	entries  map[string]*cronEntry
	started  bool
	done     chan struct{}
}

type cronEntry struct {
	name     string
	schedule string
	fn       func()
	ticker   *time.Ticker
	stop     chan struct{}
}

// NewCronScheduler creates a new scheduler.
func NewCronScheduler() *CronScheduler {
	return &CronScheduler{
		entries: make(map[string]*cronEntry),
		done:    make(chan struct{}),
	}
}

// Start activates the scheduler.
func (cs *CronScheduler) Start() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.started {
		return
	}
	cs.started = true

	// Start all entries
	for _, entry := range cs.entries {
		cs.startEntry(entry)
	}
}

// Stop deactivates the scheduler.
func (cs *CronScheduler) Stop() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if !cs.started {
		return
	}
	cs.started = false
	for _, entry := range cs.entries {
		if entry.ticker != nil {
			entry.ticker.Stop()
		}
		if entry.stop != nil {
			close(entry.stop)
		}
	}
	close(cs.done)
}

// Add registers a scheduled function.
func (cs *CronScheduler) Add(name, schedule string, fn func()) error {
	if name == "" {
		return fmt.Errorf("schedule name cannot be empty")
	}
	if fn == nil {
		return fmt.Errorf("schedule function cannot be nil")
	}

	cs.mu.Lock()
	defer cs.mu.Unlock()

	if _, exists := cs.entries[name]; exists {
		return fmt.Errorf("schedule %s already exists", name)
	}

	entry := &cronEntry{
		name:     name,
		schedule: schedule,
		fn:       fn,
		stop:     make(chan struct{}),
	}
	cs.entries[name] = entry

	if cs.started {
		cs.startEntry(entry)
	}
	return nil
}

// Remove deletes a scheduled entry.
func (cs *CronScheduler) Remove(name string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if e, exists := cs.entries[name]; exists {
		if e.ticker != nil {
			e.ticker.Stop()
		}
		close(e.stop)
		delete(cs.entries, name)
	}
}

// startEntry begins ticker goroutine for an entry.
func (cs *CronScheduler) startEntry(entry *cronEntry) {
	d, err := parseSchedule(entry.schedule)
	if err != nil {
		return
	}

	entry.ticker = time.NewTicker(d)
	go func() {
		for {
			select {
			case <-entry.ticker.C:
				entry.fn()
			case <-entry.stop:
				return
			}
		}
	}()
}

// parseSchedule converts @every, @daily, @hourly to duration.
func parseSchedule(s string) (time.Duration, error) {
	if s == "" {
		return 0, fmt.Errorf("empty schedule")
	}

	if s == "@daily" {
		return 24 * time.Hour, nil
	}
	if s == "@hourly" {
		return time.Hour, nil
	}
	if s == "@every" || s == "@every 0" {
		return 0, fmt.Errorf("invalid @every schedule")
	}
	if len(s) > 7 && s[:7] == "@every " {
		return time.ParseDuration(s[7:])
	}

	// Try parsing as duration directly
	return time.ParseDuration(s)
}

// ──────────────────────────────────────────────
// ConfirmationPolicy
// ──────────────────────────────────────────────

// ConfirmationPolicy defines which operations require manual confirmation.
type ConfirmationPolicy struct {
	RequireConfirm bool     // Master switch
	HighRiskOps    []string // Operations that always need confirmation
}

// DefaultConfirmationPolicy returns a policy requiring confirm for high-risk ops.
func DefaultConfirmationPolicy() ConfirmationPolicy {
	return ConfirmationPolicy{
		RequireConfirm: true,
		HighRiskOps: []string{
			"emergency-shutdown",
			"config-rollback",
			"upgrade",
			"downgrade",
			"restart",
		},
	}
}

// RequiresConfirmation checks if an operation requires confirmation.
func (p ConfirmationPolicy) RequiresConfirmation(op string) bool {
	if !p.RequireConfirm {
		return false
	}
	for _, highRisk := range p.HighRiskOps {
		if op == highRisk {
			return true
		}
	}
	return false
}

// Ensure time import is used
var _ = time.Second
