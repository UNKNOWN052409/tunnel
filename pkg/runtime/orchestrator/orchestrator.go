package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Orchestrator is the central coordinator — the "conductor" of the Fabric Runtime.
// It manages component registration, dependency resolution, lifecycle sequencing,
// health supervision, recovery coordination, and event dispatch.
//
// Orchestrator contains NO business logic. It only coordinates execution.
type Orchestrator struct {
	registry     *Registry
	eventBus     *EventBus
	health       *HealthSupervisor
	recovery     *RecoveryCoordinator
	depGraph     *DependencyGraph
	state        atomic.Int32 // lifecycle state of the orchestrator itself
	mu           sync.Mutex
	componentsMu sync.Mutex // guards start/stop critical section

	cfg     Config
	logFunc func(format string, args ...interface{})

	metricStartupLatency  time.Duration
	metricShutdownLatency time.Duration

	startedAt time.Time
}

// Config configures the Orchestrator.
type Config struct {
	EventBufferSize    int
	HealthCheckPeriod  time.Duration
	StopTimeout        time.Duration
	RecoveryMaxRetries int
	EnableHealthCheck  bool
	LogFn              func(format string, args ...interface{})
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		EventBufferSize:    256,
		HealthCheckPeriod:  15 * time.Second,
		StopTimeout:        30 * time.Second,
		RecoveryMaxRetries: 3,
		EnableHealthCheck:  true,
	}
}

// New creates a Runtime Orchestrator.
func New(cfg Config) *Orchestrator {
	if cfg.EventBufferSize <= 0 {
		cfg.EventBufferSize = 256
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = 30 * time.Second
	}
	if cfg.LogFn == nil {
		cfg.LogFn = func(format string, args ...interface{}) {}
	}

	bus := NewEventBus(cfg.EventBufferSize)
	reg := NewRegistry()

	healthCfg := DefaultHealthConfig()
	healthCfg.CheckInterval = cfg.HealthCheckPeriod
	if healthCfg.CheckInterval <= 0 {
		healthCfg.CheckInterval = 15 * time.Second
	}
	healthCfg.MaxFailures = cfg.RecoveryMaxRetries

	health := NewHealthSupervisor(reg, bus, healthCfg)
	recovery := NewRecoveryCoordinator(reg, bus, DefaultRecoveryPolicy())

	return &Orchestrator{
		registry: reg,
		eventBus: bus,
		health:   health,
		recovery: recovery,
		cfg:      cfg,
		logFunc:  cfg.LogFn,
	}
}

// Registry returns the component registry.
func (o *Orchestrator) Registry() *Registry { return o.registry }

// EventBus returns the orchestrator's event bus.
func (o *Orchestrator) EventBus() *EventBus { return o.eventBus }

// HealthSupervisor returns the health supervisor.
func (o *Orchestrator) HealthSupervisor() *HealthSupervisor { return o.health }

// RecoveryCoordinator returns the recovery coordinator.
func (o *Orchestrator) RecoveryCoordinator() *RecoveryCoordinator { return o.recovery }

// Register adds a component to the registry. Safe before or during Bootstrap.
func (o *Orchestrator) Register(c Component) error {
	return o.registry.Register(c)
}

// Unregister removes a component. The component MUST be stopped first.
func (o *Orchestrator) Unregister(id ComponentID) error {
	return o.registry.Unregister(id)
}

// Bootstrap executes the full lifecycle sequence:
//  1. Emit RuntimeStarting
//  2. Validate dependency graph
//  3. Initialize all components
//  4. Start all components (dependency-ordered)
//  5. Start health supervision
//  6. Emit RuntimeReady
func (o *Orchestrator) Bootstrap(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.start()

	started := time.Now()
	defer func() {
		o.metricStartupLatency = time.Since(started)
	}()

	o.logFunc("orchestrator: bootstrap starting")

	o.eventBus.Emit(Event{
		Type:      EventRuntimeStarting,
		Timestamp: time.Now(),
	})

	// Build dependency graph from registered components.
	comps := o.collectComponents()
	if len(comps) == 0 {
		return fmt.Errorf("orchestrator: no components registered")
	}

	graph, err := NewDependencyGraph(comps)
	if err != nil {
		return fmt.Errorf("orchestrator bootstrap: %w", err)
	}
	o.depGraph = graph

	// Validate graph.
	if err := graph.Validate(); err != nil {
		return fmt.Errorf("orchestrator: %w", err)
	}
	o.logFunc("orchestrator: dependency graph validated (%d components)", len(comps))

	o.eventBus.Emit(Event{
		Type:      EventDependencyResolved,
		Timestamp: time.Now(),
	})

	// Initialize all components.
	startOrder := graph.TopologicalOrder()
	for _, id := range startOrder {
		o.registry.UpdateState(id, StateInitializing)
		c, _ := o.registry.Get(id)
		o.eventBus.Emit(Event{
			Type:      EventComponentInitializing,
			Component: id,
			Timestamp: time.Now(),
		})
		if err := c.Init(ctx); err != nil {
			o.registry.UpdateState(id, StateFailed)
			return fmt.Errorf("orchestrator: component %q init: %w", id, err)
		}
		o.registry.UpdateState(id, StateInitialized)
		o.eventBus.Emit(Event{
			Type:      EventComponentInitialized,
			Component: id,
			Timestamp: time.Now(),
		})
	}
	o.logFunc("orchestrator: all components initialized")

	// Start all components (dependency order).
	for _, id := range startOrder {
		o.registry.UpdateState(id, StateStarting)
		o.eventBus.Emit(Event{
			Type:      EventComponentStarting,
			Component: id,
			Timestamp: time.Now(),
		})
		if err := o.startComponent(ctx, id); err != nil {
			return err
		}
	}
	o.logFunc("orchestrator: all components started")

	// Start health supervision.
	if o.cfg.EnableHealthCheck {
		o.health.Start()
		o.logFunc("orchestrator: health supervision started")
	}

	o.eventBus.Emit(Event{
		Type:      EventRuntimeReady,
		Timestamp: time.Now(),
	})

	o.logFunc("orchestrator: bootstrap complete in %v", o.metricStartupLatency)
	return nil
}

// Shutdown performs a graceful shutdown in reverse dependency order.
// It stops health supervision, then stops components (reverse order).
func (o *Orchestrator) Shutdown(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.health == nil {
		return nil
	}

	started := time.Now()
	defer func() {
		o.metricShutdownLatency = time.Since(started)
	}()

	o.logFunc("orchestrator: shutdown starting")
	o.eventBus.Emit(Event{
		Type:      EventRuntimeStopping,
		Timestamp: time.Now(),
	})

	// Stop health supervision.
	o.health.Stop()

	if o.depGraph == nil {
		o.logFunc("orchestrator: no dependency graph, shutdown complete")
		o.eventBus.Emit(Event{
			Type:      EventRuntimeStopped,
			Timestamp: time.Now(),
		})
		return nil
	}

	// Stop in reverse dependency order.
	reverseOrder := o.depGraph.ReverseOrder()
	for _, id := range reverseOrder {
		o.registry.UpdateState(id, StateStopping)
		o.eventBus.Emit(Event{
			Type:      EventComponentStopping,
			Component: id,
			Timestamp: time.Now(),
		})

		stopCtx, stopCancel := context.WithTimeout(ctx, o.cfg.StopTimeout)
		err := o.stopComponent(stopCtx, id)
		stopCancel()

		if err != nil {
			o.logFunc("orchestrator: component %q stop error: %v", id, err)
		}
		o.registry.UpdateState(id, StateStopped)
		o.eventBus.Emit(Event{
			Type:      EventComponentStopped,
			Component: id,
			Timestamp: time.Now(),
		})
	}

	o.eventBus.Emit(Event{
		Type:      EventRuntimeStopped,
		Timestamp: time.Now(),
	})

	// Close event bus.
	o.eventBus.Close()

	o.logFunc("orchestrator: shutdown complete in %v", o.metricShutdownLatency)
	return nil
}

// startComponent handles one component start with error wrapping.
func (o *Orchestrator) startComponent(ctx context.Context, id ComponentID) error {
	c, ok := o.registry.Get(id)
	if !ok {
		return fmt.Errorf("orchestrator: component %q not found", id)
	}

	if err := c.Start(ctx); err != nil {
		o.registry.UpdateState(id, StateFailed)
		o.registry.SetError(id, err.Error())
		o.registry.RecordFailure(id)

		o.eventBus.Emit(Event{
			Type:      EventComponentFailed,
			Component: id,
			Error:     err,
			Timestamp: time.Now(),
		})

		// Attempt recovery.
		if rErr := o.recovery.Recover(ctx, id, err); rErr != nil {
			return fmt.Errorf("orchestrator: component %q start and recovery failed: %w", id, err)
		}
		return nil
	}

	o.registry.UpdateState(id, StateRunning)
	o.registry.UpdateHealth(id, core.HealthOK)

	o.eventBus.Emit(Event{
		Type:      EventComponentStarted,
		Component: id,
		Timestamp: time.Now(),
	})

	return nil
}

// stopComponent handles one component stop with error wrapping.
func (o *Orchestrator) stopComponent(ctx context.Context, id ComponentID) error {
	c, ok := o.registry.Get(id)
	if !ok {
		return nil
	}

	desc, _ := o.registry.Descriptor(id)
	if desc.State == StateStopped || desc.State == StateUnregistered {
		return nil
	}

	return c.Stop(ctx)
}

// collectComponents returns all registered Component interfaces.
func (o *Orchestrator) collectComponents() []Component {
	ids := o.registry.List()
	out := make([]Component, 0, len(ids))
	for _, id := range ids {
		c, ok := o.registry.Get(id)
		if ok {
			out = append(out, c)
		}
	}
	return out
}

// Snapshot returns descriptors for all registered components.
func (o *Orchestrator) Snapshot() []ComponentDescriptor {
	return o.registry.Snapshot()
}

// StartupLatency returns the last bootstrap duration.
func (o *Orchestrator) StartupLatency() time.Duration { return o.metricStartupLatency }

// ShutdownLatency returns the last shutdown duration.
func (o *Orchestrator) ShutdownLatency() time.Duration { return o.metricShutdownLatency }

// Mode returns the current system mode from health supervisor.
func (o *Orchestrator) Mode() SystemMode {
	return o.health.Mode()
}

// IsRunning returns true if the orchestrator has bootstrapped.
func (o *Orchestrator) IsRunning() bool {
	return o.state.Load() == 1
}

func (o *Orchestrator) start() {
	o.state.Store(1)
	o.startedAt = time.Now()
}

// HandleFailure is called when a component reports failure during operation.
// It triggers recovery coordination.
func (o *Orchestrator) HandleFailure(ctx context.Context, id ComponentID, err error) error {
	o.registry.RecordFailure(id)
	o.registry.SetError(id, err.Error())
	o.registry.UpdateHealth(id, core.HealthCritical)

	o.eventBus.Emit(Event{
		Type:      EventComponentFailed,
		Component: id,
		Error:     err,
		Timestamp: time.Now(),
	})

	return o.recovery.Recover(ctx, id, err)
}

// ConfigureComponent pushes a config update to a component.
func (o *Orchestrator) ConfigureComponent(ctx context.Context, id ComponentID, cfg map[string]string) error {
	c, ok := o.registry.Get(id)
	if !ok {
		return fmt.Errorf("orchestrator: component %q not found", id)
	}
	if err := c.Configure(ctx, cfg); err != nil {
		return fmt.Errorf("orchestrator: configure %q: %w", id, err)
	}
	o.registry.SetConfig(id, cfg)
	o.eventBus.Emit(Event{
		Type:      EventConfigurationChanged,
		Component: id,
		Payload:   cfg,
		Timestamp: time.Now(),
	})
	return nil
}
