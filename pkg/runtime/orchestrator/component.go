// Package orchestrator implements the Fabric Runtime Orchestrator (Phase 18.7.1).
// It coordinates component lifecycle, dependency resolution, health supervision,
// recovery, and runtime events. It contains no business logic.
package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// LifecycleState is the lifecycle phase of a registered component.
type LifecycleState int32

const (
	StateUnregistered LifecycleState = iota
	StateRegistered
	StateInitializing
	StateInitialized
	StateStarting
	StateRunning
	StateStopping
	StateStopped
	StateFailed
	StateIsolated
	StateDegraded
)

func (s LifecycleState) String() string {
	switch s {
	case StateUnregistered:
		return "UNREGISTERED"
	case StateRegistered:
		return "REGISTERED"
	case StateInitializing:
		return "INITIALIZING"
	case StateInitialized:
		return "INITIALIZED"
	case StateStarting:
		return "STARTING"
	case StateRunning:
		return "RUNNING"
	case StateStopping:
		return "STOPPING"
	case StateStopped:
		return "STOPPED"
	case StateFailed:
		return "FAILED"
	case StateIsolated:
		return "ISOLATED"
	case StateDegraded:
		return "DEGRADED"
	default:
		return "UNKNOWN"
	}
}

// ComponentID uniquely identifies a runtime component.
type ComponentID string

// Component is the unified lifecycle contract every subsystem must implement
// (or adapt to) for Runtime Orchestrator coordination.
type Component interface {
	// ID returns the unique component identifier.
	ID() ComponentID
	// Version returns the component semantic version string.
	Version() string
	// Capabilities returns capability labels this component provides.
	Capabilities() []string
	// Dependencies returns component IDs that must be running before this one starts.
	Dependencies() []ComponentID
	// Priority influences deterministic ordering among peers with equal deps (lower = earlier).
	Priority() int
	// Init performs one-time initialization (may be no-op).
	Init(ctx context.Context) error
	// Start begins component operation.
	Start(ctx context.Context) error
	// Stop terminates component operation gracefully.
	Stop(ctx context.Context) error
	// Health returns current health.
	Health(ctx context.Context) core.HealthStatus
	// Metrics returns a snapshot of component metrics (may be empty).
	Metrics(ctx context.Context) map[string]float64
	// Configure applies a configuration update. Implementations should validate.
	Configure(ctx context.Context, cfg map[string]string) error
}

// ComponentDescriptor is the registry view of a component.
type ComponentDescriptor struct {
	ID            ComponentID
	Version       string
	Capabilities  []string
	Dependencies  []ComponentID
	Priority      int
	Health        core.HealthStatus
	State         LifecycleState
	MetricsPath   string
	Config        map[string]string
	LastError     string
	FailureCount  int64
	RestartCount  int64
	LastHeartbeat time.Time
	LastLatency   time.Duration
	Isolated      bool
}

// Snapshot copies descriptor fields safely for external use.
func (d ComponentDescriptor) Snapshot() ComponentDescriptor {
	out := d
	if d.Capabilities != nil {
		out.Capabilities = append([]string(nil), d.Capabilities...)
	}
	if d.Dependencies != nil {
		out.Dependencies = append([]ComponentID(nil), d.Dependencies...)
	}
	if d.Config != nil {
		out.Config = make(map[string]string, len(d.Config))
		for k, v := range d.Config {
			out.Config[k] = v
		}
	}
	return out
}

// FuncComponent adapts plain functions into a Component.
// Used to wrap existing subsystems without rewriting them.
type FuncComponent struct {
	id           ComponentID
	version      string
	capabilities []string
	deps         []ComponentID
	priority     int

	initFn      func(context.Context) error
	startFn     func(context.Context) error
	stopFn      func(context.Context) error
	healthFn    func(context.Context) core.HealthStatus
	metricsFn   func(context.Context) map[string]float64
	configureFn func(context.Context, map[string]string) error

	mu sync.Mutex
}

// FuncComponentOption configures a FuncComponent.
type FuncComponentOption func(*FuncComponent)

// WithVersion sets the component version.
func WithVersion(v string) FuncComponentOption {
	return func(c *FuncComponent) { c.version = v }
}

// WithCapabilities sets capability labels.
func WithCapabilities(caps ...string) FuncComponentOption {
	return func(c *FuncComponent) { c.capabilities = append([]string(nil), caps...) }
}

// WithDependencies sets hard dependencies.
func WithDependencies(deps ...ComponentID) FuncComponentOption {
	return func(c *FuncComponent) { c.deps = append([]ComponentID(nil), deps...) }
}

// WithPriority sets ordering priority (lower starts earlier among peers).
func WithPriority(p int) FuncComponentOption {
	return func(c *FuncComponent) { c.priority = p }
}

// WithInit sets the Init hook.
func WithInit(fn func(context.Context) error) FuncComponentOption {
	return func(c *FuncComponent) { c.initFn = fn }
}

// WithStart sets the Start hook.
func WithStart(fn func(context.Context) error) FuncComponentOption {
	return func(c *FuncComponent) { c.startFn = fn }
}

// WithStop sets the Stop hook.
func WithStop(fn func(context.Context) error) FuncComponentOption {
	return func(c *FuncComponent) { c.stopFn = fn }
}

// WithHealth sets the Health hook.
func WithHealth(fn func(context.Context) core.HealthStatus) FuncComponentOption {
	return func(c *FuncComponent) { c.healthFn = fn }
}

// WithMetrics sets the Metrics hook.
func WithMetrics(fn func(context.Context) map[string]float64) FuncComponentOption {
	return func(c *FuncComponent) { c.metricsFn = fn }
}

// WithConfigure sets the Configure hook.
func WithConfigure(fn func(context.Context, map[string]string) error) FuncComponentOption {
	return func(c *FuncComponent) { c.configureFn = fn }
}

// NewFuncComponent builds an adapter component.
func NewFuncComponent(id ComponentID, opts ...FuncComponentOption) *FuncComponent {
	c := &FuncComponent{
		id:      id,
		version: "0.0.0",
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *FuncComponent) ID() ComponentID        { return c.id }
func (c *FuncComponent) Version() string        { return c.version }
func (c *FuncComponent) Capabilities() []string { return append([]string(nil), c.capabilities...) }
func (c *FuncComponent) Dependencies() []ComponentID {
	return append([]ComponentID(nil), c.deps...)
}
func (c *FuncComponent) Priority() int { return c.priority }

func (c *FuncComponent) Init(ctx context.Context) error {
	if c.initFn == nil {
		return nil
	}
	return c.initFn(ctx)
}

func (c *FuncComponent) Start(ctx context.Context) error {
	if c.startFn == nil {
		return nil
	}
	return c.startFn(ctx)
}

func (c *FuncComponent) Stop(ctx context.Context) error {
	if c.stopFn == nil {
		return nil
	}
	return c.stopFn(ctx)
}

func (c *FuncComponent) Health(ctx context.Context) core.HealthStatus {
	if c.healthFn == nil {
		return core.HealthOK
	}
	return c.healthFn(ctx)
}

func (c *FuncComponent) Metrics(ctx context.Context) map[string]float64 {
	if c.metricsFn == nil {
		return map[string]float64{}
	}
	return c.metricsFn(ctx)
}

func (c *FuncComponent) Configure(ctx context.Context, cfg map[string]string) error {
	if c.configureFn == nil {
		return nil
	}
	return c.configureFn(ctx, cfg)
}

// ValidateComponent performs basic contract checks.
func ValidateComponent(c Component) error {
	if c == nil {
		return fmt.Errorf("orchestrator: nil component")
	}
	if c.ID() == "" {
		return fmt.Errorf("orchestrator: empty component id")
	}
	return nil
}
