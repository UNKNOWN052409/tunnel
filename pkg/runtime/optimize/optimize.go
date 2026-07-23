// Package optimize implements the Performance & Resource Optimization Engine (PROE).
// It provides a deterministic, non-ML adaptive optimization framework and a set of
// modular optimizers that monitor, measure, and improve runtime execution.
package optimize

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize/adapt"
)

// Config configures the Adaptive Optimization Framework.
type Config struct {
	SamplingInterval   time.Duration
	EvaluationInterval time.Duration
	Cooldown           time.Duration
	RollbackThreshold  float64
	RingBufferSize     int
	Enabled            bool
}

// DefaultConfig returns a sensible default configuration.
func DefaultConfig() Config {
	return Config{
		SamplingInterval:   time.Second,
		EvaluationInterval: 5 * time.Second,
		Cooldown:           10 * time.Second,
		RollbackThreshold:  0.05,
		RingBufferSize:     4096,
		Enabled:            true,
	}
}

// Observer receives lifecycle events from the Adaptive Framework.
type Observer interface {
	OnOptimizationApplied(opt Optimization, before float64, after float64)
	OnOptimizationRolledBack(opt Optimization, reason string)
	OnError(optimizerName string, err error)
}

// Optimization describes a single optimization action.
type Optimization struct {
	Optimizer  string
	Action     string
	Key        string
	OldValue   string
	NewValue   string
	Reason     string
	MetricName string
}

// OptimizationImpact records the measured effect of an optimization.
type OptimizationImpact struct {
	Optimization Optimization
	Delta        float64
	Duration     time.Duration
	RolledBack   bool
}

// MetricSample is a single observation from an optimizer.
type MetricSample struct {
	Name      string
	Value     float64
	Timestamp time.Time
	Labels    map[string]string
}

// Optimizer is the interface every PROE optimizer must implement.
type Optimizer interface {
	Name() string
	Measure(ctx context.Context) []MetricSample
	Optimize(ctx context.Context, metrics []MetricSample) *Optimization
	Reset() error
}

// optimizerAdapter wraps an Optimizer to implement the adapt.Optimizer interface.
type optimizerAdapter struct {
	opt  Optimizer
	ring *adapt.RingBuffer
}

func (oa *optimizerAdapter) Name() string { return oa.opt.Name() }

func (oa *optimizerAdapter) Measure(ctx context.Context) []adapt.MetricSample {
	samples := oa.opt.Measure(ctx)
	adapted := make([]adapt.MetricSample, len(samples))
	for i, s := range samples {
		adapted[i] = adapt.MetricSample{
			Name:      s.Name,
			Value:     s.Value,
			Timestamp: s.Timestamp,
		}
	}
	return adapted
}

func (oa *optimizerAdapter) Optimize(ctx context.Context, metrics []adapt.MetricSample) *adapt.Optimization {
	mAdapted := make([]MetricSample, len(metrics))
	for i, m := range metrics {
		mAdapted[i] = MetricSample{
			Name:      m.Name,
			Value:     m.Value,
			Timestamp: m.Timestamp,
		}
	}
	opt := oa.opt.Optimize(ctx, mAdapted)
	if opt == nil {
		return nil
	}
	return &adapt.Optimization{
		Optimizer:  opt.Optimizer,
		Action:     opt.Action,
		Key:        opt.Key,
		OldValue:   opt.OldValue,
		NewValue:   opt.NewValue,
		Reason:     opt.Reason,
		MetricName: opt.MetricName,
	}
}

func (oa *optimizerAdapter) Reset() error { return oa.opt.Reset() }

// frameworkBridge allows the adapt package to call back into AdaptiveFramework.
type frameworkBridge struct {
	af *AdaptiveFramework
}

func (fb *frameworkBridge) Optimizers() map[string]adapt.Optimizer {
	fb.af.mu.RLock()
	defer fb.af.mu.RUnlock()
	result := make(map[string]adapt.Optimizer, len(fb.af.optimizers))
	for name, opt := range fb.af.optimizers {
		result[name] = opt
	}
	return result
}

func (fb *frameworkBridge) NotifyError(name string, err error) {
	fb.af.notifyError(name, err)
}

func (fb *frameworkBridge) IncrementSamples() {
	fb.af.totalSamples.Add(1)
}

func (fb *frameworkBridge) ApplyOptimization(ctx context.Context, opt adapt.Optimization) error {
	fb.af.totalApplied.Add(1)
	if fb.af.logger != nil {
		fb.af.logger.Info("optimization applied",
			"optimizer", opt.Optimizer,
			"action", opt.Action,
			"reason", opt.Reason,
		)
	}
	return nil
}

func (fb *frameworkBridge) RollbackOptimization(ctx context.Context, opt adapt.Optimization, reason string) {
	fb.af.totalRolledBack.Add(1)
	if fb.af.logger != nil {
		fb.af.logger.Warn("optimization rolled back", nil,
			"optimizer", opt.Optimizer,
			"action", opt.Action,
			"reason", reason,
		)
	}
	fb.af.notifyOptimizationRolledBack(Optimization{
		Optimizer: opt.Optimizer,
		Action:    opt.Action,
		Key:       opt.Key,
		OldValue:  opt.OldValue,
		NewValue:  opt.NewValue,
		Reason:    opt.Reason,
	}, reason)
}

// AdaptiveFramework is the central coordinator for all optimizers.
type AdaptiveFramework struct {
	cfg        Config
	mu         sync.RWMutex
	optimizers map[string]*optimizerAdapter
	observers  []Observer
	bridge     *frameworkBridge

	registry *observability.MetricsRegistry
	logger   *observability.Logger

	collector *adapt.Collector
	evaluator *adapt.Evaluator
	ringBuf   *adapt.RingBuffer

	running atomic.Bool
	stopCh  chan struct{}
	doneCh  chan struct{}

	totalSamples     atomic.Int64
	totalEvaluations atomic.Int64
	totalApplied     atomic.Int64
	totalRolledBack  atomic.Int64
}

// NewAdaptiveFramework creates a new framework with the given config.
func NewAdaptiveFramework(cfg Config, registry *observability.MetricsRegistry, logger *observability.Logger) *AdaptiveFramework {
	af := &AdaptiveFramework{
		cfg:        cfg,
		optimizers: make(map[string]*optimizerAdapter),
		registry:   registry,
		logger:     logger,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	af.bridge = &frameworkBridge{af: af}
	af.ringBuf = adapt.NewRingBuffer(cfg.RingBufferSize)

	adaptCfg := adapt.DefaultCollectorConfig()
	adaptCfg.SamplingInterval = cfg.SamplingInterval
	af.collector = adapt.NewCollector(af.bridge, af.ringBuf, adaptCfg)

	evalCfg := adapt.DefaultEvaluatorConfig()
	evalCfg.EvaluationInterval = cfg.EvaluationInterval
	evalCfg.Cooldown = cfg.Cooldown
	evalCfg.RollbackFraction = cfg.RollbackThreshold
	af.evaluator = adapt.NewEvaluator(af.bridge, af.ringBuf, evalCfg)

	return af
}

// RegisterOptimizer adds an optimizer to the framework.
func (af *AdaptiveFramework) RegisterOptimizer(opt Optimizer) error {
	af.mu.Lock()
	defer af.mu.Unlock()
	name := opt.Name()
	if _, exists := af.optimizers[name]; exists {
		return &Error{Code: ErrOptimizerAlreadyRegistered, Message: "optimizer already registered: " + name}
	}
	adapter := &optimizerAdapter{opt: opt}
	af.optimizers[name] = adapter
	return nil
}

// UnregisterOptimizer removes an optimizer from the framework.
func (af *AdaptiveFramework) UnregisterOptimizer(name string) {
	af.mu.Lock()
	defer af.mu.Unlock()
	delete(af.optimizers, name)
}

// AddObserver registers an observer for lifecycle events.
func (af *AdaptiveFramework) AddObserver(o Observer) {
	af.mu.Lock()
	defer af.mu.Unlock()
	af.observers = append(af.observers, o)
}

// Start begins the feedback loop.
func (af *AdaptiveFramework) Start(ctx context.Context) error {
	if !af.running.CompareAndSwap(false, true) {
		return &Error{Code: ErrAlreadyStarted, Message: "adaptive framework already started"}
	}

	go af.collector.Run(ctx)
	go af.evaluator.Run(ctx)

	if af.logger != nil {
		af.logger.Info("adaptive optimization framework started",
			"sampling_interval", af.cfg.SamplingInterval,
			"evaluation_interval", af.cfg.EvaluationInterval,
			"cooldown", af.cfg.Cooldown,
			"enabled", af.cfg.Enabled,
		)
	}
	return nil
}

// Stop gracefully stops the feedback loop.
func (af *AdaptiveFramework) Stop() {
	if !af.running.Load() {
		return
	}
	af.collector.Stop()
	af.evaluator.Stop()
	af.running.Store(false)
	if af.logger != nil {
		af.logger.Info("adaptive optimization framework stopped")
	}
}

// Metrics returns key framework metrics.
func (af *AdaptiveFramework) Metrics() map[string]int64 {
	return map[string]int64{
		"total_samples":     af.totalSamples.Load(),
		"total_evaluations": af.totalEvaluations.Load(),
		"total_applied":     af.totalApplied.Load(),
		"total_rolled_back": af.totalRolledBack.Load(),
	}
}

// GetOptimizer returns a registered optimizer by name, or nil.
func (af *AdaptiveFramework) GetOptimizer(name string) Optimizer {
	af.mu.RLock()
	defer af.mu.RUnlock()
	adapter := af.optimizers[name]
	if adapter == nil {
		return nil
	}
	return adapter.opt
}

// Config returns a copy of the config.
func (af *AdaptiveFramework) Config() Config {
	return af.cfg
}

func (af *AdaptiveFramework) notifyOptimizationApplied(opt Optimization, before, after float64) {
	af.mu.RLock()
	observers := make([]Observer, len(af.observers))
	copy(observers, af.observers)
	af.mu.RUnlock()
	for _, o := range observers {
		o.OnOptimizationApplied(opt, before, after)
	}
}

func (af *AdaptiveFramework) notifyOptimizationRolledBack(opt Optimization, reason string) {
	af.mu.RLock()
	observers := make([]Observer, len(af.observers))
	copy(observers, af.observers)
	af.mu.RUnlock()
	for _, o := range observers {
		o.OnOptimizationRolledBack(opt, reason)
	}
}

func (af *AdaptiveFramework) notifyError(name string, err error) {
	af.mu.RLock()
	observers := make([]Observer, len(af.observers))
	copy(observers, af.observers)
	af.mu.RUnlock()
	for _, o := range observers {
		o.OnError(name, err)
	}
}

// Error codes for the optimize package.
const (
	ErrOptimizerAlreadyRegistered = "optimizer_already_registered"
	ErrAlreadyStarted             = "already_started"
	ErrOptimizerNotFound          = "optimizer_not_found"
	ErrOptimizationFailed         = "optimization_failed"
	ErrInvalidConfig              = "invalid_config"
)

// Error is a structured error for the optimize package.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string {
	return e.Message + " (" + e.Code + ")"
}
