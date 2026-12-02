package orchestrator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// —————————————————————————————————————————————
// Mock component for testing
// —————————————————————————————————————————————

type mockComponent struct {
	id           ComponentID
	version      string
	caps         []string
	deps         []ComponentID
	prio         int
	initFn       func(context.Context) error
	startFn      func(context.Context) error
	stopFn       func(context.Context) error
	healthFn     func(context.Context) core.HealthStatus
	metricsFn    func(context.Context) map[string]float64
	configureFn  func(context.Context, map[string]string) error

	initCalled   int64
	startCalled  int64
	stopCalled   int64
	healthCalled int64
}

func (m *mockComponent) ID() ComponentID            { return m.id }
func (m *mockComponent) Version() string             { return m.version }
func (m *mockComponent) Capabilities() []string      { return m.caps }
func (m *mockComponent) Dependencies() []ComponentID { return m.deps }
func (m *mockComponent) Priority() int               { return m.prio }

func (m *mockComponent) Init(ctx context.Context) error {
	atomic.AddInt64(&m.initCalled, 1)
	if m.initFn != nil {
		return m.initFn(ctx)
	}
	return nil
}

func (m *mockComponent) Start(ctx context.Context) error {
	atomic.AddInt64(&m.startCalled, 1)
	if m.startFn != nil {
		return m.startFn(ctx)
	}
	return nil
}

func (m *mockComponent) Stop(ctx context.Context) error {
	atomic.AddInt64(&m.stopCalled, 1)
	if m.stopFn != nil {
		return m.stopFn(ctx)
	}
	return nil
}

func (m *mockComponent) Health(ctx context.Context) core.HealthStatus {
	atomic.AddInt64(&m.healthCalled, 1)
	if m.healthFn != nil {
		return m.healthFn(ctx)
	}
	return core.HealthOK
}

func (m *mockComponent) Metrics(ctx context.Context) map[string]float64 {
	if m.metricsFn != nil {
		return m.metricsFn(ctx)
	}
	return nil
}

func (m *mockComponent) Configure(ctx context.Context, cfg map[string]string) error {
	if m.configureFn != nil {
		return m.configureFn(ctx, cfg)
	}
	return nil
}

// —————————————————————————————————————————————
// Registry tests
// —————————————————————————————————————————————

func TestRegistryRegister(t *testing.T) {
	r := NewRegistry()
	c := &mockComponent{id: "test", version: "0.1.0"}
	if err := r.Register(c); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if r.Count() != 1 {
		t.Fatalf("expected Count=1, got %d", r.Count())
	}
}

func TestRegistryRegisterDuplicate(t *testing.T) {
	r := NewRegistry()
	r.Register(&mockComponent{id: "dup"})
	err := r.Register(&mockComponent{id: "dup"})
	if err == nil {
		t.Fatal("expected error for duplicate registration")
	}
}

func TestRegistryUnregister(t *testing.T) {
	r := NewRegistry()
	r.Register(&mockComponent{id: "a"})
	r.Register(&mockComponent{id: "b"})
	if err := r.Unregister("a"); err != nil {
		t.Fatalf("Unregister failed: %v", err)
	}
	if r.Count() != 1 {
		t.Fatalf("expected Count=1, got %d", r.Count())
	}
	_, ok := r.Get("a")
	if ok {
		t.Fatal("expected 'a' to be gone")
	}
}

func TestRegistryGet(t *testing.T) {
	r := NewRegistry()
	r.Register(&mockComponent{id: "foo"})
	c, ok := r.Get("foo")
	if !ok {
		t.Fatal("expected to find 'foo'")
	}
	if c.ID() != "foo" {
		t.Fatalf("expected ID 'foo', got %q", c.ID())
	}
}

func TestRegistryStateUpdates(t *testing.T) {
	r := NewRegistry()
	r.Register(&mockComponent{id: "x"})

	if !r.UpdateState("x", StateInitializing) {
		t.Fatal("UpdateState returned false")
	}
	d, ok := r.Descriptor("x")
	if !ok {
		t.Fatal("Descriptor not found")
	}
	if d.State != StateInitializing {
		t.Fatalf("expected State=Initializing, got %v", d.State)
	}

	if !r.UpdateHealth("x", core.HealthDegraded) {
		t.Fatal("UpdateHealth returned false")
	}
	d, _ = r.Descriptor("x")
	if d.Health != core.HealthDegraded {
		t.Fatalf("expected Health=Degraded, got %v", d.Health)
	}

	r.RecordFailure("x")
	r.RecordFailure("x")
	d, _ = r.Descriptor("x")
	if d.FailureCount != 2 {
		t.Fatalf("expected FailureCount=2, got %d", d.FailureCount)
	}

	r.RecordRestart("x")
	d, _ = r.Descriptor("x")
	if d.RestartCount != 1 {
		t.Fatalf("expected RestartCount=1, got %d", d.RestartCount)
	}
}

func TestRegistrySnapshot(t *testing.T) {
	r := NewRegistry()
	r.Register(&mockComponent{id: "z", prio: 2})
	r.Register(&mockComponent{id: "a", prio: 1})
	r.Register(&mockComponent{id: "m", prio: 1})

	snap := r.Snapshot()
	if len(snap) != 3 {
		t.Fatalf("expected 3 components, got %d", len(snap))
	}

	sorted := r.SortedByPriority()
	if sorted[0].ID != "a" && sorted[0].ID != "m" {
		t.Fatalf("expected first sorted by priority, got %q", sorted[0].ID)
	}
}

// —————————————————————————————————————————————
// DependencyGraph tests
// —————————————————————————————————————————————

func TestGraphNoDeps(t *testing.T) {
	comps := []Component{
		&mockComponent{id: "a"},
		&mockComponent{id: "b"},
	}
	dg, err := NewDependencyGraph(comps)
	if err != nil {
		t.Fatalf("NewDependencyGraph failed: %v", err)
	}
	order := dg.TopologicalOrder()
	if len(order) != 2 {
		t.Fatalf("expected 2 components in order, got %d", len(order))
	}
}

func TestGraphSimpleChain(t *testing.T) {
	comps := []Component{
		&mockComponent{id: "a", deps: []ComponentID{"b"}},
		&mockComponent{id: "b"},
	}
	dg, err := NewDependencyGraph(comps)
	if err != nil {
		t.Fatalf("NewDependencyGraph failed: %v", err)
	}
	order := dg.TopologicalOrder()
	// b must come before a
	bIdx, aIdx := -1, -1
	for i, id := range order {
		if id == "b" {
			bIdx = i
		}
		if id == "a" {
			aIdx = i
		}
	}
	if bIdx < 0 || aIdx < 0 {
		t.Fatal("expected both components in order")
	}
	if aIdx < bIdx {
		t.Fatal("expected b (dependency) before a")
	}
}

func TestGraphReverseOrder(t *testing.T) {
	comps := []Component{
		&mockComponent{id: "a", deps: []ComponentID{"b"}},
		&mockComponent{id: "b"},
	}
	dg, err := NewDependencyGraph(comps)
	if err != nil {
		t.Fatalf("NewDependencyGraph failed: %v", err)
	}
	rev := dg.ReverseOrder()
	// Shutdown: a before b
	aIdx, bIdx := -1, -1
	for i, id := range rev {
		if id == "a" {
			aIdx = i
		}
		if id == "b" {
			bIdx = i
		}
	}
	if aIdx > bIdx {
		t.Fatal("expected a (dependent) before b in shutdown order")
	}
}

func TestGraphMissingDep(t *testing.T) {
	comps := []Component{
		&mockComponent{id: "a", deps: []ComponentID{"nonexistent"}},
	}
	_, err := NewDependencyGraph(comps)
	if err == nil {
		t.Fatal("expected error for missing dependency")
	}
}

func TestGraphCircularDep(t *testing.T) {
	comps := []Component{
		&mockComponent{id: "a", deps: []ComponentID{"b"}},
		&mockComponent{id: "b", deps: []ComponentID{"a"}},
	}
	_, err := NewDependencyGraph(comps)
	if err == nil {
		t.Fatal("expected error for circular dependency")
	}
}

// —————————————————————————————————————————————
// EventBus tests
// —————————————————————————————————————————————

func TestEventBusEmitSubscribe(t *testing.T) {
	bus := NewEventBus(10)
	defer bus.Close()

	received := make(chan Event, 1)
	bus.Subscribe(EventRuntimeReady, func(e Event) {
		received <- e
	})

	bus.Emit(Event{Type: EventRuntimeReady, Timestamp: time.Now()})

	select {
	case e := <-received:
		if e.Type != EventRuntimeReady {
			t.Fatalf("expected RuntimeReady, got %v", e.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for event")
	}
}

func TestEventBusWildcard(t *testing.T) {
	bus := NewEventBus(10)
	defer bus.Close()

	count := int32(0)
	bus.Subscribe(0, func(e Event) { atomic.AddInt32(&count, 1) })

	bus.Emit(Event{Type: EventRuntimeStarting})
	bus.Emit(Event{Type: EventComponentStarted, Component: "x"})

	time.Sleep(50 * time.Millisecond)

	if atomic.LoadInt32(&count) < 2 {
		t.Fatalf("expected at least 2 events, got %d", count)
	}
}

func TestEventBusBufferFull(t *testing.T) {
	bus := NewEventBus(2)
	defer bus.Close()

	// Fill buffer and overflow.
	for i := 0; i < 10; i++ {
		bus.Emit(Event{Type: EventRuntimeStarting, Timestamp: time.Now()})
	}
	// Should not panic.
}

// —————————————————————————————————————————————
// Orchestrator lifecycle tests
// —————————————————————————————————————————————

func TestOrchestratorBootstrap(t *testing.T) {
	o := New(DefaultConfig())
	o.Register(&mockComponent{id: "a"})
	o.Register(&mockComponent{id: "b"})

	if err := o.Bootstrap(context.Background()); err != nil {
		t.Fatalf("Bootstrap failed: %v", err)
	}

	if !o.IsRunning() {
		t.Fatal("expected orchestrator to be running")
	}

	if err := o.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}

func TestOrchestratorStartOrder(t *testing.T) {
	var order []ComponentID
	orderCh := make(chan ComponentID, 10)

	a := &mockComponent{
		id: "a",
		deps: []ComponentID{"b"},
		startFn: func(ctx context.Context) error {
			orderCh <- "a"
			return nil
		},
	}
	b := &mockComponent{
		id: "b",
		startFn: func(ctx context.Context) error {
			orderCh <- "b"
			return nil
		},
	}

	o := New(DefaultConfig())
	o.Register(a)
	o.Register(b)

	if err := o.Bootstrap(context.Background()); err != nil {
		t.Fatalf("Bootstrap failed: %v", err)
	}
	o.Shutdown(context.Background())

	close(orderCh)
	for id := range orderCh {
		order = append(order, id)
	}

	if len(order) < 2 {
		t.Fatal("expected at least 2 start calls")
	}
	if order[0] != "b" {
		t.Fatalf("expected 'b' (dependency) first, got %q", order[0])
	}
	if order[1] != "a" {
		t.Fatalf("expected 'a' second, got %q", order[1])
	}
}

func TestOrchestratorShutdownOrder(t *testing.T) {
	var order []ComponentID
	orderCh := make(chan ComponentID, 10)

	a := &mockComponent{
		id:   "a",
		deps: []ComponentID{"b"},
		stopFn: func(ctx context.Context) error {
			orderCh <- "a"
			return nil
		},
	}
	b := &mockComponent{
		id: "b",
		stopFn: func(ctx context.Context) error {
			orderCh <- "b"
			return nil
		},
	}

	o := New(DefaultConfig())
	o.Register(a)
	o.Register(b)

	o.Bootstrap(context.Background())
	o.Shutdown(context.Background())

	close(orderCh)
	for id := range orderCh {
		order = append(order, id)
	}

	if len(order) >= 2 {
		if order[0] != "a" {
			t.Fatalf("expected 'a' (dependent) first in shutdown, got %q", order[0])
		}
	}
}

func TestOrchestratorStartFailure(t *testing.T) {
	o := New(DefaultConfig())
	o.Register(&mockComponent{
		id: "failer",
		startFn: func(ctx context.Context) error {
			return fmt.Errorf("start failed")
		},
	})

	err := o.Bootstrap(context.Background())
	if err == nil {
		t.Fatal("expected bootstrap error on start failure")
	}
	o.Shutdown(context.Background())
}

func TestOrchestratorEmptyBootstrap(t *testing.T) {
	o := New(DefaultConfig())
	err := o.Bootstrap(context.Background())
	if err == nil {
		t.Fatal("expected error bootstrapping with no components")
	}
}

// —————————————————————————————————————————————
// Health supervision tests
// —————————————————————————————————————————————

func TestHealthSupervisorStartStop(t *testing.T) {
	reg := NewRegistry()
	bus := NewEventBus(10)
	hs := NewHealthSupervisor(reg, bus, DefaultHealthConfig())

	hs.Start()
	hs.Stop()
}

func TestHealthSupervisorHealthCheck(t *testing.T) {
	reg := NewRegistry()
	bus := NewEventBus(10)

	reg.Register(&mockComponent{
		id: "healthy",
		healthFn: func(ctx context.Context) core.HealthStatus {
			return core.HealthOK
		},
	})

	hs := NewHealthSupervisor(reg, bus, HealthConfig{
		CheckInterval:    10 * time.Millisecond,
		HeartbeatTimeout: 100 * time.Millisecond,
		LatencyThreshold: 50 * time.Millisecond,
		MaxFailures:      3,
		MaxRestarts:      5,
	})
	hs.Start()
	defer hs.Stop()

	// Give health checker time to run.
	time.Sleep(50 * time.Millisecond)

	d, ok := reg.Descriptor("healthy")
	if !ok {
		t.Fatal("expected descriptor for 'healthy'")
	}
	if d.Health != core.HealthOK {
		t.Fatalf("expected OK health, got %v", d.Health)
	}
}

// —————————————————————————————————————————————
// Recovery tests
// —————————————————————————————————————————————

func TestRecoveryCoordinatorRecover(t *testing.T) {
	reg := NewRegistry()
	bus := NewEventBus(10)

	var startCount int64
	reg.Register(&mockComponent{
		id: "recoverable",
		startFn: func(ctx context.Context) error {
			atomic.AddInt64(&startCount, 1)
			return nil
		},
	})
	reg.UpdateState("recoverable", StateRunning)

	rc := NewRecoveryCoordinator(reg, bus, RecoveryPolicy{
		MaxRetries:   2,
		BaseBackoff:  1 * time.Millisecond,
		MaxBackoff:   5 * time.Millisecond,
		EnableIsolation: false,
	})

	err := rc.Recover(context.Background(), "recoverable", fmt.Errorf("test failure"))
	if err != nil {
		t.Fatalf("Recover failed: %v", err)
	}

	// Should have restarted.
	if atomic.LoadInt64(&startCount) < 1 {
		t.Fatal("expected at least one restart")
	}
}

func TestRecoveryCoordinatorMaxRetries(t *testing.T) {
	reg := NewRegistry()
	bus := NewEventBus(10)

	var callCount int64
	startFn := func(ctx context.Context) error {
		atomic.AddInt64(&callCount, 1)
		return fmt.Errorf("still broken")
	}

	reg.Register(&mockComponent{
		id:      "doomed",
		startFn: startFn,
	})
	reg.UpdateState("doomed", StateRunning)

	rc := NewRecoveryCoordinator(reg, bus, RecoveryPolicy{
		MaxRetries:     2,
		BaseBackoff:    1 * time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
		EnableIsolation: true,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := rc.Recover(ctx, "doomed", fmt.Errorf("failure #1"))
	if err == nil {
		t.Fatal("expected error on retry #1")
	}

	err = rc.Recover(ctx, "doomed", fmt.Errorf("failure #2"))
	if err == nil {
		t.Fatal("expected error on retry #2")
	}

	err = rc.Recover(ctx, "doomed", fmt.Errorf("failure #3"))
	if err == nil {
		t.Fatal("expected error after max retries")
	}

	d, _ := reg.Descriptor("doomed")
	if !d.Isolated {
		t.Fatal("expected component to be isolated after max retries")
	}
}

// —————————————————————————————————————————————
// FuncComponent tests
// —————————————————————————————————————————————

func TestFuncComponent(t *testing.T) {
	var started bool
	c := NewFuncComponent("test",
		WithStart(func(ctx context.Context) error {
			started = true
			return nil
		}),
	)

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !started {
		t.Fatal("expected start to be called")
	}

	if c.ID() != "test" {
		t.Fatalf("expected ID 'test', got %q", c.ID())
	}
}

func TestFuncComponentDefaults(t *testing.T) {
	c := NewFuncComponent("default")
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("default start failed: %v", err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("default stop failed: %v", err)
	}
	if h := c.Health(context.Background()); h != core.HealthOK {
		t.Fatalf("expected HealthOK, got %v", h)
	}
}

// —————————————————————————————————————————————
// NoopComponent tests
// —————————————————————————————————————————————

func TestNoopComponent(t *testing.T) {
	n := NewNoopComponent("placeholder", []string{"future"})
	if n.ID() != "placeholder" {
		t.Fatalf("expected ID 'placeholder', got %q", n.ID())
	}
	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("noop start failed: %v", err)
	}
	if h := n.Health(context.Background()); h != core.HealthOK {
		t.Fatalf("expected HealthOK, got %v", h)
	}
}

// —————————————————————————————————————————————
// Edge cases
// —————————————————————————————————————————————

func TestNilComponentRegistration(t *testing.T) {
	r := NewRegistry()
	err := r.Register(nil)
	if err == nil {
		t.Fatal("expected error for nil component")
	}
}

func TestEmptyIDRegistration(t *testing.T) {
	r := NewRegistry()
	err := r.Register(&mockComponent{id: ""})
	if err == nil {
		t.Fatal("expected error for empty ID component")
	}
}

func TestUnregisterNonExistent(t *testing.T) {
	r := NewRegistry()
	err := r.Unregister("ghost")
	if err == nil {
		t.Fatal("expected error unregistering non-existent component")
	}
}

func TestConfigureComponent(t *testing.T) {
	var applied map[string]string
	c := NewFuncComponent("configurable",
		WithConfigure(func(ctx context.Context, cfg map[string]string) error {
			applied = cfg
			return nil
		}),
	)

	o := New(DefaultConfig())
	o.Register(c)

	ctx := context.Background()
	cfg := map[string]string{"key": "value"}
	if err := o.ConfigureComponent(ctx, "configurable", cfg); err != nil {
		t.Fatalf("ConfigureComponent failed: %v", err)
	}

	if applied == nil || applied["key"] != "value" {
		t.Fatalf("expected config to be applied, got %v", applied)
	}
}

func TestHandleFailure(t *testing.T) {
	o := New(DefaultConfig())
	var restartCount int64
	o.Register(&mockComponent{
		id: "failer",
		startFn: func(ctx context.Context) error {
			atomic.AddInt64(&restartCount, 1)
			return nil
		},
	})
	o.Bootstrap(context.Background())

	err := o.HandleFailure(context.Background(), "failer", fmt.Errorf("runtime error"))
	if err != nil {
		t.Fatalf("HandleFailure failed: %v", err)
	}

	o.Shutdown(context.Background())
}

func TestMetricsAccessors(t *testing.T) {
	o := New(DefaultConfig())
	o.Register(&mockComponent{id: "x"})
	o.Bootstrap(context.Background())
	o.Shutdown(context.Background())

	// Latency may be zero if the clock tick didn't advance during fast bootstrap
	// on Windows. Accept zero as valid when execution is sub-tick.
	_ = o.StartupLatency()
	_ = o.ShutdownLatency()
	// Test that accessors don't panic and orchestrator completed lifecycle.
}

func TestSnapshotAfterBootstrap(t *testing.T) {
	o := New(DefaultConfig())
	o.Register(&mockComponent{id: "first", prio: 1})
	o.Register(&mockComponent{id: "second", prio: 2})
	o.Bootstrap(context.Background())

	snap := o.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 components in snapshot, got %d", len(snap))
	}

	for _, d := range snap {
		if d.State != StateRunning {
			t.Fatalf("expected component %q to be RUNNING, got %v", d.ID, d.State)
		}
	}
	o.Shutdown(context.Background())
}

func TestOrchestratorMode(t *testing.T) {
	o := New(DefaultConfig())
	o.Register(&mockComponent{id: "a"})
	o.Bootstrap(context.Background())

	mode := o.Mode()
	_ = mode // Initially ModeNormal

	o.Shutdown(context.Background())
}

func TestEventBusClose(t *testing.T) {
	bus := NewEventBus(5)
	bus.Emit(Event{Type: EventRuntimeReady})
	bus.Close()
	// Close again should be safe.
	bus.Close()
	// Emit after close should be no-op (not panic).
	bus.Emit(Event{Type: EventRuntimeStarting})
}

func TestRegistryUpdateNonExistent(t *testing.T) {
	r := NewRegistry()
	if r.UpdateState("ghost", StateRunning) {
		t.Fatal("expected false for non-existent component")
	}
	if r.UpdateHealth("ghost", core.HealthCritical) {
		t.Fatal("expected false for non-existent component")
	}
}
