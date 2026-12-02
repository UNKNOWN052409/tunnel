package plugin

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// ──────────────────────────────────────────────
// Test helpers
// ──────────────────────────────────────────────

type testPlugin struct {
	name         string
	version      Version
	apiVersion   uint64
	deps         []Dependency
	caps         []Capability
	initCalled   bool
	startCalled  bool
	stopCalled   bool
	healthStatus core.HealthStatus
}

func (p *testPlugin) Manifest() Manifest {
	return Manifest{
		Name:         p.name,
		Version:      p.version,
		APIVersion:   p.apiVersion,
		Description:  "test plugin",
		Dependencies: p.deps,
		Capabilities: p.caps,
	}
}
func (p *testPlugin) Init(ctx context.Context, host Host) error {
	p.initCalled = true
	return nil
}
func (p *testPlugin) Start(ctx context.Context) error {
	p.startCalled = true
	return nil
}
func (p *testPlugin) Stop(ctx context.Context) error {
	p.stopCalled = true
	return nil
}
func (p *testPlugin) Health(ctx context.Context) core.HealthStatus {
	return p.healthStatus
}

// ──────────────────────────────────────────────
// Capability tests
// ──────────────────────────────────────────────

func TestCapabilityRegistryRegister(t *testing.T) {
	cr := NewCapabilityRegistry()
	decl := &CapabilityDecl{ID: "test.cap", Version: "1.0", Description: "test"}
	if err := cr.RegisterCapability(decl); err != nil {
		t.Fatalf("RegisterCapability failed: %v", err)
	}

	got, ok := cr.LookupCapability("test.cap")
	if !ok {
		t.Fatal("expected capability to exist")
	}
	if got.ID != "test.cap" {
		t.Fatalf("expected ID test.cap, got %s", got.ID)
	}
}

func TestCapabilityRegistryDuplicate(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "dup", Version: "1.0"})
	err := cr.RegisterCapability(&CapabilityDecl{ID: "dup", Version: "2.0"})
	if err == nil {
		t.Fatal("expected error on duplicate registration")
	}
}

func TestCapabilityRegistryMissingDependency(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "parent", Version: "1.0", Dependencies: []CapabilityID{"missing"}})

	_, err := cr.ResolveCapabilities([]CapabilityID{"parent"})
	if err == nil {
		t.Fatal("expected error for missing dependency")
	}
}

func TestCapabilityRegistryUnregister(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "remove.me", Version: "1.0"})
	cr.UnregisterCapability("remove.me")

	_, ok := cr.LookupCapability("remove.me")
	if ok {
		t.Fatal("expected capability to be removed")
	}
}

func TestCapabilityRegistryList(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "a", Version: "1.0"})
	cr.RegisterCapability(&CapabilityDecl{ID: "b", Version: "1.0"})

	list := cr.ListCapabilities(nil)
	if len(list) != 2 {
		t.Fatalf("expected 2 capabilities, got %d", len(list))
	}
}

func TestCapabilityRegistryListFiltered(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "alpha", Version: "1.0"})
	cr.RegisterCapability(&CapabilityDecl{ID: "beta", Version: "1.0"})

	list := cr.ListCapabilities(func(d *CapabilityDecl) bool {
		return d.ID == "alpha"
	})
	if len(list) != 1 || list[0].ID != "alpha" {
		t.Fatalf("expected 1 capability (alpha), got %d", len(list))
	}
}

func TestCapabilityRegistryHasCapability(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "present", Version: "1.0"})

	if !cr.HasCapability("present") {
		t.Fatal("expected HasCapability to return true for present capability")
	}
	if cr.HasCapability("absent") {
		t.Fatal("expected HasCapability to return false for absent capability")
	}
}

func TestCapabilityRegistryProvider(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "cap.provider", Version: "1.0"})

	err := cr.RegisterProvider(CapabilityProvider{
		CapabilityID: "cap.provider",
		Priority:     1,
		Provider:     func() interface{} { return "provided_value" },
	})
	if err != nil {
		t.Fatalf("RegisterProvider failed: %v", err)
	}

	result, err := cr.ResolveCapabilities([]CapabilityID{"cap.provider"})
	if err != nil {
		t.Fatalf("ResolveCapabilities failed: %v", err)
	}

	val, ok := result["cap.provider"]
	if !ok {
		t.Fatal("expected capability in result")
	}
	if val.(string) != "provided_value" {
		t.Fatalf("expected provided_value, got %v", val)
	}
}

func TestCapabilityDependencyChain(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "leaf", Version: "1.0"})
	cr.RegisterCapability(&CapabilityDecl{ID: "mid", Version: "1.0", Dependencies: []CapabilityID{"leaf"}})
	cr.RegisterCapability(&CapabilityDecl{ID: "root", Version: "1.0", Dependencies: []CapabilityID{"mid"}})

	chain, err := cr.DependencyChain("root")
	if err != nil {
		t.Fatalf("DependencyChain failed: %v", err)
	}

	if len(chain) != 3 {
		t.Fatalf("expected 3 in chain, got %d: %v", len(chain), chain)
	}
}

func TestCapabilityDependencyChainCircular(t *testing.T) {
	cr := NewCapabilityRegistry()
	cr.RegisterCapability(&CapabilityDecl{ID: "a", Version: "1.0", Dependencies: []CapabilityID{"b"}})
	cr.RegisterCapability(&CapabilityDecl{ID: "b", Version: "1.0", Dependencies: []CapabilityID{"a"}})

	_, err := cr.DependencyChain("a")
	if err == nil {
		t.Fatal("expected error for circular dependency")
	}
}

// ──────────────────────────────────────────────
// Dependency Resolver tests
// ──────────────────────────────────────────────

func TestDependencyResolverBasic(t *testing.T) {
	capReg := NewCapabilityRegistry()
	dr := NewDependencyResolver(capReg)

	plugins := map[string]Manifest{
		"a": {Name: "a", Version: Version{Major: 1, Minor: 0}},
		"b": {Name: "b", Version: Version{Major: 1, Minor: 0}, Dependencies: []Dependency{
			{Name: "a", Version: VersionConstraint{Min: Version{Major: 1}, InclusiveMin: true, Max: Version{Major: 2}, InclusiveMax: true}},
		}},
	}

	result, err := dr.Resolve(plugins)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}

	if len(result.Order) != 2 {
		t.Fatalf("expected 2 in order, got %d: %v", len(result.Order), result.Order)
	}
}

func TestDependencyResolverCycle(t *testing.T) {
	capReg := NewCapabilityRegistry()
	dr := NewDependencyResolver(capReg)

	plugins := map[string]Manifest{
		"a": {Name: "a", Dependencies: []Dependency{{Name: "b"}}},
		"b": {Name: "b", Dependencies: []Dependency{{Name: "a"}}},
	}

	_, err := dr.Resolve(plugins)
	if err == nil {
		t.Fatal("expected error for circular dependency")
	}
}

func TestDependencyResolverMissing(t *testing.T) {
	capReg := NewCapabilityRegistry()
	dr := NewDependencyResolver(capReg)

	plugins := map[string]Manifest{
		"a": {Name: "a", Dependencies: []Dependency{{Name: "missing"}}},
	}

	_, err := dr.Resolve(plugins)
	if err == nil {
		t.Fatal("expected error for missing dependency")
	}
}

func TestDependencyResolverCapabilityDep(t *testing.T) {
	capReg := NewCapabilityRegistry()
	capReg.RegisterCapability(&CapabilityDecl{ID: "cap.storage", Version: "1.0"})
	dr := NewDependencyResolver(capReg)

	plugins := map[string]Manifest{
		"plug": {Name: "plug", Dependencies: []Dependency{{Name: "cap.storage"}}},
	}

	result, err := dr.Resolve(plugins)
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if len(result.Order) != 1 {
		t.Fatalf("expected 1 in order, got %d", len(result.Order))
	}
}

func TestDependencyResolverCapConflict(t *testing.T) {
	capReg := NewCapabilityRegistry()
	dr := NewDependencyResolver(capReg)

	plugins := map[string]Manifest{
		"a": {Name: "a", Capabilities: []Capability{{Name: "shared.cap"}}},
		"b": {Name: "b", Capabilities: []Capability{{Name: "shared.cap"}}},
	}

	_, err := dr.Resolve(plugins)
	if err == nil {
		t.Fatal("expected error for capability conflict")
	}
}

func TestValidateCompatibility(t *testing.T) {
	if err := ValidateCompatibility(1); err != nil {
		t.Fatalf("API v1 should be compatible: %v", err)
	}
	if err := ValidateCompatibility(0); err == nil {
		t.Fatal("API v0 should be incompatible")
	}
	if err := ValidateCompatibility(999); err == nil {
		t.Fatal("API v999 should be incompatible")
	}
}

// Time-sensitive tests
func TestPluginEventBusPublishSubscribe(t *testing.T) {
	eb := NewPluginEventBus(100)

	id, ch, unsub := eb.Subscribe("", nil)
	defer unsub()

	eb.Publish(PluginEvent{Type: EventPluginStarted, Source: "test"})

	select {
	case ev := <-ch:
		if ev.Type != EventPluginStarted {
			t.Fatalf("expected PLUGIN_STARTED, got %s", ev.Type)
		}
		if ev.Source != "test" {
			t.Fatalf("expected source test, got %s", ev.Source)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for event")
	}

	_ = id
}

func TestPluginEventBusFilter(t *testing.T) {
	eb := NewPluginEventBus(100)

	_, ch, unsub := eb.Subscribe("source_a", []PluginEventType{EventPluginStarted})
	defer unsub()

	// This event should not be received (wrong source)
	eb.Publish(PluginEvent{Type: EventPluginStarted, Source: "source_b"})

	// This should be received
	eb.Publish(PluginEvent{Type: EventPluginStarted, Source: "source_a"})

	select {
	case ev := <-ch:
		if ev.Source != "source_a" {
			t.Fatalf("expected source source_a, got %s", ev.Source)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for filtered event")
	}
}

func TestPluginEventBusHistory(t *testing.T) {
	eb := NewPluginEventBus(10)

	eb.Publish(PluginEvent{Type: EventPluginLoaded, Source: "p1"})
	eb.Publish(PluginEvent{Type: EventPluginStarted, Source: "p2"})

	events := eb.Query(nil)
	if len(events) != 2 {
		t.Fatalf("expected 2 events in history, got %d", len(events))
	}
}

func TestPluginEventBusQueryFilter(t *testing.T) {
	eb := NewPluginEventBus(100)
	eb.Publish(PluginEvent{Type: EventPluginLoaded, Source: "p1"})
	eb.Publish(PluginEvent{Type: EventPluginStarted, Source: "p2"})

	events := eb.Query(func(ev PluginEvent) bool {
		return ev.Type == EventPluginLoaded
	})
	if len(events) != 1 {
		t.Fatalf("expected 1 filtered event, got %d", len(events))
	}
}

// ──────────────────────────────────────────────
// RPCRegistry tests
// ──────────────────────────────────────────────

func TestRPCRegistryRegisterInvoke(t *testing.T) {
	rpc := NewRPCRegistry()

	err := rpc.Register("echo", func(ctx RPCInvocation) (interface{}, error) {
		return ctx.Args, nil
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	result, err := rpc.Invoke(RPCInvocation{Method: "echo", Args: "hello"})
	if err != nil {
		t.Fatalf("Invoke failed: %v", err)
	}
	if result.(string) != "hello" {
		t.Fatalf("expected 'hello', got %v", result)
	}
}

func TestRPCRegistryDuplicate(t *testing.T) {
	rpc := NewRPCRegistry()
	rpc.Register("dup", func(ctx RPCInvocation) (interface{}, error) { return nil, nil })
	err := rpc.Register("dup", func(ctx RPCInvocation) (interface{}, error) { return nil, nil })
	if err == nil {
		t.Fatal("expected error for duplicate RPC method")
	}
}

func TestRPCRegistryNotFound(t *testing.T) {
	rpc := NewRPCRegistry()
	_, err := rpc.Invoke(RPCInvocation{Method: "nonexistent"})
	if err == nil {
		t.Fatal("expected error for nonexistent RPC method")
	}
}

func TestRPCRegistryListMethods(t *testing.T) {
	rpc := NewRPCRegistry()
	rpc.Register("m1", func(ctx RPCInvocation) (interface{}, error) { return nil, nil })
	rpc.Register("m2", func(ctx RPCInvocation) (interface{}, error) { return nil, nil })

	methods := rpc.ListMethods()
	if len(methods) != 2 {
		t.Fatalf("expected 2 methods, got %d", len(methods))
	}
}
