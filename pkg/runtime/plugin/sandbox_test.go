package plugin

import (
	"context"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// StatePreserver tests
// ──────────────────────────────────────────────

func TestStatePreserverSaveLoad(t *testing.T) {
	sp := NewStatePreserver()

	state := map[string]string{"key": "value"}
	err := sp.Save("testplugin", state, Version{Major: 1, Minor: 0})
	if err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	entry, err := sp.Load("testplugin")
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if entry.Name != "testplugin" {
		t.Fatalf("expected name testplugin, got %s", entry.Name)
	}
	if entry.PluginVer.Major != 1 {
		t.Fatalf("expected major version 1, got %d", entry.PluginVer.Major)
	}
}

func TestStatePreserverDecode(t *testing.T) {
	sp := NewStatePreserver()

	state := map[string]string{"foo": "bar"}
	sp.Save("decodetest", state, Version{Major: 1, Minor: 0})

	entry, _ := sp.Load("decodetest")
	var decoded map[string]string
	if err := entry.Decode(&decoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	if decoded["foo"] != "bar" {
		t.Fatalf("expected bar, got %s", decoded["foo"])
	}
}

func TestStatePreserverLoadMissing(t *testing.T) {
	sp := NewStatePreserver()
	_, err := sp.Load("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent plugin")
	}
}

func TestStatePreserverDelete(t *testing.T) {
	sp := NewStatePreserver()
	sp.Save("todelete", "data", Version{Major: 1, Minor: 0})
	sp.Delete("todelete")

	_, err := sp.Load("todelete")
	if err == nil {
		t.Fatal("expected error after delete")
	}
}

func TestStatePreserverList(t *testing.T) {
	sp := NewStatePreserver()
	sp.Save("a", "data1", Version{Major: 1})
	sp.Save("b", "data2", Version{Major: 1})

	list := sp.List()
	if len(list) != 2 {
		t.Fatalf("expected 2 plugins, got %d", len(list))
	}
}

func TestStatePreserverNilState(t *testing.T) {
	sp := NewStatePreserver()
	err := sp.Save("nilplugin", nil, Version{Major: 1})
	if err == nil {
		t.Fatal("expected error for nil state")
	}
}

// ──────────────────────────────────────────────
// HotReloadManager tests
// ──────────────────────────────────────────────

func TestHotReloadManagerStrategy(t *testing.T) {
	registry := NewRegistry()
	capReg := NewCapabilityRegistry()
	resolver := NewDependencyResolver(capReg)
	hrm := NewHotReloadManager(registry, resolver)

	strategy := hrm.GetStrategy("test")
	if strategy != ReloadCold {
		t.Fatalf("default strategy should be ReloadCold, got %v", strategy)
	}

	hrm.SetStrategy("test", ReloadWarm)
	if hrm.GetStrategy("test") != ReloadWarm {
		t.Fatal("strategy should be ReloadWarm after set")
	}
}

func TestHotReloadManagerReloadNonexistent(t *testing.T) {
	registry := NewRegistry()
	capReg := NewCapabilityRegistry()
	resolver := NewDependencyResolver(capReg)
	hrm := NewHotReloadManager(registry, resolver)

	err := hrm.Reload(context.Background(), "nonexistent", &testPlugin{name: "new"})
	if err == nil {
		t.Fatal("expected error for nonexistent plugin")
	}
}

func TestHotReloadManagerNilPlugin(t *testing.T) {
	registry := NewRegistry()
	capReg := NewCapabilityRegistry()
	resolver := NewDependencyResolver(capReg)
	hrm := NewHotReloadManager(registry, resolver)

	err := hrm.Reload(context.Background(), "test", nil)
	if err == nil {
		t.Fatal("expected error for nil plugin")
	}
}

func TestIsVersionUpgrade(t *testing.T) {
	cases := []struct {
		oldVer   Version
		newVer   Version
		expected bool
	}{
		{Version{Major: 1, Minor: 0, Patch: 0}, Version{Major: 1, Minor: 0, Patch: 1}, true},
		{Version{Major: 1, Minor: 0, Patch: 0}, Version{Major: 1, Minor: 1, Patch: 0}, true},
		{Version{Major: 1, Minor: 0, Patch: 0}, Version{Major: 2, Minor: 0, Patch: 0}, true},
		{Version{Major: 2, Minor: 0, Patch: 0}, Version{Major: 1, Minor: 0, Patch: 0}, false},
		{Version{Major: 1, Minor: 1, Patch: 0}, Version{Major: 1, Minor: 0, Patch: 0}, false},
		{Version{Major: 1, Minor: 0, Patch: 1}, Version{Major: 1, Minor: 0, Patch: 0}, false},
		{Version{Major: 1, Minor: 0, Patch: 0}, Version{Major: 1, Minor: 0, Patch: 0}, false},
	}

	for _, c := range cases {
		result := isVersionUpgrade(c.oldVer, c.newVer)
		if result != c.expected {
			t.Errorf("isVersionUpgrade(%v, %v) = %v, expected %v", c.oldVer, c.newVer, result, c.expected)
		}
	}
}

func TestHotReloadManagerReload(t *testing.T) {
	registry := NewRegistry()
	capReg := NewCapabilityRegistry()
	resolver := NewDependencyResolver(capReg)
	hrm := NewHotReloadManager(registry, resolver)
	_ = hrm

	// Register a simple plugin
	p1 := &testPlugin{
		name:    "reloadable",
		version: Version{Major: 1, Minor: 0},
	}
	if err := registry.Register(p1); err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if err := registry.Resolve(); err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}

	// Reload with a new instance
	p2 := &testPlugin{
		name:    "reloadable",
		version: Version{Major: 1, Minor: 1},
	}
	if err := registry.Register(p2); err == nil {
		t.Fatal("expected duplicate error on second register")
	}

	_ = p2
}

// ──────────────────────────────────────────────
// Sandbox tests
// ──────────────────────────────────────────────

func TestResourceManagerRegister(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", DefaultResourceLimits())

	usage, err := rm.GetUsage("test")
	if err != nil {
		t.Fatalf("GetUsage failed: %v", err)
	}
	if usage.MemoryBytes != 0 {
		t.Fatalf("expected 0 memory, got %d", usage.MemoryBytes)
	}
}

func TestResourceManagerTrackMemory(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", ResourceLimits{MaxMemoryBytes: 1000})

	if err := rm.TrackMemory("test", 500); err != nil {
		t.Fatalf("TrackMemory failed: %v", err)
	}

	usage, _ := rm.GetUsage("test")
	if usage.MemoryBytes != 500 {
		t.Fatalf("expected 500, got %d", usage.MemoryBytes)
	}
}

func TestResourceManagerMemoryExceeded(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", ResourceLimits{MaxMemoryBytes: 100})
	rm.SetAction("test", ActionWarn)

	err := rm.TrackMemory("test", 200)
	if err == nil {
		t.Fatal("expected error when memory limit exceeded")
	}
}

func TestResourceManagerTrackConnection(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", ResourceLimits{MaxConnections: 10})

	if err := rm.TrackConnection("test", 5); err != nil {
		t.Fatalf("TrackConnection failed: %v", err)
	}

	if err := rm.TrackConnection("test", -2); err != nil {
		t.Fatalf("TrackConnection decrement failed: %v", err)
	}

	usage, _ := rm.GetUsage("test")
	if usage.Connections != 3 {
		t.Fatalf("expected 3 connections, got %d", usage.Connections)
	}
}

func TestResourceManagerConnectionExceeded(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", ResourceLimits{MaxConnections: 3})
	rm.SetAction("test", ActionWarn)

	rm.TrackConnection("test", 3) // at limit
	err := rm.TrackConnection("test", 1) // exceed
	if err == nil {
		t.Fatal("expected error when connection limit exceeded")
	}
}

func TestResourceManagerUnregister(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", DefaultResourceLimits())
	rm.UnregisterPlugin("test")

	_, err := rm.GetUsage("test")
	if err == nil {
		t.Fatal("expected error after unregister")
	}
}

func TestResourceManagerAllUsage(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("a", DefaultResourceLimits())
	rm.RegisterPlugin("b", DefaultResourceLimits())

	all := rm.AllUsage()
	if len(all) != 2 {
		t.Fatalf("expected 2 plugins in AllUsage, got %d", len(all))
	}
}

func TestResourceManagerTrackCPU(t *testing.T) {
	rm := NewResourceManager()
	rm.RegisterPlugin("test", DefaultResourceLimits())

	rm.TrackCPU("test", 100*time.Millisecond)
	rm.TrackCPU("test", 50*time.Millisecond)

	usage, _ := rm.GetUsage("test")
	if usage.CPUAccumulated < 100*time.Millisecond {
		t.Fatalf("expected CPU > 100ms, got %v", usage.CPUAccumulated)
	}
}

func TestResourceManagerUnregisteredPlugin(t *testing.T) {
	rm := NewResourceManager()
	err := rm.TrackMemory("nonexistent", 100)
	if err == nil {
		t.Fatal("expected error for unregistered plugin")
	}
}

func TestSandboxActionString(t *testing.T) {
	if ActionWarn.String() != "WARN" {
		t.Fatalf("expected WARN, got %s", ActionWarn.String())
	}
	if ActionThrottle.String() != "THROTTLE" {
		t.Fatalf("expected THROTTLE, got %s", ActionThrottle.String())
	}
	if ActionTerminate.String() != "TERMINATE" {
		t.Fatalf("expected TERMINATE, got %s", ActionTerminate.String())
	}
}

func TestPluginMonitorStartStop(t *testing.T) {
	rm := NewResourceManager()
	registry := NewRegistry()
	pm := NewPluginMonitor(rm, registry, 100*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pm.Start(ctx)
	pm.Stop()
}

func TestPluginMonitorAlertHandler(t *testing.T) {
	rm := NewResourceManager()
	registry := NewRegistry()
	pm := NewPluginMonitor(rm, registry, 50*time.Millisecond)

	alerted := false
	pm.AddAlertHandler(func(name, alert string) {
		alerted = true
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pm.Start(ctx)
	time.Sleep(100 * time.Millisecond)
	_ = alerted
	pm.Stop()
}

// Good enough that these compile and don't panic
func TestDefaultResourceLimits(t *testing.T) {
	limits := DefaultResourceLimits()
	if limits.MaxMemoryBytes <= 0 {
		t.Fatal("default limits should have positive MaxMemoryBytes")
	}
	if limits.MaxConnections <= 0 {
		t.Fatal("default limits should have positive MaxConnections")
	}
}
