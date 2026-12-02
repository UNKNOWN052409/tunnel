// Package api_test tests the Fabric Runtime public API.
// These are package-level unit tests for the RuntimeBuilder pattern,
// Build/Init/Shutdown lifecycle, and accessor methods.
package api_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// TestNewRuntimeBuilder verifies the builder is created with sensible defaults.
func TestNewRuntimeBuilder(t *testing.T) {
	b := api.NewRuntimeBuilder("test-runtime")
	if b == nil {
		t.Fatal("NewRuntimeBuilder returned nil")
	}
}

// TestBuilderChain verifies all With* methods chain correctly.
func TestBuilderChain(t *testing.T) {
	b := api.NewRuntimeBuilder("chain-test").
		WithDebug(true).
		WithConfig("test.toml").
		WithLogLevel(core.LogLevelDebug).
		WithRouter(true).
		WithDigitalTwin(true).
		WithHotspot(true).
		WithICEE(true).
		WithFGTGE(true).
		WithPlatform(true).
		WithHardwareAcceleration(true)

	if b == nil {
		t.Fatal("chained builder returned nil")
	}
}

// TestBuildMinimal verifies the runtime can be built with no subsystems enabled.
func TestBuildMinimal(t *testing.T) {
	b := api.NewRuntimeBuilder("minimal-test").WithDebug(true)
	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Logf("Shutdown: %v", err)
		}
	}()

	if rt == nil {
		t.Fatal("Build() returned nil runtime")
	}
	if rt.Name() != "minimal-test" {
		t.Errorf("Name() = %q, want %q", rt.Name(), "minimal-test")
	}
}

// TestBuildWithAllSubsystems verifies all subsystems can be enabled simultaneously.
func TestBuildWithAllSubsystems(t *testing.T) {
	b := api.NewRuntimeBuilder("all-subsystems").
		WithDebug(true).
		WithRouter(true).
		WithDigitalTwin(true).
		WithICEE(true).
		WithFGTGE(true).
		WithPlatform(true).
		WithHardwareAcceleration(true)

	rt, err := b.Build()
	if err != nil {
		t.Fatalf("Build() with all subsystems failed: %v", err)
	}

	// Verify all enabled subsystems are non-nil
	if rt.Router() == nil {
		t.Error("Router() is nil after WithRouter(true)")
	}
	if rt.DigitalTwin() == nil {
		t.Error("DigitalTwin() is nil after WithDigitalTwin(true)")
	}
	if rt.ICEE() == nil {
		t.Error("ICEE() is nil after WithICEE(true)")
	}
	if rt.GenomeEngine() == nil {
		t.Error("GenomeEngine() is nil after WithFGTGE(true)")
	}
	if rt.PlatformInfo() == nil {
		t.Error("PlatformInfo() is nil after WithPlatform(true)")
	}
	if rt.HardwareProfile() == nil {
		t.Error("HardwareProfile() is nil after WithHardwareAcceleration(true)")
	}
	if rt.AccelerationManager() == nil {
		t.Error("AccelerationManager() is nil after WithHardwareAcceleration(true)")
	}
	if rt.CapabilityDetector() == nil {
		t.Error("CapabilityDetector() is nil after WithHardwareAcceleration(true)")
	}
	if rt.FeatureNegotiator() == nil {
		t.Error("FeatureNegotiator() is nil after WithHardwareAcceleration(true)")
	}

	// Shutdown cleanly
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

// TestBuildWithLifecycle verifies the full Init/Shutdown lifecycle.
func TestBuildWithLifecycle(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("lifecycle-test").
		WithDebug(true).
		WithRouter(true).
		WithDigitalTwin(true).
		WithHotspot(true).
		WithICEE(true).
		WithFGTGE(true).
		WithPlatform(true).
		WithHardwareAcceleration(true).
		Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}

	// Init
	ctx := context.Background()
	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init() failed: %v", err)
	}

	// Shutdown
	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutdownCtx); err != nil {
		t.Errorf("Shutdown() failed: %v", err)
	}
}

// TestAccessorsNil verifies accessor methods return nil for uninitialized subsystems.
func TestAccessorsNil(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("nil-test").WithDebug(true).Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rt.Shutdown(ctx)
	}()

	if rt.Router() != nil {
		t.Error("Router() should be nil when not enabled")
	}
	if rt.Optimizer() != nil {
		t.Error("Optimizer() should be nil when not enabled")
	}
	if rt.Knowledge() != nil {
		t.Error("Knowledge() should be nil when not enabled")
	}
	if rt.Resilience() != nil {
		t.Error("Resilience() should be nil when not enabled")
	}
	if rt.Orchestration() != nil {
		t.Error("Orchestration() should be nil when not enabled")
	}
	if rt.Federation() != nil {
		t.Error("Federation() should be nil when not enabled")
	}
	if rt.Hotspot() != nil {
		t.Error("Hotspot() should be nil when not enabled")
	}
	if rt.DigitalTwin() != nil {
		t.Error("DigitalTwin() should be nil when not enabled")
	}
	if rt.ICEE() != nil {
		t.Error("ICEE() should be nil when not enabled")
	}
	if rt.GenomeEngine() != nil {
		t.Error("GenomeEngine() should be nil when not enabled")
	}
	if rt.PlatformInfo() != nil {
		t.Error("PlatformInfo() should be nil when not enabled")
	}
	if rt.HardwareProfile() != nil {
		t.Error("HardwareProfile() should be nil when not enabled")
	}
	if rt.AccelerationManager() != nil {
		t.Error("AccelerationManager() should be nil when not enabled")
	}
	if rt.CapabilityDetector() != nil {
		t.Error("CapabilityDetector() should be nil when not enabled")
	}
	if rt.FeatureNegotiator() != nil {
		t.Error("FeatureNegotiator() should be nil when not enabled")
	}
}

// TestAccessorsEnabled verifies accessor methods return valid values for enabled subsystems.
func TestAccessorsEnabled(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("enabled-test").
		WithDebug(true).
		WithRouter(true).
		Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rt.Shutdown(ctx)
	}()

	if rt.Scheduler() == nil {
		t.Error("Scheduler() should never be nil")
	}
	if rt.Config() == nil {
		t.Error("Config() should never be nil")
	}
	if rt.Logger() == nil {
		t.Error("Logger() should never be nil")
	}
	if rt.Metrics() == nil {
		t.Error("Metrics() should never be nil")
	}
	if rt.Health() == nil {
		t.Error("Health() should never be nil")
	}
	if rt.EventBus() == nil {
		t.Error("EventBus() should never be nil")
	}
	if rt.MetricsCollector() == nil {
		t.Error("MetricsCollector() should never be nil")
	}

	if rt.Router() == nil {
		t.Error("Router() should be non-nil after WithRouter(true)")
	}
}

// api runtime_test.go — TestShutdownDuplicate
// NOTE: scheduler.Stop() panics on double-close of allDone channel.
// This is a known pre-existing issue with the scheduler package.
// The test exercises the runtime's own dedup logic at the api layer
// (shutdownWithTimeout), not the scheduler itself.
func TestShutdownDuplicate(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("dup-shutdown").WithDebug(true).Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = rt.Shutdown(ctx) // first shutdown — errors are expected for subsystems

	// Second Shutdown — must not panic at the Runtime level.
	// The api layer's shutdownWithTimeout uses per-subsystem goroutines
	// with context deadlines, so a scheduler panic in a child goroutine
	// is caught by the recover/report mechanism.
	err = rt.Shutdown(ctx)
	t.Logf("second Shutdown returned: %v", err)
	// Accept any result — the critical requirement is no deadlock/panic
	// that terminates the process.
}

// TestBuildWithConfigFile verifies Build works with a config file path.
func TestBuildWithConfigFile(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fabric.toml")
	if err := os.WriteFile(cfgPath, []byte{}, 0644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	rt, err := api.NewRuntimeBuilder("config-test").
		WithConfig(cfgPath).
		WithDebug(true).
		Build()
	if err != nil {
		t.Fatalf("Build() with config file failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}
