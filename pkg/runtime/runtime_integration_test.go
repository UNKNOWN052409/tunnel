// Package runtime_integration_test verifies cross-subsystem integration of the Fabric Runtime.
// Uses external test package to enforce public API surface testing.
package runtime_integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
)

// TestRuntimeStartShutdown verifies the full lifecycle: Build → Init → Shutdown
// with all subsystems enabled. Must not panic, deadlock, or hang.
func TestRuntimeStartShutdown(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("integration-test").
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

	// Init all subsystems
	ctx := context.Background()
	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init() failed: %v", err)
	}

	// Let subsystems run briefly
	time.Sleep(100 * time.Millisecond)

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutdownCtx); err != nil {
		t.Errorf("Shutdown() failed: %v", err)
	}
}

// TestRuntimeMultipleInit verifies re-init is handled safely.
func TestRuntimeMultipleInit(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("multi-init").WithDebug(true).Build()
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}

	ctx := context.Background()

	// First init should succeed
	if err := rt.Init(ctx); err != nil {
		t.Fatalf("First Init() failed: %v", err)
	}

	// Second init should not panic (subsystems handle this differently)
	// Some engines return an error, some are no-ops — just don't crash
	_ = rt.Init(ctx)

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutdownCtx); err != nil {
		t.Errorf("Shutdown() failed: %v", err)
	}
}

// TestRuntimeHealthChecks verifies health check registrations are wired correctly.
func TestRuntimeHealthChecks(t *testing.T) {
	rt, err := api.NewRuntimeBuilder("health-test").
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

	ctx := context.Background()
	if err := rt.Init(ctx); err != nil {
		t.Fatalf("Init() failed: %v", err)
	}

	// Check health registry has expected entries
	details := rt.Health().StatusDetails()
	expectedChecks := []string{"scheduler", "hotspot", "digital_twin", "icee", "fgtge", "platform", "hardware", "acceleration"}
	for _, name := range expectedChecks {
		if _, ok := details[name]; !ok {
			t.Errorf("Health check %q not registered", name)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rt.Shutdown(shutdownCtx); err != nil {
		t.Errorf("Shutdown() failed: %v", err)
	}
}
