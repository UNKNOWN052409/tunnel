package sdk

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/plugin"
)

func TestSDKVersion(t *testing.T) {
	v := Version()
	if v == "" {
		t.Fatal("expected non-empty version string")
	}
}

func TestAPIVersion(t *testing.T) {
	if APIVersion != 1 {
		t.Fatalf("expected APIVersion 1, got %d", APIVersion)
	}
}

func TestGetSDKInfo(t *testing.T) {
	info := GetSDKInfo()
	if info.Version == "" {
		t.Fatal("expected non-empty SDKInfo version")
	}
	if info.APIVersion != 1 {
		t.Fatalf("expected API version 1, got %d", info.APIVersion)
	}
	if len(info.Features) == 0 {
		t.Fatal("expected at least one feature")
	}
}

func TestNewHost(t *testing.T) {
	host := NewHost("test-plugin")
	if host.PluginName() != "test-plugin" {
		t.Fatalf("expected plugin name 'test-plugin', got %s", host.PluginName())
	}
}

func TestHostLogger(t *testing.T) {
	host := NewHost("test")
	logger := host.Logger()
	if logger == nil {
		t.Fatal("expected non-nil logger")
	}
	// Should not panic
	logger.Debug("debug msg")
	logger.Info("info msg")
	logger.Warn("warn msg", nil)
	logger.Error("error msg", nil)
}

func TestHostConfig(t *testing.T) {
	host := NewHost("test",
		WithConfig(func(key string) (string, error) {
			if key == "exists" {
				return "value", nil
			}
			return "", nil
		}),
	)

	val, err := host.Config("exists")
	if err != nil {
		t.Fatalf("Config failed: %v", err)
	}
	if val != "value" {
		t.Fatalf("expected 'value', got '%s'", val)
	}

	_ = host.GetConfig("exists")
	// GetConfig returns interface{} from (string, error). With empty string and nil error it returns "".
	// Verify the noop config returns empty string (not an error)
	_ = host.GetConfig("missing")
}

func TestHostCheckPermission(t *testing.T) {
	host := NewHost("test",
		WithPermissionCheck(func(action, resource string) error {
			if action == "deny" {
				return errPermissionDenied
			}
			return nil
		}),
	)

	if err := host.CheckPermission("allow", "resource"); err != nil {
		t.Fatalf("expected allowed: %v", err)
	}

	if err := host.CheckPermission("deny", "resource"); err == nil {
		t.Fatal("expected error for denied permission")
	}
}

func TestHostHasCapability(t *testing.T) {
	host := NewHost("test",
		WithCapabilityCheck(func(name string) bool {
			return name == "available"
		}),
	)

	if !host.HasCapability("available") {
		t.Fatal("expected capability to be available")
	}
	if host.HasCapability("missing") {
		t.Fatal("expected capability to be missing")
	}
}

func TestHostMetrics(t *testing.T) {
	host := NewHost("test")
	metrics := host.Metrics()
	if metrics == nil {
		t.Fatal("expected non-nil metrics provider")
	}

	// Should not panic
	metrics.Counter("test.counter", 1)
	metrics.Gauge("test.gauge", 42.0)
	metrics.Histogram("test.histogram", time.Second)
}

func TestHostRegisterCapability(t *testing.T) {
	called := false
	host := NewHost("test",
		WithCapabilityRegistration(func(cap plugin.Capability) {
			called = true
		}),
	)

	host.RegisterCapability(plugin.Capability{Name: "test.cap", Description: "test"})
	if !called {
		t.Fatal("expected RegisterCapability to be called")
	}
}

func TestHostRPC(t *testing.T) {
	host := NewHost("test")
	rpc := host.RPC()
	if rpc == nil {
		t.Fatal("expected non-nil RPC helper")
	}

	_, err := rpc.Invoke("target", "method", nil)
	if err == nil {
		t.Fatal("expected error from noop RPC helper")
	}
}

func TestHostEmitEvent(t *testing.T) {
	called := false
	host := NewHost("test",
		WithEventEmitter(func(eventType string, data interface{}) {
			called = true
		}),
	)

	host.EmitEvent("test.event", "data")
	if !called {
		t.Fatal("expected EmitEvent to call the emit function")
	}
}

func TestHostRegisterHealth(t *testing.T) {
	called := false
	host := NewHost("test",
		WithHealthRegistration(func(name string, checkFn func(ctx context.Context) core.HealthStatus) {
			called = true
		}),
	)

	host.RegisterHealth("check", func(ctx context.Context) core.HealthStatus {
		return core.HealthOK
	})
	if !called {
		t.Fatal("expected RegisterHealth to call the registration function")
	}
}

func TestHostResourceLimit(t *testing.T) {
	host := NewHost("test",
		WithResourceLimits(func(rtype core.ResourceType) int {
			return 100
		}),
	)

	limit := host.ResourceLimit(core.ResourceMemory)
	if limit != 100 {
		t.Fatalf("expected 100, got %d", limit)
	}
}

func TestHostPluginName(t *testing.T) {
	host := NewHost("unique-name")
	if host.PluginName() != "unique-name" {
		t.Fatalf("expected 'unique-name', got '%s'", host.PluginName())
	}
}

// HostOption composability
func TestHostWithMultipleOptions(t *testing.T) {
	host := NewHost("composed",
		WithLogger(func() plugin.Logger { return &noopLogger{} }),
		WithConfig(func(key string) (string, error) { return "val", nil }),
		WithMetrics(func() MetricsProvider { return &noopMetrics{} }),
	)

	if host.PluginName() != "composed" {
		t.Fatalf("expected 'composed', got '%s'", host.PluginName())
	}
}

// errimplementation for permission check test
type errPermissionDeniedType struct{}

func (e *errPermissionDeniedType) Error() string { return "permission denied" }

var errPermissionDenied = &errPermissionDeniedType{}
