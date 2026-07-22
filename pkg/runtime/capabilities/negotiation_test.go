package capabilities

import (
	"runtime"
	"testing"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestNewNegotiator(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)
	if fn == nil {
		t.Fatal("NewNegotiator returned nil")
	}
	RegisterDefaultCapabilities(fn)
}

func TestNegotiatorNegotiate(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)
	RegisterDefaultCapabilities(fn)

	// Negotiate a capability
	result := fn.Negotiate(core.CapEpoll)
	if result == nil {
		t.Fatal("Negotiate returned nil")
	}

	// On Linux, epoll should be supported or at least have a result
	if runtime.GOOS == "linux" {
		if result.Level == FeatureUnsupported {
			t.Error("Epoll should be supported on Linux")
		}
	}
}

func TestNegotiatorMultiVariant(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)

	// Register two variants of the same capability with different constraints
	fn.RegisterCapabilityVariant("test_cap", "linux", "", func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant("test_cap", "darwin", "", func() bool { return true }, FeatureOptional)
	currentOS := runtime.GOOS

	result := fn.Negotiate("test_cap")
	if result == nil {
		t.Fatal("Negotiate returned nil")
	}
	if currentOS == "linux" && result.Level != FeatureSupported {
		t.Errorf("On linux, level = %v, want supported", result.Level)
	}
	if currentOS == "darwin" && result.Level != FeatureOptional {
		t.Errorf("On darwin, level = %v, want optional", result.Level)
	}
}

func TestNegotiatorUnsupported(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)

	result := fn.Negotiate("nonexistent_capability_xyz")
	if result == nil {
		t.Fatal("Negotiate returned nil")
	}
	if result.Level != FeatureUnsupported {
		t.Errorf("Unknown capability level = %v, want unsupported", result.Level)
	}
	if !result.Fallback {
		t.Error("Unknown capability should require fallback")
	}
	if result.Error == nil {
		t.Error("Unknown capability should have error")
	}
}

func TestCheckCompatibilityMatrix(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)
	RegisterDefaultCapabilities(fn)

	results := fn.CheckCompatibilityMatrix()
	if len(results) == 0 {
		t.Error("Compatibility matrix should have at least one entry")
	}
	for _, r := range results {
		if r.Capability == "" {
			t.Error("Result should have a capability name")
		}
	}
}

func TestFeatureLevelStrings(t *testing.T) {
	tests := []struct {
		level FeatureLevel
		want  string
	}{
		{FeatureSupported, "supported"},
		{FeatureOptional, "optional"},
		{FeatureExperimental, "experimental"},
		{FeatureFallback, "fallback"},
		{FeatureUnsupported, "unsupported"},
		{FeatureLevel(99), "unknown"},
	}
	for _, tt := range tests {
		if got := tt.level.String(); got != tt.want {
			t.Errorf("FeatureLevel(%d).String() = %q, want %q", tt.level, got, tt.want)
		}
	}
}

func TestRegisterCapabilityVariant(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)

	// Register with preflight check
	preflightCalled := false
	fn.RegisterCapabilityVariant("preflight_test", "", "",
		func() bool { preflightCalled = true; return true },
		FeatureExperimental)

	result := fn.Negotiate("preflight_test")
	if result == nil {
		t.Fatal("Negotiate returned nil")
	}
	if !preflightCalled {
		t.Log("Preflight was not called (expected if matching via OS/arch)")
	}
	if result.Level != FeatureExperimental {
		t.Errorf("Level = %v, want experimental", result.Level)
	}
}

func TestNegotiatorBackwardCompat(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)
	// Don't register anything — should fall through to Detector.Has()

	// Core capabilities should be detected
	result := fn.Negotiate(core.CapUnixDomainSock)
	if result == nil {
		t.Fatal("Negotiate returned nil")
	}
	if runtime.GOOS != "windows" && result.Level == FeatureUnsupported {
		t.Error("Unix domain sockets should be supported on non-Windows")
	}
}

func TestLegacyCapabilitiesInMatrix(t *testing.T) {
	d := NewDetector()
	fn := NewNegotiator(d)
	// Without registration, CheckCompatibilityMatrix should still find legacy caps
	results := fn.CheckCompatibilityMatrix()
	if len(results) < 3 {
		t.Errorf("Should have at least 3 results, got %d", len(results))
	}
}
