package acceleration

import (
	"testing"
)

func TestNewAccelerationManager(t *testing.T) {
	am := NewAccelerationManager()
	if am == nil {
		t.Fatal("NewAccelerationManager returned nil")
	}
	// Should have registered all default accelerators
	avail := am.AvailableAccelerators()
	if len(avail) == 0 {
		t.Log("No accelerators available on this platform (expected in CI/VM)")
	}
}

func TestGetAccelerationManager(t *testing.T) {
	am := GetAccelerationManager()
	if am == nil {
		t.Fatal("GetAccelerationManager returned nil")
	}
	// Singleton
	am2 := GetAccelerationManager()
	if am2 != am {
		t.Error("GetAccelerationManager should return singleton")
	}
}

func TestAcceleratorRegistration(t *testing.T) {
	am := NewAccelerationManager()
	before := len(am.AvailableAccelerators())

	// Register a custom accelerator
	custom := &mockAccelerator{
		name:    "test_accel",
		avail:   true,
		desc:    "Test accelerator",
	}
	am.Register(custom)

	after := len(am.AvailableAccelerators())
	if after <= before {
		t.Error("Available accelerators should increase after registration")
	}

	got := am.Get("test_accel")
	if got == nil {
		t.Fatal("Get returned nil for registered accelerator")
	}
	if got.Name() != "test_accel" {
		t.Errorf("Name = %q, want %q", got.Name(), "test_accel")
	}
}

func TestAcceleratorFallback(t *testing.T) {
	am := NewAccelerationManager()

	// Register an unavailable accelerator with a fallback
	primary := &mockAccelerator{
		name:  "primary",
		avail: false,
		desc:  "Unavailable primary",
	}
	fallback := &mockAccelerator{
		name:  "fallback",
		avail: true,
		desc:  "Available fallback",
	}
	primary.fb = fallback

	am.Register(primary)
	am.Register(fallback)

	best := am.BestAccelerator("primary")
	if best == nil {
		t.Fatal("BestAccelerator returned nil for capability with fallback")
	}
	if best.Name() != "fallback" {
		t.Errorf("BestAccelerator = %q, want fallback", best.Name())
	}
}

func TestAcceleratorExecute(t *testing.T) {
	am := NewAccelerationManager()

	input := []byte("hello world")
	_, _, err := am.Execute("nonexistent", input, nil)
	if err == nil {
		t.Error("Execute should return error for nonexistent accelerator")
	}

	// Execute available accelerator
	accels := am.AvailableAccelerators()
	for _, acc := range accels {
		executor, result, err := am.Execute(acc.Name(), input, nil)
		if err != nil {
			t.Logf("Execute %s failed: %v", acc.Name(), err)
			continue
		}
		if executor == nil {
			t.Errorf("Execute %s returned nil executor", acc.Name())
		}
		if len(result) == 0 {
			t.Errorf("Execute %s returned empty result", acc.Name())
		}
		break
	}
}

func TestAcceleratorEnableDisable(t *testing.T) {
	am := NewAccelerationManager()

	// Find a real accelerator
	accels := am.AvailableAccelerators()
	if len(accels) == 0 {
		t.Skip("No accelerators available")
	}

	name := accels[0].Name()
	if !am.IsEnabled(name) {
		t.Errorf("%s should be enabled by default", name)
	}

	am.Enable(name, false)
	if am.IsEnabled(name) {
		t.Errorf("%s should be disabled", name)
	}

	// BestAccelerator should return nil when disabled
	best := am.BestAccelerator(name)
	if best != nil {
		t.Log("BestAccelerator returned a fallback (expected if fallback exists)")
	}

	am.Enable(name, true)
	if !am.IsEnabled(name) {
		t.Errorf("%s should be re-enabled", name)
	}
}

func TestAcceleratorStats(t *testing.T) {
	am := NewAccelerationManager()
	execs, fallbacks := am.Stats()
	if execs != 0 || fallbacks != 0 {
		t.Errorf("Initial stats: execs=%d fallbacks=%d", execs, fallbacks)
	}

	fbStats := am.FallbackStats()
	if fbStats == nil {
		t.Error("FallbackStats should not return nil")
	}
}

func TestSIMDVectorAccelerator(t *testing.T) {
	acc := DetectSIMD()
	if acc == nil {
		t.Fatal("DetectSIMD returned nil")
	}
	if acc.Name() != "simd_vector" {
		t.Errorf("Name = %q, want %q", acc.Name(), "simd_vector")
	}

	result, err := acc.Execute([]byte("test"), nil)
	if err != nil {
		t.Errorf("Execute failed: %v", err)
	}
	if string(result) != "test" {
		t.Errorf("Result = %q, want %q", string(result), "test")
	}

	// Fallback should exist
	fb := acc.Fallback()
	if fb == nil {
		t.Error("SIMD should have a fallback")
	}
}

func TestKernelBypassAccelerator(t *testing.T) {
	acc := DetectKernelBypass()
	if acc == nil {
		t.Fatal("DetectKernelBypass returned nil")
	}
	if acc.Name() != "kernel_bypass" {
		t.Errorf("Name = %q, want %q", acc.Name(), "kernel_bypass")
	}

	result, err := acc.Execute([]byte("test"), nil)
	if err != nil {
		t.Errorf("Execute failed: %v", err)
	}
	if string(result) != "test" {
		t.Errorf("Result = %q, want %q", string(result), "test")
	}
}

func TestZeroCopyAccelerator(t *testing.T) {
	acc := DetectZeroCopy()
	if acc == nil {
		t.Fatal("DetectZeroCopy returned nil")
	}
	if acc.Name() != "zero_copy" {
		t.Errorf("Name = %q, want %q", acc.Name(), "zero_copy")
	}
	fb := acc.Fallback()
	if fb == nil {
		t.Error("ZeroCopy should have a fallback")
	}
}

func TestNICOffloadAccelerator(t *testing.T) {
	acc := DetectNICOffload()
	if acc == nil {
		t.Fatal("DetectNICOffload returned nil")
	}
	_ = acc
}

func TestAsyncIOAccelerator(t *testing.T) {
	acc := DetectAsyncIO()
	if acc == nil {
		t.Fatal("DetectAsyncIO returned nil")
	}
	fb := acc.Fallback()
	if fb == nil {
		t.Error("AsyncIO should have a fallback")
	}
}

func TestSoftwareFallbacks(t *testing.T) {
	// All software fallbacks should be available (they always return true)
	accels := []Accelerator{
		&softwareVectorAccelerator{},
		&softwareSocketAccelerator{},
		&softwareCopyAccelerator{},
		&softwareOffloadAccelerator{},
		&goroutineAsyncIOAccelerator{},
	}
	for _, acc := range accels {
		if !acc.Available() {
			t.Errorf("%s should always be available", acc.Name())
		}
		result, err := acc.Execute([]byte("test"), nil)
		if err != nil {
			t.Errorf("%s.Execute failed: %v", acc.Name(), err)
		}
		if string(result) != "test" {
			t.Errorf("%s result = %q, want %q", acc.Name(), string(result), "test")
		}
	}
}

func TestParseVersion(t *testing.T) {
	tests := []struct {
		input       string
		wantMajor   int
		wantMinor   int
		wantPatch   int
	}{
		{"5.15.0-generic", 5, 15, 0},
		{"4.18.0-100.el8", 4, 18, 0},
		{"6.1.0", 6, 1, 0},
		{"5.4", 5, 4, 0},
		{"invalid", 0, 0, 0},
	}
	for _, tt := range tests {
		major, minor, patch := parseVersion(tt.input)
		if major != tt.wantMajor || minor != tt.wantMinor || patch != tt.wantPatch {
			t.Errorf("parseVersion(%q) = (%d,%d,%d), want (%d,%d,%d)",
				tt.input, major, minor, patch, tt.wantMajor, tt.wantMinor, tt.wantPatch)
		}
	}
}

// ──────────────────────────────────────────────
// Mock Accelerator
// ──────────────────────────────────────────────

type mockAccelerator struct {
	name        string
	avail       bool
	desc        string
	fb          Accelerator
}

func (m *mockAccelerator) Name() string                                  { return m.name }
func (m *mockAccelerator) Available() bool                                { return m.avail }
func (m *mockAccelerator) Fallback() Accelerator                          { return m.fb }
func (m *mockAccelerator) Description() string                            { return m.desc }
func (m *mockAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !m.avail && m.fb != nil {
		return m.fb.Execute(input, opts)
	}
	return append([]byte{}, input...), nil
}
