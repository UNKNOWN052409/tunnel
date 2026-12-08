package acceleration

import (
	"bytes"
	"errors"
	"testing"
)

func TestNewAccelerationManager(t *testing.T) {
	am := NewAccelerationManager()
	if am == nil {
		t.Fatal("NewAccelerationManager returned nil")
	}
	for _, name := range []string{"simd_vector", "kernel_bypass", "zero_copy", "nic_offload", "async_io"} {
		if am.Get(name) == nil {
			t.Errorf("detector %q was not registered", name)
		}
	}
	if got := am.AvailableAccelerators(); len(got) != 0 {
		t.Errorf("unprovisioned hardware executors reported available: %v", got)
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
		name:  "test_accel",
		avail: true,
		desc:  "Test accelerator",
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
	if _, _, err := am.Execute("nonexistent", input, nil); err == nil {
		t.Error("Execute should reject an unregistered accelerator")
	}

	executor, result, err := am.Execute("zero_copy", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	if executor != am.Get("zero_copy").Fallback() {
		t.Fatalf("reported executor %v, want the actual software fallback", executor)
	}
	if !bytes.Equal(result, input) {
		t.Errorf("software copy = %q, want %q", result, input)
	}
	for _, name := range []string{"simd_vector", "kernel_bypass", "nic_offload", "async_io"} {
		executor, result, err := am.Execute(name, input, nil)
		assertUnsupportedExecution(t, name, result, err)
		if executor != nil {
			t.Errorf("%s reported executor %v without an executable path", name, executor)
		}
	}
}

func TestAcceleratorEnableDisable(t *testing.T) {
	am := NewAccelerationManager()
	const name = "test_enabled_executor"
	am.Register(&mockAccelerator{name: name, avail: true})
	if !am.IsEnabled(name) {
		t.Error("registered executor should be enabled by default")
	}
	am.Enable(name, false)
	if am.IsEnabled(name) {
		t.Error("executor should be disabled")
	}
	if best := am.BestAccelerator(name); best != nil {
		t.Errorf("disabled executor was selected: %v", best)
	}
	am.Enable(name, true)
	if !am.IsEnabled(name) {
		t.Error("executor should be re-enabled")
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
	if acc.Available() {
		t.Error("detector hints must not imply an operational executor")
	}
	result, err := acc.Execute([]byte("test"), nil)
	assertUnsupportedExecution(t, acc.Name(), result, err)
	if acc.Fallback() == nil {
		t.Error("fallback metadata should remain available")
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
	if acc.Available() {
		t.Error("detector hints must not imply an operational executor")
	}
	result, err := acc.Execute([]byte("test"), nil)
	assertUnsupportedExecution(t, acc.Name(), result, err)
	if acc.Fallback() == nil {
		t.Error("fallback metadata should remain available")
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
	if acc.Available() {
		t.Error("detector hints must not imply an operational executor")
	}
	result, err := acc.Execute([]byte("test"), nil)
	assertUnsupportedExecution(t, acc.Name(), result, err)
	if acc.Fallback() == nil {
		t.Error("fallback metadata should remain available")
	}
}

func TestNICOffloadAccelerator(t *testing.T) {
	acc := DetectNICOffload()
	if acc == nil {
		t.Fatal("DetectNICOffload returned nil")
	}
	if acc.Name() != "nic_offload" {
		t.Errorf("Name = %q, want %q", acc.Name(), "nic_offload")
	}
	if acc.Available() {
		t.Error("detector hints must not imply an operational executor")
	}
	result, err := acc.Execute([]byte("test"), nil)
	assertUnsupportedExecution(t, acc.Name(), result, err)
	if acc.Fallback() == nil {
		t.Error("fallback metadata should remain available")
	}
}

func TestAsyncIOAccelerator(t *testing.T) {
	acc := DetectAsyncIO()
	if acc == nil {
		t.Fatal("DetectAsyncIO returned nil")
	}
	if acc.Name() != "async_io" {
		t.Errorf("Name = %q, want %q", acc.Name(), "async_io")
	}
	if acc.Available() {
		t.Error("detector hints must not imply an operational executor")
	}
	result, err := acc.Execute([]byte("test"), nil)
	assertUnsupportedExecution(t, acc.Name(), result, err)
	if acc.Fallback() == nil {
		t.Error("fallback metadata should remain available")
	}
}

func TestSoftwareFallbacks(t *testing.T) {
	accels := []Accelerator{
		&softwareVectorAccelerator{}, &softwareSocketAccelerator{}, &softwareCopyAccelerator{},
		&softwareOffloadAccelerator{}, &goroutineAsyncIOAccelerator{},
	}
	for _, acc := range accels {
		t.Run(acc.Name(), func(t *testing.T) {
			result, err := acc.Execute([]byte("test"), nil)
			if _, copying := acc.(*softwareCopyAccelerator); copying {
				if !acc.Available() || err != nil || string(result) != "test" {
					t.Fatalf("software copy: available=%v result=%q err=%v", acc.Available(), result, err)
				}
				return
			}
			if acc.Available() {
				t.Error("unimplemented software operation reported available")
			}
			assertUnsupportedExecution(t, acc.Name(), result, err)
		})
	}
}

func TestParseVersion(t *testing.T) {
	tests := []struct {
		input     string
		wantMajor int
		wantMinor int
		wantPatch int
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
	name  string
	avail bool
	desc  string
	fb    Accelerator
}

func (m *mockAccelerator) Name() string          { return m.name }
func (m *mockAccelerator) Available() bool       { return m.avail }
func (m *mockAccelerator) Fallback() Accelerator { return m.fb }
func (m *mockAccelerator) Description() string   { return m.desc }
func (m *mockAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !m.avail && m.fb != nil {
		return m.fb.Execute(input, opts)
	}
	return append([]byte{}, input...), nil
}

func assertUnsupportedExecution(t *testing.T, name string, result []byte, err error) {
	t.Helper()
	if result != nil {
		t.Errorf("%s returned a result for an unsupported operation: %x", name, result)
	}
	if !errors.Is(err, ErrUnsupported) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("%s returned %v, want typed unsupported error", name, err)
	}
	var unsupported *UnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("%s error type = %T, want *UnsupportedError", name, err)
	}
	if unsupported.Accelerator != name || unsupported.Reason == "" {
		t.Errorf("unsupported error lost executor/reason: %+v", unsupported)
	}
}
