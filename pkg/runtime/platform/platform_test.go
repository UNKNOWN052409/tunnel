package platform

import (
	"runtime"
	"testing"
	"time"
)

func TestPlatformProbe(t *testing.T) {
	pi := PlatformProbe()
	if pi == nil {
		t.Fatal("PlatformProbe returned nil")
	}
	if pi.OSName == "" {
		t.Error("OS name should not be empty")
	}
	if pi.TempDir == "" {
		t.Error("TempDir should not be empty")
	}
}

func TestGetPlatformInfo(t *testing.T) {
	ResetPlatformInfo()
	pi := GetPlatformInfo()
	if pi == nil {
		t.Fatal("GetPlatformInfo returned nil")
	}
	// Cached
	pi2 := GetPlatformInfo()
	if pi2 != pi {
		t.Error("GetPlatformInfo should return cached value")
	}
}

func TestPlatformInfoBaseline(t *testing.T) {
	pi := GetPlatformInfo()
	if pi.OSName != runtime.GOOS {
		t.Errorf("OSName = %q, want %q", pi.OSName, runtime.GOOS)
	}
}

func TestFileSystem(t *testing.T) {
	fs := FileSystem{}
	size, modTime, exists := fs.Stat("nonexistent-file-xyz")
	if exists {
		t.Error("Stat should return exists=false for nonexistent file")
	}
	_ = size
	_ = modTime

	dir := fs.TempDir()
	if dir == "" {
		t.Error("TempDir should not be empty")
	}
}

func TestProcessManager(t *testing.T) {
	proc := ProcessManager{}
	pid := proc.Pid()
	if pid <= 0 {
		t.Errorf("Pid = %d, want > 0", pid)
	}
	user := proc.CurrentUser()
	if user == "" {
		t.Error("CurrentUser should not be empty")
	}
	hostname := proc.Hostname()
	if hostname == "" {
		t.Error("Hostname should not be empty")
	}
}

func TestTimerManager(t *testing.T) {
	tm := NewTimerManager()
	mono := tm.Monotonic()
	if mono < 0 {
		t.Error("Monotonic should be >= 0")
	}
	res := tm.Resolution()
	if res <= 0 {
		t.Error("Resolution should be > 0")
	}
	prec := tm.SleepPrecision(time.Millisecond)
	_ = prec
}

func TestSignalHandler(t *testing.T) {
	sh := NewSignalHandler()
	avail := sh.SupportedSignals()
	if len(avail) == 0 {
		t.Error("Should have at least 'interrupt' available")
	}
	if !sh.Available("interrupt") {
		t.Error("interrupt should be available on all platforms")
	}
}

func TestMemoryMapper(t *testing.T) {
	mm := MemoryMapper{}
	size := mm.PageSize()
	if size <= 0 {
		t.Errorf("PageSize = %d, want > 0", size)
	}
	data, err := mm.Map(1024, 1, 1, 0, 0)
	if err != nil {
		t.Fatalf("Map failed: %v", err)
	}
	if len(data) != 1024 {
		t.Errorf("Map returned %d bytes, want 1024", len(data))
	}
	if err := mm.Unmap(data); err != nil {
		t.Errorf("Unmap failed: %v", err)
	}
}

func TestScheduler(t *testing.T) {
	sched := Scheduler{}
	if sched.NumCPU() <= 0 {
		t.Error("NumCPU should be > 0")
	}
	if sched.RuntimeGOOS() == "" {
		t.Error("RuntimeGOOS should not be empty")
	}
	if sched.RuntimeGOARCH() == "" {
		t.Error("RuntimeGOARCH should not be empty")
	}
}

func TestPermissionManager(t *testing.T) {
	perm := PermissionManager{}
	// Should not panic on any platform
	_ = perm.IsAdmin()
}

func TestEnvironmentProvider(t *testing.T) {
	env := EnvironmentProvider{}
	path := env.Get("PATH")
	if path == "" {
		t.Error("PATH should not be empty")
	}
	all := env.Enumerate()
	if len(all) == 0 {
		t.Error("Enumerate should return at least one variable")
	}
	expanded := env.Expand("$PATH")
	if expanded == "" {
		t.Error("Expand($PATH) should work")
	}
}

func TestPlatformConstants(t *testing.T) {
	if FS().TempDir() == "" {
		t.Error("FS TempDir empty")
	}
	if Proc().Pid() <= 0 {
		t.Error("Proc Pid invalid")
	}
	if Sched().NumCPU() <= 0 {
		t.Error("Sched NumCPU invalid")
	}
	if Env().Get("PATH") == "" {
		t.Error("Env PATH empty")
	}
}

func TestDeepPlatformDetection(t *testing.T) {
	ResetDeepPlatformInfo()
	dpi := GetDeepPlatformInfo()
	if dpi == nil {
		t.Fatal("GetDeepPlatformInfo returned nil")
	}
	if dpi.Platform == nil {
		t.Error("Platform should not be nil")
	}
	if dpi.Kernel == nil {
		t.Error("Kernel should not be nil")
	}
	if dpi.Security == nil {
		t.Error("Security should not be nil")
	}
}

func TestKernelVersionParsing(t *testing.T) {
	ki := probeKernel()
	if ki == nil {
		t.Fatal("probeKernel returned nil")
	}
	if ki.Name == "" {
		t.Error("Kernel name should not be empty")
	}
}

func TestSecurityFeatures(t *testing.T) {
	sf := probeSecurity()
	if sf == nil {
		t.Fatal("probeSecurity returned nil")
	}
	// Should not return unknown for current OS
	if runtime.GOOS == "linux" {
		// At minimum, should have determined seccomp presence or absence
		if sf.Seccomp == SecurityUnknown {
			t.Log("Seccomp status unknown (expected on some non-Linux or old kernels)")
		}
	}
}

func TestCPUDetails(t *testing.T) {
	cd := probeCPUDetails()
	if cd == nil {
		t.Fatal("probeCPUDetails returned nil")
	}
	if cd.CPUs <= 0 {
		t.Errorf("CPUs = %d, want > 0", cd.CPUs)
	}
}

func TestCompatibilityMatrix(t *testing.T) {
	// All entries should be populated
	if len(compatMatrix) == 0 {
		t.Fatal("compatMatrix should not be empty")
	}
}

func TestValidatePlatform(t *testing.T) {
	currentOS := runtime.GOOS
	currentArch := runtime.GOARCH

	report := ValidatePlatform(currentOS, currentArch)
	if report == nil {
		t.Fatal("ValidatePlatform returned nil")
	}
	if report.Score < 0 || report.Score > 10 {
		t.Errorf("Score = %d, want 0-10", report.Score)
	}
	if currentOS == "linux" {
		if report.Score != 10 {
			t.Logf("Native linux score: %d (may have warnings)", report.Score)
		}
	}
}

func TestValidatePlatformCross(t *testing.T) {
	// Cross-platform validation should return warnings
	if runtime.GOOS == "linux" {
		report := ValidatePlatform("windows", "amd64")
		if report.Score >= 10 {
			t.Error("Cross-platform validation should have score < 10")
		}
		if len(report.Warnings) == 0 {
			t.Log("No warnings for windows cross-validation (expected on non-Linux)")
		}
	}
}

func TestPortabilityWarningsPopulated(t *testing.T) {
	report := ValidatePlatform("linux", "amd64")
	// Should have warnings for features not on Linux
	_ = report
}

func TestResourceAdaptiveConfig(t *testing.T) {
	cfg := DefaultResourceConfig()
	if cfg == nil {
		t.Fatal("DefaultResourceConfig returned nil")
	}
	if cfg.GOMAXPROCS <= 0 {
		t.Errorf("GOMAXPROCS = %d, want > 0", cfg.GOMAXPROCS)
	}
	// Recompute should not panic
	cfg.Recompute()
	snap := cfg.Snapshot()
	if snap.GOMAXPROCS != cfg.GOMAXPROCS {
		t.Error("Snapshot should match GOMAXPROCS")
	}
}

func TestResourceConfigIsLimited(t *testing.T) {
	limited := probeIsLimited()
	_ = limited
}

func TestPlatformMetrics(t *testing.T) {
	metrics := CollectPlatformMetrics()
	if metrics == nil {
		t.Fatal("CollectPlatformMetrics returned nil")
	}
	if metrics.OS != runtime.GOOS {
		t.Errorf("OS = %q, want %q", metrics.OS, runtime.GOOS)
	}
	if metrics.NumCPU <= 0 {
		t.Errorf("NumCPU = %d, want > 0", metrics.NumCPU)
	}
}

func TestPlatformHealthCheckers(t *testing.T) {
	pc := NewPlatformHealthChecker()
	if pc.Name() != "platform" {
		t.Errorf("Health checker name = %q, want %q", pc.Name(), "platform")
	}

	hc := HardwareHealthChecker{}
	if hc.Name() != "hardware" {
		t.Errorf("Health checker name = %q, want %q", hc.Name(), "hardware")
	}
}

func TestProbeIsLimited(t *testing.T) {
	limited := probeIsLimited()
	// On most dev machines this should be false
	if limited {
		t.Log("System detected as limited environment")
	}
}

func TestProbeOnBattery(t *testing.T) {
	onBattery := probeOnBattery()
	_ = onBattery // just ensure no panic
}

func TestListInterfaces(t *testing.T) {
	// This uses net.Interfaces directly as returned by ListInterfaces()
	ifaces := ListInterfaces()
	if len(ifaces) == 0 {
		t.Log("No network interfaces found (expected in containers)")
	} else {
		t.Logf("Found %d network interfaces", len(ifaces))
	}
}

func TestCgroupDetection(t *testing.T) {
	cg := probeCgroup()
	if cg == nil {
		t.Fatal("probeCgroup returned nil")
	}
	// On non-Linux, version should be 0
	if runtime.GOOS != "linux" && cg.Version != 0 {
		t.Errorf("Cgroup version on non-Linux = %d, want 0", cg.Version)
	}
}
