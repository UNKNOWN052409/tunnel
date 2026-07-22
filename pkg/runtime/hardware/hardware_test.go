package hardware

import (
	"runtime"
	"testing"
)

func TestDetectHardware(t *testing.T) {
	hp := DetectHardware()
	if hp == nil {
		t.Fatal("DetectHardware returned nil")
	}
	if hp.CPU == nil {
		t.Fatal("CPU info should not be nil")
	}
	if hp.CPU.LogicalCPUs <= 0 {
		t.Errorf("LogicalCPUs = %d, want > 0", hp.CPU.LogicalCPUs)
	}
	if hp.Memory == nil {
		t.Fatal("Memory info should not be nil")
	}
	if hp.Timer == nil {
		t.Fatal("Timer info should not be nil")
	}
}

func TestGetHardwareProfile(t *testing.T) {
	ResetHardwareProfile()
	hp := GetHardwareProfile()
	if hp == nil {
		t.Fatal("GetHardwareProfile returned nil")
	}
	// Cached
	hp2 := GetHardwareProfile()
	if hp2 != hp {
		t.Error("GetHardwareProfile should return cached value")
	}
}

func TestCPUDetection(t *testing.T) {
	ci := detectCPU()
	if ci == nil {
		t.Fatal("detectCPU returned nil")
	}
	if ci.LogicalCPUs <= 0 {
		t.Errorf("LogicalCPUs = %d, want > 0", ci.LogicalCPUs)
	}
	if ci.Sockets <= 0 {
		t.Errorf("Sockets = %d, want > 0", ci.Sockets)
	}
	_ = ci.Caches
}

func TestMemoryDetection(t *testing.T) {
	mi := detectMemory()
	if mi == nil {
		t.Fatal("detectMemory returned nil")
	}
	if mi.TotalMB <= 0 {
		t.Errorf("TotalMB = %d, want > 0", mi.TotalMB)
	}
	if mi.PageSizeKB <= 0 {
		t.Errorf("PageSizeKB = %d, want > 0", mi.PageSizeKB)
	}
}

func TestNUMA(t *testing.T) {
	nodes := countNUMANodes()
	if nodes <= 0 {
		t.Logf("NUMA nodes = %d (expected 1 on non-NUMA systems)", nodes)
	}
	if runtime.GOOS != "linux" && nodes == 1 {
		// Non-Linux should return 1 by default
	}
}

func TestStorageDetection(t *testing.T) {
	devices := detectStorage()
	// On Linux, at least loopback-like devices might exist
	if runtime.GOOS == "linux" {
		t.Logf("Found %d storage devices", len(devices))
	}
}

func TestNICDetection(t *testing.T) {
	nics := detectNICs()
	if runtime.GOOS == "linux" {
		t.Logf("Found %d NICs", len(nics))
	}
}

func TestTimerDetection(t *testing.T) {
	th := detectTimer()
	if th == nil {
		t.Fatal("detectTimer returned nil")
	}
	if th.ResolutionNs <= 0 {
		t.Errorf("ResolutionNs = %d, want > 0", th.ResolutionNs)
	}
}

func TestMeasureTimerResolution(t *testing.T) {
	res := measureTimerResolution()
	if res <= 0 {
		t.Error("Measured resolution should be > 0")
	}
}

func TestAcceleratorDetection(t *testing.T) {
	accels := detectAccelerators()
	_ = accels // Don't require GPUs to exist
}

func TestHardwareProfileString(t *testing.T) {
	hp := DetectHardware()
	s := hp.String()
	if s == "" {
		t.Error("String() should not be empty")
	}
	t.Logf("Hardware profile:\n%s", s)
}

func TestDefaultCPUCount(t *testing.T) {
	ci := detectCPU()
	if ci.LogicalCPUs != runtime.NumCPU() {
		t.Errorf("LogicalCPUs = %d, runtime.NumCPU = %d", ci.LogicalCPUs, runtime.NumCPU())
	}
}
