package platform

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

// ──────────────────────────────────────────────
// Resource Adaptation Engine
// ──────────────────────────────────────────────

// ResourceAdaptiveConfig holds auto-tuned configuration values derived
// from platform and hardware detection. Each field has min/max bounds
// that constrain adaptation.
type ResourceAdaptiveConfig struct {
	mu sync.RWMutex

	// CPU
	GOMAXPROCS     int `json:"gomaxprocs"`
	WorkerPoolSize int `json:"worker_pool_size"`
	BatchSize      int `json:"batch_size"`
	Concurrency    int `json:"concurrency"`

	// Memory
	BufferPoolSize   int   `json:"buffer_pool_size"`   // per-worker buffer pool in KB
	CacheTTLSec      int   `json:"cache_ttl_sec"`      // cache TTL in seconds
	KnowledgeStoreMB int64 `json:"knowledge_store_mb"` // knowledge store limit in MB

	// Network
	MaxConnections     int `json:"max_connections"`
	KeepaliveSec       int `json:"keepalive_sec"`
	HandshakeTimeoutMs int `json:"handshake_timeout_ms"`
	FlowControlWindow  int `json:"flow_control_window"` // in packets

	// Storage
	IOConcurrency  int `json:"io_concurrency"`
	WriteBufSizeKB int `json:"write_buf_size_kb"`
	SyncIntervalMs int `json:"sync_interval_ms"`

	// Power & Environment
	PollingIntervalMs   int     `json:"polling_interval_ms"`
	CoalesceTimers      bool    `json:"coalesce_timers"`
	BatchRPCs           bool    `json:"batch_rpcs"`
	ProfilingEnabled    bool    `json:"profiling_enabled"`
	ProfilingSampleRate float64 `json:"profiling_sample_rate"`

	// Edge/Limited
	ReducedGoroutines bool `json:"reduced_goroutines"`
	UsePollDriver     bool `json:"use_poll_driver"`
}

// DefaultResourceConfig returns sensible defaults for a desktop/server system.
func DefaultResourceConfig() *ResourceAdaptiveConfig {
	return &ResourceAdaptiveConfig{
		GOMAXPROCS:          runtime.GOMAXPROCS(0),
		WorkerPoolSize:      100,
		BatchSize:           16,
		Concurrency:         runtime.NumCPU(),
		BufferPoolSize:      64,
		CacheTTLSec:         300,
		KnowledgeStoreMB:    512,
		MaxConnections:      10000,
		KeepaliveSec:        300,
		HandshakeTimeoutMs:  5000,
		FlowControlWindow:   64,
		IOConcurrency:       4,
		WriteBufSizeKB:      64,
		SyncIntervalMs:      5000,
		PollingIntervalMs:   100,
		CoalesceTimers:      false,
		BatchRPCs:           false,
		ProfilingEnabled:    true,
		ProfilingSampleRate: 0.01,
		ReducedGoroutines:   false,
		UsePollDriver:       false,
	}
}

// Recompute adapts all configuration values to the current platform conditions.
func (rc *ResourceAdaptiveConfig) Recompute() {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	numCPU := runtime.NumCPU()
	isLimited := probeIsLimited()

	// ── CPU ──
	rc.GOMAXPROCS = numCPU
	rc.Concurrency = numCPU
	rc.WorkerPoolSize = numCPU * 100
	if isLimited {
		rc.WorkerPoolSize = numCPU * 10
	}
	rc.BatchSize = int(math.Max(4, float64(32/numCPU)))
	if numCPU <= 2 {
		rc.BatchSize = 4
	}

	// ── Memory ──
	memMB := readAvailableMemoryMB()
	if memMB > 0 {
		rc.BufferPoolSize = int(math.Min(1024, float64(memMB/16)))
		if rc.BufferPoolSize < 16 {
			rc.BufferPoolSize = 16
		}
		rc.CacheTTLSec = int(math.Min(600, float64(memMB/100)))
		if rc.CacheTTLSec < 30 {
			rc.CacheTTLSec = 30
		}
		rc.KnowledgeStoreMB = int64(math.Max(64, float64(memMB/4)))
	}

	// ── Network ──
	if isLimited {
		rc.MaxConnections = 1000
		rc.KeepaliveSec = 600
		rc.HandshakeTimeoutMs = 10000
		rc.FlowControlWindow = 16
	} else if memMB > 4000 {
		rc.MaxConnections = 50000
		rc.KeepaliveSec = 120
		rc.HandshakeTimeoutMs = 3000
		rc.FlowControlWindow = 128
	} else {
		rc.MaxConnections = 10000
		rc.KeepaliveSec = 300
		rc.HandshakeTimeoutMs = 5000
		rc.FlowControlWindow = 64
	}

	// ── Storage ──
	if isLimited {
		rc.IOConcurrency = 1
		rc.WriteBufSizeKB = 4
		rc.SyncIntervalMs = 30000
	} else {
		rc.IOConcurrency = 4
		rc.WriteBufSizeKB = 64
		rc.SyncIntervalMs = 5000
	}

	// ── Power & Environment ──
	if isLimited {
		rc.PollingIntervalMs = 500
		rc.CoalesceTimers = true
		rc.BatchRPCs = true
		rc.ProfilingEnabled = false
		rc.ProfilingSampleRate = 0
		rc.ReducedGoroutines = true
		rc.UsePollDriver = true
	} else {
		rc.PollingIntervalMs = 100
		rc.CoalesceTimers = false
		rc.BatchRPCs = false
		rc.ProfilingEnabled = true
		rc.ProfilingSampleRate = 0.01
		rc.ReducedGoroutines = false
		rc.UsePollDriver = false
	}

	// ── On battery ──
	if probeOnBattery() {
		rc.PollingIntervalMs = int(math.Max(float64(rc.PollingIntervalMs), 250))
		rc.CoalesceTimers = true
		rc.BatchRPCs = true
		rc.ProfilingEnabled = false
	}
}

// Snapshot returns a copy of the current config for reading.
func (rc *ResourceAdaptiveConfig) Snapshot() *ResourceAdaptiveConfig {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	cp := &ResourceAdaptiveConfig{
		GOMAXPROCS:          rc.GOMAXPROCS,
		WorkerPoolSize:      rc.WorkerPoolSize,
		BatchSize:           rc.BatchSize,
		Concurrency:         rc.Concurrency,
		BufferPoolSize:      rc.BufferPoolSize,
		CacheTTLSec:         rc.CacheTTLSec,
		KnowledgeStoreMB:    rc.KnowledgeStoreMB,
		MaxConnections:      rc.MaxConnections,
		KeepaliveSec:        rc.KeepaliveSec,
		HandshakeTimeoutMs:  rc.HandshakeTimeoutMs,
		FlowControlWindow:   rc.FlowControlWindow,
		IOConcurrency:       rc.IOConcurrency,
		WriteBufSizeKB:      rc.WriteBufSizeKB,
		SyncIntervalMs:      rc.SyncIntervalMs,
		PollingIntervalMs:   rc.PollingIntervalMs,
		CoalesceTimers:      rc.CoalesceTimers,
		BatchRPCs:           rc.BatchRPCs,
		ProfilingEnabled:    rc.ProfilingEnabled,
		ProfilingSampleRate: rc.ProfilingSampleRate,
		ReducedGoroutines:   rc.ReducedGoroutines,
		UsePollDriver:       rc.UsePollDriver,
	}
	return cp
}

// ──────────────────────────────────────────────
// Resource Condition Probes
// ──────────────────────────────────────────────

func probeIsLimited() bool {
	memMB := readAvailableMemoryMB()
	return memMB < 512 || runtime.NumCPU() < 2
}

func readAvailableMemoryMB() int64 {
	if runtime.GOOS == "linux" {
		data, err := os.ReadFile("/proc/meminfo")
		if err == nil {
			content := string(data)
			for _, line := range strings.Split(content, "\n") {
				if strings.HasPrefix(line, "MemAvailable:") {
					fields := strings.Fields(line)
					if len(fields) >= 2 {
						kb, err := strconv.ParseInt(fields[1], 10, 64)
						if err == nil {
							return kb / 1024
						}
					}
				}
			}
		}
	}
	var mstats runtime.MemStats
	runtime.ReadMemStats(&mstats)
	return int64(mstats.HeapIdle / 1024 / 1024)
}

func probeOnBattery() bool {
	if runtime.GOOS != "linux" {
		return false
	}
	// Check power supply status: /sys/class/power_supply/AC0/online
	data, err := os.ReadFile("/sys/class/power_supply/AC0/online")
	if err != nil {
		// Try alternative path
		data, err = os.ReadFile("/sys/class/power_supply/ADP1/online")
		if err != nil {
			return false
		}
	}
	return strings.TrimSpace(string(data)) == "0"
}
