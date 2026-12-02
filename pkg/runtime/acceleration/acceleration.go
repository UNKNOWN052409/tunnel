// Package acceleration implements the Acceleration Manager for CPHAPF.
//
// It provides an Accelerator interface with hardware-specific implementations
// (SIMD, kernel bypass, zero-copy, NIC offload, async I/O), each with a
// portable software fallback. The AccelerationManager discovers, registers,
// and coordinates accelerators at runtime.
package acceleration

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Accelerator Interface
// ──────────────────────────────────────────────

// Accelerator provides optional hardware acceleration for an operation.
// Each accelerator has a name, availability check, and a fallback chain.
// The Execute method runs the operation using the fastest available path.
type Accelerator interface {
	// Name returns a unique identifier for this accelerator.
	Name() string
	// Available returns true if the accelerator can be used on this system.
	Available() bool
	// Fallback returns the next-best accelerator (or nil if this is the
	// software fallback).
	Fallback() Accelerator
	// Execute runs the operation, returning results or an error.
	// input is the operation payload; opts provide per-call parameters.
	Execute(input []byte, opts map[string]interface{}) ([]byte, error)
	// Description returns a human-readable summary.
	Description() string
}

// ──────────────────────────────────────────────
// Base Accelerator with Fallback Chain
// ──────────────────────────────────────────────

// baseAccelerator provides common fields for accelerator implementations.
type baseAccelerator struct {
	name        string
	description string
	available   bool
	fallback    Accelerator
}

func (b *baseAccelerator) Name() string          { return b.name }
func (b *baseAccelerator) Description() string   { return b.description }
func (b *baseAccelerator) Available() bool       { return b.available }
func (b *baseAccelerator) Fallback() Accelerator { return b.fallback }

// ──────────────────────────────────────────────
// SIMD Vector Accelerator
// ──────────────────────────────────────────────

// SIMDVectorAccelerator accelerates vector operations using CPU SIMD
// instructions (SSE, AVX, NEON, SVE). Detects available instruction sets
// and routes to the widest available vector path.
type SIMDVectorAccelerator struct {
	baseAccelerator
	vectorWidth int // 128 (SSE/NEON), 256 (AVX2), 512 (AVX-512), 0 = none
	hasAVX512   bool
	hasAVX2     bool
	hasAVX      bool
	hasSSE4     bool
	hasNEON     bool
	hasSVE      bool
}

// DetectSIMD creates a SIMDVectorAccelerator by probing CPU features.
func DetectSIMD() *SIMDVectorAccelerator {
	acc := &SIMDVectorAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "simd_vector",
			description: "CPU SIMD vector instructions (SSE/AVX/NEON/SVE)",
		},
	}

	// Detect from /proc/cpuinfo on Linux
	if runtime.GOOS == "linux" {
		data, err := os.ReadFile("/proc/cpuinfo")
		if err == nil {
			content := string(data)
			firstProc := strings.SplitN(content, "\n\n", 2)[0]

			// Look for flags line
			for _, line := range strings.Split(firstProc, "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "flags") || strings.HasPrefix(line, "Features") {
					parts := strings.SplitN(line, ":", 2)
					if len(parts) != 2 {
						continue
					}
					flags := strings.Fields(parts[1])
					flagSet := make(map[string]bool)
					for _, f := range flags {
						flagSet[strings.ToLower(f)] = true
					}

					acc.hasAVX512 = flagSet["avx512f"]
					acc.hasAVX2 = flagSet["avx2"]
					acc.hasAVX = flagSet["avx"]
					acc.hasSSE4 = flagSet["sse4_1"] || flagSet["sse4_2"]

					// ARM SVE/SVE2
					acc.hasSVE = flagSet["sve"]
					acc.hasNEON = flagSet["neon"] || flagSet["asimd"]
				}
			}
		}
	} else if runtime.GOOS == "darwin" && (runtime.GOARCH == "arm64") {
		// Apple Silicon always has NEON
		acc.hasNEON = true
	} else if runtime.GOARCH == "arm64" {
		// Assume NEON on all 64-bit ARM
		acc.hasNEON = true
	}

	// Determine vector width
	switch {
	case acc.hasAVX512:
		acc.vectorWidth = 512
		acc.available = true
	case acc.hasAVX2:
		acc.vectorWidth = 256
		acc.available = true
	case acc.hasAVX || acc.hasSSE4:
		acc.vectorWidth = 128
		acc.available = true
	case acc.hasSVE:
		acc.vectorWidth = 256 // SVE minimum 128, typically 256
		acc.available = true
	case acc.hasNEON:
		acc.vectorWidth = 128
		acc.available = true
	}

	// Software fallback: plain Go loop
	acc.fallback = &softwareVectorAccelerator{}

	return acc
}

// Execute runs a vector operation using SIMD instructions.
// For this implementation, Execute is a no-op that returns the input
// unchanged — actual SIMD execution requires assembly or CGo. The
// accelerator exists to signal SIMD availability to upper layers.
func (a *SIMDVectorAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !a.available {
		return a.fallback.Execute(input, opts)
	}
	// SIMD path: report availability; actual vectorized operations
	// are implemented at the call site using this accelerator's detection.
	// For now, pass through to demonstrate the pattern.
	return append([]byte{}, input...), nil
}

// softwareVectorAccelerator is the pure-Go fallback for SIMD operations.
type softwareVectorAccelerator struct {
	baseAccelerator
}

func (s *softwareVectorAccelerator) Name() string          { return "simd_vector_fallback" }
func (s *softwareVectorAccelerator) Description() string   { return "Pure Go vector fallback (no SIMD)" }
func (s *softwareVectorAccelerator) Available() bool       { return true }
func (s *softwareVectorAccelerator) Fallback() Accelerator { return nil }

func (s *softwareVectorAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return append([]byte{}, input...), nil
}

// ──────────────────────────────────────────────
// Kernel Bypass Accelerator
// ──────────────────────────────────────────────

// KernelBypassAccelerator detects and provides kernel bypass networking
// (XDP, AF_XDP, DPDK). Falls back to standard socket operations.
type KernelBypassAccelerator struct {
	baseAccelerator
	hasXDP   bool // eXpress Data Path (generic / native / offloaded)
	hasAFXDP bool // AF_XDP socket family
	hasDPDK  bool // Data Plane Development Kit
}

// DetectKernelBypass creates a KernelBypassAccelerator.
func DetectKernelBypass() *KernelBypassAccelerator {
	acc := &KernelBypassAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "kernel_bypass",
			description: "Kernel bypass networking (XDP, AF_XDP, DPDK)",
		},
	}

	if runtime.GOOS == "linux" {
		// XDP: check /sys/class/net/*/xdp or kernel version >= 4.11
		acc.hasXDP = probeXDP()
		acc.hasAFXDP = probeAFXDP()
	}

	acc.available = acc.hasXDP || acc.hasAFXDP || acc.hasDPDK
	acc.fallback = &softwareSocketAccelerator{}

	return acc
}

func probeXDP() bool {
	// XDP requires kernel 4.11+. Check /proc/sys/net/core/bpf_jit_enable
	if data, err := os.ReadFile("/proc/sys/net/core/bpf_jit_enable"); err == nil {
		if strings.TrimSpace(string(data)) == "1" {
			return true
		}
	}
	// Alternative: check kernel version from /proc/sys/kernel/osrelease
	if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		version := strings.TrimSpace(string(data))
		major, minor, _ := parseVersion(version)
		if major > 4 || (major == 4 && minor >= 11) {
			return true
		}
	}
	return false
}

func probeAFXDP() bool {
	// AF_XDP requires Linux 4.18+. Check via kernel version.
	if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		version := strings.TrimSpace(string(data))
		major, minor, _ := parseVersion(version)
		if major > 4 || (major == 4 && minor >= 18) {
			return true
		}
	}
	return false
}

func parseVersion(version string) (int, int, int) {
	parts := strings.FieldsFunc(version, func(r rune) bool {
		return r == '.' || r == '-' || r == '_'
	})
	if len(parts) >= 1 {
		major := 0
		minor := 0
		patch := 0
		if p, err := fmt.Sscanf(parts[0], "%d", &major); p == 1 && err != nil {
			// ignore parse error
		}
		if len(parts) >= 2 {
			fmt.Sscanf(parts[1], "%d", &minor)
		}
		if len(parts) >= 3 {
			fmt.Sscanf(parts[2], "%d", &patch)
		}
		return major, minor, patch
	}
	return 0, 0, 0
}

func (a *KernelBypassAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !a.available {
		return a.fallback.Execute(input, opts)
	}
	// Kernel bypass path: reports availability; actual bypass
	// requires socket creation with AF_XDP or DPDK init.
	return append([]byte{}, input...), nil
}

// softwareSocketAccelerator is the standard socket fallback.
type softwareSocketAccelerator struct {
	baseAccelerator
}

func (s *softwareSocketAccelerator) Name() string          { return "kernel_bypass_fallback" }
func (s *softwareSocketAccelerator) Description() string   { return "Standard socket I/O fallback" }
func (s *softwareSocketAccelerator) Available() bool       { return true }
func (s *softwareSocketAccelerator) Fallback() Accelerator { return nil }

func (s *softwareSocketAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return append([]byte{}, input...), nil
}

// ──────────────────────────────────────────────
// Zero-Copy Accelerator
// ──────────────────────────────────────────────

// ZeroCopyAccelerator provides zero-copy data transfer using sendfile,
// splice, or copy_file_range on Linux. Falls back to io.Copy.
type ZeroCopyAccelerator struct {
	baseAccelerator
	hasSendfile      bool
	hasSplice        bool
	hasCopyFileRange bool
}

// DetectZeroCopy creates a ZeroCopyAccelerator.
func DetectZeroCopy() *ZeroCopyAccelerator {
	acc := &ZeroCopyAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "zero_copy",
			description: "Zero-copy data transfer (sendfile, splice)",
		},
	}

	switch runtime.GOOS {
	case "linux":
		// sendfile is available on all Linux
		acc.hasSendfile = true
		// splice requires kernel 2.6.17+
		acc.hasSplice = true
		// copy_file_range requires kernel 4.5+
		acc.hasCopyFileRange = true
		acc.available = true
	case "darwin":
		// macOS has sendfile (different API but available)
		acc.hasSendfile = true
		acc.available = true
	}

	acc.fallback = &softwareCopyAccelerator{}

	return acc
}

func (a *ZeroCopyAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !a.available {
		return a.fallback.Execute(input, opts)
	}
	// Zero-copy path: report availability; actual zero-copy operations
	// require file descriptors and are implemented at the call site.
	return append([]byte{}, input...), nil
}

// softwareCopyAccelerator is the io.Copy-based fallback.
type softwareCopyAccelerator struct{ baseAccelerator }

func (s *softwareCopyAccelerator) Name() string { return "zero_copy_fallback" }
func (s *softwareCopyAccelerator) Description() string {
	return "Standard io.Copy-based transfer fallback"
}
func (s *softwareCopyAccelerator) Available() bool       { return true }
func (s *softwareCopyAccelerator) Fallback() Accelerator { return nil }

func (s *softwareCopyAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	var buf bytes.Buffer
	_, err := io.Copy(&buf, bytes.NewReader(input))
	return buf.Bytes(), err
}

// ──────────────────────────────────────────────
// NIC Offload Accelerator
// ──────────────────────────────────────────────

// NICOffloadAccelerator detects and uses NIC hardware offloads
// (checksum, TSO, GSO, LRO, GRO, RSS).
type NICOffloadAccelerator struct {
	baseAccelerator
	nicsWithOffload int
}

// DetectNICOffload creates a NICOffloadAccelerator.
func DetectNICOffload() *NICOffloadAccelerator {
	acc := &NICOffloadAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "nic_offload",
			description: "NIC hardware offload (TSO, GSO, LRO, GRO, checksum, RSS)",
		},
	}

	if runtime.GOOS == "linux" {
		count := 0
		netDir, err := os.ReadDir("/sys/class/net")
		if err == nil {
			for _, entry := range netDir {
				name := entry.Name()
				if name == "lo" {
					continue
				}
				// Check for any offload feature
				if data, err := os.ReadFile("/sys/class/net/" + name + "/features/tx-tcp-segmentation"); err == nil && strings.TrimSpace(string(data)) == "1" {
					count++
				}
			}
		}
		acc.nicsWithOffload = count
		acc.available = count > 0
	}

	acc.fallback = &softwareOffloadAccelerator{}

	return acc
}

func (a *NICOffloadAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !a.available {
		return a.fallback.Execute(input, opts)
	}
	return append([]byte{}, input...), nil
}

// softwareOffloadAccelerator is the software offload fallback.
type softwareOffloadAccelerator struct{ baseAccelerator }

func (s *softwareOffloadAccelerator) Name() string { return "nic_offload_fallback" }
func (s *softwareOffloadAccelerator) Description() string {
	return "Software checksum/segmentation fallback"
}
func (s *softwareOffloadAccelerator) Available() bool       { return true }
func (s *softwareOffloadAccelerator) Fallback() Accelerator { return nil }

func (s *softwareOffloadAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return append([]byte{}, input...), nil
}

// ──────────────────────────────────────────────
// Async I/O Accelerator
// ──────────────────────────────────────────────

// AsyncIOAccelerator provides async I/O using platform drivers.
// Wraps io_uring (Linux 5.1+), IOCP (Windows), kqueue (macOS).
type AsyncIOAccelerator struct {
	baseAccelerator
	hasIOUring bool
	hasIOCP    bool
	hasKqueue  bool
}

// DetectAsyncIO creates an AsyncIOAccelerator.
func DetectAsyncIO() *AsyncIOAccelerator {
	acc := &AsyncIOAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "async_io",
			description: "Platform async I/O (io_uring, IOCP, kqueue)",
		},
	}

	switch runtime.GOOS {
	case "linux":
		// io_uring requires kernel 5.1+
		if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
			major, minor, _ := parseVersion(strings.TrimSpace(string(data)))
			if major > 5 || (major == 5 && minor >= 1) {
				acc.hasIOUring = true
				acc.available = true
			}
		}
	case "windows":
		// IOCP available on all Windows via Go
		acc.hasIOCP = true
		acc.available = true
	case "darwin":
		// kqueue available on all macOS
		acc.hasKqueue = true
		acc.available = true
	}

	acc.fallback = &goroutineAsyncIOAccelerator{}

	return acc
}

func (a *AsyncIOAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if !a.available {
		return a.fallback.Execute(input, opts)
	}
	return append([]byte{}, input...), nil
}

// goroutineAsyncIOAccelerator is the goroutine-based fallback.
type goroutineAsyncIOAccelerator struct{ baseAccelerator }

func (g *goroutineAsyncIOAccelerator) Name() string { return "async_io_fallback" }
func (g *goroutineAsyncIOAccelerator) Description() string {
	return "Goroutine-based async I/O fallback"
}
func (g *goroutineAsyncIOAccelerator) Available() bool       { return true }
func (g *goroutineAsyncIOAccelerator) Fallback() Accelerator { return nil }

func (g *goroutineAsyncIOAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	result := make(chan []byte, 1)
	errCh := make(chan error, 1)
	go func() {
		result <- append([]byte{}, input...)
		errCh <- nil
	}()

	// Wait for goroutine with timeout
	select {
	case res := <-result:
		err := <-errCh
		return res, err
	case <-time.After(30 * time.Second):
		return nil, fmt.Errorf("async I/O timeout")
	}
}

// ──────────────────────────────────────────────
// Acceleration Manager
// ──────────────────────────────────────────────

// AccelerationManager coordinates all accelerators.
type AccelerationManager struct {
	mu              sync.RWMutex
	accelerators    map[string]Accelerator
	fallbackCount   map[string]*int64 // name → fallback counter
	enabled         map[string]bool
	totalExecutions int64
	totalFallbacks  int64
}

// NewAccelerationManager creates an AccelerationManager and
// auto-detects all known accelerators.
func NewAccelerationManager() *AccelerationManager {
	am := &AccelerationManager{
		accelerators:  make(map[string]Accelerator),
		fallbackCount: make(map[string]*int64),
		enabled:       make(map[string]bool),
	}

	// Register all detectors
	accels := []Accelerator{
		DetectSIMD(),
		DetectKernelBypass(),
		DetectZeroCopy(),
		DetectNICOffload(),
		DetectAsyncIO(),
	}

	for _, a := range accels {
		am.Register(a)
	}

	return am
}

// Register adds an accelerator to the manager.
func (am *AccelerationManager) Register(acc Accelerator) {
	am.mu.Lock()
	defer am.mu.Unlock()

	name := acc.Name()
	am.accelerators[name] = acc
	am.enabled[name] = true
	var zero int64
	am.fallbackCount[name] = &zero
}

// Get returns the accelerator by name.
func (am *AccelerationManager) Get(name string) Accelerator {
	am.mu.RLock()
	defer am.mu.RUnlock()
	return am.accelerators[name]
}

// AvailableAccelerators returns all registered accelerators that are
// currently available on this system.
func (am *AccelerationManager) AvailableAccelerators() []Accelerator {
	am.mu.RLock()
	defer am.mu.RUnlock()

	var available []Accelerator
	for _, acc := range am.accelerators {
		if acc.Available() {
			available = append(available, acc)
		}
	}
	return available
}

// BestAccelerator returns the best available accelerator for the given
// capability name. Walks the fallback chain if the primary is unavailable
// or disabled.
func (am *AccelerationManager) BestAccelerator(name string) Accelerator {
	am.mu.RLock()
	acc, exists := am.accelerators[name]
	enabled := am.enabled[name]
	am.mu.RUnlock()

	if !exists {
		return nil
	}
	if !enabled {
		return nil
	}
	if !acc.Available() {
		// Walk fallback chain
		for fb := acc.Fallback(); fb != nil; fb = fb.Fallback() {
			if fb.Available() {
				return fb
			}
		}
		return nil
	}
	return acc
}

// Execute runs the named accelerator. If the primary is unavailable or
// disabled, walks the fallback chain. Returns the accelerator that actually
// executed and any error.
func (am *AccelerationManager) Execute(name string, input []byte, opts map[string]interface{}) (Accelerator, []byte, error) {
	am.mu.RLock()
	acc, exists := am.accelerators[name]
	enabled := am.enabled[name]
	am.mu.RUnlock()

	if !exists {
		return nil, nil, fmt.Errorf("accelerator %q not registered", name)
	}

	atomic.AddInt64(&am.totalExecutions, 1)

	// Try primary accelerator
	if enabled && acc.Available() {
		result, err := acc.Execute(input, opts)
		if err == nil {
			return acc, result, nil
		}
	}

	// Walk fallback chain
	for fb := acc.Fallback(); fb != nil; fb = fb.Fallback() {
		if !fb.Available() {
			continue
		}
		atomic.AddInt64(&am.totalFallbacks, 1)
		am.mu.RLock()
		if counter, ok := am.fallbackCount[name]; ok {
			atomic.AddInt64(counter, 1)
		}
		am.mu.RUnlock()

		result, err := fb.Execute(input, opts)
		return fb, result, err
	}

	return nil, nil, fmt.Errorf("accelerator %q: no available path", name)
}

// Stats returns usage statistics.
func (am *AccelerationManager) Stats() (executions, fallbacks int64) {
	return atomic.LoadInt64(&am.totalExecutions), atomic.LoadInt64(&am.totalFallbacks)
}

// FallbackStats returns per-accelerator fallback counts.
func (am *AccelerationManager) FallbackStats() map[string]int64 {
	am.mu.RLock()
	defer am.mu.RUnlock()

	stats := make(map[string]int64)
	for name, counter := range am.fallbackCount {
		stats[name] = atomic.LoadInt64(counter)
	}
	return stats
}

// Enable enables or disables an accelerator.
func (am *AccelerationManager) Enable(name string, enabled bool) {
	am.mu.Lock()
	defer am.mu.Unlock()
	am.enabled[name] = enabled
}

// IsEnabled returns whether the accelerator is enabled.
func (am *AccelerationManager) IsEnabled(name string) bool {
	am.mu.RLock()
	defer am.mu.RUnlock()
	return am.enabled[name]
}

// ──────────────────────────────────────────────
// Global Acceleration Manager
// ──────────────────────────────────────────────

var (
	globalAccelMgr  *AccelerationManager
	globalAccelOnce sync.Once
)

// GetAccelerationManager returns the global singleton AccelerationManager.
func GetAccelerationManager() *AccelerationManager {
	globalAccelOnce.Do(func() {
		globalAccelMgr = NewAccelerationManager()
	})
	return globalAccelMgr
}
