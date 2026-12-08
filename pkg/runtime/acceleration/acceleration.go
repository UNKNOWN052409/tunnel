// Package acceleration records platform feature hints and selects implemented
// execution paths. Hardware executors are currently unsupported; the zero-copy
// capability has an in-memory software copy fallback.
package acceleration

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// ──────────────────────────────────────────────
// Accelerator Interface
// ──────────────────────────────────────────────

// Accelerator provides optional hardware acceleration for an operation.
// Each accelerator has a name, availability check, and a fallback chain.
// Detection hints alone do not make an execution path available.
type Accelerator interface {
	// Name returns a unique identifier for this accelerator.
	Name() string
	// Available reports an implemented, usable execution path, not a platform hint.
	Available() bool
	// Fallback returns the next-best accelerator (or nil if this is the
	// software fallback).
	Fallback() Accelerator
	// Execute runs this implementation; the manager selects fallback paths.
	// input is the operation payload; opts provide per-call parameters.
	Execute(input []byte, opts map[string]interface{}) ([]byte, error)
	// Description returns a human-readable summary.
	Description() string
}

// ErrUnsupported identifies an operation with no implemented execution path.
var ErrUnsupported = errors.ErrUnsupported

// UnsupportedError identifies the requested executor and why it cannot run.
type UnsupportedError struct {
	Accelerator string
	Reason      string
}

func (e *UnsupportedError) Error() string {
	return fmt.Sprintf("acceleration %q: %s: %v", e.Accelerator, e.Reason, ErrUnsupported)
}
func (e *UnsupportedError) Unwrap() error { return ErrUnsupported }

func unsupportedExecution(name, reason string) ([]byte, error) {
	return nil, &UnsupportedError{Accelerator: name, Reason: reason}
}

func detectedHints(features map[string]bool) []string {
	var hints []string
	for name, detected := range features {
		if detected {
			hints = append(hints, name)
		}
	}
	sort.Strings(hints)
	return hints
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

// SIMDVectorAccelerator records CPU feature hints; SIMD execution is not implemented.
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
			description: "CPU SIMD feature hints (SSE/AVX/NEON/SVE); execution unsupported",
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

	case acc.hasAVX2:
		acc.vectorWidth = 256

	case acc.hasAVX || acc.hasSSE4:
		acc.vectorWidth = 128

	case acc.hasSVE:
		acc.vectorWidth = 256 // SVE minimum 128, typically 256

	case acc.hasNEON:
		acc.vectorWidth = 128

	}

	// Retain the fallback name, but vector operations remain unsupported.
	acc.fallback = &softwareVectorAccelerator{}

	return acc
}

func (a *SIMDVectorAccelerator) Available() bool { return false }

func (a *SIMDVectorAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(a.Name(), "SIMD operations are not implemented")
}

// softwareVectorAccelerator reserves the fallback name for unimplemented vector operations.
type softwareVectorAccelerator struct {
	baseAccelerator
}

func (s *softwareVectorAccelerator) Name() string { return "simd_vector_fallback" }
func (s *softwareVectorAccelerator) Description() string {
	return "Pure Go vector operations are not implemented"
}
func (s *softwareVectorAccelerator) Available() bool       { return false }
func (s *softwareVectorAccelerator) Fallback() Accelerator { return nil }

func (s *softwareVectorAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(s.Name(), "vector operations are not implemented")
}

// ──────────────────────────────────────────────
// Kernel Bypass Accelerator
// ──────────────────────────────────────────────

// KernelBypassAccelerator records platform hints without provisioning bypass sockets.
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
			description: "Kernel bypass hints (XDP, AF_XDP, DPDK); no provisioned executor",
		},
	}

	if runtime.GOOS == "linux" {
		// XDP: check /sys/class/net/*/xdp or kernel version >= 4.11
		acc.hasXDP = probeXDP()
		acc.hasAFXDP = probeAFXDP()
	}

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

func (a *KernelBypassAccelerator) Available() bool { return false }

func (a *KernelBypassAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(a.Name(), "kernel-bypass sockets are not provisioned")
}

// softwareSocketAccelerator reserves the fallback name; it does not perform socket I/O.
type softwareSocketAccelerator struct {
	baseAccelerator
}

func (s *softwareSocketAccelerator) Name() string { return "kernel_bypass_fallback" }
func (s *softwareSocketAccelerator) Description() string {
	return "Socket I/O fallback is not implemented"
}
func (s *softwareSocketAccelerator) Available() bool       { return false }
func (s *softwareSocketAccelerator) Fallback() Accelerator { return nil }

func (s *softwareSocketAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(s.Name(), "socket I/O is not implemented by this byte-slice API")
}

// ──────────────────────────────────────────────
// Zero-Copy Accelerator
// ──────────────────────────────────────────────

// ZeroCopyAccelerator records platform hints without provisioning zero-copy I/O.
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
			description: "Zero-copy platform hints (sendfile, splice); no provisioned executor",
		},
	}

	switch runtime.GOOS {
	case "linux":
		// Linux platform hints; syscall/device support is not probed here.
		acc.hasSendfile = true
		// splice requires kernel 2.6.17+
		acc.hasSplice = true
		// copy_file_range requires kernel 4.5+
		acc.hasCopyFileRange = true

	case "darwin":
		// macOS platform hint; no sendfile transfer is configured here.
		acc.hasSendfile = true

	}

	acc.fallback = &softwareCopyAccelerator{}

	return acc
}

func (a *ZeroCopyAccelerator) Available() bool { return false }

func (a *ZeroCopyAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(a.Name(), "zero-copy I/O is not provisioned; use the software fallback for an in-memory copy")
}

// softwareCopyAccelerator copies a byte slice into independently owned memory.
type softwareCopyAccelerator struct{ baseAccelerator }

func (s *softwareCopyAccelerator) Name() string { return "zero_copy_fallback" }
func (s *softwareCopyAccelerator) Description() string {
	return "In-memory byte-slice copy via io.Copy (software; no file or network I/O)"
}
func (s *softwareCopyAccelerator) Available() bool       { return true }
func (s *softwareCopyAccelerator) Fallback() Accelerator { return nil }

func (s *softwareCopyAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	if len(opts) != 0 {
		return unsupportedExecution(s.Name(), "in-memory copy supports no options")
	}
	var buf bytes.Buffer
	_, err := io.Copy(&buf, bytes.NewReader(input))
	return buf.Bytes(), err
}

// ──────────────────────────────────────────────
// NIC Offload Accelerator
// ──────────────────────────────────────────────

// NICOffloadAccelerator records observed NIC feature hints without executing offloads.
type NICOffloadAccelerator struct {
	baseAccelerator
	nicsWithOffload int
}

// DetectNICOffload creates a NICOffloadAccelerator.
func DetectNICOffload() *NICOffloadAccelerator {
	acc := &NICOffloadAccelerator{
		baseAccelerator: baseAccelerator{
			name:        "nic_offload",
			description: "NIC offload feature hints; execution unsupported",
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

	}

	acc.fallback = &softwareOffloadAccelerator{}

	return acc
}

func (a *NICOffloadAccelerator) Available() bool { return false }

func (a *NICOffloadAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(a.Name(), "NIC offload operations are not implemented")
}

// softwareOffloadAccelerator reserves the fallback name; checksum and segmentation are unsupported.
type softwareOffloadAccelerator struct{ baseAccelerator }

func (s *softwareOffloadAccelerator) Name() string { return "nic_offload_fallback" }
func (s *softwareOffloadAccelerator) Description() string {
	return "Software checksum/segmentation fallback is not implemented"
}
func (s *softwareOffloadAccelerator) Available() bool       { return false }
func (s *softwareOffloadAccelerator) Fallback() Accelerator { return nil }

func (s *softwareOffloadAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(s.Name(), "software checksum and segmentation are not implemented")
}

// ──────────────────────────────────────────────
// Async I/O Accelerator
// ──────────────────────────────────────────────

// AsyncIOAccelerator records platform hints without creating an async I/O driver.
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
			description: "Platform async I/O hints (io_uring, IOCP, kqueue); no provisioned driver",
		},
	}

	switch runtime.GOOS {
	case "linux":
		// io_uring requires kernel 5.1+
		if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
			major, minor, _ := parseVersion(strings.TrimSpace(string(data)))
			if major > 5 || (major == 5 && minor >= 1) {
				acc.hasIOUring = true

			}
		}
	case "windows":
		// Windows platform hint; no IOCP driver is created here.
		acc.hasIOCP = true

	case "darwin":
		// macOS platform hint; no kqueue driver is created here.
		acc.hasKqueue = true

	}

	acc.fallback = &goroutineAsyncIOAccelerator{}

	return acc
}

func (a *AsyncIOAccelerator) Available() bool { return false }

func (a *AsyncIOAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(a.Name(), "an asynchronous I/O driver is not provisioned")
}

// goroutineAsyncIOAccelerator reserves the fallback name; async I/O is unsupported.
type goroutineAsyncIOAccelerator struct{ baseAccelerator }

func (g *goroutineAsyncIOAccelerator) Name() string { return "async_io_fallback" }
func (g *goroutineAsyncIOAccelerator) Description() string {
	return "Async I/O fallback is not implemented"
}
func (g *goroutineAsyncIOAccelerator) Available() bool       { return false }
func (g *goroutineAsyncIOAccelerator) Fallback() Accelerator { return nil }

func (g *goroutineAsyncIOAccelerator) Execute(input []byte, opts map[string]interface{}) ([]byte, error) {
	return unsupportedExecution(g.Name(), "asynchronous I/O is not implemented by this byte-slice API")
}

// DetectionHints returns detached probe hints, not proof of operational SIMD.
func (a *SIMDVectorAccelerator) DetectionHints() []string {
	return detectedHints(map[string]bool{"avx512f": a.hasAVX512, "avx2": a.hasAVX2, "avx": a.hasAVX,
		"sse4": a.hasSSE4, "neon": a.hasNEON, "sve": a.hasSVE})
}

// DetectionHints returns detached kernel/version hints, not provisioned sockets.
func (a *KernelBypassAccelerator) DetectionHints() []string {
	return detectedHints(map[string]bool{"xdp_kernel_hint": a.hasXDP, "af_xdp_kernel_hint": a.hasAFXDP, "dpdk_hint": a.hasDPDK})
}

// DetectionHints returns detached platform hints, not configured transfers.
func (a *ZeroCopyAccelerator) DetectionHints() []string {
	return detectedHints(map[string]bool{"sendfile_platform_hint": a.hasSendfile, "splice_platform_hint": a.hasSplice,
		"copy_file_range_platform_hint": a.hasCopyFileRange})
}

// DetectionHints returns the observed sysfs hint count, not an offload executor.
func (a *NICOffloadAccelerator) DetectionHints() []string {
	if a.nicsWithOffload == 0 {
		return nil
	}
	return []string{fmt.Sprintf("tso_sysfs_hint_nics=%d", a.nicsWithOffload)}
}

// DetectionHints returns detached version/platform hints, not initialized drivers.
func (a *AsyncIOAccelerator) DetectionHints() []string {
	return detectedHints(map[string]bool{"io_uring_kernel_hint": a.hasIOUring, "iocp_platform_hint": a.hasIOCP,
		"kqueue_platform_hint": a.hasKqueue})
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

	var primaryResult []byte
	var primaryErr error
	// Try primary accelerator
	if enabled && acc.Available() {
		result, err := acc.Execute(input, opts)
		if err == nil {
			return acc, result, nil
		}
		primaryResult, primaryErr = result, err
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

	if primaryErr != nil {
		return acc, primaryResult, primaryErr
	}
	return nil, nil, &UnsupportedError{Accelerator: name, Reason: "no implemented execution path"}
}

// Stats returns registered execution requests and fallback attempts, including failures.
func (am *AccelerationManager) Stats() (executions, fallbacks int64) {
	return atomic.LoadInt64(&am.totalExecutions), atomic.LoadInt64(&am.totalFallbacks)
}

// FallbackStats returns per-capability fallback attempt counts, including failures.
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
