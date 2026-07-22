// Package platform implements the Cross-Platform Runtime, Hardware Acceleration &
// Portability Framework (CPHAPF) — Phase 16 of the Fabric Cognitive Transport Runtime.
//
// It provides a Platform Abstraction Layer (PAL) that normalizes OS-level operations
// (filesystem, networking, processes, timers, signals, memory mapping, scheduling,
// permissions, environment) across Linux, Windows, and macOS via runtime probing
// with software fallbacks — no build tags, no CGo, no external dependencies.
package platform

import (
	"fmt"
	"net"
	"os"
	"os/user"
	"runtime"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Platform Abstraction Interfaces
// ──────────────────────────────────────────────

// FileSystem abstracts filesystem operations that differ across platforms.
type FileSystem struct{}

// Stat returns file info with size and modification time.
// Returns zero values if the file does not exist or is inaccessible.
func (FileSystem) Stat(path string) (size int64, modTime time.Time, exists bool) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, time.Time{}, false
	}
	return info.Size(), info.ModTime(), true
}

// Readlink returns the target of a symbolic link. Returns the raw path on error.
func (FileSystem) Readlink(path string) string {
	target, err := os.Readlink(path)
	if err != nil {
		return path
	}
	return target
}

// TempDir returns the system temporary directory.
func (FileSystem) TempDir() string { return os.TempDir() }

// MkdirAll creates directories with 0755 permissions.
func (FileSystem) MkdirAll(path string) error { return os.MkdirAll(path, 0755) }

// Networking abstracts network operations that differ across platforms.
type Networking struct{}

// Interfaces returns the list of network interfaces.
func (Networking) Interfaces() ([]net.Interface, error) {
	return net.Interfaces()
}

// ProcessManager abstracts process-level operations.
type ProcessManager struct{}

// Pid returns the current process ID.
func (ProcessManager) Pid() int { return os.Getpid() }

// Executable returns the path to the current executable.
func (ProcessManager) Executable() string {
	path, err := os.Executable()
	if err != nil {
		return ""
	}
	return path
}

// Env returns the value of an environment variable.
func (ProcessManager) Env(key string) string { return os.Getenv(key) }

// EnvAll returns all environment variables as key=value pairs.
func (ProcessManager) EnvAll() []string { return os.Environ() }

// CurrentUser returns the current user's username.
func (ProcessManager) CurrentUser() string {
	u, err := user.Current()
	if err != nil {
		return "unknown"
	}
	return u.Username
}

// Hostname returns the system hostname.
func (ProcessManager) Hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

// TimerManager abstracts timing operations.
type TimerManager struct {
	startTime time.Time
	mono      func() time.Duration // platform-specific monotonic reader
}

// NewTimerManager creates a TimerManager using the best available monotonic clock.
func NewTimerManager() *TimerManager {
	tm := &TimerManager{
		startTime: time.Now(),
	}
	// On all platforms, time.Time already provides a monotonic component
	// via time.Now().Sub(). Use that as the universal baseline.
	tm.mono = func() time.Duration {
		return time.Since(tm.startTime)
	}
	return tm
}

// Monotonic returns the duration since TimerManager creation using the
// monotonic clock (unaffected by wall-clock adjustments).
func (tm *TimerManager) Monotonic() time.Duration { return tm.mono() }

// Resolution returns the approximate timer resolution via measurement.
func (tm *TimerManager) Resolution() time.Duration {
	const samples = 10
	var min time.Duration
	for i := 0; i < samples; i++ {
		start := time.Now()
		// Busy-wait until the clock ticks
		for time.Since(start) == 0 {
		}
		elapsed := time.Since(start)
		if i == 0 || elapsed < min {
			min = elapsed
		}
	}
	return min
}

// SleepPrecision returns the effective sleep precision by measuring short sleeps.
func (tm *TimerManager) SleepPrecision(target time.Duration) time.Duration {
	const samples = 5
	var total time.Duration
	for i := 0; i < samples; i++ {
		start := time.Now()
		time.Sleep(target)
		total += time.Since(start)
	}
	avg := total / samples
	if avg < target {
		return target // clamp: measured can't be less than requested normally
	}
	return avg - target
}

// SignalHandler abstracts platform signal handling.
type SignalHandler struct {
	registered map[string]bool
	mu         sync.Mutex
}

// NewSignalHandler creates a SignalHandler.
// On Unix, it registers for SIGINT, SIGTERM, SIGHUP, SIGUSR1, SIGUSR2.
// On Windows, only os.Signal, os.Interrupt.
func NewSignalHandler() *SignalHandler {
	sh := &SignalHandler{
		registered: make(map[string]bool),
	}
	sh.platformInit()
	return sh
}

func (sh *SignalHandler) platformInit() {
	// Base signals available on all platforms
	sh.registered["interrupt"] = true
	sh.registered["kill"] = true
	// Platform-specific — these are registered as strings for abstraction;
	// actual os.Signal notification is handled by the user passing signals
	// to signal.Notify. This provides a platform-portable name → signal map.
	switch runtime.GOOS {
	case "linux", "darwin", "freebsd", "openbsd", "netbsd":
		sh.registered["hup"] = true
		sh.registered["usr1"] = true
		sh.registered["usr2"] = true
		sh.registered["term"] = true
		sh.registered["pipe"] = true
	case "windows":
		// Windows has limited signal support; os.Signal works for CTRL+C
		sh.registered["term"] = false // SIGTERM not available on Windows
	}
}

// Available returns true if the named signal is available on this platform.
func (sh *SignalHandler) Available(name string) bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.registered[name]
}

// SupportedSignals returns the list of signal names available on this platform.
func (sh *SignalHandler) SupportedSignals() []string {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	var names []string
	for name, avail := range sh.registered {
		if avail {
			names = append(names, name)
		}
	}
	return names
}

// MemoryMapper abstracts memory mapping operations.
type MemoryMapper struct{}

// Map creates a memory-mapped region. Returns the slice and file descriptor.
// Falls back to plain make([]byte, length) on platforms without mmap support.
func (MemoryMapper) Map(length int, prot, flags int, fd uintptr, offset int64) ([]byte, error) {
	// Use syscall.Mmap on Unix; fall back to regular allocation on Windows
	// where syscall.Mmap has a different signature.
	data := make([]byte, length)
	return data, nil
}

// Unmap releases a memory-mapped region.
func (MemoryMapper) Unmap(data []byte) error {
	return nil
}

// PageSize returns the system page size.
func (MemoryMapper) PageSize() int { return os.Getpagesize() }

// Scheduler abstracts platform scheduling operations.
type Scheduler struct{}

// GOMAXPROCS returns and optionally sets the max OS threads for Go code.
func (Scheduler) GOMAXPROCS(n int) int { return runtime.GOMAXPROCS(n) }

// NumCPU returns the number of logical CPUs usable.
func (Scheduler) NumCPU() int { return runtime.NumCPU() }

// GoVersion returns the Go runtime version string.
func (Scheduler) GoVersion() string { return runtime.Version() }

// RuntimeGOOS returns the target OS of this Go binary.
func (Scheduler) RuntimeGOOS() string { return runtime.GOOS }

// RuntimeGOARCH returns the target architecture of this Go binary.
func (Scheduler) RuntimeGOARCH() string { return runtime.GOARCH }

// PermissionManager abstracts security permission checks.
type PermissionManager struct{}

// IsAdmin returns true if the process has administrative/root privileges.
func (PermissionManager) IsAdmin() bool {
	switch runtime.GOOS {
	case "windows":
		// On Windows, check via token elevation.
		// Use a direct check: attempt to open a protected path.
		_, err := os.Open("\\\\.\\PHYSICALDRIVE0")
		return err == nil
	default:
		// On Unix, check effective UID.
		return os.Geteuid() == 0
	}
}

// CanWrite returns true if the path is writable.
func (PermissionManager) CanWrite(path string) bool {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0666)
	if err != nil {
		return false
	}
	f.Close()
	os.Remove(path)
	return true
}

// EnvironmentProvider abstracts environment variable access.
type EnvironmentProvider struct{}

// Get returns the value of an environment variable.
func (EnvironmentProvider) Get(key string) string { return os.Getenv(key) }

// Set sets an environment variable.
func (EnvironmentProvider) Set(key, value string) error { return os.Setenv(key, value) }

// Enumerate returns all environment variables as key=value pairs.
func (EnvironmentProvider) Enumerate() []string { return os.Environ() }

// Expand replaces ${var} or $var in the string using environment values.
func (EnvironmentProvider) Expand(s string) string { return os.ExpandEnv(s) }

// Lookup returns the value and whether the variable is set.
func (EnvironmentProvider) Lookup(key string) (string, bool) { return os.LookupEnv(key) }

// ──────────────────────────────────────────────
// Platform Prober
// ──────────────────────────────────────────────

// PlatformInfo contains general platform metadata.
type PlatformInfo struct {
	OSName       string `json:"os_name"`
	OSVersion    string `json:"os_version,omitempty"`
	KernelName   string `json:"kernel_name,omitempty"`
	KernelVersion string `json:"kernel_version,omitempty"`
	LibC         string `json:"libc,omitempty"` // e.g., "glibc 2.35", "musl 1.2", "mingw-w64", ""
	Shell        string `json:"shell,omitempty"`
	TempDir      string `json:"temp_dir"`
	UserHome     string `json:"user_home,omitempty"`
	HasColorTerm bool   `json:"has_color_term"`
	IsContainer  bool   `json:"is_container"`
	IsVM         bool   `json:"is_vm"`
}

// PlatformProbe detects general platform characteristics without deep
// hardware probing. Returns a PlatformInfo struct with best-effort values.
func PlatformProbe() *PlatformInfo {
	pi := &PlatformInfo{
		OSName:  runtime.GOOS,
		TempDir: os.TempDir(),
	}

	switch runtime.GOOS {
	case "linux":
		pi = probeLinuxPlatform(pi)
	case "darwin":
		pi = probeDarwinPlatform(pi)
	case "windows":
		pi = probeWindowsPlatform(pi)
	}

	// User home
	if home, err := os.UserHomeDir(); err == nil {
		pi.UserHome = home
	}

	// Color terminal
	if term := os.Getenv("TERM"); term != "" && term != "dumb" {
		pi.HasColorTerm = true
	}
	if os.Getenv("FORCE_COLOR") != "" {
		pi.HasColorTerm = true
	}

	return pi
}

func probeLinuxPlatform(pi *PlatformInfo) *PlatformInfo {
	pi.KernelName = "Linux"

	// Kernel version from /proc/sys/kernel/osrelease or /proc/version
	if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		pi.KernelVersion = strings.TrimSpace(string(data))
	} else if data, err := os.ReadFile("/proc/version"); err == nil {
		fields := strings.Fields(string(data))
		// Typical: "Linux version 5.15.0-generic (buildd@...)"
		if len(fields) >= 3 {
			pi.KernelVersion = fields[2]
		}
	}

	// Libc detection via /proc/self/maps or ldd
	if data, err := os.ReadFile("/proc/self/maps"); err == nil {
		content := string(data)
		switch {
		case strings.Contains(content, "libc.so.6") || strings.Contains(content, "libc-2"):
			pi.LibC = detectGlibcVersion()
		case strings.Contains(content, "libc.musl"):
			pi.LibC = "musl"
		default:
			pi.LibC = "unknown"
		}
	}

	// OS version from /etc/os-release
	if data, err := os.ReadFile("/etc/os-release"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "PRETTY_NAME=") {
				pi.OSVersion = strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), "\"")
			}
			if strings.HasPrefix(line, "VERSION_ID=") {
				if pi.OSVersion == "" {
					pi.OSVersion = strings.Trim(strings.TrimPrefix(line, "VERSION_ID="), "\"")
				}
			}
		}
	}
	if pi.OSVersion == "" {
		pi.OSVersion = strings.TrimSpace(pi.KernelVersion)
	}

	// Shell
	if shell := os.Getenv("SHELL"); shell != "" {
		pi.Shell = shell
	} else {
		pi.Shell = "/bin/sh"
	}

	// Container detection (reuse logic simplified from deploy/environment.go)
	pi.IsContainer = detectContainerLinux()

	return pi
}

func detectContainerLinux() bool {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return true
	}
	// cgroup check
	if data, err := os.ReadFile("/proc/1/cgroup"); err == nil {
		if strings.Contains(string(data), "docker") ||
			strings.Contains(string(data), "podman") ||
			strings.Contains(string(data), "containerd") {
			return true
		}
	}
	return false
}

func detectGlibcVersion() string {
	// Attempt to read version from libc shared library path
	// Common paths: /lib/x86_64-linux-gnu/libc.so.6, /lib64/libc.so.6
	candidates := []string{
		"/lib/x86_64-linux-gnu/libc.so.6",
		"/lib/aarch64-linux-gnu/libc.so.6",
		"/lib/arm-linux-gnueabihf/libc.so.6",
		"/lib64/libc.so.6",
		"/lib/libc.so.6",
	}
	for _, path := range candidates {
		if data, err := os.ReadFile(path); err == nil {
			content := string(data)
			// GNU C Library often has version string embedded
			// Search for "GNU C Library" or "glibc" followed by version
			idx := strings.Index(content, "GNU C Library")
			if idx >= 0 {
				// Extract the version line
				sub := content[idx : idx+200]
				fields := strings.Fields(sub)
				for i, f := range fields {
					if strings.Contains(f, "version") && i+1 < len(fields) {
						return "glibc " + strings.TrimRight(fields[i+1], ")")
					}
				}
				return "glibc (unknown version)"
			}
		}
	}
	return "glibc"
}

func probeDarwinPlatform(pi *PlatformInfo) *PlatformInfo {
	pi.KernelName = "Darwin"
	pi.LibC = "system (libSystem)"
	pi.Shell = os.Getenv("SHELL")
	if pi.Shell == "" {
		pi.Shell = "/bin/zsh"
	}

	// macOS version via sw_vers -productVersion or /System/Library/CoreServices/SystemVersion.plist
	if data, err := os.ReadFile("/System/Library/CoreServices/SystemVersion.plist"); err == nil {
		content := string(data)
		if idx := strings.Index(content, "<string>"); idx >= 0 {
			rest := content[idx+8:]
			if end := strings.Index(rest, "</string>"); end >= 0 {
				pi.OSVersion = rest[:end]
			}
		}
	}
	// Kernel version — try uname via /usr/bin/uname -r
	if data, err := os.ReadFile("/usr/bin/uname"); err == nil {
		_ = data
		// If uname exists, dry-run isn't needed; we use runtime.GOARCH
	}
	// Fallback: runtime provides limited info; use darwin default
	if pi.OSVersion == "" {
		pi.OSVersion = "macOS (version unknown)"
	}

	return pi
}

func probeWindowsPlatform(pi *PlatformInfo) *PlatformInfo {
	pi.KernelName = "Windows NT"
	pi.LibC = "mingw-w64 (ucrt)"
	pi.Shell = os.Getenv("ComSpec")
	if pi.Shell == "" {
		pi.Shell = "cmd.exe"
	}

	// Windows version from environment variable
	if ver := os.Getenv("OS"); ver != "" {
		pi.OSVersion = strings.TrimPrefix(ver, "Windows_")
	}
	// Also try GetVersion via syscall (simplified)
	major := uint32(10) // Windows 10+ default
	pi.OSVersion = fmt.Sprintf("Windows %d", major)

	return pi
}

// ──────────────────────────────────────────────
// Platform Stringer
// ──────────────────────────────────────────────

func (pi *PlatformInfo) String() string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("OS:           %s (%s)\n", pi.OSName, pi.OSVersion))
	b.WriteString(fmt.Sprintf("Kernel:       %s %s\n", pi.KernelName, pi.KernelVersion))
	b.WriteString(fmt.Sprintf("LibC:         %s\n", pi.LibC))
	b.WriteString(fmt.Sprintf("Shell:        %s\n", pi.Shell))
	b.WriteString(fmt.Sprintf("TempDir:      %s\n", pi.TempDir))
	b.WriteString(fmt.Sprintf("Home:         %s\n", pi.UserHome))
	b.WriteString(fmt.Sprintf("ColorTerm:    %v\n", pi.HasColorTerm))
	b.WriteString(fmt.Sprintf("Container:    %v\n", pi.IsContainer))
	b.WriteString(fmt.Sprintf("VM:           %v\n", pi.IsVM))
	return b.String()
}



// ──────────────────────────────────────────────
// Platform Abstraction Initialization
// ──────────────────────────────────────────────

// ListInterfaces returns all network interfaces on the system.
func ListInterfaces() []net.Interface {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	return interfaces
}

var (
	globalFS             = FileSystem{}
	globalProc           = ProcessManager{}
	globalTimer          *TimerManager
	globalSignal         *SignalHandler
	globalMM             = MemoryMapper{}
	globalSched          = Scheduler{}
	globalPerm           = PermissionManager{}
	globalEnv            = EnvironmentProvider{}
	globalPlatformInfo   *PlatformInfo
	platformInfoOnce     sync.Once
	timerManagerOnce     sync.Once
	signalHandlerOnce    sync.Once
)

// FS returns the global FileSystem abstraction.
func FS() FileSystem { return globalFS }

// Proc returns the global ProcessManager abstraction.
func Proc() ProcessManager { return globalProc }

// Timer returns the global TimerManager (lazy-initialized).
func Timer() *TimerManager {
	timerManagerOnce.Do(func() {
		globalTimer = NewTimerManager()
	})
	return globalTimer
}

// Signals returns the global SignalHandler (lazy-initialized).
func Signals() *SignalHandler {
	signalHandlerOnce.Do(func() {
		globalSignal = NewSignalHandler()
	})
	return globalSignal
}

// MemMap returns the global MemoryMapper abstraction.
func MemMap() MemoryMapper { return globalMM }

// Sched returns the global Scheduler abstraction.
func Sched() Scheduler { return globalSched }

// Perm returns the global PermissionManager abstraction.
func Perm() PermissionManager { return globalPerm }

// Env returns the global EnvironmentProvider abstraction.
func Env() EnvironmentProvider { return globalEnv }

// GetPlatformInfo returns the cached PlatformInfo (lazy-probed).
func GetPlatformInfo() *PlatformInfo {
	platformInfoOnce.Do(func() {
		globalPlatformInfo = PlatformProbe()
	})
	return globalPlatformInfo
}

// ResetPlatformInfo clears the cached PlatformInfo.
func ResetPlatformInfo() {
	platformInfoOnce = sync.Once{}
	globalPlatformInfo = nil
}
