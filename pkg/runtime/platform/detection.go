// Package platform implements the CPHAPF Platform Detection Engine.
//
// It extends deploy/environment.go's EnvironmentDetector with deep platform
// introspection: kernel version, libc detection, security features (seccomp,
// AppArmor, SELinux), container cgroup version, and comprehensive CPU feature
// enumeration. Also provides the Portability Validation Engine.
package platform

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

// ──────────────────────────────────────────────
// Deep Platform Detection
// ──────────────────────────────────────────────

// KernelInfo holds parsed kernel version information.
type KernelInfo struct {
	Name    string `json:"name"`    // e.g., "Linux", "Darwin", "Windows NT"
	Release string `json:"release"` // e.g., "5.15.0-generic"
	Major   int    `json:"major"`   // 5
	Minor   int    `json:"minor"`   // 15
	Patch   int    `json:"patch"`   // 0
}

// SecurityFeatures describes available kernel security mechanisms.
type SecurityFeatures struct {
	Seccomp  SecurityState `json:"seccomp"`
	AppArmor SecurityState `json:"apparmor"`
	SELinux  SecurityState `json:"selinux"`
}

// SecurityState indicates the availability and mode of a security feature.
type SecurityState int8

const (
	SecurityUnknown SecurityState = iota
	SecurityNotPresent
	SecurityDisabled
	SecurityEnabled
	SecurityEnforcing
)

func (s SecurityState) String() string {
	switch s {
	case SecurityNotPresent:
		return "not_present"
	case SecurityDisabled:
		return "disabled"
	case SecurityEnabled:
		return "enabled"
	case SecurityEnforcing:
		return "enforcing"
	default:
		return "unknown"
	}
}

// CgroupInfo describes the detected cgroup configuration.
type CgroupInfo struct {
	Version   int    `json:"version"`    // 1 or 2
	Unified   bool   `json:"unified"`    // true if cgroup v2 unified hierarchy
	Namespace string `json:"namespace"`  // cgroup namespace identifier (if available)
}

// DeepPlatformInfo extends PlatformInfo with deep detection results.
type DeepPlatformInfo struct {
	Platform   *PlatformInfo    `json:"platform"`
	Kernel     *KernelInfo      `json:"kernel"`
	Security   *SecurityFeatures `json:"security"`
	Cgroup     *CgroupInfo      `json:"cgroup,omitempty"`
	CPUDetails *CPUDetails      `json:"cpu_details,omitempty"`
}

// CPUDetails provides comprehensive CPU feature enumeration.
type CPUDetails struct {
	VendorID  string   `json:"vendor_id,omitempty"`  // "GenuineIntel", "AuthenticAMD", etc.
	ModelName string   `json:"model_name,omitempty"`  // "Intel(R) Core(TM) i7-10750H"
	Flags     []string `json:"flags,omitempty"`       // All detected CPU flags
	CacheSize int      `json:"cache_size_kb,omitempty"`
	CPUs      int      `json:"cpus"`                  // Number of logical cores
	Sockets   int      `json:"sockets,omitempty"`     // Physical sockets (Linux only)
}

// ProbeDeep performs deep platform detection on the current system.
// Returns a DeepPlatformInfo with best-effort values for all fields.
func ProbeDeep() *DeepPlatformInfo {
	dpi := &DeepPlatformInfo{
		Platform: GetPlatformInfo(),
		Kernel:   probeKernel(),
		Security: probeSecurity(),
		Cgroup:   probeCgroup(),
		CPUDetails: probeCPUDetails(),
	}
	return dpi
}

func probeKernel() *KernelInfo {
	ki := &KernelInfo{Name: runtime.GOOS}
	switch runtime.GOOS {
	case "linux":
		ki.Name = "Linux"
		if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
			ki.Release = strings.TrimSpace(string(data))
			ki.Major, ki.Minor, ki.Patch = parseKernelVersion(ki.Release)
		}
	case "darwin":
		ki.Name = "Darwin"
		// Try to get version from system
		if data, err := os.ReadFile("/System/Library/CoreServices/SystemVersion.plist"); err == nil {
			content := string(data)
			if idx := strings.Index(content, "<string>"); idx >= 0 {
				rest := content[idx+8:]
				if end := strings.Index(rest, "</string>"); end >= 0 {
					ki.Release = rest[:end]
					ki.Major, ki.Minor, ki.Patch = parseKernelVersion(ki.Release)
				}
			}
		}
		if ki.Release == "" {
			ki.Release = "macOS"
		}
	case "windows":
		ki.Name = "Windows NT"
		// Best-effort from environment
		if ver := os.Getenv("OS"); ver != "" {
			ki.Release = ver
		} else {
			ki.Release = "10.0"
		}
		ki.Major = 10
	}
	return ki
}

func parseKernelVersion(version string) (int, int, int) {
	// Strip non-numeric prefixes like "5.15.0-generic" or "5.4.0-100-generic"
	// Also handles macOS versions like "14.3.2"
	parts := strings.FieldsFunc(version, func(r rune) bool {
		return r == '.' || r == '-' || r == '_' || r == '+'
	})
	if len(parts) >= 1 {
		major, _ := strconv.Atoi(parts[0])
		minor := 0
		patch := 0
		if len(parts) >= 2 {
			minor, _ = strconv.Atoi(parts[1])
		}
		if len(parts) >= 3 {
			patch, _ = strconv.Atoi(parts[2])
		}
		return major, minor, patch
	}
	return 0, 0, 0
}

func probeSecurity() *SecurityFeatures {
	sf := &SecurityFeatures{
		Seccomp:  SecurityUnknown,
		AppArmor: SecurityUnknown,
		SELinux:  SecurityUnknown,
	}

	if runtime.GOOS != "linux" {
		sf.Seccomp = SecurityNotPresent
		sf.AppArmor = SecurityNotPresent
		sf.SELinux = SecurityNotPresent
		return sf
	}

	// Seccomp: check /proc/sys/kernel/seccomp/available
	if data, err := os.ReadFile("/proc/sys/kernel/seccomp/available"); err == nil {
		if strings.TrimSpace(string(data)) == "1" {
			// Check mode: 0=disabled, 1=strict, 2=filter
			if modeData, err := os.ReadFile("/proc/sys/kernel/seccomp/actions_avail"); err == nil {
				_ = modeData
				sf.Seccomp = SecurityEnabled
			}
		} else {
			sf.Seccomp = SecurityDisabled
		}
	} else {
		// On older kernels or non-seccomp platforms, file doesn't exist
		sf.Seccomp = SecurityNotPresent
	}

	// AppArmor: check /sys/kernel/security/apparmor/
	if fi, err := os.Stat("/sys/kernel/security/apparmor"); err == nil && fi.IsDir() {
		if data, err := os.ReadFile("/sys/kernel/security/apparmor/profiles"); err == nil && len(data) > 0 {
			sf.AppArmor = SecurityEnabled
		} else {
			sf.AppArmor = SecurityDisabled
		}
		// Check if enforcing
		if data, err := os.ReadFile("/sys/kernel/security/apparmor/enabled"); err == nil {
			if strings.TrimSpace(string(data)) == "1" {
				sf.AppArmor = SecurityEnforcing
			}
		}
	} else {
		sf.AppArmor = SecurityNotPresent
	}

	// SELinux: check /sys/fs/selinux
	if fi, err := os.Stat("/sys/fs/selinux"); err == nil && fi.IsDir() {
		if data, err := os.ReadFile("/sys/fs/selinux/enforce"); err == nil {
			if strings.TrimSpace(string(data)) == "1" {
				sf.SELinux = SecurityEnforcing
			} else {
				sf.SELinux = SecurityEnabled
			}
		}
	} else {
		sf.SELinux = SecurityNotPresent
	}

	return sf
}

func probeCgroup() *CgroupInfo {
	ci := &CgroupInfo{Version: 1}

	if runtime.GOOS != "linux" {
		ci.Version = 0
		return ci
	}

	// Check for cgroup v2 unified hierarchy
	if data, err := os.ReadFile("/proc/self/mountinfo"); err == nil {
		if strings.Contains(string(data), "cgroup2") {
			ci.Version = 2
			ci.Unified = true
		}
	}

	// Check /sys/fs/cgroup/cgroup.controllers (v2 indicator)
	if data, err := os.ReadFile("/sys/fs/cgroup/cgroup.controllers"); err == nil {
		if len(data) > 0 {
			ci.Version = 2
			ci.Unified = true
		}
	}

	// Get cgroup namespace (process's own)
	if data, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		// Example: "0::/system.slice/docker-abc123.scope"
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		for _, line := range lines {
			parts := strings.SplitN(line, ":", 3)
			if len(parts) == 3 && parts[2] != "/" {
				ci.Namespace = parts[2]
				break
			}
		}
	}

	return ci
}

func probeCPUDetails() *CPUDetails {
	cd := &CPUDetails{
		CPUs: runtime.NumCPU(),
	}

	if runtime.GOOS != "linux" {
		return cd
	}

	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return cd
	}

	content := string(data)
	firstProc := strings.SplitN(content, "\n\n", 2)[0]

	for _, line := range strings.Split(firstProc, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])

		switch key {
		case "vendor_id":
			cd.VendorID = value
		case "model name":
			cd.ModelName = value
		case "flags":
			cd.Flags = strings.Fields(value)
		case "cpu cores":
			if cores, err := strconv.Atoi(value); err == nil {
				cd.Sockets = cd.CPUs / cores
				if cd.Sockets < 1 {
					cd.Sockets = 1
				}
			}
		case "cache size":
			// e.g. "16384 KB"
			sizeParts := strings.Fields(value)
			if len(sizeParts) >= 1 {
				if kb, err := strconv.Atoi(sizeParts[0]); err == nil {
					cd.CacheSize = kb
				}
			}
		}
	}

	return cd
}

// ──────────────────────────────────────────────
// Portability Validation Engine
// ──────────────────────────────────────────────

// PortabilityWarning describes a compatibility concern.
type PortabilityWarning struct {
	Subsystem string `json:"subsystem"`
	Feature   string `json:"feature"`
	Severity  string `json:"severity"` // "error", "warning", "info"
	Message   string `json:"message"`
}

// PortabilityReport aggregates compatibility validation results.
type PortabilityReport struct {
	TargetOS       string              `json:"target_os"`
	TargetArch     string              `json:"target_arch"`
	Score          int                 `json:"score"`           // 0-10
	Warnings       []PortabilityWarning `json:"warnings"`
	Unsupported    []string            `json:"unsupported"`     // Feature names not supported
	Supported      []string            `json:"supported"`       // Feature names supported
}

// ValidatePlatform checks the compatibility of the current runtime build
// against the specified target OS and architecture. Returns a portability
// report with a score (0-10) and detailed warnings.
func ValidatePlatform(targetOS, targetArch string) *PortabilityReport {
	report := &PortabilityReport{
		TargetOS:   targetOS,
		TargetArch: targetArch,
		Score:      10,
		Warnings:   make([]PortabilityWarning, 0),
		Unsupported: make([]string, 0),
		Supported:   make([]string, 0),
	}

	// Build-time compatibility: runtime.GOOS/GOARCH must match the target
	// for native compilation. Cross-compilation is validated by feature set.
	if targetOS != runtime.GOOS {
		report.Score -= 2
		report.Warnings = append(report.Warnings, PortabilityWarning{
			Subsystem: "platform",
			Feature:   "os_compat",
			Severity:  "warning",
			Message:   fmt.Sprintf("target OS %q differs from build OS %q — cross-compilation features may be limited", targetOS, runtime.GOOS),
		})
		report.Unsupported = append(report.Unsupported, "native_os_syscalls")
	}

	if targetArch != runtime.GOARCH {
		report.Score -= 1
		report.Warnings = append(report.Warnings, PortabilityWarning{
			Subsystem: "platform",
			Feature:   "arch_compat",
			Severity:  "info",
			Message:   fmt.Sprintf("target architecture %q differs from build architecture %q", targetArch, runtime.GOARCH),
		})
	}

	// Check subsystem compatibility
	report.checkSubsystemCompat(targetOS)

	// Clamp score
	if report.Score < 0 {
		report.Score = 0
	}

	return report
}

// compatEntry defines the compatibility of a subsystem/feature with a target OS.
type compatEntry struct {
	subsystem string
	feature   string
	linux     bool
	darwin    bool
	windows   bool
	severity  string // "error" if unsupported breaks the feature
	message   string
}

var compatMatrix = []compatEntry{
	// Core event loop drivers
	{"eventloop", "epoll", true, false, false, "error", "epoll is Linux-specific; falls back to kqueue/noop on other platforms"},
	{"eventloop", "kqueue", false, true, false, "error", "kqueue is macOS/BSD-specific; falls back to IOCP/noop on other platforms"},
	{"eventloop", "iocp", false, false, true, "error", "IOCP is Windows-specific; falls back to epoll/kqueue/noop on other platforms"},

	// Transport
	{"transport", "unix_domain_sockets", true, true, false, "warning", "Unix domain sockets not available on Windows"},
	{"transport", "fd_passing", true, true, false, "warning", "File descriptor passing not available on Windows"},

	// Security
	{"security", "seccomp", true, false, false, "info", "Seccomp is Linux-specific"},
	{"security", "apparmor", true, false, false, "info", "AppArmor is Linux-specific"},
	{"security", "selinux", true, false, false, "info", "SELinux is Linux-specific"},

	// Networking
	{"networking", "so_reuseport", true, true, false, "warning", "SO_REUSEPORT not available on Windows"},
	{"networking", "mptcp", true, false, false, "info", "MPTCP is Linux-specific (kernel 5.6+)"},
	{"networking", "tcp_fast_open", true, true, true, "info", "TCP Fast Open available on most platforms"},

	// Filesystem
	{"filesystem", "ephemeral_ports", true, true, true, "info", "ephemeral port range detection varies by platform"},
	{"filesystem", "sendfile", true, true, false, "warning", "sendfile zero-copy not available on Windows"},

	// Hardware
	{"hardware", "numa", true, false, false, "info", "NUMA topology detection is Linux-specific"},
	{"hardware", "cpu_freq_scaling", true, false, false, "info", "CPU frequency scaling detection is Linux-specific"},
	{"hardware", "io_uring", true, false, false, "info", "io_uring is Linux-specific (kernel 5.1+)"},
}

func (r *PortabilityReport) checkSubsystemCompat(targetOS string) {
	for _, entry := range compatMatrix {
		var supported bool
		switch targetOS {
		case "linux":
			supported = entry.linux
		case "darwin":
			supported = entry.darwin
		case "windows":
			supported = entry.windows
		default:
			supported = entry.linux || entry.darwin || entry.windows
		}

		if supported {
			r.Supported = append(r.Supported, entry.subsystem+"/"+entry.feature)
		} else {
			r.Unsupported = append(r.Unsupported, entry.subsystem+"/"+entry.feature)
			scorePenalty := 1
			if entry.severity == "error" {
				scorePenalty = 3
			} else if entry.severity == "warning" {
				scorePenalty = 2
			}
			r.Score -= scorePenalty

			r.Warnings = append(r.Warnings, PortabilityWarning{
				Subsystem: entry.subsystem,
				Feature:   entry.feature,
				Severity:  entry.severity,
				Message:   entry.message,
			})
		}
	}
}

// ──────────────────────────────────────────────
// Global detection helpers
// ──────────────────────────────────────────────

var (
	deepPlatformInfo      *DeepPlatformInfo
	deepPlatformInfoOnce  sync.Once
)

// GetDeepPlatformInfo returns the cached deep platform profile.
func GetDeepPlatformInfo() *DeepPlatformInfo {
	deepPlatformInfoOnce.Do(func() {
		deepPlatformInfo = ProbeDeep()
	})
	return deepPlatformInfo
}

// ResetDeepPlatformInfo clears the cached deep platform profile.
func ResetDeepPlatformInfo() {
	deepPlatformInfoOnce = sync.Once{}
	deepPlatformInfo = nil
}
