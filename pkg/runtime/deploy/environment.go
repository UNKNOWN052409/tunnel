// Package deploy implements the FCTR Deployment, Packaging, Configuration &
// Lifecycle Management Platform (DPCLM).
//
// It provides environment detection, bootstrap, configuration profiles,
// packaging/release channels, upgrade management, backup/restore,
// migration, and lifecycle orchestration — all additive to existing
// subsystems, with Go stdlib only.
package deploy

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Environment Profile
// ──────────────────────────────────────────────

// OSFamily classifies the detected operating system.
type OSFamily int8

const (
	OSUnknown  OSFamily = iota
	OSLinux
	OSWindows
	OSDarwin
	OSFreeBSD
	OSNetBSD
	OSOpenBSD
)

func (o OSFamily) String() string {
	switch o {
	case OSLinux:
		return "linux"
	case OSWindows:
		return "windows"
	case OSDarwin:
		return "darwin"
	case OSFreeBSD:
		return "freebsd"
	case OSNetBSD:
		return "netbsd"
	case OSOpenBSD:
		return "openbsd"
	default:
		return "unknown"
	}
}

// ArchFamily classifies CPU architecture.
type ArchFamily int8

const (
	ArchUnknown ArchFamily = iota
	ArchAMD64
	ArchARM64
	ArchARM
	ArchI386
	ArchRISCV64
	ArchS390X
	ArchPPC64
)

func (a ArchFamily) String() string {
	switch a {
	case ArchAMD64:
		return "amd64"
	case ArchARM64:
		return "arm64"
	case ArchARM:
		return "arm"
	case ArchI386:
		return "386"
	case ArchRISCV64:
		return "riscv64"
	case ArchS390X:
		return "s390x"
	case ArchPPC64:
		return "ppc64"
	default:
		return "unknown"
	}
}

// ContainerRuntime identifies the container environment.
type ContainerRuntime int8

const (
	ContainerNone          ContainerRuntime = iota
	ContainerDocker
	ContainerPodman
	ContainerContainerd
	ContainerKubernetes
	ContainerDockerCompose
)

func (c ContainerRuntime) String() string {
	switch c {
	case ContainerDocker:
		return "docker"
	case ContainerPodman:
		return "podman"
	case ContainerContainerd:
		return "containerd"
	case ContainerKubernetes:
		return "kubernetes"
	case ContainerDockerCompose:
		return "docker-compose"
	default:
		return "none"
	}
}

// VirtualizationType identifies the virtualization platform.
type VirtualizationType int8

const (
	VirtNone     VirtualizationType = iota
	VirtKVM
	VirtXen
	VirtVMware
	VirtHyperV
	VirtVirtualBox
	VirtWSL2
	VirtParter
)

func (v VirtualizationType) String() string {
	switch v {
	case VirtKVM:
		return "kvm"
	case VirtXen:
		return "xen"
	case VirtVMware:
		return "vmware"
	case VirtHyperV:
		return "hyperv"
	case VirtVirtualBox:
		return "virtualbox"
	case VirtWSL2:
		return "wsl2"
	default:
		return "none"
	}
}

// CPUFeature represents a detected CPU capability.
type CPUFeature int8

const (
	CPUFeatureNone      CPUFeature = iota
	CPUFeatureAES
	CPUFeatureAVX
	CPUFeatureAVX2
	CPUFeatureAVX512
	CPUFeatureSSE
	CPUFeatureSSE2
	CPUFeatureSSE4
	CPUFeatureARMNeon
	CPUFeatureSVE
)

func (f CPUFeature) String() string {
	switch f {
	case CPUFeatureAES:
		return "aes"
	case CPUFeatureAVX:
		return "avx"
	case CPUFeatureAVX2:
		return "avx2"
	case CPUFeatureAVX512:
		return "avx512"
	case CPUFeatureSSE:
		return "sse"
	case CPUFeatureSSE2:
		return "sse2"
	case CPUFeatureSSE4:
		return "sse4"
	case CPUFeatureARMNeon:
		return "neon"
	case CPUFeatureSVE:
		return "sve"
	default:
		return "none"
	}
}

// EnvironmentProfile contains all detected platform attributes.
type EnvironmentProfile struct {
	// Core identity
	OS             OSFamily     `json:"os"`
	OSName         string       `json:"os_name,omitempty"`
	Arch           ArchFamily   `json:"arch"`
	ArchName       string       `json:"arch_name,omitempty"`
	NumCPU         int          `json:"num_cpu"`
	GoVersion      string       `json:"go_version"`
	Hostname       string       `json:"hostname,omitempty"`

	// Memory
	TotalMemoryMB  int64        `json:"total_memory_mb"`
	AvailableMemMB int64        `json:"available_memory_mb"`

	// CPU features
	CPUFeatures    []CPUFeature `json:"cpu_features,omitempty"`

	// Container & virtualization
	Container      ContainerRuntime   `json:"container_runtime"`
	Virtualization VirtualizationType `json:"virtualization"`

	// Runtime info
	BuildInfo      *debug.BuildInfo   `json:"build_info,omitempty"`
	StartTime      time.Time          `json:"start_time"`

	// Platform constraints
	IsContainer    bool               `json:"is_container"`
	IsVM           bool               `json:"is_vm"`
	IsWSL          bool               `json:"is_wsl"`
	IsCI           bool               `json:"is_ci"`
	IsLimited      bool               `json:"is_limited_environment"`
}

// DetectEnvironment probes the current platform and returns a profile.
// This is the primary entry point for environment detection.
func DetectEnvironment() *EnvironmentProfile {
	ep := &EnvironmentProfile{
		StartTime: time.Now(),
	}

	detectOS(ep)
	detectArch(ep)
	detectCPUCount(ep)
	detectMemory(ep)
	detectCPUFeatures(ep)
	detectContainer(ep)
	detectVirtualization(ep)
	detectHostname(ep)
	detectGoVersion(ep)
	detectBuildInfo(ep)
	detectConstraints(ep)

	return ep
}

func detectOS(ep *EnvironmentProfile) {
	switch runtime.GOOS {
	case "linux":
		ep.OS = OSLinux
	case "windows":
		ep.OS = OSWindows
	case "darwin":
		ep.OS = OSDarwin
	case "freebsd":
		ep.OS = OSFreeBSD
	case "netbsd":
		ep.OS = OSNetBSD
	case "openbsd":
		ep.OS = OSOpenBSD
	default:
		ep.OS = OSUnknown
	}

	// Read /etc/os-release on Linux for distribution name
	if ep.OS == OSLinux {
		if data, err := os.ReadFile("/etc/os-release"); err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "PRETTY_NAME=") {
					ep.OSName = strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), "\"")
				}
				if ep.OSName != "" {
					break
				}
			}
		}
	}
}

func detectArch(ep *EnvironmentProfile) {
	switch runtime.GOARCH {
	case "amd64":
		ep.Arch = ArchAMD64
	case "arm64":
		ep.Arch = ArchARM64
	case "arm":
		ep.Arch = ArchARM
	case "386":
		ep.Arch = ArchI386
	case "riscv64":
		ep.Arch = ArchRISCV64
	case "s390x":
		ep.Arch = ArchS390X
	case "ppc64", "ppc64le":
		ep.Arch = ArchPPC64
	default:
		ep.Arch = ArchUnknown
	}
	ep.ArchName = runtime.GOARCH
}

func detectCPUCount(ep *EnvironmentProfile) {
	ep.NumCPU = runtime.NumCPU()
}

func detectMemory(ep *EnvironmentProfile) {
	// Use runtime.ReadMemStats for heap metrics
	var mstats runtime.MemStats
	runtime.ReadMemStats(&mstats)

	// TotalMemoryMB is best-effort from runtime metrics
	ep.TotalMemoryMB = int64(mstats.Sys / 1024 / 1024)
	ep.AvailableMemMB = int64(mstats.HeapIdle / 1024 / 1024)

	// On Linux, try /proc/meminfo for more accurate total
	if runtime.GOOS == "linux" {
		if data, err := os.ReadFile("/proc/meminfo"); err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "MemTotal:") {
					fields := strings.Fields(line)
					if len(fields) >= 2 {
						if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
							ep.TotalMemoryMB = kb / 1024
						}
					}
				}
				if strings.HasPrefix(line, "MemAvailable:") {
					fields := strings.Fields(line)
					if len(fields) >= 2 {
						if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
							ep.AvailableMemMB = kb / 1024
						}
					}
				}
			}
		}
	}
}

func detectCPUFeatures(ep *EnvironmentProfile) {
	features := make([]CPUFeature, 0)

	// Detect based on arch and platform
	if ep.Arch == ArchAMD64 || ep.Arch == ArchI386 {
		// On Linux, read /proc/cpuinfo flags
		if runtime.GOOS == "linux" {
			if data, err := os.ReadFile("/proc/cpuinfo"); err == nil {
				flags := extractCPUFlags(string(data))
				if containsFlag(flags, "aes") {
					features = append(features, CPUFeatureAES)
				}
				if containsFlag(flags, "avx") {
					features = append(features, CPUFeatureAVX)
				}
				if containsFlag(flags, "avx2") {
					features = append(features, CPUFeatureAVX2)
				}
				if containsFlag(flags, "avx512f") {
					features = append(features, CPUFeatureAVX512)
				}
				if containsFlag(flags, "sse") {
					features = append(features, CPUFeatureSSE)
				}
				if containsFlag(flags, "sse2") {
					features = append(features, CPUFeatureSSE2)
				}
				if containsFlag(flags, "sse4_1") || containsFlag(flags, "sse4_2") {
					features = append(features, CPUFeatureSSE4)
				}
			}
		}
	}

	if ep.Arch == ArchARM64 || ep.Arch == ArchARM {
		features = append(features, CPUFeatureARMNeon)
	}

	ep.CPUFeatures = features
}

func extractCPUFlags(data string) map[string]bool {
	flags := make(map[string]bool)
	for _, line := range strings.Split(data, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "flags") || strings.HasPrefix(line, "Features") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				for _, f := range strings.Fields(parts[1]) {
					flags[strings.ToLower(f)] = true
				}
			}
		}
	}
	return flags
}

func containsFlag(flags map[string]bool, flag string) bool {
	return flags[flag]
}

func detectContainer(ep *EnvironmentProfile) {
	// Check for /.dockerenv (Docker, Podman, containerd)
	if _, err := os.Stat("/.dockerenv"); err == nil {
		ep.IsContainer = true
		// Try to identify the specific runtime
		if data, err := os.ReadFile("/proc/1/cgroup"); err == nil {
			content := string(data)
			switch {
			case strings.Contains(content, "docker"):
				ep.Container = ContainerDocker
			case strings.Contains(content, "podman"):
				ep.Container = ContainerPodman
			case strings.Contains(content, "containerd"):
				ep.Container = ContainerContainerd
			default:
				ep.Container = ContainerDocker
			}
		} else {
			ep.Container = ContainerDocker
		}
	}

	// Check for K8s environment variables
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		ep.Container = ContainerKubernetes
		ep.IsContainer = true
	}

	// Check for Docker Compose (COMPOSE_PROJECT_NAME or project label)
	if os.Getenv("COMPOSE_PROJECT_NAME") != "" {
		ep.Container = ContainerDockerCompose
		ep.IsContainer = true
	}
}

func detectVirtualization(ep *EnvironmentProfile) {
	if runtime.GOOS != "linux" {
		return
	}

	// Check /sys/class/dmi/id/product_name for common hypervisors
	if data, err := os.ReadFile("/sys/class/dmi/id/product_name"); err == nil {
		name := strings.TrimSpace(string(data))
		switch {
		case strings.Contains(name, "KVM"):
			ep.Virtualization = VirtKVM
			ep.IsVM = true
		case strings.Contains(name, "VirtualBox"):
			ep.Virtualization = VirtVirtualBox
			ep.IsVM = true
		case strings.Contains(name, "VMware"):
			ep.Virtualization = VirtVMware
			ep.IsVM = true
		case strings.Contains(name, "Xen"):
			ep.Virtualization = VirtXen
			ep.IsVM = true
		case strings.Contains(name, "Hyper-V"):
			ep.Virtualization = VirtHyperV
			ep.IsVM = true
		}
	}

	// Check for WSL2
	if data, err := os.ReadFile("/proc/version"); err == nil {
		if strings.Contains(string(data), "Microsoft") || strings.Contains(string(data), "WSL") {
			ep.Virtualization = VirtWSL2
			ep.IsWSL = true
			ep.IsVM = true
		}
	}
}

func detectHostname(ep *EnvironmentProfile) {
	hostname, err := os.Hostname()
	if err == nil {
		ep.Hostname = hostname
	}
}

func detectGoVersion(ep *EnvironmentProfile) {
	ep.GoVersion = runtime.Version()
}

func detectBuildInfo(ep *EnvironmentProfile) {
	if info, ok := debug.ReadBuildInfo(); ok {
		ep.BuildInfo = info
	}
}

func detectConstraints(ep *EnvironmentProfile) {
	// Detect CI environment
	ciVars := []string{
		"CI", "GITHUB_ACTIONS", "GITLAB_CI", "JENKINS_HOME",
		"TRAVIS", "CIRCLECI", "TF_BUILD",
	}
	for _, v := range ciVars {
		if os.Getenv(v) != "" {
			ep.IsCI = true
			break
		}
	}

	// Detect limited environments (low memory, constrained cgroups)
	ep.IsLimited = ep.TotalMemoryMB < 512 || ep.NumCPU < 2
}

// ──────────────────────────────────────────────
// Environment Stringer
// ──────────────────────────────────────────────

func (ep *EnvironmentProfile) String() string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("OS:          %s (%s)\n", ep.OS, ep.OSName))
	b.WriteString(fmt.Sprintf("Arch:        %s\n", ep.Arch))
	b.WriteString(fmt.Sprintf("CPU:         %d cores\n", ep.NumCPU))
	b.WriteString(fmt.Sprintf("Memory:      %d MB total, %d MB available\n", ep.TotalMemoryMB, ep.AvailableMemMB))
	b.WriteString(fmt.Sprintf("Go:          %s\n", ep.GoVersion))
	b.WriteString(fmt.Sprintf("Hostname:    %s\n", ep.Hostname))
	b.WriteString(fmt.Sprintf("Container:   %s (isContainer=%v)\n", ep.Container, ep.IsContainer))
	b.WriteString(fmt.Sprintf("Virtualization: %s (isVM=%v isWSL=%v)\n", ep.Virtualization, ep.IsVM, ep.IsWSL))
	b.WriteString(fmt.Sprintf("CI:          %v\n", ep.IsCI))
	b.WriteString(fmt.Sprintf("Limited:     %v\n", ep.IsLimited))
	if len(ep.CPUFeatures) > 0 {
		features := make([]string, len(ep.CPUFeatures))
		for i, f := range ep.CPUFeatures {
			features[i] = f.String()
		}
		b.WriteString(fmt.Sprintf("CPU Features: %s\n", strings.Join(features, ", ")))
	}
	return b.String()
}

// ──────────────────────────────────────────────
// Environment Detector Helper
// ──────────────────────────────────────────────

// defaultDetector is the package-level environment detector.
var defaultDetector struct {
	mu      sync.Mutex
	profile *EnvironmentProfile
}

// GetEnvironment returns the cached environment profile, detecting on first call.
func GetEnvironment() *EnvironmentProfile {
	defaultDetector.mu.Lock()
	defer defaultDetector.mu.Unlock()

	if defaultDetector.profile == nil {
		defaultDetector.profile = DetectEnvironment()
	}
	return defaultDetector.profile
}

// ResetEnvironment clears the cached profile (forces re-detection on next call).
func ResetEnvironment() {
	defaultDetector.mu.Lock()
	defer defaultDetector.mu.Unlock()
	defaultDetector.profile = nil
}
