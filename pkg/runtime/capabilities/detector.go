// Package capabilities detects platform features available at runtime.
package capabilities

import (
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// Detector discovers hardware and OS capabilities available on the current system.
type Detector struct {
	caps     map[core.Capability]bool
	cpuCount int
	pageSize int
	fdLimit  int
	osName   string
	arch     string
}

// NewDetector creates a detector and probes the system.
func NewDetector() *Detector {
	d := &Detector{
		caps: make(map[core.Capability]bool),
	}
	d.probe()
	return d
}

// probe runs detection for all known capabilities.
func (d *Detector) probe() {
	d.cpuCount = runtime.NumCPU()
	d.pageSize = os.Getpagesize()
	d.osName = runtime.GOOS
	d.arch = runtime.GOARCH

	// Platform-specific capabilities
	switch d.osName {
	case "linux":
		d.probeLinux()
	case "darwin":
		d.probeDarwin()
	case "windows":
		d.probeWindows()
	}

	// Always available
	d.caps[core.CapUnixDomainSock] = (d.osName != "windows")
	d.caps[core.CapUnixFdPassing] = (d.osName == "linux" || d.osName == "darwin")

	// Detect epoll/kqueue availability
	switch d.osName {
	case "linux":
		d.caps[core.CapEpoll] = true
		// Check for io_uring (kernel 5.1+)
		d.caps[core.CapIOUring] = d.hasIOUring()
	case "darwin":
		d.caps[core.CapKqueue] = true
	case "windows":
		d.caps[core.CapIOCP] = true
	}
}

func (d *Detector) probeLinux() {
	// Check /proc/sys/net/core/somaxconn for fd limit hint
	data, err := os.ReadFile("/proc/sys/net/core/somaxconn")
	if err == nil {
		var limit int
		if _, e := fmt.Sscanf(string(data), "%d", &limit); e == nil && limit > 0 {
			_ = limit
		}
	}
	// MPTCP detection
	d.caps[core.CapMPTCP] = d.hasMPTCP()
	// SO_REUSEPORT
	d.caps[core.CapReusePort] = true
	// TCP_FASTOPEN
	d.caps[core.CapTCPFastOpen] = true
}

func (d *Detector) probeDarwin() {
	d.caps[core.CapKqueue] = true
	d.caps[core.CapReusePort] = true
	d.caps[core.CapUnixDomainSock] = true
}

func (d *Detector) probeWindows() {
	// IOCP is available on all supported Windows versions via Go's built-in
	// netpoller, which uses IOCP internally for socket operations.
	d.caps[core.CapIOCP] = true

	// SO_REUSEPORT is not available on stock Windows. Windows SO_REUSEADDR
	// has different semantics (may steal connections instead of balancing).
	d.caps[core.CapReusePort] = false

	// MPTCP is not available on stock Windows.
	d.caps[core.CapMPTCP] = false

	// TCP Fast Open is available on Windows 10+.
	d.caps[core.CapTCPFastOpen] = true

	// Unix domain sockets and fd passing are not available on Windows.
	d.caps[core.CapUnixDomainSock] = false
	d.caps[core.CapUnixFdPassing] = false
}

func (d *Detector) hasIOUring() bool {
	// Simple probe: attempt to open /sys/kernel/io_uring or check kernel version
	data, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return false
	}
	// Parse version like "5.15.0-generic"
	vstr := strings.TrimSpace(string(data))
	parts := strings.Split(vstr, ".")
	if len(parts) < 2 {
		return false
	}
	var major, minor int
	if _, e := fmt.Sscanf(parts[0], "%d", &major); e != nil {
		return false
	}
	if _, e := fmt.Sscanf(parts[1], "%d", &minor); e != nil {
		return false
	}
	if major > 5 || (major == 5 && minor >= 1) {
		return true
	}
	return false
}

func (d *Detector) hasMPTCP() bool {
	data, err := os.ReadFile("/proc/sys/net/mptcp/enabled")
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(data)) == "1"
}

// Has returns true if the capability is available on this system.
func (d *Detector) Has(c core.Capability) bool {
	v, ok := d.caps[c]
	return ok && v
}

// CPUCount returns the number of logical CPUs.
func (d *Detector) CPUCount() int { return d.cpuCount }

// PageSize returns the OS page size in bytes.
func (d *Detector) PageSize() int { return d.pageSize }

// OS returns the OS name (GOOS value).
func (d *Detector) OS() string { return d.osName }

// Arch returns the architecture (GOARCH value).
func (d *Detector) Arch() string { return d.arch }

// All returns a copy of all detected capabilities.
func (d *Detector) All() map[core.Capability]bool {
	cp := make(map[core.Capability]bool, len(d.caps))
	for k, v := range d.caps {
		cp[k] = v
	}
	return cp
}

// String returns a human-readable summary of capabilities.
func (d *Detector) String() string {
	var b strings.Builder
	b.WriteString("Capabilities:\n")
	b.WriteString("  OS: " + d.osName + "\n")
	b.WriteString("  Arch: " + d.arch + "\n")
	b.WriteString("  CPUs: " + fmt.Sprintf("%d", d.cpuCount) + "\n")
	b.WriteString("  PageSize: " + fmt.Sprintf("%d", d.pageSize) + "\n")
	for cap, ok := range d.caps {
		b.WriteString("  " + string(cap) + ": ")
		if ok {
			b.WriteString("yes\n")
		} else {
			b.WriteString("no\n")
		}
	}
	return b.String()
}
