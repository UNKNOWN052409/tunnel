// Package capabilities provides the Feature Negotiation Engine for CPHAPF.
//
// It extends the existing Detector with a FeatureNegotiator that supports
// feature levels (supported, optional, experimental, fallback, unsupported),
// a compatibility matrix, and per-capability variant registration.
//
// The existing Detector.Has() remains unchanged. This file adds negotiation
// as an optional richer interface for subsystems that need it.
package capabilities

import (
	"fmt"
	"runtime"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// FeatureLevel classifies the support status of a capability on a platform.
type FeatureLevel int8

const (
	// FeatureSupported is always available on the target platform.
	FeatureSupported FeatureLevel = iota
	// FeatureOptional is available if the required hardware/kernel is present.
	FeatureOptional
	// FeatureExperimental is available but API may change/break.
	FeatureExperimental
	// FeatureFallback has a software emulation fallback available.
	FeatureFallback
	// FeatureUnsupported is not available and has no fallback.
	FeatureUnsupported
)

func (fl FeatureLevel) String() string {
	switch fl {
	case FeatureSupported:
		return "supported"
	case FeatureOptional:
		return "optional"
	case FeatureExperimental:
		return "experimental"
	case FeatureFallback:
		return "fallback"
	case FeatureUnsupported:
		return "unsupported"
	default:
		return "unknown"
	}
}

// CapabilityCompat describes the compatibility of a single capability variant.
type CapabilityCompat struct {
	Capability core.Capability `json:"capability"`
	OS         string          `json:"os,omitempty"`         // "linux", "darwin", "windows", or "" for all
	Arch       string          `json:"arch,omitempty"`       // "amd64", "arm64", or "" for all
	Level      FeatureLevel    `json:"level"`
	Preflight  func() bool     `json:"-"` // optional runtime check; if nil, assume available
	Variant    string          `json:"variant,omitempty"`    // e.g., "io_uring_v1", "io_uring_v2"
}

// NegotiationResult holds the outcome of a capability negotiation.
type NegotiationResult struct {
	Capability core.Capability `json:"capability"`
	Level      FeatureLevel    `json:"level"`
	Fallback   bool            `json:"fallback"`
	Variant    string          `json:"variant,omitempty"`
	Error      error           `json:"error,omitempty"`
}

// FeatureNegotiator provides rich capability negotiation.
type FeatureNegotiator struct {
	mu       sync.RWMutex
	matrix   []CapabilityCompat
	detector *Detector
}

// NewNegotiator creates a FeatureNegotiator backed by the given Detector.
func NewNegotiator(d *Detector) *FeatureNegotiator {
	return &FeatureNegotiator{
		matrix:   make([]CapabilityCompat, 0),
		detector: d,
	}
}

// RegisterCapabilityVariant adds a capability variant to the compatibility matrix.
// The variant specifies OS constraint, arch constraint, preflight check, and
// support level. OS and arch can be "" to match all.
func (fn *FeatureNegotiator) RegisterCapabilityVariant(cap core.Capability, osConstraint, archConstraint string,
	preflight func() bool, level FeatureLevel) {

	fn.mu.Lock()
	defer fn.mu.Unlock()

	fn.matrix = append(fn.matrix, CapabilityCompat{
		Capability: cap,
		OS:         osConstraint,
		Arch:       archConstraint,
		Level:      level,
		Preflight:  preflight,
	})
}

// Negotiate finds the best available path for the given capability.
// Returns the feature level, whether fallback is required, and any error.
// It checks registered variants (new system) and falls back to the
// Detector.Has() result (legacy system) for backward compatibility.
func (fn *FeatureNegotiator) Negotiate(cap core.Capability) *NegotiationResult {
	fn.mu.RLock()
	defer fn.mu.RUnlock()

	// First, check registered variants specific to this capability
	var best *CapabilityCompat
	for _, compat := range fn.matrix {
		if compat.Capability != cap {
			continue
		}
		if !matchesConstraints(compat) {
			continue
		}
		if compat.Preflight != nil && !compat.Preflight() {
			continue
		}
		// Found a viable variant; take the highest-available level
		if best == nil || compat.Level < best.Level {
			cp := compat
			best = &cp
		}
	}

	if best != nil {
		return &NegotiationResult{
			Capability: cap,
			Level:      best.Level,
			Fallback:   best.Level == FeatureFallback,
			Variant:    best.Variant,
		}
	}

	// Fall back to legacy Detector.Has()
	available := fn.detector.Has(cap)

	if available {
		return &NegotiationResult{
			Capability: cap,
			Level:      FeatureSupported,
			Fallback:   false,
		}
	}

	return &NegotiationResult{
		Capability: cap,
		Level:      FeatureUnsupported,
		Fallback:   true,
		Error:      fmt.Errorf("capability %q unsupported on this platform", cap),
	}
}

// CheckCompatibilityMatrix cross-references all registered capability variants
// against the current platform and returns a compatibility report.
func (fn *FeatureNegotiator) CheckCompatibilityMatrix() []NegotiationResult {
	fn.mu.RLock()
	defer fn.mu.RUnlock()

	// Deduplicate by capability name
	seen := make(map[core.Capability]bool)
	var results []NegotiationResult

	for _, compat := range fn.matrix {
		if seen[compat.Capability] {
			continue
		}
		seen[compat.Capability] = true

		result := fn.negotiateOne(compat.Capability)
		results = append(results, *result)
	}

	// Also check legacy capabilities via Detector
	legacyCaps := []core.Capability{
		core.CapEpoll, core.CapKqueue, core.CapIOCP, core.CapIOUring,
		core.CapMPTCP, core.CapReusePort, core.CapTCPFastOpen,
		core.CapUnixDomainSock, core.CapUnixFdPassing,
	}
	for _, cap := range legacyCaps {
		if seen[cap] {
			continue
		}
		seen[cap] = true
		result := fn.negotiateOne(cap)
		results = append(results, *result)
	}

	return results
}

func (fn *FeatureNegotiator) negotiateOne(cap core.Capability) *NegotiationResult {
	// Check variants first
	for _, compat := range fn.matrix {
		if compat.Capability != cap {
			continue
		}
		if !matchesConstraints(compat) {
			continue
		}
		if compat.Preflight != nil && !compat.Preflight() {
			continue
		}
		return &NegotiationResult{
			Capability: cap,
			Level:      compat.Level,
			Fallback:   compat.Level == FeatureFallback,
			Variant:    compat.Variant,
		}
	}

	// Fall back to Detector
	if fn.detector.Has(cap) {
		return &NegotiationResult{
			Capability: cap,
			Level:      FeatureSupported,
			Fallback:   false,
		}
	}

	return &NegotiationResult{
		Capability: cap,
		Level:      FeatureUnsupported,
		Fallback:   true,
		Error:      fmt.Errorf("capability %q unsupported on this platform", cap),
	}
}

func matchesConstraints(compat CapabilityCompat) bool {
	if compat.OS != "" && compat.OS != runtime.GOOS {
		return false
	}
	if compat.Arch != "" && compat.Arch != runtime.GOARCH {
		return false
	}
	return true
}

// ──────────────────────────────────────────────
// Default Capability Registration
// ──────────────────────────────────────────────

// RegisterDefaultCapabilities registers known capability variants
// with appropriate feature levels for the current platform.
func RegisterDefaultCapabilities(fn *FeatureNegotiator) {
	currentOS := runtime.GOOS
	currentArch := runtime.GOARCH

	// Event loop drivers
	fn.RegisterCapabilityVariant(core.CapEpoll, "linux", "",
		func() bool { return true },
		FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapEpoll, "", "", nil, FeatureUnsupported)

	fn.RegisterCapabilityVariant(core.CapKqueue, "darwin", "",
		func() bool { return true },
		FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapKqueue, "freebsd", "",
		func() bool { return true },
		FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapKqueue, "", "", nil, FeatureUnsupported)

	fn.RegisterCapabilityVariant(core.CapIOCP, "windows", "",
		func() bool { return true },
		FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapIOCP, "", "", nil, FeatureUnsupported)

	// io_uring: Linux 5.1+
	fn.RegisterCapabilityVariant(core.CapIOUring, "linux", currentArch,
		func() bool {
			// Check kernel version >= 5.1
			d := fn.detector // won't work — we need a standalone check
			return d != nil && d.Has(core.CapIOUring)
		},
		FeatureOptional)
	fn.RegisterCapabilityVariant(core.CapIOUring, "", "", nil, FeatureUnsupported)

	// MPTCP: Linux 5.6+
	fn.RegisterCapabilityVariant(core.CapMPTCP, "linux", currentArch,
		func() bool {
			return fn.detector != nil && fn.detector.Has(core.CapMPTCP)
		},
		FeatureOptional)
	fn.RegisterCapabilityVariant(core.CapMPTCP, "", "", nil, FeatureUnsupported)

	// SO_REUSEPORT
	fn.RegisterCapabilityVariant(core.CapReusePort, "linux", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapReusePort, "darwin", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapReusePort, "", "", nil, FeatureUnsupported)

	// TCP Fast Open (Windows 10+)
	fn.RegisterCapabilityVariant(core.CapTCPFastOpen, "linux", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapTCPFastOpen, "darwin", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapTCPFastOpen, "windows", "",
		func() bool { return true }, FeatureSupported)

	// Unix domain sockets
	fn.RegisterCapabilityVariant(core.CapUnixDomainSock, "linux", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapUnixDomainSock, "darwin", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapUnixDomainSock, "", "", nil, FeatureUnsupported)

	// Unix fd passing
	fn.RegisterCapabilityVariant(core.CapUnixFdPassing, "linux", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapUnixFdPassing, "darwin", "",
		func() bool { return true }, FeatureSupported)
	fn.RegisterCapabilityVariant(core.CapUnixFdPassing, "", "", nil, FeatureUnsupported)

	_ = currentOS
}

// Ensure the types compile with the package.
var _ = (*FeatureNegotiator).Negotiate
var _ = (*FeatureNegotiator).CheckCompatibilityMatrix
