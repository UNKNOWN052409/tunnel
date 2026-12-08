package platform

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
)

// ──────────────────────────────────────────────
// Platform Health Checkers
// ──────────────────────────────────────────────

// PlatformHealthChecker implements observability.HealthCheck for the
// platform subsystem. Registers with HealthRegistry via RegisterHealthCheck().
type PlatformHealthChecker struct {
	platformInfo *PlatformInfo
	deepInfo     *DeepPlatformInfo
}

// NewPlatformHealthChecker creates a health checker for platform state.
func NewPlatformHealthChecker() *PlatformHealthChecker {
	return &PlatformHealthChecker{
		platformInfo: GetPlatformInfo(),
		deepInfo:     GetDeepPlatformInfo(),
	}
}

// Name returns "platform".
func (p *PlatformHealthChecker) Name() string { return "platform" }

// Check returns the health status of the platform subsystem.
func (p *PlatformHealthChecker) Check(ctx context.Context) core.HealthStatus {
	if p.platformInfo == nil {
		return core.HealthCritical
	}
	return core.HealthOK
}

// HardwareHealthChecker reports degraded until an active hardware health probe is available.
type HardwareHealthChecker struct{}

func (h *HardwareHealthChecker) Name() string { return "hardware" }
func (h *HardwareHealthChecker) Check(ctx context.Context) core.HealthStatus {
	// Detected hardware inventory does not establish current hardware health.
	return core.HealthDegraded
}

// AccelerationHealthChecker implements HealthCheck for acceleration state.
type AccelerationHealthChecker struct {
	accelStatus func() (available int, fallbacks int64)
}

func NewAccelerationHealthChecker(fn func() (int, int64)) *AccelerationHealthChecker {
	return &AccelerationHealthChecker{accelStatus: fn}
}

func (a *AccelerationHealthChecker) Name() string { return "acceleration" }
func (a *AccelerationHealthChecker) Check(ctx context.Context) core.HealthStatus {
	if a.accelStatus != nil {
		avail, _ := a.accelStatus()
		if avail == 0 {
			return core.HealthDegraded // no accelerators available
		}
	}
	return core.HealthOK
}

// ──────────────────────────────────────────────
// Platform Event Types (1000-1099 range)
// ──────────────────────────────────────────────

const (
	EventPlatformDetected observability.EventType = 1000 + iota
	EventHardwareProfileUpdated
	EventAcceleratorRegistered
	EventFallbackActivated
	EventPortabilityWarning
	EventResourceAdapted
	EventAccelerationDisabled
)

// RegisterPhase16Events registers Phase 16 event types with the event registry.
func RegisterPhase16Events(reg *observability.EventRegistry) error {
	events := []observability.EventTypeInfo{
		{Type: EventPlatformDetected, Name: "PLATFORM_DETECTED", Description: "Platform detection completed", Source: "platform", Priority: observability.EventPriorityNormal, Retention: 1 * time.Hour},
		{Type: EventHardwareProfileUpdated, Name: "HARDWARE_PROFILE_UPDATED", Description: "Hardware profile was detected or updated", Source: "hardware", Priority: observability.EventPriorityNormal, Retention: 1 * time.Hour},
		{Type: EventAcceleratorRegistered, Name: "ACCELERATOR_REGISTERED", Description: "An accelerator was registered", Source: "acceleration", Priority: observability.EventPriorityNormal, Retention: 30 * time.Minute},
		{Type: EventFallbackActivated, Name: "FALLBACK_ACTIVATED", Description: "An accelerator fallback was activated", Source: "acceleration", Priority: observability.EventPriorityHigh, Retention: 10 * time.Minute},
		{Type: EventPortabilityWarning, Name: "PORTABILITY_WARNING", Description: "A portability concern was detected", Source: "portability", Priority: observability.EventPriorityNormal, Retention: 30 * time.Minute},
		{Type: EventResourceAdapted, Name: "RESOURCE_ADAPTED", Description: "Resource adaptation config recomputed", Source: "resource", Priority: observability.EventPriorityLow, Retention: 5 * time.Minute},
		{Type: EventAccelerationDisabled, Name: "ACCELERATION_DISABLED", Description: "An accelerator was disabled by user or system", Source: "acceleration", Priority: observability.EventPriorityNormal, Retention: 10 * time.Minute},
	}

	for _, e := range events {
		if err := reg.Register(e); err != nil {
			return fmt.Errorf("register event %s: %w", e.Name, err)
		}
	}
	return nil
}

// ──────────────────────────────────────────────
// Platform Metrics
// ──────────────────────────────────────────────

// PlatformMetrics provides a snapshot of platform/hardware/acceleration state.
type PlatformMetrics struct {
	OS                string `json:"os"`
	Arch              string `json:"arch"`
	Kernel            string `json:"kernel,omitempty"`
	LibC              string `json:"libc,omitempty"`
	NumCPU            int    `json:"num_cpu"`
	MemoryMB          int64  `json:"memory_mb,omitempty"`
	AcceleratorsAvail int    `json:"accelerators_available"`
	FallbacksTotal    int64  `json:"fallbacks_total"`
	PortabilityScore  int    `json:"portability_score,omitempty"`
	IsContainer       bool   `json:"is_container"`
	IsLimited         bool   `json:"is_limited"`
}

// CollectPlatformMetrics assembles a metrics snapshot from platform state.
func CollectPlatformMetrics() *PlatformMetrics {
	pm := &PlatformMetrics{
		OS:     runtime.GOOS,
		Arch:   runtime.GOARCH,
		NumCPU: runtime.NumCPU(),
	}

	pi := GetPlatformInfo()
	if pi != nil {
		pm.Kernel = pi.KernelVersion
		pm.LibC = pi.LibC
		pm.IsContainer = pi.IsContainer
	}

	memMB := readAvailableMemoryMB()
	pm.MemoryMB = memMB

	report := ValidatePlatform(runtime.GOOS, runtime.GOARCH)
	pm.PortabilityScore = report.Score
	pm.IsLimited = probeIsLimited()

	return pm
}

// Ensure imports are used
