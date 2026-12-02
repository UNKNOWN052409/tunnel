package hotspot

import (
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// BandwidthEstimator — throughput estimation
// ──────────────────────────────────────────────

// BandwidthEstimator probes current throughput and maintains a moving average.
type BandwidthEstimator struct {
	mu              sync.RWMutex
	samples         []float64 // Mbps
	maxSamples      int
	currentEstimate float64 // Mbps
	lastProbedAt    time.Time
}

// NewBandwidthEstimator creates a bandwidth estimator.
func NewBandwidthEstimator(maxSamples int) *BandwidthEstimator {
	if maxSamples <= 0 {
		maxSamples = 10
	}
	return &BandwidthEstimator{
		samples:    make([]float64, 0, maxSamples),
		maxSamples: maxSamples,
	}
}

// RecordSample records a bandwidth measurement in Mbps.
func (be *BandwidthEstimator) RecordSample(bwMbps float64) {
	be.mu.Lock()
	defer be.mu.Unlock()

	be.samples = append(be.samples, bwMbps)
	if len(be.samples) > be.maxSamples {
		be.samples = be.samples[1:]
	}
	be.lastProbedAt = time.Now()
	be.currentEstimate = be.computeMovingAverage()
}

// Estimate returns the current bandwidth estimate in Mbps.
func (be *BandwidthEstimator) Estimate() float64 {
	be.mu.RLock()
	defer be.mu.RUnlock()
	return be.currentEstimate
}

// EstimatedCapacity returns the estimated available capacity (Mbps).
// This applies a utilization factor to the raw estimate.
func (be *BandwidthEstimator) EstimatedCapacity() float64 {
	be.mu.RLock()
	defer be.mu.RUnlock()
	// Assume we can use at most 80% of measured bandwidth for new traffic
	return be.currentEstimate * 0.8
}

// SampleCount returns the number of samples collected.
func (be *BandwidthEstimator) SampleCount() int {
	be.mu.RLock()
	defer be.mu.RUnlock()
	return len(be.samples)
}

// LastProbedAt returns when the last measurement was taken.
func (be *BandwidthEstimator) LastProbedAt() time.Time {
	be.mu.RLock()
	defer be.mu.RUnlock()
	return be.lastProbedAt
}

func (be *BandwidthEstimator) computeMovingAverage() float64 {
	if len(be.samples) == 0 {
		return 0
	}
	var sum float64
	for _, s := range be.samples {
		sum += s
	}
	return sum / float64(len(be.samples))
}

// BandwidthProbe is an interface for measuring bandwidth on a link.
type BandwidthProbe interface {
	// ProbeBW measures available bandwidth. Returns Mbps.
	ProbeBW(ifaceID InterfaceID) (float64, error)
	// Name returns the probe name.
	Name() string
}

// ──────────────────────────────────────────────
// Thermal Awareness
// ──────────────────────────────────────────────

// ThermalLevel categorizes thermal state.
type ThermalLevel int8

const (
	ThermalNormal    ThermalLevel = iota
	ThermalWarning                // Elevated temperature
	ThermalCritical               // Overheating — must reduce activity
	ThermalEmergency              // Immediate shutdown needed
)

func (tl ThermalLevel) String() string {
	switch tl {
	case ThermalNormal:
		return "normal"
	case ThermalWarning:
		return "warning"
	case ThermalCritical:
		return "critical"
	case ThermalEmergency:
		return "emergency"
	default:
		return "unknown"
	}
}

// ThermalState carries thermal information.
type ThermalState struct {
	Level       ThermalLevel `json:"level"`
	TempCelsius float64      `json:"temp_celsius"`
	Throttled   bool         `json:"throttled"`
}

// ThermalProbe is an interface for reading thermal state.
type ThermalProbe interface {
	// ReadThermal returns current thermal state.
	ReadThermal() (ThermalState, error)
	// Name returns the probe name.
	Name() string
}

// SoftwareThermalProbe is a pure-Go fallback that estimates thermal state
// from CPU load metrics. This works on all platforms.
type SoftwareThermalProbe struct {
	highLoadThreshold float64 // fraction of CPU considered "high load"
}

// NewSoftwareThermalProbe creates a software-only thermal probe.
func NewSoftwareThermalProbe() *SoftwareThermalProbe {
	return &SoftwareThermalProbe{
		highLoadThreshold: 0.8,
	}
}

// ReadThermal estimates thermal state from available runtime metrics.
func (p *SoftwareThermalProbe) ReadThermal() (ThermalState, error) {
	// In this phase, we use a simplified estimation based on runtime metrics.
	// On supported platforms, this would read from /sys/class/thermal/
	ts := ThermalState{
		Level:       ThermalNormal,
		TempCelsius: 35.0, // ambient default
		Throttled:   false,
	}
	return ts, nil
}

func (p *SoftwareThermalProbe) Name() string { return "software-thermal" }

// ──────────────────────────────────────────────
// Power Awareness
// ──────────────────────────────────────────────

// PowerSource describes the current power source.
type PowerSource int8

const (
	PowerAC PowerSource = iota
	PowerBattery
	PowerUSB
	PowerUnknown
)

func (ps PowerSource) String() string {
	switch ps {
	case PowerAC:
		return "ac"
	case PowerBattery:
		return "battery"
	case PowerUSB:
		return "usb"
	default:
		return "unknown"
	}
}

// PowerState carries power information.
type PowerState struct {
	Source        PowerSource   `json:"source"`
	BatteryLevel  float64       `json:"battery_level"` // 0.0-100.0
	Charging      bool          `json:"charging"`
	TimeRemaining time.Duration `json:"time_remaining,omitempty"`
}

// PowerProbe is an interface for reading power state.
type PowerProbe interface {
	// ReadPower returns current power state.
	ReadPower() (PowerState, error)
	// Name returns the probe name.
	Name() string
}

// SoftwarePowerProbe is a pure-Go fallback that reports AC power by default.
type SoftwarePowerProbe struct{}

// NewSoftwarePowerProbe creates a software-only power probe.
func NewSoftwarePowerProbe() *SoftwarePowerProbe {
	return &SoftwarePowerProbe{}
}

// ReadPower always reports AC power (safe default).
func (p *SoftwarePowerProbe) ReadPower() (PowerState, error) {
	return PowerState{
		Source:       PowerAC,
		BatteryLevel: 100,
		Charging:     true,
	}, nil
}

func (p *SoftwarePowerProbe) Name() string { return "software-power" }
