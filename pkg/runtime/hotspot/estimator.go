package hotspot

import (
	"errors"
	"fmt"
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
	Status      SensorStatus `json:"status"`
	Source      string       `json:"source,omitempty"`
	CheckedAt   time.Time    `json:"checked_at"`
	Error       string       `json:"error,omitempty"`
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

// SoftwareThermalProbe has no OS sensor backend.
type SoftwareThermalProbe struct {
}

// NewSoftwareThermalProbe creates an explicitly unsupported thermal probe.
func NewSoftwareThermalProbe() *SoftwareThermalProbe {
	return &SoftwareThermalProbe{}
}

// ReadThermal never substitutes a temperature for an unavailable measurement.
func (p *SoftwareThermalProbe) ReadThermal() (ThermalState, error) {
	err := fmt.Errorf("hotspot: %s has no thermal sensor backend: %w", p.Name(), errors.ErrUnsupported)
	return ThermalState{Status: SensorUnsupported, Source: p.Name(), Error: err.Error()}, err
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
	Status        SensorStatus  `json:"status"`
	SourceName    string        `json:"source_name,omitempty"`
	CheckedAt     time.Time     `json:"checked_at"`
	Error         string        `json:"error,omitempty"`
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

// SoftwarePowerProbe has no OS sensor backend.
type SoftwarePowerProbe struct{}

// NewSoftwarePowerProbe creates an explicitly unsupported power probe.
func NewSoftwarePowerProbe() *SoftwarePowerProbe {
	return &SoftwarePowerProbe{}
}

// ReadPower never substitutes AC power or battery capacity for an unavailable reading.
func (p *SoftwarePowerProbe) ReadPower() (PowerState, error) {
	err := fmt.Errorf("hotspot: %s has no power sensor backend: %w", p.Name(), errors.ErrUnsupported)
	return PowerState{Status: SensorUnsupported, SourceName: p.Name(), Source: PowerUnknown, Error: err.Error()}, err
}

func (p *SoftwarePowerProbe) Name() string { return "software-power" }
