package hotspot

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// InterfaceManager — registry and lifecycle for
// physical network interfaces.
// ──────────────────────────────────────────────

// InterfaceManager manages the lifecycle and health tracking
// of physical network interfaces available to the overlay layer.
type InterfaceManager struct {
	mu sync.RWMutex
	hm *HotspotManager

	// Probes
	bwProbes     []BandwidthProbe
	thermalProbe ThermalProbe
	powerProbe   PowerProbe

	// Interface type mapping
	ifaceTypes map[InterfaceID]InterfaceType
}

func newInterfaceManager(hm *HotspotManager) *InterfaceManager {
	return &InterfaceManager{
		hm:           hm,
		bwProbes:     make([]BandwidthProbe, 0),
		ifaceTypes:   make(map[InterfaceID]InterfaceType),
		thermalProbe: NewSoftwareThermalProbe(),
		powerProbe:   NewSoftwarePowerProbe(),
	}
}

// RegisterBandwidthProbe adds a bandwidth probe.
func (im *InterfaceManager) RegisterBandwidthProbe(probe BandwidthProbe) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.bwProbes = append(im.bwProbes, probe)
}

// SetThermalProbe sets the thermal probe.
func (im *InterfaceManager) SetThermalProbe(probe ThermalProbe) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.thermalProbe = probe
}

// SetPowerProbe sets the power probe.
func (im *InterfaceManager) SetPowerProbe(probe PowerProbe) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.powerProbe = probe
}

// ProbeAll updates health data for all registered interfaces.
// This is called periodically by the evaluation loop or on-demand.
func (im *InterfaceManager) ProbeAll() {
	im.mu.RLock()
	bwProbes := make([]BandwidthProbe, len(im.bwProbes))
	copy(bwProbes, im.bwProbes)
	thermalProbe := im.thermalProbe
	powerProbe := im.powerProbe
	im.mu.RUnlock()

	// A disabled, missing, or failed provider invalidates the prior reading.
	ts := ThermalState{Status: SensorUnknown, Source: "disabled"}
	if im.hm.cfg.EnableThermal {
		ts = ThermalState{Status: SensorUnsupported, Source: "none", Error: errors.ErrUnsupported.Error()}
		if thermalProbe != nil {
			reading, err := thermalProbe.ReadThermal()
			if err != nil {
				ts = ThermalState{Status: sensorFailureStatus(err), Source: thermalProbe.Name(), Error: err.Error()}
			} else {
				ts = reading
				ts.Source = thermalProbe.Name()
				if ts.Status == "" {
					ts.Status = SensorUnknown
				}
				if ts.Status == SensorObserved && ts.CheckedAt.IsZero() {
					ts.CheckedAt = time.Now()
				}
			}
		}
	}
	im.hm.UpdateThermalState(ts)

	ps := PowerState{Status: SensorUnknown, Source: PowerUnknown, SourceName: "disabled"}
	if im.hm.cfg.EnablePower {
		ps = PowerState{Status: SensorUnsupported, Source: PowerUnknown, SourceName: "none", Error: errors.ErrUnsupported.Error()}
		if powerProbe != nil {
			reading, err := powerProbe.ReadPower()
			if err != nil {
				ps = PowerState{Status: sensorFailureStatus(err), Source: PowerUnknown, SourceName: powerProbe.Name(), Error: err.Error()}
			} else {
				ps = reading
				ps.SourceName = powerProbe.Name()
				if ps.Status == "" {
					ps.Status = SensorUnknown
				}
				if ps.Status == SensorObserved && ps.CheckedAt.IsZero() {
					ps.CheckedAt = time.Now()
				}
			}
		}
	}
	im.hm.UpdatePowerState(ps)

	for _, iface := range im.hm.ListInterfaces() {
		// Polling a partial provider must not erase a fresh complete observation.
		if previous, ok := im.hm.GetInterfaceHealth(iface.ID); ok && iface.Available &&
			previous.Status == SensorObserved && previous.Error == "" &&
			!previous.CheckedAt.IsZero() && !previous.CheckedAt.After(time.Now()) &&
			time.Since(previous.CheckedAt) <= im.hm.cfg.HealthTTL {
			continue
		}
		health := InterfaceHealth{
			InterfaceID: iface.ID,
			Status:      SensorUnsupported,
			Source:      "interface-manager",
			Error:       "reachability and QoS sensors are unsupported",
		}
		if !iface.Available {
			health.Status = SensorUnknown
			health.Error = "interface is unavailable; reachability has not been probed"
			im.hm.UpdateInterfaceHealth(iface.ID, health)
			continue
		}
		for _, probe := range bwProbes {
			if probe == nil {
				continue
			}
			bw, err := probe.ProbeBW(iface.ID)
			health.Source = probe.Name()
			if err == nil && (math.IsNaN(bw) || math.IsInf(bw, 0) || bw < 0) {
				err = fmt.Errorf("hotspot: %s returned invalid bandwidth", probe.Name())
			}
			if err != nil {
				health.Status = sensorFailureStatus(err)
				health.Error = err.Error()
				continue
			}
			health.Bandwidth = bw
			health.CheckedAt = time.Now()
			health.Status = SensorUnsupported
			health.Error = "only bandwidth observed; reachability and other QoS sensors are unsupported"
			break
		}
		im.hm.UpdateInterfaceHealth(iface.ID, health)
	}
}

func sensorFailureStatus(err error) SensorStatus {
	if errors.Is(err, errors.ErrUnsupported) {
		return SensorUnsupported
	}
	return SensorError
}
