package hotspot

import (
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

	// Probe thermal and power state
	if thermalProbe != nil {
		if ts, err := thermalProbe.ReadThermal(); err == nil {
			im.hm.UpdateThermalState(ts)
		}
	}
	if powerProbe != nil {
		if ps, err := powerProbe.ReadPower(); err == nil {
			im.hm.UpdatePowerState(ps)
		}
	}

	// Probe each interface
	ifaces := im.hm.ListInterfaces()
	for _, iface := range ifaces {
		if !iface.Available {
			continue
		}

		// In a real implementation, this would use platform-specific
		// probes to measure actual latency, loss, bandwidth, etc.
		// For this phase, we use safe defaults.
		health := InterfaceHealth{
			InterfaceID: iface.ID,
			Latency:     0,
			PacketLoss:  0,
			Jitter:      0,
			Bandwidth:   0,
			Stability:   1.0,
			LinkHealth:  1.0,
			Alive:       true,
			CheckedAt:   time.Now(),
		}

		// Run bandwidth probes if available
		for _, probe := range bwProbes {
			if bw, err := probe.ProbeBW(iface.ID); err == nil {
				health.Bandwidth = bw
				break
			}
		}

		im.hm.UpdateInterfaceHealth(iface.ID, health)
	}
}
