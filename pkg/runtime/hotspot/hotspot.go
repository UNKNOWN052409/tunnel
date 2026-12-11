package hotspot

import (
	"context"
	"fmt"
	"log"
	"math"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// HotspotManager — lifecycle and coordination
// ──────────────────────────────────────────────

// InterfaceHealthTimeBasis identifies the evidence used for freshness.
type InterfaceHealthTimeBasis string

const (
	InterfaceHealthTimeUnknown       InterfaceHealthTimeBasis = "unknown"
	InterfaceHealthTimeMeasurement   InterfaceHealthTimeBasis = "measurement"
	InterfaceHealthTimeCallerReceipt InterfaceHealthTimeBasis = "caller_receipt"
)

// InterfaceHealthReceipt keeps ingestion time distinct from measurement time.
// Health.CheckedAt is retained exactly as supplied by the caller or provider.
type InterfaceHealthReceipt struct {
	Health     InterfaceHealth          `json:"health"`
	ReceivedAt time.Time                `json:"received_at"`
	TimeBasis  InterfaceHealthTimeBasis `json:"time_basis"`
}

// HotspotManager is the top-level coordinator for the AHOE.
// It manages interface registry, overlay sessions, QoS scoring,
// session continuity, and integration with the CCF.
type HotspotManager struct {
	mu sync.RWMutex

	// Lifecycle
	phase     ManagerPhase
	startedAt time.Time
	stopCh    chan struct{}

	// Component registries
	interfaces  map[InterfaceID]*InterfaceInfo
	overlays    map[OverlayID]*OverlaySession
	ifaceHealth map[InterfaceID]*InterfaceHealth
	ifaceScores map[InterfaceID]float64 // cached recent scores

	// Separate locking permits freshness checks while the registry lock is held.
	healthReceiptsMu sync.RWMutex
	healthReceipts   map[InterfaceID]InterfaceHealthReceipt

	// Components (created by New)
	interfaceMgr *InterfaceManager
	continuity   *SessionContinuity

	// Configuration
	cfg    HotspotConfig
	policy ConnectivityPolicy
	logger LoggerFn

	// Event callback for observability
	onEvent func(OverlayEvent)

	// Metrics collector for observability pipeline (optional, nil-safe)
	metricsCol MetricsCollector

	// CCF integration
	cognitiveBus BusConnector

	// Thermal/power state
	thermalState ThermalState
	powerState   PowerState
}

// HotspotConfig configures the hotspot manager.
type HotspotConfig struct {
	CheckInterval    time.Duration // how often to re-evaluate interfaces
	MigrationTimeout time.Duration // max time for a migration
	HealthTTL        time.Duration // how long health data is valid
	MaxOverlays      int
	EnableThermal    bool
	EnablePower      bool
}

// DefaultHotspotConfig returns a sensible default configuration.
func DefaultHotspotConfig() HotspotConfig {
	return HotspotConfig{
		CheckInterval:    30 * time.Second,
		MigrationTimeout: 5 * time.Second,
		HealthTTL:        10 * time.Second,
		MaxOverlays:      1000,
		EnableThermal:    false,
		EnablePower:      false,
	}
}

// ManagerPhase tracks the hotspot manager lifecycle.
type ManagerPhase int8

const (
	PhaseNew ManagerPhase = iota
	PhaseStarting
	PhaseRunning
	PhaseStopping
	PhaseStopped
)

// LoggerFn is a logging callback.
type LoggerFn func(format string, args ...interface{})

// BusConnector abstracts CCF bus interaction for the hotspot.
type BusConnector interface {
	// PublishEvent sends an event to the CCF event bus.
	PublishEvent(eventType string, data interface{})
	// ReportHealth sends health data to the CCF telemetry bus.
	ReportHealth(data interface{})
}

// NewHotspotManager creates a new hotspot manager.
func NewHotspotManager(cfg HotspotConfig, policy ConnectivityPolicy, logger LoggerFn) *HotspotManager {
	if logger == nil {
		logger = func(format string, args ...interface{}) {
			log.Printf("[hotspot] "+format, args...)
		}
	}
	hm := &HotspotManager{
		phase:        PhaseNew,
		stopCh:       make(chan struct{}),
		interfaces:   make(map[InterfaceID]*InterfaceInfo),
		overlays:     make(map[OverlayID]*OverlaySession),
		ifaceHealth:  make(map[InterfaceID]*InterfaceHealth),
		ifaceScores:  make(map[InterfaceID]float64),
		healthReceipts: make(map[InterfaceID]InterfaceHealthReceipt),
		cfg:          cfg,
		policy:       policy,
		logger:       logger,
		thermalState: ThermalState{Status: SensorUnknown},
		powerState:   PowerState{Status: SensorUnknown, Source: PowerUnknown},
	}
	hm.interfaceMgr = newInterfaceManager(hm)
	hm.continuity = newSessionContinuity(hm)
	return hm
}

// Init initializes the hotspot manager. Must be called before Start.
func (hm *HotspotManager) Init(ctx context.Context) error {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if hm.phase != PhaseNew {
		return fmt.Errorf("hotspot: already initialized")
	}
	hm.phase = PhaseStarting
	hm.logger("hotspot manager initializing")
	return nil
}

// Start begins the hotstop manager's background evaluation loop.
func (hm *HotspotManager) Start(ctx context.Context) error {
	hm.mu.Lock()
	if hm.phase != PhaseStarting && hm.phase != PhaseNew {
		hm.mu.Unlock()
		return fmt.Errorf("hotspot: cannot start, phase=%d", hm.phase)
	}
	hm.phase = PhaseRunning
	hm.startedAt = time.Now()
	hm.mu.Unlock()

	hm.logger("hotspot manager started")

	// Start background evaluation loop
	go hm.evaluationLoop(ctx)

	return nil
}

// Stop terminates the hotspot manager.
func (hm *HotspotManager) Stop(ctx context.Context) error {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if hm.phase != PhaseRunning {
		return nil
	}
	hm.phase = PhaseStopping
	close(hm.stopCh)
	hm.phase = PhaseStopped
	hm.logger("hotspot manager stopped")
	return nil
}

// evaluationLoop periodically checks interface health and triggers
// route reevaluation.
func (hm *HotspotManager) evaluationLoop(ctx context.Context) {
	ticker := time.NewTicker(hm.cfg.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-hm.stopCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			hm.evaluateAll()
		}
	}
}

// evaluateAll checks all interfaces and decides if re-routing is needed.
func (hm *HotspotManager) evaluateAll() {
	hm.mu.RLock()
	if hm.phase != PhaseRunning {
		hm.mu.RUnlock()
		return
	}
	// Snapshot overlays and interfaces
	overlays := make([]*OverlaySession, 0, len(hm.overlays))
	for _, os := range hm.overlays {
		overlays = append(overlays, os)
	}
	ifaceIDs := make([]InterfaceID, 0, len(hm.interfaces))
	for id := range hm.interfaces {
		ifaceIDs = append(ifaceIDs, id)
	}
	hm.mu.RUnlock()

	// Score each overlay's active interface
	for _, os := range overlays {
		os.mu.RLock()
		activeID := os.ActiveOn
		qos := os.QoSClass
		os.mu.RUnlock()

		if activeID == "" {
			continue
		}

		// Get current health
		hm.mu.RLock()
		health, hasHealth := hm.ifaceHealth[activeID]
		hm.mu.RUnlock()

		if !hasHealth || !hm.hasCurrentInterfaceHealth(health, time.Now()) {
			continue // Missing sensor evidence is neither an up nor a down observation.
		}
		if !health.Alive {
			hm.logger("overlay %s: active interface %s is down, triggering recovery", os.ID, activeID)
			if mc := hm.metricsCol; mc != nil {
				mc.HotspotFailuresInc()
			}
			hm.triggerRecovery(os.ID, activeID, "interface_lost")
			continue
		}

		// Check if active interface still meets QoS requirements
		if !hm.meetsQoS(qos, health) {
			hm.logger("overlay %s: active interface %s no longer meets QoS requirements", os.ID, activeID)
			hm.mu.RLock()
			sc := hm.ifaceScores[activeID]
			hm.mu.RUnlock()
			if sc < 0.3 {
				if mc := hm.metricsCol; mc != nil {
					mc.HotspotFailuresInc()
				}
			}
			hm.triggerRecovery(os.ID, activeID, "qos_degraded")
		}
	}

	// Push gauge metrics after evaluation cycle
	if mc := hm.metricsCol; mc != nil {
		hm.mu.RLock()
		mc.HotspotOverlayCount(len(hm.overlays))
		active := 0
		now := time.Now()
		for _, health := range hm.ifaceHealth {
			if hm.hasCurrentInterfaceHealth(health, now) && health.Alive {
				active++
			}
		}
		mc.HotspotActiveInterfaces(active)
		hm.mu.RUnlock()
	}
}

// meetsQoS checks if interface health meets QoS requirements.
func (hm *HotspotManager) meetsQoS(qos QoSClass, health *InterfaceHealth) bool {
	if !hm.hasCurrentInterfaceHealth(health, time.Now()) || !health.Alive {
		return false
	}
	switch qos {
	case QoSRealTime:
		return health.Latency < 50*time.Millisecond &&
			health.PacketLoss < 0.01 &&
			health.Bandwidth > 5.0
	case QoSInteractive:
		return health.Latency < 200*time.Millisecond &&
			health.PacketLoss < 0.05 &&
			health.Bandwidth > 1.0
	case QoSStreaming:
		return health.Bandwidth > 10.0 &&
			health.PacketLoss < 0.03
	case QSGBulk:
		return health.Bandwidth > 0.5
	case QSBBestEffort:
		return health.Alive
	default:
		return health.Alive
	}
}

// hasCurrentInterfaceHealth requires a valid complete observation within HealthTTL.
func (hm *HotspotManager) hasCurrentInterfaceHealth(health *InterfaceHealth, now time.Time) bool {
	if interfaceSensorStatus(health) != SensorObserved || interfaceHealthValidationError(health) != "" {
		return false
	}
	observedAt := health.CheckedAt
	if observedAt.IsZero() {
		receipt, ok := hm.GetInterfaceHealthReceipt(health.InterfaceID)
		if !ok || receipt.TimeBasis != InterfaceHealthTimeCallerReceipt || receipt.Health != *health {
			return false
		}
		observedAt = receipt.ReceivedAt
	}
	return !observedAt.IsZero() && !observedAt.After(now) && now.Sub(observedAt) <= hm.cfg.HealthTTL
}

func interfaceHealthValidationError(health *InterfaceHealth) string {
	if health.Latency < 0 {
		return "hotspot: invalid negative latency"
	}
	if health.Jitter < 0 {
		return "hotspot: invalid negative jitter"
	}
	if math.IsNaN(health.Bandwidth) || math.IsInf(health.Bandwidth, 0) || health.Bandwidth < 0 {
		return "hotspot: invalid bandwidth"
	}
	for _, fraction := range [...]struct {
		name  string
		value float64
	}{
		{name: "packet loss", value: health.PacketLoss},
		{name: "stability", value: health.Stability},
		{name: "link health", value: health.LinkHealth},
		{name: "congestion", value: health.Congestion},
	} {
		if math.IsNaN(fraction.value) || math.IsInf(fraction.value, 0) || fraction.value < 0 || fraction.value > 1 {
			return "hotspot: invalid " + fraction.name
		}
	}
	return ""
}

// triggerRecovery initiates session recovery for an overlay.
func (hm *HotspotManager) triggerRecovery(id OverlayID, lostInterface InterfaceID, reason string) {
	hm.continuity.HandleInterfaceLost(id, lostInterface, reason)
}

// ──────────────────────────────────────────────
// Interface registry operations
// ──────────────────────────────────────────────

// RegisterInterface adds a network interface to the manager.
func (hm *HotspotManager) RegisterInterface(info InterfaceInfo) error {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if _, exists := hm.interfaces[info.ID]; exists {
		return ErrInterfaceExists
	}
	now := time.Now()
	info.AddedAt = now
	hm.interfaces[info.ID] = &info
	hm.ifaceHealth[info.ID] = &InterfaceHealth{
		InterfaceID: info.ID,
		Status:      SensorUnknown,
		Source:      "registration",
		Error:       "interface health has not been observed",
	}
	delete(hm.ifaceScores, info.ID)
	hm.healthReceiptsMu.Lock()
	delete(hm.healthReceipts, info.ID)
	hm.healthReceiptsMu.Unlock()

	hm.fireEvent(OverlayEvent{
		Type:      EventInterfaceAdded,
		Reason:    "interface registered",
		Timestamp: now,
		Details: map[string]string{
			"interface": string(info.ID),
			"name":      info.Name,
			"type":      info.Type.String(),
		},
	})
	return nil
}

// UnregisterInterface removes a network interface.
func (hm *HotspotManager) UnregisterInterface(id InterfaceID) error {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if _, exists := hm.interfaces[id]; !exists {
		return ErrInterfaceNotFound
	}
	delete(hm.interfaces, id)
	delete(hm.ifaceHealth, id)
	delete(hm.ifaceScores, id)
	hm.healthReceiptsMu.Lock()
	delete(hm.healthReceipts, id)
	hm.healthReceiptsMu.Unlock()

	hm.fireEvent(OverlayEvent{
		Type:      EventInterfaceRemoved,
		Reason:    "interface unregistered",
		Timestamp: time.Now(),
		Details: map[string]string{
			"interface": string(id),
		},
	})
	return nil
}

// ListInterfaces returns registered interfaces.
func (hm *HotspotManager) ListInterfaces() []InterfaceInfo {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	result := make([]InterfaceInfo, 0, len(hm.interfaces))
	for _, info := range hm.interfaces {
		result = append(result, *info)
	}
	return result
}

// GetInterface returns info for a specific interface.
func (hm *HotspotManager) GetInterface(id InterfaceID) (*InterfaceInfo, bool) {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	info, ok := hm.interfaces[id]
	if !ok {
		return nil, false
	}
	return info, true
}

// UpdateInterfaceHealth updates health data for an interface.
// An explicit complete observation with no source and no CheckedAt is a caller
// observation received now. Its receipt time may bound freshness, but is never
// written into CheckedAt. Named providers must supply their measurement time.
func (hm *HotspotManager) UpdateInterfaceHealth(id InterfaceID, health InterfaceHealth) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	receivedAt := time.Now()
	callerObservation := health.Source == "" && health.CheckedAt.IsZero()
	health.InterfaceID = id
	health.Status = interfaceSensorStatus(&health)
	if health.Source == "" {
		health.Source = "caller"
	}
	if invalid := interfaceHealthValidationError(&health); invalid != "" {
		if health.Error != "" {
			invalid = health.Error + "; " + invalid
		}
		health = InterfaceHealth{
			InterfaceID: id,
			Status:      SensorError,
			Source:      health.Source,
			CheckedAt:   health.CheckedAt,
			Error:       invalid,
		}
	}
	timeBasis := InterfaceHealthTimeUnknown
	if health.Status == SensorObserved {
		if !health.CheckedAt.IsZero() {
			timeBasis = InterfaceHealthTimeMeasurement
		} else if callerObservation {
			timeBasis = InterfaceHealthTimeCallerReceipt
		}
	}
	hm.ifaceHealth[id] = &health
	hm.healthReceiptsMu.Lock()
	hm.healthReceipts[id] = InterfaceHealthReceipt{Health: health, ReceivedAt: receivedAt, TimeBasis: timeBasis}
	hm.healthReceiptsMu.Unlock()
	delete(hm.ifaceScores, id)
}

// GetInterfaceHealthReceipt returns the last update and its ingestion provenance.
// The returned health and receipt form one immutable value snapshot.
func (hm *HotspotManager) GetInterfaceHealthReceipt(id InterfaceID) (InterfaceHealthReceipt, bool) {
	hm.healthReceiptsMu.RLock()
	defer hm.healthReceiptsMu.RUnlock()
	receipt, ok := hm.healthReceipts[id]
	return receipt, ok
}

// GetInterfaceHealth returns current health for an interface.
func (hm *HotspotManager) GetInterfaceHealth(id InterfaceID) (*InterfaceHealth, bool) {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	h, ok := hm.ifaceHealth[id]
	if !ok {
		return nil, false
	}
	copy := *h
	return &copy, true
}

// ──────────────────────────────────────────────
// Overlay session registry
// ──────────────────────────────────────────────

// CreateOverlay creates a new overlay session.
func (hm *HotspotManager) CreateOverlay(id OverlayID, qos QoSClass, remote string) (*OverlaySession, error) {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if len(hm.overlays) >= hm.cfg.MaxOverlays {
		return nil, fmt.Errorf("hotspot: max overlays (%d) reached", hm.cfg.MaxOverlays)
	}
	if _, exists := hm.overlays[id]; exists {
		return nil, ErrOverlayExists
	}

	os := NewOverlaySession(id, qos, remote)
	os.State = OverlayActive
	hm.overlays[id] = os

	hm.fireEvent(OverlayEvent{
		Type:      EventOverlayCreated,
		OverlayID: id,
		Reason:    "overlay session created",
		Timestamp: time.Now(),
	})
	return os, nil
}

// GetOverlay returns an overlay session.
func (hm *HotspotManager) GetOverlay(id OverlayID) (*OverlaySession, bool) {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	os, ok := hm.overlays[id]
	if !ok {
		return nil, false
	}
	return os, true
}

// RemoveOverlay removes an overlay session.
func (hm *HotspotManager) RemoveOverlay(id OverlayID) error {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	os, exists := hm.overlays[id]
	if !exists {
		return ErrOverlayNotFound
	}
	os.mu.Lock()
	os.State = OverlayClosed
	close(os.stopCh)
	os.mu.Unlock()
	delete(hm.overlays, id)

	hm.fireEvent(OverlayEvent{
		Type:      EventOverlayClosed,
		OverlayID: id,
		Reason:    "overlay session removed",
		Timestamp: time.Now(),
	})
	return nil
}

// ListOverlays returns all active overlay sessions.
func (hm *HotspotManager) ListOverlays() []*OverlaySession {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	result := make([]*OverlaySession, 0, len(hm.overlays))
	for _, os := range hm.overlays {
		result = append(result, os)
	}
	return result
}

// OverlayCount returns the number of active overlay sessions.
func (hm *HotspotManager) OverlayCount() int {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return len(hm.overlays)
}

// ──────────────────────────────────────────────
// Configuration
// ──────────────────────────────────────────────

// SetPolicy updates the connectivity policy.
func (hm *HotspotManager) SetPolicy(p ConnectivityPolicy) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.policy = p
}

// GetPolicy returns the current connectivity policy.
func (hm *HotspotManager) GetPolicy() ConnectivityPolicy {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return hm.policy
}

// SetBusConnector sets the CCF bus connector.
func (hm *HotspotManager) SetBusConnector(bc BusConnector) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.cognitiveBus = bc
}

// MetricsCollector is the minimal interface the hotspot requires for
// pushing overlay metrics into the runtime observability pipeline.
// This is a local interface to avoid circular imports.
type MetricsCollector interface {
	HotspotOverlayCount(n int)
	HotspotActiveInterfaces(n int)
	HotspotSwitchesInc()
	HotspotFailuresInc()
}

// SetMetricsCollector sets the optional metrics collector for pushing
// hotspot overlay metrics into the runtime's observability pipeline.
func (hm *HotspotManager) SetMetricsCollector(mc MetricsCollector) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.metricsCol = mc
}

// SetEventHandler sets the observability event handler.
func (hm *HotspotManager) SetEventHandler(fn func(OverlayEvent)) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	hm.onEvent = fn
}

// ──────────────────────────────────────────────
// Event firing
// ──────────────────────────────────────────────

func (hm *HotspotManager) fireEvent(evt OverlayEvent) {
	fn := hm.onEvent
	bus := hm.cognitiveBus
	mc := hm.metricsCol
	if fn != nil {
		fn(evt)
	}
	if bus != nil {
		bus.PublishEvent(evt.Type, evt)
	}
	// Update metrics if collector is set
	if mc != nil {
		switch evt.Type {
		case EventOverlayCreated, EventOverlayMigrated:
			mc.HotspotOverlayCount(len(hm.overlays))
		case EventOverlayClosed:
			mc.HotspotOverlayCount(len(hm.overlays))
		}
	}
}

// ──────────────────────────────────────────────
// Health and status
// ──────────────────────────────────────────────

// Health returns composite health for all overlays.
func (hm *HotspotManager) Health() []OverlayHealth {
	hm.mu.RLock()
	defer hm.mu.RUnlock()

	result := make([]OverlayHealth, 0, len(hm.overlays))
	for _, os := range hm.overlays {
		os.mu.RLock()
		health := OverlayHealth{
			ID:          os.ID,
			State:       os.State,
			ActiveOn:    os.ActiveOn,
			Uptime:      time.Since(os.CreatedAt),
			Migrations:  os.migrationCount,
			Status:      SensorUnknown,
			ScoreStatus: SensorUnknown,
			Error:       "active interface health has not been observed",
		}
		os.mu.RUnlock()

		// Get active interface health
		if h, ok := hm.ifaceHealth[health.ActiveOn]; ok && h != nil {
			health.Status = interfaceSensorStatus(h)
			health.Source = h.Source
			health.Error = h.Error
			health.CheckedAt = h.CheckedAt
			health.Latency = h.Latency
			health.PacketLoss = h.PacketLoss
			health.Bandwidth = h.Bandwidth
		}
		if score, ok := hm.ifaceScores[health.ActiveOn]; ok && health.Status == SensorObserved {
			health.CurrentScore = score
			health.ScoreStatus = SensorObserved
		}
		result = append(result, health)
	}
	return result
}

// InterfaceCount returns the number of registered interfaces.
func (hm *HotspotManager) InterfaceCount() int {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return len(hm.interfaces)
}

// Phase returns the current lifecycle phase.
func (hm *HotspotManager) Phase() ManagerPhase {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return hm.phase
}

// InterfaceManager returns the interface manager.
func (hm *HotspotManager) InterfaceManager() *InterfaceManager {
	return hm.interfaceMgr
}

// SessionContinuity returns the session continuity engine.
func (hm *HotspotManager) SessionContinuity() *SessionContinuity {
	return hm.continuity
}

// UpdateThermalState updates the current thermal state.
func (hm *HotspotManager) UpdateThermalState(ts ThermalState) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	if ts.Status == "" {
		ts.Status = SensorUnknown
	}
	if ts.Error != "" && ts.Status == SensorObserved {
		ts.Status = SensorError
	}
	if ts.Source == "" {
		ts.Source = "caller"
	}
	hm.thermalState = ts
}

// UpdatePowerState updates the current power state.
func (hm *HotspotManager) UpdatePowerState(ps PowerState) {
	hm.mu.Lock()
	defer hm.mu.Unlock()
	if ps.Status == "" {
		ps.Status = SensorUnknown
	}
	if ps.Error != "" && ps.Status == SensorObserved {
		ps.Status = SensorError
	}
	if ps.SourceName == "" {
		ps.SourceName = "caller"
	}
	hm.powerState = ps
}

// ThermalState returns the current thermal state.
func (hm *HotspotManager) ThermalState() ThermalState {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return hm.thermalState
}

// PowerState returns the current power state.
func (hm *HotspotManager) PowerState() PowerState {
	hm.mu.RLock()
	defer hm.mu.RUnlock()
	return hm.powerState
}
