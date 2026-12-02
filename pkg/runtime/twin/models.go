package twin

import (
	"sync"
)

// ──────────────────────────────────────────────
// LinkModel — network link state
// ──────────────────────────────────────────────

// LinkModel represents the state of a network link (interface connection).
type LinkModel struct {
	mu sync.RWMutex

	EntityID   NodeID
	Latency    float64 `json:"latency_ms"`
	Jitter     float64 `json:"jitter_ms"`
	PacketLoss float64 `json:"packet_loss"` // 0.0-1.0
	Bandwidth  float64 `json:"bandwidth_mbps"`
	Signal     float64 `json:"signal_quality"` // 0.0-1.0
	Congestion float64 `json:"congestion"`     // 0.0-1.0
	Saturation float64 `json:"saturation"`     // 0.0-1.0
	Confidence Confidence
}

// Snapshot returns a point-in-time copy of the link model.
func (lm *LinkModel) Snapshot() map[string]float64 {
	lm.mu.RLock()
	defer lm.mu.RUnlock()
	return map[string]float64{
		"latency_ms":     lm.Latency,
		"jitter_ms":      lm.Jitter,
		"packet_loss":    lm.PacketLoss,
		"bandwidth_mbps": lm.Bandwidth,
		"signal_quality": lm.Signal,
		"congestion":     lm.Congestion,
		"saturation":     lm.Saturation,
	}
}

// ──────────────────────────────────────────────
// FlowModel — per-flow state
// ──────────────────────────────────────────────

// FlowClass categorizes the type of data flow.
type FlowClass string

const (
	FlowRealTime    FlowClass = "realtime"
	FlowInteractive FlowClass = "interactive"
	FlowStreaming   FlowClass = "streaming"
	FlowBulk        FlowClass = "bulk"
	FlowBestEffort  FlowClass = "best_effort"
)

// FlowModel represents the state of a data flow.
type FlowModel struct {
	mu sync.RWMutex

	EntityID         NodeID
	FlowClass        FlowClass
	Bitrate          float64 `json:"bitrate_mbps"`
	Goodput          float64 `json:"goodput_mbps"`
	Latency          float64 `json:"latency_ms"`
	Jitter           float64 `json:"jitter_ms"`
	PacketLoss       float64 `json:"packet_loss"`
	Retransmits      float64 `json:"retransmit_count"`
	WindowSize       float64 `json:"window_size"`
	CongestionWindow float64 `json:"congestion_window"`
	RTTEstimate      float64 `json:"rtt_estimate_ms"`
	Confidence       Confidence
}

// Snapshot returns a point-in-time copy of the flow model.
func (fm *FlowModel) Snapshot() map[string]float64 {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return map[string]float64{
		"bitrate_mbps":      fm.Bitrate,
		"goodput_mbps":      fm.Goodput,
		"latency_ms":        fm.Latency,
		"jitter_ms":         fm.Jitter,
		"packet_loss":       fm.PacketLoss,
		"retransmit_count":  fm.Retransmits,
		"window_size":       fm.WindowSize,
		"congestion_window": fm.CongestionWindow,
		"rtt_estimate_ms":   fm.RTTEstimate,
	}
}

// ──────────────────────────────────────────────
// SessionModel — tunnel/overlay session state
// ──────────────────────────────────────────────

// SessionState captures the lifecycle state of a session.
type SessionState string

const (
	SessionCreating   SessionState = "creating"
	SessionActive     SessionState = "active"
	SessionMigrating  SessionState = "migrating"
	SessionDegraded   SessionState = "degraded"
	SessionRecovering SessionState = "recovering"
	SessionClosed     SessionState = "closed"
	SessionFailed     SessionState = "failed"
)

// SessionModel represents the state of a tunnel or overlay session.
type SessionModel struct {
	mu sync.RWMutex

	EntityID    NodeID
	State       SessionState
	ActiveOn    NodeID  // interface ID the session is on
	Uptime      float64 `json:"uptime_seconds"`
	Migrations  float64 `json:"migration_count"`
	Recoveries  float64 `json:"recovery_count"`
	Failures    float64 `json:"failure_count"`
	HealthScore float64 `json:"health_score"` // 0.0-1.0
	Confidence  Confidence
}

// Snapshot returns a point-in-time copy of the session model.
func (sm *SessionModel) Snapshot() map[string]float64 {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return map[string]float64{
		"uptime_seconds":  sm.Uptime,
		"migration_count": sm.Migrations,
		"recovery_count":  sm.Recoveries,
		"failure_count":   sm.Failures,
		"health_score":    sm.HealthScore,
	}
}

// ──────────────────────────────────────────────
// TransportModel — transport protocol state
// ──────────────────────────────────────────────

// TransportProtocol identifies the transport type.
type TransportProtocol string

const (
	TransportTCP  TransportProtocol = "tcp"
	TransportUDP  TransportProtocol = "udp"
	TransportQUIC TransportProtocol = "quic"
	TransportDTLS TransportProtocol = "dtls"
)

// TransportModel represents the state of a transport protocol connection.
type TransportModel struct {
	mu sync.RWMutex

	EntityID    NodeID
	Protocol    TransportProtocol
	State       string  // "connected", "disconnected", "connecting", "closing"
	SentBytes   float64 `json:"bytes_sent"`
	RecvBytes   float64 `json:"bytes_received"`
	SentPkts    float64 `json:"packets_sent"`
	RecvPkts    float64 `json:"packets_received"`
	Retransmits float64 `json:"retransmit_count"`
	RTT         float64 `json:"rtt_ms"`
	RTTVar      float64 `json:"rtt_variance_ms"`
	CWND        float64 `json:"congestion_window"`
	SSTHRESH    float64 `json:"ssthresh"`
	Confidence  Confidence
}

// Snapshot returns a point-in-time copy of the transport model.
func (tm *TransportModel) Snapshot() map[string]float64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return map[string]float64{
		"bytes_sent":        tm.SentBytes,
		"bytes_received":    tm.RecvBytes,
		"packets_sent":      tm.SentPkts,
		"packets_received":  tm.RecvPkts,
		"retransmit_count":  tm.Retransmits,
		"rtt_ms":            tm.RTT,
		"rtt_variance_ms":   tm.RTTVar,
		"congestion_window": tm.CWND,
		"ssthresh":          tm.SSTHRESH,
	}
}

// ──────────────────────────────────────────────
// OverlayModel — overlay network topology state
// ──────────────────────────────────────────────

// OverlayModel represents the state of an overlay connection or network.
type OverlayModel struct {
	mu sync.RWMutex

	EntityID    NodeID
	State       string  // "active", "migrating", "degraded", "closed"
	Members     float64 `json:"member_count"`
	ActivePaths float64 `json:"active_paths"`
	Latency     float64 `json:"overlay_latency_ms"`
	Bandwidth   float64 `json:"overlay_bandwidth_mbps"`
	EncOverhead float64 `json:"encryption_overhead"` // 0.0-1.0
	Confidence  Confidence
}

// Snapshot returns a point-in-time copy of the overlay model.
func (om *OverlayModel) Snapshot() map[string]float64 {
	om.mu.RLock()
	defer om.mu.RUnlock()
	return map[string]float64{
		"member_count":           om.Members,
		"active_paths":           om.ActivePaths,
		"overlay_latency_ms":     om.Latency,
		"overlay_bandwidth_mbps": om.Bandwidth,
		"encryption_overhead":    om.EncOverhead,
	}
}

// ──────────────────────────────────────────────
// ResourceModel — system resource state
// ──────────────────────────────────────────────

// ResourceModel represents system resource usage related to networking.
type ResourceModel struct {
	mu sync.RWMutex

	EntityID     NodeID
	CPUUsage     float64 `json:"cpu_usage"`    // 0.0-1.0
	MemoryUsage  float64 `json:"memory_usage"` // 0.0-1.0
	QueueDepth   float64 `json:"queue_depth"`
	RetryCount   float64 `json:"retry_count"`
	ThermalLoad  float64 `json:"thermal_load"`      // 0.0-1.0 (normalized temperature)
	PowerConsump float64 `json:"power_consumption"` // 0.0-1.0
	ThermalThrot float64 `json:"thermal_throttle"`  // 0.0-1.0
	Confidence   Confidence
}

// Snapshot returns a point-in-time copy of the resource model.
func (rm *ResourceModel) Snapshot() map[string]float64 {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	return map[string]float64{
		"cpu_usage":         rm.CPUUsage,
		"memory_usage":      rm.MemoryUsage,
		"queue_depth":       rm.QueueDepth,
		"retry_count":       rm.RetryCount,
		"thermal_load":      rm.ThermalLoad,
		"power_consumption": rm.PowerConsump,
		"thermal_throttle":  rm.ThermalThrot,
	}
}

// ──────────────────────────────────────────────
// CapabilityModel — interface capability state
// ──────────────────────────────────────────────

// CapabilityModel represents the capabilities of a network interface or entity.
type CapabilityModel struct {
	mu sync.RWMutex

	EntityID      NodeID
	MaxBandwidth  float64 `json:"max_bandwidth_mbps"`
	MinLatency    float64 `json:"min_latency_ms"`
	SupportQoS    float64 `json:"supports_qos"`   // 0 or 1
	SupportIPv6   float64 `json:"supports_ipv6"`  // 0 or 1
	SupportVPN    float64 `json:"supports_vpn"`   // 0 or 1
	SupportMIMO   float64 `json:"supports_mimo"`  // 0 or 1
	SecurityLevel float64 `json:"security_level"` // 0.0-1.0
	Confidence    Confidence
}

// Snapshot returns a point-in-time copy of the capability model.
func (cm *CapabilityModel) Snapshot() map[string]float64 {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return map[string]float64{
		"max_bandwidth_mbps": cm.MaxBandwidth,
		"min_latency_ms":     cm.MinLatency,
		"supports_qos":       cm.SupportQoS,
		"supports_ipv6":      cm.SupportIPv6,
		"supports_vpn":       cm.SupportVPN,
		"supports_mimo":      cm.SupportMIMO,
		"security_level":     cm.SecurityLevel,
	}
}

// ──────────────────────────────────────────────
// ModelFactory — convenience for creating model instances
// ──────────────────────────────────────────────

// ModelFactory provides methods to create and register model instances
// in the DigitalTwinEngine.
type ModelFactory struct {
	engine *DigitalTwinEngine
}

// NewModelFactory creates a ModelFactory.
func NewModelFactory(engine *DigitalTwinEngine) *ModelFactory {
	return &ModelFactory{engine: engine}
}

// RegisterLinkModel creates and registers a link model.
func (mf *ModelFactory) RegisterLinkModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityInterface, ModelLink, nil)
}

// RegisterFlowModel creates and registers a flow model.
func (mf *ModelFactory) RegisterFlowModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityFlow, ModelFlow, nil)
}

// RegisterSessionModel creates and registers a session model.
func (mf *ModelFactory) RegisterSessionModel(id NodeID) {
	mf.engine.RegisterModel(id, EntitySession, ModelSession, nil)
}

// RegisterTransportModel creates and registers a transport model.
func (mf *ModelFactory) RegisterTransportModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityTransport, ModelTransport, nil)
}

// RegisterOverlayModel creates and registers an overlay model.
func (mf *ModelFactory) RegisterOverlayModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityOverlay, ModelOverlay, nil)
}

// RegisterResourceModel creates and registers a resource model.
func (mf *ModelFactory) RegisterResourceModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityResource, ModelResource, nil)
}

// RegisterCapabilityModel creates and registers a capability model.
func (mf *ModelFactory) RegisterCapabilityModel(id NodeID) {
	mf.engine.RegisterModel(id, EntityCapability, ModelCapability, nil)
}

// Ensure sort is used.
