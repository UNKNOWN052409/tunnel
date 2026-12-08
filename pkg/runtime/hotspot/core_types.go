package hotspot

import (
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Core type definitions for the AHOE
// ──────────────────────────────────────────────

// OverlayID uniquely identifies an overlay session.
type OverlayID string

// OverlayState represents the lifecycle state of an overlay session.
type OverlayState int8

const (
	OverlayNew          OverlayState = 0
	OverlayInitializing OverlayState = 1
	OverlayActive       OverlayState = 2
	OverlayMigrating    OverlayState = 3
	OverlayRecovering   OverlayState = 4
	OverlayDegraded     OverlayState = 5
	OverlayClosing      OverlayState = 6
	OverlayClosed       OverlayState = 7
)

func (s OverlayState) String() string {
	switch s {
	case OverlayNew:
		return "new"
	case OverlayInitializing:
		return "initializing"
	case OverlayActive:
		return "active"
	case OverlayMigrating:
		return "migrating"
	case OverlayRecovering:
		return "recovering"
	case OverlayDegraded:
		return "degraded"
	case OverlayClosing:
		return "closing"
	case OverlayClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// InterfaceType classifies a physical network interface.
type InterfaceType int8

const (
	InterfaceWiFi InterfaceType = iota
	InterfaceEthernet
	InterfaceMobileHotspot
	InterfaceUSBTethering
	InterfaceLoopback
	InterfaceOther
)

func (t InterfaceType) String() string {
	switch t {
	case InterfaceWiFi:
		return "wifi"
	case InterfaceEthernet:
		return "ethernet"
	case InterfaceMobileHotspot:
		return "mobile_hotspot"
	case InterfaceUSBTethering:
		return "usb_tethering"
	case InterfaceLoopback:
		return "loopback"
	default:
		return "other"
	}
}

// InterfaceID uniquely identifies a network interface.
type InterfaceID string

// InterfaceInfo describes a physical network interface.
type InterfaceInfo struct {
	ID        InterfaceID   `json:"id"`
	Type      InterfaceType `json:"type"`
	Name      string        `json:"name"`
	Available bool          `json:"available"`
	Priority  int           `json:"priority"`   // lower = preferred
	Cost      float64       `json:"cost"`       // 0.0 (free) to 1.0 (expensive)
	PowerCost float64       `json:"power_cost"` // 0.0 (low) to 1.0 (high drain)
	AddedAt   time.Time     `json:"added_at"`
}

// SensorStatus distinguishes an observation from missing or failed sensor data.
type SensorStatus string

const (
	SensorUnknown     SensorStatus = "unknown"
	SensorObserved    SensorStatus = "observed"
	SensorUnsupported SensorStatus = "unsupported"
	SensorError       SensorStatus = "error"
)

// InterfaceHealth describes current interface conditions.
// SensorObserved asserts coverage of the whole health vector, including valid zeros.
// Omitted status is unknown; a bandwidth-only probe is insufficient.
type InterfaceHealth struct {
	Status      SensorStatus  `json:"status"`
	Source      string        `json:"source,omitempty"`
	InterfaceID InterfaceID   `json:"interface_id"`
	Latency     time.Duration `json:"latency"`
	PacketLoss  float64       `json:"packet_loss"` // 0.0-1.0
	Jitter      time.Duration `json:"jitter"`
	Bandwidth   float64       `json:"bandwidth"`   // Mbps
	Stability   float64       `json:"stability"`   // 0.0-1.0 (link up time ratio)
	LinkHealth  float64       `json:"link_health"` // 0.0-1.0 composite
	Congestion  float64       `json:"congestion"`  // 0.0-1.0
	CheckedAt   time.Time     `json:"checked_at"`
	Alive       bool          `json:"alive"`
	Error       string        `json:"error,omitempty"`
}

func interfaceSensorStatus(h *InterfaceHealth) SensorStatus {
	if h == nil {
		return SensorUnknown
	}
	if h.Error != "" && h.Status != SensorUnsupported && h.Status != SensorUnknown {
		return SensorError
	}
	switch h.Status {
	case SensorUnknown, SensorObserved, SensorUnsupported, SensorError:
		return h.Status
	}
	return SensorUnknown
}

// QoSClass categorizes overlay session quality requirements.
type QoSClass int8

const (
	QoSRealTime    QoSClass = iota // latency-sensitive (VoIP, gaming)
	QoSInteractive                 // responsive (web browsing, SSH)
	QoSStreaming                   // bandwidth-sensitive (video, large transfers)
	QSGBulk                        // non-interactive (background sync, updates)
	QSBBestEffort                  // no guarantees
)

func (c QoSClass) String() string {
	switch c {
	case QoSRealTime:
		return "realtime"
	case QoSInteractive:
		return "interactive"
	case QoSStreaming:
		return "streaming"
	case QSGBulk:
		return "bulk"
	case QSBBestEffort:
		return "best_effort"
	default:
		return "unknown"
	}
}

// ConnectivityPolicy defines criteria for interface selection.
type ConnectivityPolicy struct {
	PreferPerformance   bool            `json:"prefer_performance"`
	PreferReliability   bool            `json:"prefer_reliability"`
	PreferLowPower      bool            `json:"prefer_low_power"`
	PreferLowCost       bool            `json:"prefer_low_cost"`
	MinLatency          time.Duration   `json:"min_latency"`
	MaxLatency          time.Duration   `json:"max_latency"`
	MaxPacketLoss       float64         `json:"max_packet_loss"`
	MinBandwidth        float64         `json:"min_bandwidth"` // Mbps
	PreferredInterfaces []InterfaceType `json:"preferred_interfaces,omitempty"`
	BlockedInterfaces   []InterfaceType `json:"blocked_interfaces,omitempty"`
}

// DefaultConnectivityPolicy returns a sensible default policy.
func DefaultConnectivityPolicy() ConnectivityPolicy {
	return ConnectivityPolicy{
		PreferPerformance: true,
		PreferReliability: true,
		MinBandwidth:      1.0, // 1 Mbps minimum
		MaxLatency:        500 * time.Millisecond,
		MaxPacketLoss:     0.1,
	}
}

// ──────────────────────────────────────────────
// OverlaySession — the core abstraction
// ──────────────────────────────────────────────

// OverlaySession represents a virtual session that persists across
// physical interface changes. It wraps tunnel sessions with mobility.
type OverlaySession struct {
	mu sync.RWMutex

	ID         OverlayID    `json:"id"`
	State      OverlayState `json:"state"`
	QoSClass   QoSClass     `json:"qos_class"`
	ActiveOn   InterfaceID  `json:"active_on"`
	CreatedAt  time.Time    `json:"created_at"`
	LastActive time.Time    `json:"last_active"`

	// Session metadata for continuity
	RemotePeer string            `json:"remote_peer,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`

	// Internal tracking
	migrationCount int
	currentScore   float64
	stopCh         chan struct{}
}

// NewOverlaySession creates a new overlay session.
func NewOverlaySession(id OverlayID, qos QoSClass, remote string) *OverlaySession {
	return &OverlaySession{
		ID:         id,
		State:      OverlayNew,
		QoSClass:   qos,
		CreatedAt:  time.Now(),
		LastActive: time.Now(),
		RemotePeer: remote,
		Labels:     make(map[string]string),
		stopCh:     make(chan struct{}),
	}
}

// Snapshot returns a copy of the session state for inspection.
func (os *OverlaySession) Snapshot() *OverlaySession {
	os.mu.RLock()
	defer os.mu.RUnlock()
	return &OverlaySession{
		ID:             os.ID,
		State:          os.State,
		QoSClass:       os.QoSClass,
		ActiveOn:       os.ActiveOn,
		CreatedAt:      os.CreatedAt,
		LastActive:     os.LastActive,
		RemotePeer:     os.RemotePeer,
		Labels:         copyMap(os.Labels),
		migrationCount: os.migrationCount,
		currentScore:   os.currentScore,
	}
}

func copyMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// ──────────────────────────────────────────────
// Overlay health
// ──────────────────────────────────────────────

// OverlayHealth describes the operational status of an overlay session.
type OverlayHealth struct {
	Status       SensorStatus  `json:"status"`
	ScoreStatus  SensorStatus  `json:"score_status"`
	Source       string        `json:"source,omitempty"`
	ID           OverlayID     `json:"id"`
	State        OverlayState  `json:"state"`
	ActiveOn     InterfaceID   `json:"active_on"`
	CurrentScore float64       `json:"current_score"` // 0.0-1.0
	Latency      time.Duration `json:"latency"`
	PacketLoss   float64       `json:"packet_loss"`
	Bandwidth    float64       `json:"bandwidth"`
	Uptime       time.Duration `json:"uptime"`
	Migrations   int           `json:"migrations"`
	Error        string        `json:"error,omitempty"`
	CheckedAt    time.Time     `json:"checked_at"`
}

// ──────────────────────────────────────────────
// Overlay recovery events for observability
// ──────────────────────────────────────────────

// OverlayEvent describes an event in the overlay layer.
type OverlayEvent struct {
	Type      string            `json:"type"`
	OverlayID OverlayID         `json:"overlay_id"`
	From      InterfaceID       `json:"from_interface,omitempty"`
	To        InterfaceID       `json:"to_interface,omitempty"`
	Reason    string            `json:"reason"`
	Timestamp time.Time         `json:"timestamp"`
	Details   map[string]string `json:"details,omitempty"`
}

// OverlayEvent types
const (
	EventInterfaceAdded   = "interface.added"
	EventInterfaceRemoved = "interface.removed"
	EventInterfaceLost    = "interface.lost"
	EventOverlayCreated   = "overlay.created"
	EventOverlayMigrated  = "overlay.migrated"
	EventOverlayRecovered = "overlay.recovered"
	EventOverlayClosed    = "overlay.closed"
	EventQoSChanged       = "qos.changed"
	EventRouteChanged     = "route.changed"
	EventBandwidthUpdated = "bandwidth.updated"
	EventThermalEvent     = "thermal.event"
	EventPowerEvent       = "power.event"
	EventPolicyApplied    = "policy.applied"
)

// ──────────────────────────────────────────────
// Scoring structures
// ──────────────────────────────────────────────

// InterfaceScore is the scored evaluation of a single interface for a session.
type InterfaceScore struct {
	Status      SensorStatus `json:"status"`
	InterfaceID InterfaceID  `json:"interface_id"`
	Total       float64      `json:"total"`   // composite score 0.0-1.0
	Latency     float64      `json:"latency"` // 0.0-1.0 sub-score
	PacketLoss  float64      `json:"packet_loss"`
	Jitter      float64      `json:"jitter"`
	Bandwidth   float64      `json:"bandwidth"`
	Stability   float64      `json:"stability"`
	LinkHealth  float64      `json:"link_health"`
	Cost        float64      `json:"cost"`  // inverted: 1.0 = cheap
	Power       float64      `json:"power"` // inverted: 1.0 = low power
	PolicyFit   float64      `json:"policy_fit"`
	Reasons     []string     `json:"reasons,omitempty"`
}

// ──────────────────────────────────────────────
// Errors
// ──────────────────────────────────────────────

var (
	ErrOverlayClosed         = fmt.Errorf("hotspot: overlay session is closed")
	ErrOverlayInMigration    = fmt.Errorf("hotspot: overlay session is migrating")
	ErrNoSuitableInterface   = fmt.Errorf("hotspot: no suitable interface available")
	ErrInterfaceNotAvailable = fmt.Errorf("hotspot: interface is not available")
	ErrOverlayExists         = fmt.Errorf("hotspot: overlay session already exists")
	ErrOverlayNotFound       = fmt.Errorf("hotspot: overlay session not found")
	ErrInterfaceExists       = fmt.Errorf("hotspot: interface already registered")
	ErrInterfaceNotFound     = fmt.Errorf("hotspot: interface not found")
	ErrPolicyRejected        = fmt.Errorf("hotspot: connectivity policy rejected")
	ErrBandwidthInsufficient = fmt.Errorf("hotspot: insufficient bandwidth")
	ErrLatencyExceeded       = fmt.Errorf("hotspot: latency exceeds policy maximum")
)
