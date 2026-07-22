// Package router implements the Network Intelligence & Routing Layer (NIRL).
// It provides transport-independent routing decisions, policy evaluation,
// and path lifecycle management for the Fabric Cognitive Transport Runtime.
package router

import (
	"errors"
	"time"
)

// Common router errors.
var (
	ErrRouteNotFound       = errors.New("router: route not found")
	ErrNoRouteAvailable    = errors.New("router: no route available satisfying requirements")
	ErrRouteDraining       = errors.New("router: route is being drained")
	ErrRouteExpired        = errors.New("router: route has expired")
	ErrPolicyRejected      = errors.New("router: route rejected by policy")
	ErrRelayNotFound       = errors.New("router: relay not found")
	ErrCapabilityMismatch   = errors.New("router: required capabilities not available")
	ErrMaxRelays           = errors.New("router: maximum relay count exceeded")
	ErrPathNotFound        = errors.New("router: path not found")
	ErrPathClosed          = errors.New("router: path is closed")
	ErrPathFailed          = errors.New("router: path has failed")
	ErrPathAlreadyExists   = errors.New("router: path already exists")
	ErrInvalidRequirements = errors.New("router: invalid route requirements")
	ErrPolicyConflict      = errors.New("router: conflicting policy decisions")
)

// RouteID is a unique identifier for a route.
type RouteID string

// RouteState represents the lifecycle state of a route.
type RouteState int8

const (
	RouteActive   RouteState = 0
	RouteInactive RouteState = 1
	RouteDraining RouteState = 2
	RouteFailed   RouteState = 3
	RouteExpired  RouteState = 4
)

func (s RouteState) String() string {
	switch s {
	case RouteActive:
		return "active"
	case RouteInactive:
		return "inactive"
	case RouteDraining:
		return "draining"
	case RouteFailed:
		return "failed"
	case RouteExpired:
		return "expired"
	default:
		return "unknown"
	}
}

// SecurityLevel represents the security classification of a route.
type SecurityLevel int8

const (
	SecurityNone        SecurityLevel = 0
	SecurityBasic       SecurityLevel = 1
	SecurityAuthenticated SecurityLevel = 2
	SecurityEncrypted   SecurityLevel = 3
	SecurityMutualTLS   SecurityLevel = 4
	SecurityHardware    SecurityLevel = 5
)

func (s SecurityLevel) String() string {
	switch s {
	case SecurityNone:
		return "none"
	case SecurityBasic:
		return "basic"
	case SecurityAuthenticated:
		return "authenticated"
	case SecurityEncrypted:
		return "encrypted"
	case SecurityMutualTLS:
		return "mutual_tls"
	case SecurityHardware:
		return "hardware"
	default:
		return "unknown"
	}
}

// Route is the core routing primitive. Every route describes a path
// that traffic can traverse through the runtime.
type Route struct {
	ID            RouteID
	Priority      int
	Cost          float64
	Capabilities  []string
	Latency       time.Duration
	Reliability   float64
	SecurityLevel SecurityLevel
	TransportHint string
	Version       string
	State         RouteState
	Tags          map[string]string
	TunnelID      string
	Score         float64

	// Internal bookkeeping
	createdAt   time.Time
	updatedAt   time.Time
	errorCount  int
	lastError   string
}

// RouteHealth describes the operational status of a route.
type RouteHealth struct {
	Alive       bool
	Latency     time.Duration
	ErrorRate   float64
	LastChecked time.Time
	LastError   string
}

// RouteMetadata provides helper accessors for route tags and attributes.
type RouteMetadata map[string]string

// HasCapability returns true if the route has the given capability.
func (r *Route) HasCapability(cap string) bool {
	for _, c := range r.Capabilities {
		if c == cap {
			return true
		}
	}
	return false
}

// HasAllCapabilities returns true if the route has all of the given capabilities.
func (r *Route) HasAllCapabilities(caps []string) bool {
	for _, required := range caps {
		if !r.HasCapability(required) {
			return false
		}
	}
	return true
}

// HasAnyCapability returns true if the route has at least one of the given capabilities.
func (r *Route) HasAnyCapability(caps []string) bool {
	for _, required := range caps {
		if r.HasCapability(required) {
			return true
		}
	}
	return false
}

// Clone returns a deep copy of the route.
func (r *Route) Clone() *Route {
	cp := &Route{
		ID:            r.ID,
		Priority:      r.Priority,
		Cost:          r.Cost,
		Latency:       r.Latency,
		Reliability:   r.Reliability,
		SecurityLevel: r.SecurityLevel,
		TransportHint: r.TransportHint,
		Version:       r.Version,
		State:         r.State,
		TunnelID:      r.TunnelID,
		Score:         r.Score,
		createdAt:     r.createdAt,
		updatedAt:     r.updatedAt,
		errorCount:    r.errorCount,
		lastError:     r.lastError,
	}
	if r.Capabilities != nil {
		cp.Capabilities = make([]string, len(r.Capabilities))
		copy(cp.Capabilities, r.Capabilities)
	}
	if r.Tags != nil {
		cp.Tags = make(map[string]string, len(r.Tags))
		for k, v := range r.Tags {
			cp.Tags[k] = v
		}
	}
	return cp
}

// RouteRequirements defines what a caller needs from a route.
type RouteRequirements struct {
	RequiredCapabilities []string
	TargetCapabilities   []string
	MinSecurityLevel     SecurityLevel
	MaxCost              float64
	PreferredTransport   string
	AffinityKey          string
	MinPriority          int
	MaxLatency           time.Duration
}

// RouteFilter provides filtering criteria for listing routes.
type RouteFilter struct {
	Capability    string
	State         RouteState
	TransportHint string
	TagKey        string
	TagValue      string
	MinPriority   int
	MaxCost       float64
}

// Relay represents an intermediate hop that traffic can traverse.
type Relay struct {
	ID           string
	Address      string
	Capabilities []string
	Latency      time.Duration
	Health       RelayHealth
	Priority     int
	Tags         map[string]string
}

// RelayHealth describes the health state of a relay.
type RelayHealth struct {
	Alive       bool
	LastChecked time.Time
	Latency     time.Duration
	ErrorCount  int
}

// RelayFilter provides filtering criteria for relay selection.
type RelayFilter struct {
	Capability string
	MinLatency time.Duration
	MaxLatency time.Duration
	MinHealth  bool
}

// PolicyDecision is the result of evaluating a route against a policy.
type PolicyDecision int8

const (
	PolicyDeny   PolicyDecision = -1
	PolicyAllow  PolicyDecision = 0
	PolicyPrefer PolicyDecision = 1
	PolicyAvoid  PolicyDecision = -2
)

func (d PolicyDecision) String() string {
	switch d {
	case PolicyDeny:
		return "deny"
	case PolicyAllow:
		return "allow"
	case PolicyPrefer:
		return "prefer"
	case PolicyAvoid:
		return "avoid"
	default:
		return "unknown"
	}
}

// PolicyContext provides context for policy evaluation.
type PolicyContext struct {
	SourceRole         string
	Destination        string
	OperationType      string
	AuthenticationLevel SecurityLevel
	TenantID           string
}

// PathID identifies an active path instance.
type PathID string

// PathState represents the lifecycle state of an active path.
type PathState int8

const (
	PathEstablishing PathState = 0
	PathActive       PathState = 1
	PathDraining     PathState = 2
	PathClosed       PathState = 3
	PathFailed       PathState = 4
)

func (s PathState) String() string {
	switch s {
	case PathEstablishing:
		return "establishing"
	case PathActive:
		return "active"
	case PathDraining:
		return "draining"
	case PathClosed:
		return "closed"
	case PathFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// Path represents an active binding between a route and a session.
type Path struct {
	ID        PathID
	RouteID   RouteID
	SessionID string
	State     PathState

	CreatedAt   time.Time
	LastUsedAt  time.Time
	BytesSent   uint64
	BytesRecv   uint64
	ErrorCount  int
	LastError   string

	Owner       string // component that created this path
	Preemptible bool   // can be preempted by higher-priority routes
}

// TraceEvent describes an observable event in the routing layer.
type TraceEvent struct {
	Type       string // "route_selected", "route_failover", "policy_decision", "route_health_change", "relay_selected", "path_created", "path_drained"
	RouteID    string
	PathID     string
	RelayID    string
	Score      float64
	Decision   string
	Reason     string
	OldState   string
	NewState   string
	Latency    time.Duration
	Timestamp  time.Time
	Details    map[string]string
}

// TraceCallback is called when a routing trace event occurs.
type TraceCallback func(event TraceEvent)
