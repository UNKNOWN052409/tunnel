// Package control implements the Fabric Runtime Control Plane.
//
// The Control Plane is the single authoritative management interface for the
// entire Fabric Runtime. All management tools (CLI, REST API, dashboard,
// automation engine) communicate through the same versioned Management API.
//
// Architecture:
//
//	┌──────────────────────────────────────────────────────────────┐
//	│                    Control Plane                              │
//	│  ┌─────────────┐  ┌──────────────┐  ┌───────────────────┐   │
//	│  │ Dispatcher  │  │  Middleware  │  │  Route Registry   │   │
//	│  │ (commands)  │  │ (auth, rate) │  │  (API versioning) │   │
//	│  └─────────────┘  └──────────────┘  └───────────────────┘   │
//	│  ┌─────────────┐  ┌──────────────┐  ┌───────────────────┐   │
//	│  │ Lifecycle   │  │  Config Mgr  │  │  Automation       │   │
//	│  │ Controller  │  │  (history)   │  │  Engine           │   │
//	│  └─────────────┘  └──────────────┘  └───────────────────┘   │
//	└──────────────────────────────────────────────────────────────┘
package control

import (
	"fmt"
	"time"
)

// ──────────────────────────────────────────────
// Error codes (9000-9099)
// ──────────────────────────────────────────────

// ErrorCode uniquely identifies a management error.
type ErrorCode uint32

const (
	ErrManagementAuth            ErrorCode = 9000
	ErrManagementForbidden       ErrorCode = 9001
	ErrManagementRateLimit       ErrorCode = 9002
	ErrManagementValidation      ErrorCode = 9003
	ErrManagementNotFound        ErrorCode = 9004
	ErrManagementConflict        ErrorCode = 9005
	ErrManagementInternal        ErrorCode = 9006
	ErrManagementTimeout         ErrorCode = 9007
	ErrManagementVersionMismatch ErrorCode = 9008
	ErrManagementNotImplemented  ErrorCode = 9009
)

func (c ErrorCode) String() string {
	switch c {
	case ErrManagementAuth:
		return "ERR_MGMT_AUTH"
	case ErrManagementForbidden:
		return "ERR_MGMT_FORBIDDEN"
	case ErrManagementRateLimit:
		return "ERR_MGMT_RATE_LIMIT"
	case ErrManagementValidation:
		return "ERR_MGMT_VALIDATION"
	case ErrManagementNotFound:
		return "ERR_MGMT_NOT_FOUND"
	case ErrManagementConflict:
		return "ERR_MGMT_CONFLICT"
	case ErrManagementInternal:
		return "ERR_MGMT_INTERNAL"
	case ErrManagementTimeout:
		return "ERR_MGMT_TIMEOUT"
	case ErrManagementVersionMismatch:
		return "ERR_MGMT_VERSION_MISMATCH"
	case ErrManagementNotImplemented:
		return "ERR_MGMT_NOT_IMPLEMENTED"
	default:
		return "ERR_MGMT_UNKNOWN"
	}
}

// ManagementError is the canonical error type for the Control Plane.
type ManagementError struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
	Detail  string    `json:"detail,omitempty"`
}

func (e *ManagementError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("[%s] %s: %s", e.Code, e.Message, e.Detail)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// NewManagementError creates a management error.
func NewManagementError(code ErrorCode, msg string) *ManagementError {
	return &ManagementError{Code: code, Message: msg}
}

// WithDetail adds detail to a management error.
func (e *ManagementError) WithDetail(detail string) *ManagementError {
	e.Detail = detail
	return e
}

// ──────────────────────────────────────────────
// Control Plane State
// ──────────────────────────────────────────────

// State represents the Control Plane operational state.
type State int8

const (
	StateStarting State = iota
	StateRunning
	StatePaused
	StateDraining
	StateStopped
	StateFailed
)

func (s State) String() string {
	switch s {
	case StateStarting:
		return "STARTING"
	case StateRunning:
		return "RUNNING"
	case StatePaused:
		return "PAUSED"
	case StateDraining:
		return "DRAINING"
	case StateStopped:
		return "STOPPED"
	case StateFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Status types
// ──────────────────────────────────────────────

// ComponentStatus provides a snapshot of a subsystem's health.
type ComponentStatus struct {
	Name    string `json:"name"`
	Health  string `json:"health"` // "ok", "degraded", "critical"
	State   string `json:"state"`
	Uptime  string `json:"uptime,omitempty"`
	Version string `json:"version,omitempty"`
	Error   string `json:"error,omitempty"`
}

// RuntimeStatus provides a full snapshot of runtime health.
type RuntimeStatus struct {
	Name        string            `json:"name"`
	State       string            `json:"state"`
	Uptime      string            `json:"uptime,omitempty"`
	Version     string            `json:"version"`
	GoVersion   string            `json:"go_version"`
	Components  []ComponentStatus `json:"components"`
	Plugins     int               `json:"plugins"`
	ActiveTasks int               `json:"active_tasks"`
	QueueDepth  int               `json:"queue_depth"`
	DCFENodes   int               `json:"dcfe_nodes,omitempty"`
}

// ──────────────────────────────────────────────
// Config
// ──────────────────────────────────────────────

// Config controls Control Plane behavior.
type Config struct {
	APIVersion        string        `json:"api_version"`
	APIAddr           string        `json:"api_addr,omitempty"` // REST API listen address
	APIPort           int           `json:"api_port,omitempty"` // REST API port
	APITLSEnabled     bool          `json:"api_tls_enabled,omitempty"`
	APITLSCert        string        `json:"api_tls_cert,omitempty"`
	APITLSKey         string        `json:"api_tls_key,omitempty"`
	RateLimitPerSec   int           `json:"rate_limit_per_sec"`
	RateLimitBurst    int           `json:"rate_limit_burst"`
	AuditEnabled      bool          `json:"audit_enabled"`
	HistoryMax        int           `json:"history_max"` // max config history versions
	CLIEnabled        bool          `json:"cli_enabled"`
	AutomationEnabled bool          `json:"automation_enabled"`
	ShutdownTimeout   time.Duration `json:"shutdown_timeout"`
	HealthInterval    time.Duration `json:"health_interval"`
}

// DefaultConfig returns sensible defaults for the Control Plane.
func DefaultConfig() Config {
	return Config{
		APIVersion:        "v1",
		APIAddr:           "127.0.0.1",
		APIPort:           8443,
		RateLimitPerSec:   100,
		RateLimitBurst:    200,
		AuditEnabled:      true,
		HistoryMax:        50,
		CLIEnabled:        true,
		AutomationEnabled: true,
		ShutdownTimeout:   30 * time.Second,
		HealthInterval:    10 * time.Second,
	}
}
