// Package distributed implements the Distributed Coordination & Federation Engine (DCFE).
// It enables multiple Fabric Runtime instances to cooperate as a single logical system
// through node coordination, capability discovery, federation, and distributed synchronization.
package distributed

import "time"

// DefaultConfig returns a default DCFE configuration.
func DefaultConfig() Config {
	return Config{
		NodeID:                 "",
		NodeName:               "",
		ClusterName:            "default",
		ListenAddr:             "",
		AdvertiseAddr:          "",
		HeartbeatInterval:      1 * time.Second,
		HeartbeatTimeout:       5 * time.Second,
		PhiThreshold:           8.0,
		PhiHistorySize:         100,
		SuspicionMultiplier:    3,
		SyncInterval:           10 * time.Second,
		SyncTimeout:            30 * time.Second,
		FullSyncInterval:       5 * time.Minute,
		MaxJoinAttempts:        3,
		LeaveTimeout:           5 * time.Second,
		RejoinBackoff:          1 * time.Second,
		RejoinMaxBackoff:       30 * time.Second,
		FederationPort:         0,
		TrustToken:             "",
		EnableMutualTLS:        false,
		TLSCertFile:            "",
		TLSKeyFile:             "",
		TLSRootCAFile:          "",
		PrivilegeLevel:         PrivilegeStandard,
		MaxNodes:               256,
		MaxFederations:         16,
		MaxSyncBatchSize:       1024 * 1024, // 1MB
		HealthCheckInterval:    5 * time.Second,
		StaleNodeTimeout:       30 * time.Second,
	}
}

// Config holds DCFE configuration.
type Config struct {
	// Node identity
	NodeID    string
	NodeName  string
	ClusterName string

	// Network
	ListenAddr    string
	AdvertiseAddr string

	// Heartbeat and failure detection
	HeartbeatInterval  time.Duration
	HeartbeatTimeout   time.Duration
	PhiThreshold       float64
	PhiHistorySize     int
	SuspicionMultiplier int

	// Synchronization
	SyncInterval     time.Duration
	SyncTimeout      time.Duration
	FullSyncInterval time.Duration

	// Lifecycle
	MaxJoinAttempts  int
	LeaveTimeout     time.Duration
	RejoinBackoff    time.Duration
	RejoinMaxBackoff time.Duration

	// Federation
	FederationPort int
	TrustToken     string

	// TLS (if enabled)
	EnableMutualTLS bool
	TLSCertFile     string
	TLSKeyFile      string
	TLSRootCAFile   string

	// Security
	PrivilegeLevel PrivilegeLevel

	// Limits
	MaxNodes          int
	MaxFederations    int
	MaxSyncBatchSize  int

	// Health
	HealthCheckInterval time.Duration
	StaleNodeTimeout    time.Duration
}

// Validate checks configuration for correctness.
func (c Config) Validate() error {
	if c.HeartbeatInterval <= 0 {
		return NewError(ErrInvalidConfig, "heartbeat interval must be positive")
	}
	if c.HeartbeatTimeout <= c.HeartbeatInterval {
		return NewError(ErrInvalidConfig, "heartbeat timeout must exceed heartbeat interval")
	}
	if c.PhiThreshold <= 0 {
		return NewError(ErrInvalidConfig, "phi threshold must be positive")
	}
	if c.SyncInterval <= 0 {
		return NewError(ErrInvalidConfig, "sync interval must be positive")
	}
	if c.MaxNodes <= 0 {
		return NewError(ErrInvalidConfig, "max nodes must be positive")
	}
	if c.MaxFederations <= 0 {
		return NewError(ErrInvalidConfig, "max federations must be positive")
	}
	if c.MaxSyncBatchSize <= 0 {
		return NewError(ErrInvalidConfig, "max sync batch size must be positive")
	}
	if c.StaleNodeTimeout <= 0 {
		return NewError(ErrInvalidConfig, "stale node timeout must be positive")
	}
	return nil
}
