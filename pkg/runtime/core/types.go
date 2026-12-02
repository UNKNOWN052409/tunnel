// Package core defines the fundamental types, enums, and constants used
// across the Fabric Runtime Kernel. Every subsystem imports this package.
package core

import "time"

// RuntimePhase represents the lifecycle phase of the runtime.
type RuntimePhase int32

const (
	PhaseCreated      RuntimePhase = iota // Initial allocation, nothing started
	PhaseInitializing                     // Init sequence in progress
	PhaseRunning                          // Normal operation
	PhaseDraining                         // Shutdown started, draining work
	PhaseStopped                          // Clean shutdown complete
	PhaseFailed                           // Irrecoverable error encountered
)

func (p RuntimePhase) String() string {
	switch p {
	case PhaseCreated:
		return "CREATED"
	case PhaseInitializing:
		return "INITIALIZING"
	case PhaseRunning:
		return "RUNNING"
	case PhaseDraining:
		return "DRAINING"
	case PhaseStopped:
		return "STOPPED"
	case PhaseFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// Priority defines task scheduling priority tiers.
type Priority int8

const (
	PriorityCritical   Priority = -2 // Health checks, error escalation, lifecycle
	PriorityHigh       Priority = -1 // Connection accept, control messages
	PriorityNormal     Priority = 0  // Data processing, protocol handlers
	PriorityLow        Priority = 1  // Logging, metrics aggregation
	PriorityBackground Priority = 2  // GC, maintenance, periodic cleanup
)

func (p Priority) String() string {
	switch p {
	case PriorityCritical:
		return "CRITICAL"
	case PriorityHigh:
		return "HIGH"
	case PriorityNormal:
		return "NORMAL"
	case PriorityLow:
		return "LOW"
	case PriorityBackground:
		return "BACKGROUND"
	default:
		return "UNKNOWN"
	}
}

// TaskState represents the current state of a scheduled task.
type TaskState int8

const (
	TaskPending    TaskState = iota // Queued, not yet executing
	TaskRunning                     // Currently executing on a worker
	TaskCancelling                  // Cancel requested, still running
	TaskCompleted                   // Finished successfully
	TaskFailed                      // Finished with error
	TaskCancelled                   // Cancelled before or during execution
	TaskTimedOut                    // Deadline exceeded
)

func (s TaskState) String() string {
	switch s {
	case TaskPending:
		return "PENDING"
	case TaskRunning:
		return "RUNNING"
	case TaskCancelling:
		return "CANCELLING"
	case TaskCompleted:
		return "COMPLETED"
	case TaskFailed:
		return "FAILED"
	case TaskCancelled:
		return "CANCELLED"
	case TaskTimedOut:
		return "TIMED_OUT"
	default:
		return "UNKNOWN"
	}
}

// LogLevel defines severity levels for structured logging.
type LogLevel int8

const (
	LogLevelDebug LogLevel = iota - 1
	LogLevelInfo
	LogLevelWarn
	LogLevelError
	LogLevelFatal
)

func (l LogLevel) String() string {
	switch l {
	case LogLevelDebug:
		return "DEBUG"
	case LogLevelInfo:
		return "INFO"
	case LogLevelWarn:
		return "WARN"
	case LogLevelError:
		return "ERROR"
	case LogLevelFatal:
		return "FATAL"
	default:
		return "UNKNOWN"
	}
}

// HealthStatus represents the aggregate health of a subsystem.
type HealthStatus int8

const (
	HealthOK       HealthStatus = 0
	HealthDegraded HealthStatus = 1
	HealthCritical HealthStatus = 2
)

func (h HealthStatus) String() string {
	switch h {
	case HealthOK:
		return "OK"
	case HealthDegraded:
		return "DEGRADED"
	case HealthCritical:
		return "CRITICAL"
	default:
		return "UNKNOWN"
	}
}

// MetricKind classifies a metric for exposition formatting.
type MetricKind int8

const (
	MetricKindCounter   MetricKind = 0
	MetricKindGauge     MetricKind = 1
	MetricKindHistogram MetricKind = 2
)

// Default configuration constants.
const (
	DefaultWorkerCount      = 0 // 0 means GOMAXPROCS
	DefaultLocalQueueSize   = 256
	DefaultGlobalQueueSize  = 65536
	DefaultMaxInflightTasks = 65536
	DefaultShutdownTimeout  = 30 * time.Second
	DefaultTaskTimeout      = 5 * time.Minute
	DefaultHealthInterval   = 10 * time.Second
	DefaultMetricsPort      = 9090
	DefaultSlabPageSize     = 4096
)

// ResourceType identifies a managed resource.
type ResourceType int8

const (
	ResourceMemory ResourceType = iota
	ResourceFileDescriptor
	ResourceConnection
	ResourceTask
)

func (r ResourceType) String() string {
	switch r {
	case ResourceMemory:
		return "MEMORY"
	case ResourceFileDescriptor:
		return "FD"
	case ResourceConnection:
		return "CONNECTION"
	case ResourceTask:
		return "TASK"
	default:
		return "UNKNOWN"
	}
}

// Capability identifies a platform or runtime feature.
type Capability string

const (
	CapIOUring        Capability = "io_uring"
	CapEpoll          Capability = "epoll"
	CapKqueue         Capability = "kqueue"
	CapIOCP           Capability = "iocp"
	CapMPTCP          Capability = "mptcp"
	CapReusePort      Capability = "reuse_port"
	CapTCPFastOpen    Capability = "tcp_fast_open"
	CapUnixDomainSock Capability = "unix_domain_sock"
	CapUnixFdPassing  Capability = "unix_fd_passing"
)
