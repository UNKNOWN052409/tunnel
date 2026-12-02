// Package errors defines the Fabric Runtime error model.
// Every error produced by the runtime is a RuntimeError with severity,
// retry policy, and optional stack trace.
package errors

import (
	"fmt"
	"runtime"
	"time"
)

// Severity classifies the impact of an error.
type Severity int8

const (
	SeverityFatal Severity = iota // Runtime cannot continue; triggers crash dump + exit
	SeverityError                 // Operation failed; may be retried or escalated
	SeverityWarn                  // Degraded but operational; operator attention needed
)

func (s Severity) String() string {
	switch s {
	case SeverityFatal:
		return "FATAL"
	case SeverityError:
		return "ERROR"
	case SeverityWarn:
		return "WARN"
	default:
		return "UNKNOWN"
	}
}

// ErrorCode uniquely identifies an error category within the runtime.
type ErrorCode uint32

const (
	// Generic / initialization errors
	ErrInternal           ErrorCode = 1000
	ErrNotInitialized     ErrorCode = 1001
	ErrAlreadyInitialized ErrorCode = 1002
	ErrInvalidState       ErrorCode = 1003

	// Runtime lifecycle errors
	ErrRuntimeInitFailed     ErrorCode = 2000
	ErrRuntimeShutdown       ErrorCode = 2001
	ErrRuntimeAlreadyStopped ErrorCode = 2002

	// Configuration errors
	ErrConfigValidation ErrorCode = 3000
	ErrConfigNotFound   ErrorCode = 3001
	ErrConfigParse      ErrorCode = 3002
	ErrConfigReload     ErrorCode = 3003

	// Scheduler / task errors
	ErrTaskSubmission     ErrorCode = 4000
	ErrTaskCancelled      ErrorCode = 4001
	ErrTaskDeadline       ErrorCode = 4002
	ErrTaskPanic          ErrorCode = 4003
	ErrMaxInflightReached ErrorCode = 4004

	// Memory errors
	ErrMemoryExhaustion    ErrorCode = 5000
	ErrBufferTooLarge      ErrorCode = 5001
	ErrBufferPoolExhausted ErrorCode = 5002

	// Plugin errors
	ErrPluginNotFound         ErrorCode = 6000
	ErrPluginLoadFailed       ErrorCode = 6001
	ErrPluginInitFailed       ErrorCode = 6002
	ErrPluginDependencyFailed ErrorCode = 6003
	ErrPluginVersionMismatch  ErrorCode = 6004
	ErrPluginPanic            ErrorCode = 6005
	ErrPluginCapabilityDenied ErrorCode = 6006

	// Resource errors
	ErrResourceExhausted ErrorCode = 7000
	ErrResourceLeak      ErrorCode = 7001

	// Event loop errors
	ErrEventLoopFailed ErrorCode = 8000
	ErrFdRegistration  ErrorCode = 8001
)

func (c ErrorCode) String() string {
	switch c {
	case ErrInternal:
		return "ERR_INTERNAL"
	case ErrNotInitialized:
		return "ERR_NOT_INITIALIZED"
	case ErrAlreadyInitialized:
		return "ERR_ALREADY_INITIALIZED"
	case ErrInvalidState:
		return "ERR_INVALID_STATE"
	case ErrRuntimeInitFailed:
		return "ERR_RUNTIME_INIT_FAILED"
	case ErrRuntimeShutdown:
		return "ERR_RUNTIME_SHUTDOWN"
	case ErrRuntimeAlreadyStopped:
		return "ERR_RUNTIME_ALREADY_STOPPED"
	case ErrConfigValidation:
		return "ERR_CONFIG_VALIDATION"
	case ErrConfigNotFound:
		return "ERR_CONFIG_NOT_FOUND"
	case ErrConfigParse:
		return "ERR_CONFIG_PARSE"
	case ErrConfigReload:
		return "ERR_CONFIG_RELOAD"
	case ErrTaskSubmission:
		return "ERR_TASK_SUBMISSION"
	case ErrTaskCancelled:
		return "ERR_TASK_CANCELLED"
	case ErrTaskDeadline:
		return "ERR_TASK_DEADLINE"
	case ErrTaskPanic:
		return "ERR_TASK_PANIC"
	case ErrMaxInflightReached:
		return "ERR_MAX_INFLIGHT_REACHED"
	case ErrMemoryExhaustion:
		return "ERR_MEMORY_EXHAUSTION"
	case ErrBufferTooLarge:
		return "ERR_BUFFER_TOO_LARGE"
	case ErrBufferPoolExhausted:
		return "ERR_BUFFER_POOL_EXHAUSTED"
	case ErrPluginNotFound:
		return "ERR_PLUGIN_NOT_FOUND"
	case ErrPluginLoadFailed:
		return "ERR_PLUGIN_LOAD_FAILED"
	case ErrPluginInitFailed:
		return "ERR_PLUGIN_INIT_FAILED"
	case ErrPluginDependencyFailed:
		return "ERR_PLUGIN_DEPENDENCY_FAILED"
	case ErrPluginVersionMismatch:
		return "ERR_PLUGIN_VERSION_MISMATCH"
	case ErrPluginPanic:
		return "ERR_PLUGIN_PANIC"
	case ErrPluginCapabilityDenied:
		return "ERR_PLUGIN_CAPABILITY_DENIED"
	case ErrResourceExhausted:
		return "ERR_RESOURCE_EXHAUSTED"
	case ErrResourceLeak:
		return "ERR_RESOURCE_LEAK"
	case ErrEventLoopFailed:
		return "ERR_EVENT_LOOP_FAILED"
	case ErrFdRegistration:
		return "ERR_FD_REGISTRATION"
	default:
		return "ERR_UNKNOWN"
	}
}

// RetryPolicy defines how and whether an error should be retried.
type RetryPolicy struct {
	MaxAttempts int           // 0 = no retry, -1 = unlimited
	BaseBackoff time.Duration // initial backoff duration
	MaxBackoff  time.Duration // maximum backoff cap
}

// ShouldRetry returns true if the given attempt number should be retried.
func (r RetryPolicy) ShouldRetry(attempt int) bool {
	if r.MaxAttempts == 0 {
		return false
	}
	if r.MaxAttempts > 0 && attempt >= r.MaxAttempts {
		return false
	}
	return true
}

// Backoff returns the duration to wait before the given retry attempt.
// Uses jittered exponential backoff capped at MaxBackoff.
func (r RetryPolicy) Backoff(attempt int) time.Duration {
	base := r.BaseBackoff
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	capDuration := r.MaxBackoff
	if capDuration <= 0 {
		capDuration = 10 * time.Second
	}
	// Exponential: base * 2^attempt, capped
	d := base << uint(attempt) // nolint: gosec // attempt is bounded by MaxAttempts
	if d > capDuration || d < base {
		d = capDuration
	}
	// Jitter: +/- 25%
	jitter := time.Duration(int64(d) / 4)
	return d - jitter + time.Duration(int64(jitter)*2*int64(attempt%2))
}

// RuntimeError is the canonical error type for the Fabric Runtime.
type RuntimeError struct {
	Code     ErrorCode
	Severity Severity
	Message  string
	Cause    error
	Stack    []uintptr
	Retry    RetryPolicy
}

func (e *RuntimeError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("[%s] %s: %s (cause: %v)", e.Severity, e.Code.String(), e.Message, e.Cause)
	}
	return fmt.Sprintf("[%s] %s: %s", e.Severity, e.Code.String(), e.Message)
}

func (e *RuntimeError) Unwrap() error { return e.Cause }

// New creates a RuntimeError with the given code, severity, and message.
// It captures a stack trace at the call site.
func New(code ErrorCode, severity Severity, msg string) *RuntimeError {
	pc := make([]uintptr, 32)
	n := runtime.Callers(2, pc)
	return &RuntimeError{
		Code:     code,
		Severity: severity,
		Message:  msg,
		Stack:    pc[:n],
	}
}

// Wrap creates a RuntimeError wrapping another error.
func Wrap(code ErrorCode, severity Severity, msg string, cause error) *RuntimeError {
	pc := make([]uintptr, 32)
	n := runtime.Callers(2, pc)
	return &RuntimeError{
		Code:     code,
		Severity: severity,
		Message:  msg,
		Cause:    cause,
		Stack:    pc[:n],
	}
}

// WithRetry attaches a retry policy to the error.
func (e *RuntimeError) WithRetry(policy RetryPolicy) *RuntimeError {
	e.Retry = policy
	return e
}

// Sentinel errors for common cases.
var (
	SentinelNotInitialized     = &RuntimeError{Code: ErrNotInitialized, Severity: SeverityError, Message: "runtime not initialized"}
	SentinelAlreadyInitialized = &RuntimeError{Code: ErrAlreadyInitialized, Severity: SeverityError, Message: "runtime already initialized"}
	SentinelInvalidState       = &RuntimeError{Code: ErrInvalidState, Severity: SeverityError, Message: "invalid runtime state"}
	SentinelMaxInflightReached = &RuntimeError{Code: ErrMaxInflightReached, Severity: SeverityError, Message: "maximum inflight tasks reached"}
)
