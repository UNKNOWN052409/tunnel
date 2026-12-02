package errors

import (
	"testing"
	"time"
)

func TestErrorCodeString(t *testing.T) {
	tests := []struct {
		c    ErrorCode
		want string
	}{
		{ErrInternal, "ERR_INTERNAL"},
		{ErrNotInitialized, "ERR_NOT_INITIALIZED"},
		{ErrAlreadyInitialized, "ERR_ALREADY_INITIALIZED"},
		{ErrInvalidState, "ERR_INVALID_STATE"},
		{ErrRuntimeInitFailed, "ERR_RUNTIME_INIT_FAILED"},
		{ErrRuntimeShutdown, "ERR_RUNTIME_SHUTDOWN"},
		{ErrRuntimeAlreadyStopped, "ERR_RUNTIME_ALREADY_STOPPED"},
		{ErrConfigNotFound, "ERR_CONFIG_NOT_FOUND"},
		{ErrTaskSubmission, "ERR_TASK_SUBMISSION"},
		{ErrPluginNotFound, "ERR_PLUGIN_NOT_FOUND"},
		{ErrResourceExhausted, "ERR_RESOURCE_EXHAUSTED"},
		{ErrEventLoopFailed, "ERR_EVENT_LOOP_FAILED"},
		{ErrFdRegistration, "ERR_FD_REGISTRATION"},
		{ErrorCode(99999), "ERR_UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.c.String()
		if got != tc.want {
			t.Errorf("ErrorCode(%d).String() = %q, want %q", tc.c, got, tc.want)
		}
	}
}

func TestSeverityString(t *testing.T) {
	tests := []struct {
		s    Severity
		want string
	}{
		{SeverityFatal, "FATAL"},
		{SeverityError, "ERROR"},
		{SeverityWarn, "WARN"},
		{Severity(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.s.String()
		if got != tc.want {
			t.Errorf("Severity(%d).String() = %q, want %q", tc.s, got, tc.want)
		}
	}
}

func TestSentinelErrors(t *testing.T) {
	// Sentinels are *RuntimeError — verify they are non-nil
	if SentinelNotInitialized == nil {
		t.Error("SentinelNotInitialized must not be nil")
	}
	if SentinelAlreadyInitialized == nil {
		t.Error("SentinelAlreadyInitialized must not be nil")
	}
	if SentinelInvalidState == nil {
		t.Error("SentinelInvalidState must not be nil")
	}
	if SentinelMaxInflightReached == nil {
		t.Error("SentinelMaxInflightReached must not be nil")
	}
}

func TestRuntimeErrorMessage(t *testing.T) {
	err := New(ErrNotInitialized, SeverityError, "test message")
	msg := err.Error()
	if msg == "" {
		t.Fatal("RuntimeError.Error() must not be empty")
	}
	// Message should contain the code string
	if err.Error() != "[ERROR] ERR_NOT_INITIALIZED: test message" {
		t.Errorf("unexpected error message: %s", err.Error())
	}
}

func TestRuntimeErrorWrapping(t *testing.T) {
	inner := New(ErrTaskSubmission, SeverityError, "inner error")
	err := Wrap(ErrPluginLoadFailed, SeverityWarn, "wrapping context", inner)
	if err == nil {
		t.Fatal("Wrap must not return nil")
	}
	if err.Unwrap() != inner {
		t.Error("Unwrap must return the cause")
	}
	msg := err.Error()
	if msg == "" {
		t.Fatal("Wrapped error message must not be empty")
	}
}

func TestRetryPolicyShouldRetry(t *testing.T) {
	tests := []struct {
		name     string
		policy   RetryPolicy
		attempt  int
		expected bool
	}{
		{"no retry", RetryPolicy{MaxAttempts: 0}, 0, false},
		{"unlimited", RetryPolicy{MaxAttempts: -1}, 100, true},
		{"first attempt", RetryPolicy{MaxAttempts: 3}, 0, true},
		{"second attempt", RetryPolicy{MaxAttempts: 3}, 1, true},
		{"third attempt", RetryPolicy{MaxAttempts: 3}, 2, true},
		{"exhausted", RetryPolicy{MaxAttempts: 3}, 3, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.policy.ShouldRetry(tc.attempt)
			if got != tc.expected {
				t.Errorf("ShouldRetry(%d) = %v, want %v", tc.attempt, got, tc.expected)
			}
		})
	}
}

func TestRetryPolicyBackoff(t *testing.T) {
	policy := RetryPolicy{
		MaxAttempts: 5,
		BaseBackoff: 100 * time.Millisecond,
		MaxBackoff:  10 * time.Second,
	}
	prev := time.Duration(0)
	for attempt := 0; attempt < 4; attempt++ {
		d := policy.Backoff(attempt)
		if d <= 0 {
			t.Errorf("Backoff(%d) = %v, must be positive", attempt, d)
		}
		prev = d
	}
	_ = prev
}

func TestRuntimeErrorWithRetry(t *testing.T) {
	err := New(ErrNotInitialized, SeverityError, "retryable")
	policy := RetryPolicy{MaxAttempts: 3, BaseBackoff: time.Second}
	err.WithRetry(policy)
	if err.Retry.MaxAttempts != 3 {
		t.Error("WithRetry should set the retry policy")
	}
}

func TestDefaultBaseBackoff(t *testing.T) {
	policy := RetryPolicy{MaxAttempts: 1, BaseBackoff: 0}
	d := policy.Backoff(0)
	if d < time.Millisecond*50 || d > time.Millisecond*200 {
		t.Errorf("Backoff with zero BaseBackoff should default to ~100ms, got %v", d)
	}
}
