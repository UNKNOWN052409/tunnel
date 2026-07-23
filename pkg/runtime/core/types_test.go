package core

import (
	"testing"
	"time"
)

func TestHealthStatusString(t *testing.T) {
	tests := []struct {
		h    HealthStatus
		want string
	}{
		{HealthOK, "OK"},
		{HealthDegraded, "DEGRADED"},
		{HealthCritical, "CRITICAL"},
		{HealthStatus(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.h.String()
		if got != tc.want {
			t.Errorf("HealthStatus(%d).String() = %q, want %q", tc.h, got, tc.want)
		}
	}
}

func TestRuntimePhase(t *testing.T) {
	p := PhaseCreated
	if p.String() != "CREATED" {
		t.Errorf("expected CREATED, got %s", p)
	}
	p = PhaseRunning
	if p.String() != "RUNNING" {
		t.Errorf("expected RUNNING, got %s", p)
	}
	p = PhaseDraining
	if p.String() != "DRAINING" {
		t.Errorf("expected DRAINING, got %s", p)
	}
	p = PhaseStopped
	if p.String() != "STOPPED" {
		t.Errorf("expected STOPPED, got %s", p)
	}
	var p2 RuntimePhase = 99
	if p2.String() != "UNKNOWN" {
		t.Errorf("expected UNKNOWN, got %s", p2)
	}
}

func TestPriorityString(t *testing.T) {
	tests := []struct {
		p    Priority
		want string
	}{
		{PriorityCritical, "CRITICAL"},
		{PriorityHigh, "HIGH"},
		{PriorityNormal, "NORMAL"},
		{PriorityLow, "LOW"},
		{PriorityBackground, "BACKGROUND"},
		{Priority(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.p.String()
		if got != tc.want {
			t.Errorf("Priority(%d).String() = %q, want %q", tc.p, got, tc.want)
		}
	}
}

func TestTaskStateString(t *testing.T) {
	tests := []struct {
		s    TaskState
		want string
	}{
		{TaskPending, "PENDING"},
		{TaskRunning, "RUNNING"},
		{TaskCancelling, "CANCELLING"},
		{TaskCompleted, "COMPLETED"},
		{TaskFailed, "FAILED"},
		{TaskCancelled, "CANCELLED"},
		{TaskTimedOut, "TIMED_OUT"},
		{TaskState(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.s.String()
		if got != tc.want {
			t.Errorf("TaskState(%d).String() = %q, want %q", tc.s, got, tc.want)
		}
	}
}

func TestLogLevelString(t *testing.T) {
	if LogLevelDebug.String() != "DEBUG" {
		t.Errorf("expected DEBUG, got %s", LogLevelDebug)
	}
	if LogLevelInfo.String() != "INFO" {
		t.Errorf("expected INFO, got %s", LogLevelInfo)
	}
	if LogLevelWarn.String() != "WARN" {
		t.Errorf("expected WARN, got %s", LogLevelWarn)
	}
	if LogLevelError.String() != "ERROR" {
		t.Errorf("expected ERROR, got %s", LogLevelError)
	}
	if LogLevelFatal.String() != "FATAL" {
		t.Errorf("expected FATAL, got %s", LogLevelFatal)
	}
	var l LogLevel = 99
	if l.String() != "UNKNOWN" {
		t.Errorf("expected UNKNOWN, got %s", l)
	}
}

func TestResourceTypeString(t *testing.T) {
	tests := []struct {
		rt   ResourceType
		want string
	}{
		{ResourceMemory, "MEMORY"},
		{ResourceFileDescriptor, "FD"},
		{ResourceConnection, "CONNECTION"},
		{ResourceTask, "TASK"},
		{ResourceType(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.rt.String()
		if got != tc.want {
			t.Errorf("ResourceType(%d).String() = %q, want %q", tc.rt, got, tc.want)
		}
	}
}

func TestPriorityNormalConstant(t *testing.T) {
	if PriorityNormal != Priority(0) {
		t.Errorf("PriorityNormal should be 0")
	}
}

func TestDefaultConstants(t *testing.T) {
	if DefaultShutdownTimeout < time.Second {
		t.Error("DefaultShutdownTimeout must be >= 1s")
	}
	if DefaultHealthInterval < time.Second {
		t.Error("DefaultHealthInterval must be >= 1s")
	}
	if DefaultMetricsPort <= 0 || DefaultMetricsPort > 65535 {
		t.Error("DefaultMetricsPort must be a valid port")
	}
}

func TestCapabilityConstants(t *testing.T) {
	if CapIOUring != "io_uring" {
		t.Errorf("expected io_uring, got %s", CapIOUring)
	}
	if CapEpoll != "epoll" {
		t.Errorf("expected epoll, got %s", CapEpoll)
	}
	if CapKqueue != "kqueue" {
		t.Errorf("expected kqueue, got %s", CapKqueue)
	}
	if CapIOCP != "iocp" {
		t.Errorf("expected iocp, got %s", CapIOCP)
	}
}
