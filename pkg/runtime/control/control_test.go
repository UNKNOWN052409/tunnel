package control

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
)

func TestCommandDispatcher_RegisterAndDispatch(t *testing.T) {
	d := NewCommandDispatcher()
	called := false

	d.RegisterHandler("test.cmd", func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		called = true
		return &ManagementResponse{Status: "ok", Payload: "done"}, nil
	})

	if !d.HasHandler("test.cmd") {
		t.Fatal("expected handler to be registered")
	}

	resp, err := d.Dispatch(context.Background(), &ManagementRequest{Command: "test.cmd"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Fatal("handler was not called")
	}
	if resp.Status != "ok" {
		t.Fatalf("expected status ok, got %s", resp.Status)
	}
}

func TestCommandDispatcher_NotFound(t *testing.T) {
	d := NewCommandDispatcher()
	_, err := d.Dispatch(context.Background(), &ManagementRequest{Command: "nonexistent"})
	if err == nil {
		t.Fatal("expected error for nonexistent command")
	}
	me, ok := err.(*ManagementError)
	if !ok || me.Code != ErrManagementNotFound {
		t.Fatalf("expected ManagementNotFound error, got %v", err)
	}
}

func TestCommandDispatcher_ListCommands(t *testing.T) {
	d := NewCommandDispatcher()
	d.RegisterHandler("a", func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		return &ManagementResponse{Status: "ok"}, nil
	})
	d.RegisterHandler("b", func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		return &ManagementResponse{Status: "ok"}, nil
	})
	cmds := d.ListCommands()
	if len(cmds) != 2 {
		t.Fatalf("expected 2 commands, got %d", len(cmds))
	}
}

func TestRateLimiter_Allow(t *testing.T) {
	rl := NewRateLimiter(100, 200)
	if !rl.Allow("test-identity") {
		t.Fatal("expected first request to be allowed")
	}
}

func TestRateLimiter_Reset(t *testing.T) {
	rl := NewRateLimiter(10, 10)
	for i := 0; i < 10; i++ {
		rl.Allow("test-id")
	}
	rl.Reset("test-id")
	if !rl.Allow("test-id") {
		t.Fatal("expected request to be allowed after reset")
	}
}

func TestNewControlPlane(t *testing.T) {
	// Use nil for runtime — we test control plane creation, not wiring
	cfg := DefaultConfig()
	cp := &ControlPlane{
		config:     cfg,
		dispatcher: NewCommandDispatcher(),
		rateLim:    NewRateLimiter(cfg.RateLimitPerSec, cfg.RateLimitBurst),
		startTime:  time.Now(),
		done:       make(chan struct{}),
	}
	if cp.State() != StateStarting {
		t.Fatalf("expected state Starting, got %s", cp.State())
	}
}

func TestControlPlane_StartStop(t *testing.T) {
	audit := security.NewAuditLog(100)
	cp := &ControlPlane{
		config: DefaultConfig(),
		health: observability.NewHealthRegistry(10 * time.Second),
		audit:  audit,
		done:   make(chan struct{}),
	}

	if err := cp.Start(); err != nil {
		t.Fatalf("start failed: %v", err)
	}
	if cp.State() != StateRunning {
		t.Fatalf("expected Running, got %s", cp.State())
	}

	if err := cp.Stop(); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
	if cp.State() != StateStopped {
		t.Fatalf("expected Stopped, got %s", cp.State())
	}
}

func TestControlPlane_StopIsIdempotent(t *testing.T) {
	cp := &ControlPlane{
		health: observability.NewHealthRegistry(10 * time.Second),
		audit:  security.NewAuditLog(100),
		done:   make(chan struct{}),
	}

	if err := cp.Stop(); err != nil {
		t.Fatalf("first stop failed: %v", err)
	}
	if err := cp.Stop(); err != nil {
		t.Fatalf("second stop failed: %v", err)
	}
	if got := cp.audit.Count(); got != 1 {
		t.Fatalf("expected one stop audit event, got %d", got)
	}
}

func TestConfigImportDoesNotClaimSuccess(t *testing.T) {
	cp := &ControlPlane{}
	resp, err := cp.handleConfigImport(context.Background(), &ManagementRequest{Command: "config.import"})
	if resp != nil {
		t.Fatalf("unimplemented import returned a response: %#v", resp)
	}
	managementErr, ok := err.(*ManagementError)
	if !ok || managementErr.Code != ErrManagementNotImplemented {
		t.Fatalf("expected not-implemented error, got %v", err)
	}
}

func TestControlPlane_PauseResume(t *testing.T) {
	cp := &ControlPlane{
		config: DefaultConfig(),
		done:   make(chan struct{}),
	}
	cp.setState(StateRunning)

	if err := cp.Pause(); err != nil {
		t.Fatalf("pause failed: %v", err)
	}
	if cp.State() != StatePaused {
		t.Fatalf("expected Paused, got %s", cp.State())
	}

	if err := cp.Resume(); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if cp.State() != StateRunning {
		t.Fatalf("expected Running, got %s", cp.State())
	}
}

func TestUptime(t *testing.T) {
	cp := &ControlPlane{
		startTime: time.Now().Add(-5 * time.Minute),
		done:      make(chan struct{}),
	}
	uptime := cp.Uptime()
	if uptime < 5*time.Minute {
		t.Fatalf("expected uptime >= 5m, got %v", uptime)
	}
}

func TestManagementError(t *testing.T) {
	err := NewManagementError(ErrManagementAuth, "authentication required")
	if err == nil {
		t.Fatal("expected non-nil error")
	}
	_ = err.WithDetail("missing bearer token")
	if err.Detail == "" {
		t.Fatal("expected detail to be set")
	}
}

func TestMiddleware_WrapZTEngine(t *testing.T) {
	fixture := newControlAuthorizationFixture(t, security.Permission{Action: security.ActionRead, Resource: "system"})
	handler := func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		return &ManagementResponse{Status: "ok"}, nil
	}

	wrapped := WrapZTEngine(fixture.zt)(handler)

	_, err := wrapped(context.Background(), &ManagementRequest{Command: "system.status", Identity: "admin"})
	if err == nil {
		t.Fatal("expected error for unauthenticated request")
	}

	ctx := context.WithValue(context.Background(), security.ContextKeyToken, fixture.token)
	resp, err := wrapped(ctx, &ManagementRequest{Command: "system.status"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Status != "ok" {
		t.Fatalf("expected ok, got %s", resp.Status)
	}
}

func TestMiddleware_AuditMiddleware(t *testing.T) {
	audit := security.NewAuditLog(100)
	mw := AuditMiddleware(audit)

	handler := func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
		return &ManagementResponse{Status: "ok"}, nil
	}

	wrapped := mw(handler)
	_, err := wrapped(context.Background(), &ManagementRequest{
		Command:  "test.cmd",
		Identity: "test-identity",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if audit.Count() != 1 {
		t.Fatalf("expected 1 audit event, got %d", audit.Count())
	}
}

func TestStateTransitions(t *testing.T) {
	tests := []struct {
		initial  State
		expected string
	}{
		{StateStarting, "STARTING"},
		{StateRunning, "RUNNING"},
		{StatePaused, "PAUSED"},
		{StateDraining, "DRAINING"},
		{StateStopped, "STOPPED"},
		{StateFailed, "FAILED"},
	}

	for _, tt := range tests {
		if tt.initial.String() != tt.expected {
			t.Errorf("expected %s, got %s", tt.expected, tt.initial.String())
		}
	}
}
