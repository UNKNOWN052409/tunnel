package control

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestBoundControlStatusTracksRuntimeLifecycle(t *testing.T) {
	rt, err := api.NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	t.Cleanup(func() {
		shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := rt.Shutdown(shutdown); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	cp := NewControlPlane(rt, DefaultConfig(), nil, nil)
	cp.setState(StateRunning)
	server := NewAPIServer(cp, DefaultConfig(), nil, nil)
	check := func(name string, phase core.RuntimePhase, ready int) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			response := httptest.NewRecorder()
			server.mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
			if response.Code != ready {
				t.Errorf("health status = %d, want %d for runtime %s", response.Code, ready, phase)
			}
			result, err := cp.handleSystemStatus(ctx, &ManagementRequest{Command: "system.status"})
			if err != nil {
				t.Fatal(err)
			}
			status, ok := result.Payload.(RuntimeStatus)
			if !ok {
				t.Fatalf("unexpected status payload: %T", result.Payload)
			}
			if status.State != phase.String() {
				t.Errorf("runtime state = %q, want %q", status.State, phase.String())
			}
			found := false
			for _, component := range status.Components {
				if component.Name == "scheduler" {
					found = true
					if component.State != phase.String() {
						t.Errorf("scheduler state = %q, want %q", component.State, phase.String())
					}
				}
			}
			if !found {
				t.Error("scheduler status missing")
			}
		})
	}
	check("created", core.PhaseCreated, http.StatusServiceUnavailable)
	if err := rt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	check("running", core.PhaseRunning, http.StatusOK)
	cp.setState(StatePaused)
	check("control-paused", core.PhaseRunning, http.StatusServiceUnavailable)
	cp.setState(StateRunning)
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	check("stopped-with-control-running", core.PhaseStopped, http.StatusServiceUnavailable)
}

func TestStatusSnapshotsAreCoherentDuringShutdown(t *testing.T) {
	rt, err := api.NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer rt.Shutdown(context.Background())
	if err := rt.Init(ctx); err != nil {
		t.Fatal(err)
	}
	cp := NewControlPlane(rt, DefaultConfig(), nil, nil)
	cp.setState(StateRunning)
	var readers sync.WaitGroup
	failures := make(chan error, 8)
	for i := 0; i < cap(failures); i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for j := 0; j < 128; j++ {
				response, err := cp.handleSystemStatus(ctx, &ManagementRequest{Command: "system.status"})
				if err != nil {
					failures <- err
					return
				}
				status := response.Payload.(RuntimeStatus)
				switch status.State {
				case core.PhaseRunning.String(), core.PhaseDraining.String(), core.PhaseStopped.String():
				default:
					failures <- fmt.Errorf("unexpected runtime state %q", status.State)
					return
				}
				for _, component := range status.Components {
					if component.Name == "scheduler" && component.State != status.State {
						failures <- fmt.Errorf("incoherent snapshot: runtime=%q scheduler=%q", status.State, component.State)
						return
					}
				}
			}
		}()
	}
	if err := rt.Shutdown(ctx); err != nil {
		t.Error(err)
	}
	readers.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
}
