package resilience

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/router"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/tcp"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/udp"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

type recoveryActionPropertyCall struct {
	action RecoveryAction
	call   func(string) (string, error)
}

func recoveryUnavailableCalls(inj *RecoveryActionInjector) []recoveryActionPropertyCall {
	return []recoveryActionPropertyCall{
		{ActionReconnect, func(target string) (string, error) { return "", inj.Reconnect(target) }},
		{ActionRestart, func(target string) (string, error) { return "", inj.Restart(target) }},
		{ActionReloadPlugin, func(target string) (string, error) { return "", inj.ReloadPlugin(target) }},
		{ActionReloadConfig, func(string) (string, error) { return "", inj.ReloadConfig() }},
		{ActionReplaceTransport, inj.ReplaceTransport},
		{ActionGracefulShutdown, func(target string) (string, error) {
			return "", inj.GracefulShutdown(target, time.Second)
		}},
		{ActionSafeTermination, func(target string) (string, error) {
			return "", inj.SafeTermination(target, time.Second)
		}},
	}
}

func newRecoveryActionPropertyFixture(t *testing.T) *RecoveryActionInjector {
	t.Helper()
	reg := transport.NewRegistry()
	for _, implementation := range []transport.Transport{tcp.New(), udp.New()} {
		if err := reg.Register(implementation, 0); err != nil {
			t.Fatal(err)
		}
	}
	// No worker or network listener is started. Registry entries and component
	// pointers reproduce the old false-success conditions without fake I/O.
	sched := scheduler.New(scheduler.Config{WorkerCount: 1, MaxInflight: 8}, nil)
	return NewRecoveryActionInjector(nil, transport.NewManager(reg),
		tunnel.NewManager(tunnel.NewRegistry()), sched)
}

func TestRecoveryActionUnavailableNeverSucceeds(t *testing.T) {
	for _, populated := range []bool{false, true} {
		t.Run(fmt.Sprintf("populated=%t", populated), func(t *testing.T) {
			inj := NewRecoveryActionInjector(nil, nil, nil, nil)
			if populated {
				inj = newRecoveryActionPropertyFixture(t)
			}
			for _, action := range recoveryUnavailableCalls(inj) {
				t.Run(action.action.String(), func(t *testing.T) {
					value, err := action.call("component-a")
					if value != "" || !errors.Is(err, errors.ErrUnsupported) {
						t.Fatalf("unimplemented action returned value=%q, err=%v", value, err)
					}
					if !errors.Is(fmt.Errorf("recovery hook: %w", err), errors.ErrUnsupported) {
						t.Fatal("unsupported identity lost through wrapping")
					}
					var detail *recoveryActionUnsupportedError
					if !errors.As(err, &detail) {
						t.Fatalf("unsupported action has no typed error: %T", err)
					}
				})
			}
		})
	}
}

func TestRecoveryExecutorRejectsUnperformedActions(t *testing.T) {
	inj := newRecoveryActionPropertyFixture(t)
	for _, action := range append(recoveryUnavailableCalls(inj), recoveryActionPropertyCall{action: ActionIsolate}) {
		t.Run(action.action.String(), func(t *testing.T) {
			executor := NewRecoveryExecutor(1, RecoveryActionHooks{})
			executor.SetActionInjector(inj)
			result := executor.Execute(context.Background(), &RecoveryPlan{
				ID:    "unperformed-action",
				Steps: []RecoveryStep{{Action: action.action, Target: "component-a", Timeout: time.Second}},
			})
			if result.Status != RecoveryFailed || result.Error == "" || len(result.StepResults) != 1 {
				t.Fatalf("unperformed action recorded as recovery: %+v", result)
			}
			if step := result.StepResults[0]; step.Success || step.Error == "" {
				t.Fatalf("unperformed step recorded as successful: %+v", step)
			}
		})
	}
}

func TestRecoveryActionShutdownPreservesOtherTaskAdmission(t *testing.T) {
	for _, terminate := range []bool{false, true} {
		for _, target := range []string{"component-a", "scheduler", "runtime", "*", ""} {
			for _, timeout := range []time.Duration{-time.Second, 0, time.Nanosecond, time.Second} {
				t.Run(fmt.Sprintf("terminate=%t/target=%q/timeout=%s", terminate, target, timeout), func(t *testing.T) {
					inj := newRecoveryActionPropertyFixture(t)
					before := inj.sched.Metrics()
					var err error
					if terminate {
						err = inj.SafeTermination(target, timeout)
					} else {
						err = inj.GracefulShutdown(target, timeout)
					}
					if err == nil {
						t.Error("component shutdown falsely succeeded without an owned lifecycle operation")
					}
					if !reflect.DeepEqual(before, inj.sched.Metrics()) {
						t.Error("unsupported component action changed scheduler work metrics")
					}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					if _, err := inj.sched.Submit(ctx, core.Priority(0), func(context.Context) error { return nil }); err != nil {
						t.Fatalf("unrelated work admission disabled by component shutdown: %v", err)
					}
				})
			}
		}
	}
}

func recoveryRoutePropertySnapshot(t *testing.T, rt *router.RoutingEngine) map[router.RouteID]string {
	t.Helper()
	snapshot := make(map[router.RouteID]string)
	for _, route := range rt.ListRoutes(nil) {
		data, err := json.Marshal(route)
		if err != nil {
			t.Fatal(err)
		}
		snapshot[route.ID] = string(data)
	}
	return snapshot
}

func recoveryRoutePropertyCalls(inj *RecoveryActionInjector) []struct {
	name     string
	priority int
	call     func(string) (string, error)
} {
	return []struct {
		name     string
		priority int
		call     func(string) (string, error)
	}{
		{"ReplaceRoute", 100, inj.ReplaceRoute},
		{"ReplaceRelay", 100, inj.ReplaceRelay},
		{"Fallback", 50, inj.Fallback},
	}
}

func TestRecoveryActionRouteMetadataScope(t *testing.T) {
	for _, state := range []router.RouteState{router.RouteActive, router.RouteInactive, router.RouteDraining, router.RouteFailed, router.RouteExpired} {
		for _, initialPriority := range []int{-1, 0, 50, 100, 200} {
			for _, operation := range []string{"ReplaceRoute", "ReplaceRelay", "Fallback"} {
				t.Run(fmt.Sprintf("%s/state=%s/priority=%d", operation, state, initialPriority), func(t *testing.T) {
					rt := router.NewRoutingEngine()
					t.Cleanup(rt.Stop)
					for _, route := range []*router.Route{
						{ID: "current", Priority: 7, State: router.RouteFailed, TunnelID: "current-tunnel"},
						{ID: "candidate", Priority: initialPriority, State: state, TransportHint: "tls", Tags: map[string]string{"owner": "other"}},
						{ID: "blocked", Priority: 300, State: router.RouteInactive},
					} {
						if err := rt.RegisterRoute(route); err != nil {
							t.Fatal(err)
						}
					}
					inj := NewRecoveryActionInjector(rt, nil, nil, nil)
					before := recoveryRoutePropertySnapshot(t, rt)
					for _, action := range recoveryRoutePropertyCalls(inj) {
						if action.name != operation {
							continue
						}
						selected, err := action.call("current")
						if state != router.RouteActive {
							if selected != "" || !errors.Is(err, router.ErrNoRouteAvailable) {
								t.Fatalf("ineligible route selected: value=%q, err=%v", selected, err)
							}
						} else {
							if err != nil || selected != "candidate" {
								t.Fatalf("active alternative not updated: value=%q, err=%v", selected, err)
							}
							updated, ok := rt.GetRoute("candidate")
							if !ok || updated.Priority != action.priority {
								t.Fatalf("priority update missing: %+v", updated)
							}
							// Compare every exported field after normalizing the one
							// permitted change. Internal update timestamps are omitted.
							updated.Priority = initialPriority
							encoded, err := json.Marshal(updated)
							if err != nil || string(encoded) != before["candidate"] {
								t.Fatalf("unrelated route metadata changed: %s, err=%v", encoded, err)
							}
							delete(before, "candidate")
						}
					}
					after := recoveryRoutePropertySnapshot(t, rt)
					if state == router.RouteActive {
						delete(after, "candidate")
					}
					if !reflect.DeepEqual(before, after) {
						t.Fatalf("unrelated routes changed: before=%v after=%v", before, after)
					}
					if paths := rt.ListPaths(""); len(paths) != 0 {
						t.Fatalf("metadata operation created a live path: %+v", paths)
					}
				})
			}
		}
	}
}

func TestRecoveryActionRejectsMissingTargetsAndRouter(t *testing.T) {
	rt := router.NewRoutingEngine()
	t.Cleanup(rt.Stop)
	if err := rt.RegisterRoute(&router.Route{ID: "existing", State: router.RouteActive, Priority: 1}); err != nil {
		t.Fatal(err)
	}
	for _, withRouter := range []bool{false, true} {
		inj := NewRecoveryActionInjector(nil, nil, nil, nil)
		if withRouter {
			inj.SetRouter(rt)
		}
		before := recoveryRoutePropertySnapshot(t, rt)
		for _, target := range []string{"", " ", "\t\n", "\u2003", "missing-route"} {
			for _, action := range recoveryRoutePropertyCalls(inj) {
				if value, err := action.call(target); value != "" || err == nil {
					t.Errorf("%s(router=%t, target=%q): value=%q, err=%v", action.name, withRouter, target, value, err)
				} else if withRouter && target == "missing-route" && !errors.Is(err, router.ErrRouteNotFound) {
					t.Errorf("missing route identity lost: %v", err)
				}
			}
			if err := inj.Isolate(target, IsolationHard, "regression"); err == nil {
				t.Errorf("Isolate(router=%t, target=%q) falsely succeeded", withRouter, target)
			} else if withRouter && target == "missing-route" && !errors.Is(err, router.ErrRouteNotFound) {
				t.Errorf("missing isolation target identity lost: %v", err)
			}
		}
		if after := recoveryRoutePropertySnapshot(t, rt); !reflect.DeepEqual(before, after) {
			t.Fatalf("invalid recovery target changed existing routes: before=%v after=%v", before, after)
		}
	}
}

func TestRecoveryActionIsolationLevelAndScope(t *testing.T) {
	for _, level := range []IsolationLevel{IsolationLevel(-1), IsolationNone, IsolationSoft, IsolationHard, IsolationTerminate, IsolationLevel(99)} {
		t.Run(fmt.Sprint(level), func(t *testing.T) {
			rt := router.NewRoutingEngine()
			t.Cleanup(rt.Stop)
			for _, id := range []router.RouteID{"target", "unrelated"} {
				if err := rt.RegisterRoute(&router.Route{ID: id, State: router.RouteActive, Priority: 9}); err != nil {
					t.Fatal(err)
				}
			}
			inj := NewRecoveryActionInjector(rt, nil, nil, nil)
			before := recoveryRoutePropertySnapshot(t, rt)
			err := inj.Isolate("target", level, "regression")
			if level == IsolationHard {
				if err != nil {
					t.Fatal(err)
				}
				blocked, _ := rt.GetRoute("target")
				if blocked.State != router.RouteInactive {
					t.Fatalf("hard isolation did not block route: %+v", blocked)
				}
				blocked.State = router.RouteActive
				encoded, err := json.Marshal(blocked)
				if err != nil || string(encoded) != before["target"] {
					t.Fatalf("isolation changed metadata beyond route state: %s, err=%v", encoded, err)
				}
				delete(before, "target")
			} else if err == nil {
				t.Fatal("unsupported isolation level falsely succeeded")
			} else if level >= IsolationNone && level <= IsolationTerminate && !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("unsupported level has no machine-readable error: %v", err)
			}
			after := recoveryRoutePropertySnapshot(t, rt)
			if level == IsolationHard {
				delete(after, "target")
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("isolation affected unrelated metadata: before=%v after=%v", before, after)
			}
		})
	}
}

func TestRecoveryActionCanceledPlanDoesNotMutateRoutes(t *testing.T) {
	rt := router.NewRoutingEngine()
	t.Cleanup(rt.Stop)
	for _, id := range []router.RouteID{"current", "alternative"} {
		if err := rt.RegisterRoute(&router.Route{ID: id, State: router.RouteActive, Priority: 1}); err != nil {
			t.Fatal(err)
		}
	}
	before := recoveryRoutePropertySnapshot(t, rt)
	executor := NewRecoveryExecutor(1, RecoveryActionHooks{})
	executor.SetActionInjector(NewRecoveryActionInjector(rt, nil, nil, nil))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := executor.Execute(ctx, &RecoveryPlan{ID: "canceled", Steps: []RecoveryStep{{Action: ActionReplaceRoute, Target: "current"}}})
	if result.Status != RecoveryFailed || !strings.Contains(result.Error, context.Canceled.Error()) {
		t.Fatalf("canceled plan did not propagate cancellation: %+v", result)
	}
	if after := recoveryRoutePropertySnapshot(t, rt); !reflect.DeepEqual(before, after) {
		t.Fatalf("canceled plan changed routes: before=%v after=%v", before, after)
	}
}

func TestRecoveryActionConcurrentComponentReplacement(t *testing.T) {
	inj := newRecoveryActionPropertyFixture(t)
	tm, tun, sched := inj.tm, inj.tunnel, inj.sched
	rt := router.NewRoutingEngine()
	t.Cleanup(rt.Stop)
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iteration := 0; iteration < 64; iteration++ {
				if worker%2 == 0 {
					inj.SetRouter(rt)
					inj.SetTransportManager(tm)
					inj.SetTunnelManager(tun)
					inj.SetScheduler(sched)
					inj.SetRouter(nil)
					inj.SetTransportManager(nil)
					inj.SetTunnelManager(nil)
					inj.SetScheduler(nil)
					continue
				}
				for _, action := range recoveryUnavailableCalls(inj) {
					if value, err := action.call("missing"); value != "" || !errors.Is(err, errors.ErrUnsupported) {
						t.Errorf("concurrent action %s returned value=%q, err=%v", action.action, value, err)
					}
				}
				if _, err := inj.ReplaceRoute("missing"); err == nil {
					t.Error("missing route recovered during component replacement")
				}
				if err := inj.Isolate("missing", IsolationHard, "regression"); err == nil {
					t.Error("missing route isolated during component replacement")
				}
			}
		}(worker)
	}
	wg.Wait()
}

func FuzzRecoveryUnavailableCannotClaimSuccess(f *testing.F) {
	for _, seed := range []string{"component-a", "scheduler", "runtime", "*", "", " \t\n", "\u2003", "target\x00name"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, target string) {
		if len(target) > 4096 {
			t.Skip()
		}
		inj := newRecoveryActionPropertyFixture(t)
		for _, action := range recoveryUnavailableCalls(inj) {
			value, err := action.call(target)
			if value != "" || err == nil {
				t.Fatalf("%s(%q) falsely succeeded: value=%q, err=%v", action.action, target, value, err)
			}
			if action.action == ActionReloadConfig || strings.TrimSpace(target) != "" {
				if !errors.Is(err, errors.ErrUnsupported) {
					t.Fatalf("%s(%q) unsupported identity lost: %v", action.action, target, err)
				}
			}
		}
	})
}
