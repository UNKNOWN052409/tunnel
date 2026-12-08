package router

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func newContainmentRoutingFixture(t *testing.T, primary int) *RoutingEngine {
	t.Helper()
	engine := NewRoutingEngine()
	t.Cleanup(engine.Stop)
	engine.SetSelectionStrategy(StrategyFailoverOrder)
	engine.fallback.config.MaxRetries = 1
	engine.fallback.config.JitterFraction = 0
	for i := 0; i < 4; i++ {
		priority := 4 - i
		if i == primary {
			priority = 100
		}
		if err := engine.RegisterRoute(&Route{
			ID: RouteID(fmt.Sprintf("r%d", i)), Priority: priority,
			Cost: 1, Latency: time.Millisecond, Reliability: 1,
			Capabilities: []string{"tcp"}, SecurityLevel: SecurityMutualTLS, State: RouteActive,
		}); err != nil {
			t.Fatal(err)
		}
	}
	return engine
}

func TestFailoverPolicyProperties(t *testing.T) {
	for primary := 0; primary < 4; primary++ {
		for mask := 0; mask < 16; mask++ {
			t.Run(fmt.Sprintf("primary=%d/allowed=%04b", primary, mask), func(t *testing.T) {
				engine := newContainmentRoutingFixture(t, primary)
				primaryID := RouteID(fmt.Sprintf("r%d", primary))
				initial := NewStaticPolicy("initial-policy", true)
				initial.Allow(primaryID)
				engine.AddPolicy(initial)
				req := RouteRequirements{RequiredCapabilities: []string{"tcp"}}
				route, path, err := engine.Route(context.Background(), req)
				if err != nil || route == nil || route.ID != primaryID || path == nil {
					t.Fatalf("initial allowed route=%v path=%v err=%v", route, path, err)
				}
				// Policy changes after initial selection must apply to failover too.
				engine.RemovePolicy(initial.Name())
				current := NewStaticPolicy("current-policy", true)
				for i := 0; i < 4; i++ {
					if mask&(1<<i) != 0 {
						current.Allow(RouteID(fmt.Sprintf("r%d", i)))
					}
				}
				engine.AddPolicy(current)
				candidate := 0
				if primary == 0 {
					candidate = 1
				}
				candidateID := RouteID(fmt.Sprintf("r%d", candidate))
				route, err = engine.ReportRouteFailure(context.Background(), primaryID, errors.New("test primary failure"), req)
				allowed := mask&(1<<candidate) != 0
				if allowed {
					if err != nil || route == nil || route.ID != candidateID {
						t.Fatalf("allowed fallback route=%v err=%v", route, err)
					}
					paths := engine.ListPaths(candidateID)
					if len(paths) != 1 || paths[0].State != PathActive {
						t.Fatalf("allowed fallback not activated: %+v", paths)
					}
				} else {
					if route != nil || !errors.Is(err, ErrPolicyRejected) {
						t.Fatalf("denied fallback escaped policy: route=%v err=%v", route, err)
					}
					if paths := engine.ListPaths(candidateID); len(paths) != 0 {
						t.Fatalf("denied fallback created paths: %+v", paths)
					}
				}
				wantPaths := 1
				if allowed {
					wantPaths++
				}
				if got := len(engine.ListPaths("")); got != wantPaths {
					t.Fatalf("unexpected path side effects: got %d want %d", got, wantPaths)
				}
			})
		}
	}
}

type containmentContextPolicy struct {
	operations []string
	routes     []RouteID
}

func (policy *containmentContextPolicy) Name() string { return "context-sensitive-policy" }

func (policy *containmentContextPolicy) Evaluate(_ context.Context, route Route, pc PolicyContext) (PolicyDecision, string) {
	policy.operations = append(policy.operations, pc.OperationType)
	policy.routes = append(policy.routes, route.ID)
	if pc.OperationType == "route" && route.ID == "r1" {
		return PolicyDeny, "test restriction on routing"
	}
	return PolicyAllow, "test allow"
}

func TestFailoverUsesCurrentRoutePolicyContext(t *testing.T) {
	engine := newContainmentRoutingFixture(t, 0)
	policy := &containmentContextPolicy{}
	engine.AddPolicy(policy)
	req := RouteRequirements{RequiredCapabilities: []string{"tcp"}}
	if _, _, err := engine.Route(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	route, err := engine.ReportRouteFailure(context.Background(), "r0", errors.New("test primary failure"), req)
	if route != nil || !errors.Is(err, ErrPolicyRejected) {
		t.Fatalf("context-sensitive deny bypassed: route=%v err=%v", route, err)
	}
	if !reflect.DeepEqual(policy.operations, []string{"route", "route"}) || !reflect.DeepEqual(policy.routes, []RouteID{"r0", "r1"}) {
		t.Fatalf("initial and fallback policy inputs differ: operations=%v routes=%v", policy.operations, policy.routes)
	}
	if len(engine.ListPaths("r1")) != 0 {
		t.Fatal("policy-denied candidate created a path")
	}
}

func TestFailoverPropagatesActivationError(t *testing.T) {
	engine := newContainmentRoutingFixture(t, 0)
	req := RouteRequirements{RequiredCapabilities: []string{"tcp"}}
	if _, _, err := engine.Route(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	var closed PathID
	var closeErr error
	// CreatePath emits this callback synchronously after releasing its lock.
	// Closing through the public API makes SetActive fail without a test-only hook.
	engine.SetTraceCallback(func(event TraceEvent) {
		if event.Type == "path_created" && event.RouteID == "r1" {
			closed = PathID(event.PathID)
			closeErr = engine.ClosePath(closed)
		}
	})
	route, err := engine.ReportRouteFailure(context.Background(), "r0", errors.New("test primary failure"), req)
	if closeErr != nil || closed == "" {
		t.Fatalf("activation failure fixture failed: closed=%q err=%v", closed, closeErr)
	}
	if route != nil || !errors.Is(err, ErrPathClosed) {
		t.Fatalf("failed activation reported success: route=%v err=%v", route, err)
	}
	path, ok := engine.GetPath(closed)
	if !ok || path.State != PathClosed {
		t.Fatalf("closed candidate path was reactivated: %+v", path)
	}
}

func TestFailoverRejectsInvalidRequestsBeforeMutation(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%t", cancel), func(t *testing.T) {
			engine := newContainmentRoutingFixture(t, 0)
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			req := RouteRequirements{RequiredCapabilities: []string{"tcp"}, MaxCost: -1}
			want := ErrInvalidRequirements
			if cancel {
				req.MaxCost = 0
				stop()
				want = context.Canceled
			}
			route, err := engine.ReportRouteFailure(ctx, "r0", errors.New("test primary failure"), req)
			if route != nil || !errors.Is(err, want) {
				t.Fatalf("invalid request route=%v err=%v want=%v", route, err, want)
			}
			primary, ok := engine.GetRoute("r0")
			if !ok || primary.State != RouteActive || len(engine.fallback.BackoffCounts()) != 0 || len(engine.ListPaths("")) != 0 {
				t.Fatalf("invalid request mutated failure or path state: primary=%+v backoff=%v", primary, engine.fallback.BackoffCounts())
			}
		})
	}
}

func TestFailoverPreservesRequirementFilters(t *testing.T) {
	for _, requirement := range []string{"capability", "security", "cost", "latency"} {
		t.Run(requirement, func(t *testing.T) {
			engine := newContainmentRoutingFixture(t, 0)
			req := RouteRequirements{RequiredCapabilities: []string{"tcp"}, MinSecurityLevel: SecurityMutualTLS, MaxCost: 1, MaxLatency: time.Millisecond}
			if err := engine.registry.UpdateRoute("r1", func(route *Route) {
				switch requirement {
				case "capability":
					route.Capabilities = []string{"udp"}
				case "security":
					route.SecurityLevel = SecurityNone
				case "cost":
					route.Cost = 2
				case "latency":
					route.Latency = time.Second
				}
			}); err != nil {
				t.Fatal(err)
			}
			policy := NewStaticPolicy("required-fallback", true)
			policy.Allow("r0")
			policy.Allow("r2")
			engine.AddPolicy(policy)
			if _, _, err := engine.Route(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			route, err := engine.ReportRouteFailure(context.Background(), "r0", errors.New("test primary failure"), req)
			if err != nil || route == nil || route.ID != "r2" {
				t.Fatalf("fallback ignored %s filter: route=%v err=%v", requirement, route, err)
			}
			if len(engine.ListPaths("r1")) != 0 {
				t.Fatal("ineligible candidate created a path")
			}
		})
	}
}
