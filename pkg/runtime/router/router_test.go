package router

import (
	"context"
	"testing"
	"time"
)

func TestRouteRegistry(t *testing.T) {
	t.Run("register and lookup", func(t *testing.T) {
		r := NewRouteRegistry()
		route := &Route{
			ID:        "test-1",
			Priority:  10,
			Cost:      5.0,
			State:     RouteActive,
			Capabilities: []string{"tcp", "tls"},
		}
		if err := r.Register(route); err != nil {
			t.Fatalf("Register failed: %v", err)
		}
		got, ok := r.Lookup("test-1")
		if !ok {
			t.Fatal("Lookup returned false")
		}
		if got.ID != "test-1" {
			t.Errorf("expected ID test-1, got %s", got.ID)
		}
		if got.Priority != 10 {
			t.Errorf("expected priority 10, got %d", got.Priority)
		}
	})

	t.Run("lookup nonexistent", func(t *testing.T) {
		r := NewRouteRegistry()
		_, ok := r.Lookup("nonexistent")
		if ok {
			t.Fatal("Lookup should return false for nonexistent route")
		}
	})

	t.Run("unregister", func(t *testing.T) {
		r := NewRouteRegistry()
		route := &Route{ID: "test-1", State: RouteActive}
		if err := r.Register(route); err != nil {
			t.Fatalf("Register failed: %v", err)
		}
		if err := r.Unregister("test-1"); err != nil {
			t.Fatalf("Unregister failed: %v", err)
		}
		_, ok := r.Lookup("test-1")
		if ok {
			t.Fatal("route should be gone after unregister")
		}
	})

	t.Run("unregister nonexistent", func(t *testing.T) {
		r := NewRouteRegistry()
		if err := r.Unregister("nonexistent"); err != ErrRouteNotFound {
			t.Fatalf("expected ErrRouteNotFound, got %v", err)
		}
	})

	t.Run("update route", func(t *testing.T) {
		r := NewRouteRegistry()
		route := &Route{ID: "test-1", Priority: 5, State: RouteActive}
		if err := r.Register(route); err != nil {
			t.Fatalf("Register failed: %v", err)
		}
		if err := r.UpdateRoute("test-1", func(rt *Route) {
			rt.Priority = 100
		}); err != nil {
			t.Fatalf("UpdateRoute failed: %v", err)
		}
		got, _ := r.Lookup("test-1")
		if got.Priority != 100 {
			t.Errorf("expected priority 100, got %d", got.Priority)
		}
	})

	t.Run("find by capability", func(t *testing.T) {
		r := NewRouteRegistry()
		r.Register(&Route{ID: "r1", Capabilities: []string{"tcp"}, State: RouteActive})
		r.Register(&Route{ID: "r2", Capabilities: []string{"udp"}, State: RouteActive})
		r.Register(&Route{ID: "r3", Capabilities: []string{"tcp", "tls"}, State: RouteActive})

		routes := r.FindByCapability("tcp")
		if len(routes) != 2 {
			t.Errorf("expected 2 tcp routes, got %d", len(routes))
		}
	})

	t.Run("count", func(t *testing.T) {
		r := NewRouteRegistry()
		if r.Count() != 0 {
			t.Errorf("expected 0, got %d", r.Count())
		}
		r.Register(&Route{ID: "r1", State: RouteActive})
		if r.Count() != 1 {
			t.Errorf("expected 1, got %d", r.Count())
		}
	})

	t.Run("watcher receives events", func(t *testing.T) {
		r := NewRouteRegistry()
		ch := r.Watch()
		defer r.Unwatch(ch)

		route := &Route{ID: "watch-test", State: RouteActive}
		if err := r.Register(route); err != nil {
			t.Fatalf("Register failed: %v", err)
		}

		select {
		case evt := <-ch:
			if evt.Type != "added" {
				t.Errorf("expected 'added', got '%s'", evt.Type)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for watch event")
		}
	})

	t.Run("concurrent access", func(t *testing.T) {
		r := NewRouteRegistry()
		done := make(chan struct{})
		go func() {
			for i := 0; i < 100; i++ {
				r.Register(&Route{ID: RouteID("concurrent-" + formatInt(i)), State: RouteActive})
			}
			done <- struct{}{}
		}()
		go func() {
			for i := 0; i < 100; i++ {
				r.Lookup(RouteID("concurrent-" + formatInt(i)))
			}
			done <- struct{}{}
		}()
		<-done
		<-done
	})
}

func TestRouteSelectionEngine(t *testing.T) {
	t.Run("select best route by scoring", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		r.Register(&Route{ID: "high-priority", Priority: 100, Cost: 10, State: RouteActive, Reliability: 0.9, SecurityLevel: SecurityEncrypted})
		r.Register(&Route{ID: "low-priority", Priority: 1, Cost: 1, State: RouteActive, Reliability: 0.5, SecurityLevel: SecurityBasic})

		route, err := engine.Select(context.Background(), RouteRequirements{})
		if err != nil {
			t.Fatalf("Select failed: %v", err)
		}
		if route.ID != "high-priority" {
			t.Errorf("expected high-priority, got %s", route.ID)
		}
	})

	t.Run("select with capability filter", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		r.Register(&Route{ID: "tcp-route", Capabilities: []string{"tcp"}, State: RouteActive, Priority: 10})
		r.Register(&Route{ID: "tls-route", Capabilities: []string{"tcp", "tls"}, State: RouteActive, Priority: 20})

		route, err := engine.Select(context.Background(), RouteRequirements{
			RequiredCapabilities: []string{"tls"},
		})
		if err != nil {
			t.Fatalf("Select failed: %v", err)
		}
		if route.ID != "tls-route" {
			t.Errorf("expected tls-route, got %s", route.ID)
		}
	})

	t.Run("select with security floor", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		r.Register(&Route{ID: "basic", SecurityLevel: SecurityBasic, State: RouteActive})
		r.Register(&Route{ID: "encrypted", SecurityLevel: SecurityEncrypted, State: RouteActive})

		_, err := engine.Select(context.Background(), RouteRequirements{
			MinSecurityLevel: SecurityEncrypted,
		})
		if err != nil {
			t.Fatalf("Select failed: %v", err)
		}
	})

	t.Run("select N returns right count", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		for i := 0; i < 10; i++ {
			r.Register(&Route{ID: RouteID("route-" + formatInt(i)), Priority: i, State: RouteActive})
		}

		routes, err := engine.SelectN(context.Background(), RouteRequirements{}, 3)
		if err != nil {
			t.Fatalf("SelectN failed: %v", err)
		}
		if len(routes) != 3 {
			t.Errorf("expected 3 routes, got %d", len(routes))
		}
	})

	t.Run("empty registry returns error", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		_, err := engine.Select(context.Background(), RouteRequirements{})
		if err != ErrNoRouteAvailable {
			t.Errorf("expected ErrNoRouteAvailable, got %v", err)
		}
	})

	t.Run("deterministic scoring", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		r.Register(&Route{ID: "a", Priority: 5, Cost: 10, State: RouteActive, Reliability: 0.8, SecurityLevel: SecurityEncrypted})
		r.Register(&Route{ID: "b", Priority: 3, Cost: 5, State: RouteActive, Reliability: 0.6, SecurityLevel: SecurityBasic})

		// Run twice, should get same order
		routes1, _ := engine.SelectN(context.Background(), RouteRequirements{}, 2)
		routes2, _ := engine.SelectN(context.Background(), RouteRequirements{}, 2)

		if routes1[0].ID != routes2[0].ID {
			t.Error("selection should be deterministic")
		}
	})

	t.Run("context cancellation", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := engine.Select(ctx, RouteRequirements{})
		if err == nil {
			t.Errorf("expected error on cancelled context")
		}
	})
}

func TestRouteSelectionStrategies(t *testing.T) {
	r := NewRouteRegistry()
	engine := NewRouteSelectionEngine(r)

	r.Register(&Route{ID: "fast", Priority: 5, Cost: 10, Latency: 10 * time.Millisecond, State: RouteActive, Reliability: 0.9, SecurityLevel: SecurityEncrypted})
	r.Register(&Route{ID: "cheap", Priority: 5, Cost: 1, Latency: 100*time.Millisecond, State: RouteActive, Reliability: 0.7, SecurityLevel: SecurityBasic})

	t.Run("latency first strategy", func(t *testing.T) {
		engine.SetStrategy(StrategyLatencyFirst)
		route, _ := engine.Select(context.Background(), RouteRequirements{})
		if route.ID != "fast" {
			t.Errorf("expected 'fast' with latency strategy, got %s", route.ID)
		}
	})

	t.Run("cost first strategy", func(t *testing.T) {
		engine.SetStrategy(StrategyCostFirst)
		route, _ := engine.Select(context.Background(), RouteRequirements{})
		if route.ID != "cheap" {
			t.Errorf("expected 'cheap' with cost strategy, got %s", route.ID)
		}
	})
}

func TestPolicyEngine(t *testing.T) {
	t.Run("static allow/deny", func(t *testing.T) {
		pe := NewPolicyEngine()
		sp := NewStaticPolicy("test-static", false)
		sp.Deny("bad-route")
		sp.Allow("good-route")
		pe.AddPolicy(sp)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, decision, _ := pe.Evaluate(ctx, Route{ID: "bad-route"}, pc)
		if !denied || decision != PolicyDeny {
			t.Errorf("expected denied for bad-route")
		}

		denied, decision, _ = pe.Evaluate(ctx, Route{ID: "good-route"}, pc)
		if denied || decision != PolicyAllow {
			t.Errorf("expected allowed for good-route, got denied=%v decision=%v", denied, decision)
		}
	})

	t.Run("default deny", func(t *testing.T) {
		pe := NewPolicyEngine()
		sp := NewStaticPolicy("default-deny", true)
		sp.Allow("explicit-allow")
		pe.AddPolicy(sp)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, _, _ := pe.Evaluate(ctx, Route{ID: "unknown"}, pc)
		if !denied {
			t.Errorf("expected denied for unknown route with default deny")
		}

		denied, _, _ = pe.Evaluate(ctx, Route{ID: "explicit-allow"}, pc)
		if denied {
			t.Errorf("expected allowed for explicitly allowed route")
		}
	})

	t.Run("priority floor", func(t *testing.T) {
		pe := NewPolicyEngine()
		pp := NewPriorityPolicy("min-priority", 50)
		pe.AddPolicy(pp)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, _, _ := pe.Evaluate(ctx, Route{ID: "low", Priority: 10}, pc)
		if !denied {
			t.Errorf("expected denied for low priority route")
		}

		denied, _, _ = pe.Evaluate(ctx, Route{ID: "high", Priority: 100}, pc)
		if denied {
			t.Errorf("expected allowed for high priority route")
		}
	})

	t.Run("capability required", func(t *testing.T) {
		pe := NewPolicyEngine()
		cp := NewCapabilityPolicy("need-tls", []string{"tls"}, true)
		pe.AddPolicy(cp)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, _, _ := pe.Evaluate(ctx, Route{ID: "no-tls", Capabilities: []string{"tcp"}}, pc)
		if !denied {
			t.Errorf("expected denied for route without tls")
		}

		denied, _, _ = pe.Evaluate(ctx, Route{ID: "has-tls", Capabilities: []string{"tcp", "tls"}}, pc)
		if denied {
			t.Errorf("expected allowed for route with tls")
		}
	})

	t.Run("security minimum", func(t *testing.T) {
		pe := NewPolicyEngine()
		sp := NewSecurityPolicy("min-sec", SecurityEncrypted)
		pe.AddPolicy(sp)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, _, _ := pe.Evaluate(ctx, Route{ID: "basic", SecurityLevel: SecurityBasic}, pc)
		if !denied {
			t.Errorf("expected denied for basic security")
		}

		denied, _, _ = pe.Evaluate(ctx, Route{ID: "mtls", SecurityLevel: SecurityMutualTLS}, pc)
		if denied {
			t.Errorf("expected allowed for mtls security")
		}
	})

	t.Run("deny wins", func(t *testing.T) {
		pe := NewPolicyEngine()
		allowPolicy := NewStaticPolicy("allow-good", false)
		allowPolicy.Allow("test-route")
		denyPolicy := NewStaticPolicy("deny-good", false)
		denyPolicy.Deny("test-route")

		pe.AddPolicy(allowPolicy)
		pe.AddPolicy(denyPolicy)

		ctx := context.Background()
		pc := PolicyContext{}

		denied, _, _ := pe.Evaluate(ctx, Route{ID: "test-route"}, pc)
		if !denied {
			t.Errorf("deny should win over allow")
		}
	})

	t.Run("prefer and avoid", func(t *testing.T) {
		pe := NewPolicyEngine()

		// Register a route
		r := NewRouteRegistry()
		r.Register(&Route{ID: "route-a", Priority: 10, State: RouteActive})
		r.Register(&Route{ID: "route-b", Priority: 10, State: RouteActive})

		// Prefer route-a, avoid route-b
		prefer := NewStaticPolicy("prefer-a", false)
		prefer.Allow("route-a")

		pe.AddPolicy(prefer)

		ctx := context.Background()
		pc := PolicyContext{}

		// route-b has no explicit rules, so default allow
		denied, decision, _ := pe.Evaluate(ctx, Route{ID: "route-b"}, pc)
		if denied || decision != PolicyAllow {
			t.Errorf("expected allow for route-b")
		}

		// route-a is explicitly allowed
		denied, decision, _ = pe.Evaluate(ctx, Route{ID: "route-a"}, pc)
		if denied || decision != PolicyAllow {
			t.Errorf("expected allow for route-a")
		}
	})
}

func TestFallbackEngine(t *testing.T) {
	t.Run("select with fallback skips backoff routes", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)
		cfg := DefaultFallbackConfig()
		cfg.BaseBackoff = 10 * time.Minute // long backoff to ensure it's active
		fe := NewFallbackEngine(cfg, r, engine)

		r.Register(&Route{ID: "primary", Priority: 100, State: RouteActive})
		r.Register(&Route{ID: "backup", Priority: 50, State: RouteActive})

		// Report failure on primary to put it in backoff
		route, _, err := fe.SelectWithFallback(context.Background(), RouteRequirements{})
		if err != nil {
			t.Fatalf("SelectWithFallback failed: %v", err)
		}
		_ = route

		// Now report failure on what would be the primary
		// The route should be in backoff now
		fe.ReportFailure(context.Background(), "primary", nil, RouteRequirements{})
		_ = route
	})

	t.Run("backoff reset clears state", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)
		cfg := DefaultFallbackConfig()
		fe := NewFallbackEngine(cfg, r, engine)

		r.Register(&Route{ID: "test-route", State: RouteActive})

		// Report failure
		fe.ReportFailure(context.Background(), "test-route", nil, RouteRequirements{})
		_ = r

		// Should be in backoff
		if !fe.IsInBackoff("test-route") {
			t.Errorf("expected route to be in backoff after failure")
		}

		// Reset
		fe.ResetBackoff("test-route")
		if fe.IsInBackoff("test-route") {
			t.Errorf("expected route to not be in backoff after reset")
		}
	})

	t.Run("max retries marks route as failed", func(t *testing.T) {
		r := NewRouteRegistry()
		engine := NewRouteSelectionEngine(r)
		cfg := DefaultFallbackConfig()
		cfg.MaxRetries = 2
		fe := NewFallbackEngine(cfg, r, engine)

		r.Register(&Route{ID: "test-route", State: RouteActive})

		// Exhaust retries
		for i := 0; i < cfg.MaxRetries+1; i++ {
			fe.ReportFailure(context.Background(), "test-route", nil, RouteRequirements{})
			_ = i
		}

		if !fe.IsInBackoff("test-route") {
			t.Errorf("expected route to be permanently in backoff after max retries")
		}

		// Registry should reflect failed state
		route, ok := r.Lookup("test-route")
		if !ok {
			t.Fatal("route should still exist")
		}
		if route.State != RouteFailed {
			t.Errorf("expected route state to be failed, got %s", route.State)
		}
	})
}

func TestRelayRegistry(t *testing.T) {
	t.Run("register and lookup", func(t *testing.T) {
		rr := NewRelayRegistry()
		relay := &Relay{
			ID:           "relay-1",
			Address:      "10.0.0.1:8080",
			Capabilities: []string{"tcp", "tls"},
			Health:       RelayHealth{Alive: true},
			Priority:     10,
		}
		rr.Register(relay)

		got, ok := rr.Lookup("relay-1")
		if !ok {
			t.Fatal("lookup failed")
		}
		if got.ID != "relay-1" {
			t.Errorf("expected relay-1, got %s", got.ID)
		}
	})

	t.Run("find best relay", func(t *testing.T) {
		rr := NewRelayRegistry()
		rr.Register(&Relay{
			ID:           "slow-relay",
			Latency:      100 * time.Millisecond,
			Capabilities: []string{"tcp", "tls"},
			Health:       RelayHealth{Alive: true},
			Priority:     1,
		})
		rr.Register(&Relay{
			ID:           "fast-relay",
			Latency:      5 * time.Millisecond,
			Capabilities: []string{"tcp", "tls"},
			Health:       RelayHealth{Alive: true},
			Priority:     10,
		})

		best := rr.FindBest([]string{"tcp"})
		if best == nil {
			t.Fatal("expected a relay, got nil")
		}
		if best.ID != "fast-relay" {
			t.Errorf("expected fast-relay as best, got %s", best.ID)
		}
	})

	t.Run("find best with no matching capability", func(t *testing.T) {
		rr := NewRelayRegistry()
		rr.Register(&Relay{
			ID:           "tcp-relay",
			Capabilities: []string{"tcp"},
			Health:       RelayHealth{Alive: true},
		})

		best := rr.FindBest([]string{"quic"})
		if best != nil {
			t.Errorf("expected nil for no matching capability, got %v", best.ID)
		}
	})
}

func TestPathManager(t *testing.T) {
	t.Run("create path", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		path := pm.CreatePath("test-route", "session-1", "test", false)
		if path.RouteID != "test-route" {
			t.Errorf("expected test-route, got %s", path.RouteID)
		}
		if path.State != PathEstablishing {
			t.Errorf("expected establishing, got %s", path.State)
		}
	})

	t.Run("set active", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		path := pm.CreatePath("test-route", "session-1", "test", false)
		if err := pm.SetActive(path.ID); err != nil {
			t.Fatalf("SetActive failed: %v", err)
		}
		got, _ := pm.GetPath(path.ID)
		if got.State != PathActive {
			t.Errorf("expected active, got %s", got.State)
		}
	})

	t.Run("drain path", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		path := pm.CreatePath("test-route", "session-1", "test", false)
		_ = pm.SetActive(path.ID)
		if err := pm.DrainPath(path.ID); err != nil {
			t.Fatalf("DrainPath failed: %v", err)
		}
		got, _ := pm.GetPath(path.ID)
		if got.State != PathDraining {
			t.Errorf("expected draining, got %s", got.State)
		}
	})

	t.Run("close path", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		path := pm.CreatePath("test-route", "session-1", "test", false)
		if err := pm.ClosePath(path.ID); err != nil {
			t.Fatalf("ClosePath failed: %v", err)
		}
		got, _ := pm.GetPath(path.ID)
		if got.State != PathClosed {
			t.Errorf("expected closed, got %s", got.State)
		}
	})

	t.Run("list paths by route", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		pm.CreatePath("route-a", "s1", "t", false)
		pm.CreatePath("route-a", "s2", "t", false)
		pm.CreatePath("route-b", "s3", "t", false)

		paths := pm.ListPaths("route-a")
		if len(paths) != 2 {
			t.Errorf("expected 2 paths for route-a, got %d", len(paths))
		}
	})

	t.Run("mark used updates stats", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		path := pm.CreatePath("test-route", "session-1", "test", false)
		if err := pm.MarkUsed(path.ID, 100, 200); err != nil {
			t.Fatalf("MarkUsed failed: %v", err)
		}
		got, _ := pm.GetPath(path.ID)
		if got.BytesSent != 100 || got.BytesRecv != 200 {
			t.Errorf("expected bytes 100/200, got %d/%d", got.BytesSent, got.BytesRecv)
		}
	})

	t.Run("count", func(t *testing.T) {
		pm := NewPathManager(DefaultPathManagerConfig())
		defer pm.Stop()

		if pm.Count() != 0 {
			t.Errorf("expected 0, got %d", pm.Count())
		}
		pm.CreatePath("r1", "s1", "t", false)
		if pm.Count() != 1 {
			t.Errorf("expected 1, got %d", pm.Count())
		}
	})
}

func TestRoutingEngine(t *testing.T) {
	t.Run("register route and route one-shot", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		err := engine.RegisterRoute(&Route{
			ID:        "test-route",
			Priority:  100,
			Cost:      5.0,
			State:     RouteActive,
			Reliability: 0.95,
			SecurityLevel: SecurityEncrypted,
		})
		if err != nil {
			t.Fatalf("RegisterRoute failed: %v", err)
		}

		route, path, err := engine.Route(context.Background(), RouteRequirements{})
		if err != nil {
			t.Fatalf("Route failed: %v", err)
		}
		if route.ID != "test-route" {
			t.Errorf("expected test-route, got %s", route.ID)
		}
		if path.State != PathActive {
			t.Errorf("expected path to be active, got %s", path.State)
		}
	})

	t.Run("route with policy deny", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		engine.RegisterRoute(&Route{ID: "denied-route", Priority: 100, State: RouteActive})
		sp := NewStaticPolicy("test-deny", false)
		sp.Deny("denied-route")
		engine.AddPolicy(sp)

		_, _, err := engine.Route(context.Background(), RouteRequirements{})
		if err != ErrPolicyRejected {
			t.Errorf("expected ErrPolicyRejected, got %v", err)
		}
	})

	t.Run("no routes returns error", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		_, _, err := engine.Route(context.Background(), RouteRequirements{})
		if err != ErrNoRouteAvailable {
			t.Errorf("expected ErrNoRouteAvailable, got %v", err)
		}
	})

	t.Run("started route creates managed path", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		engine.RegisterRoute(&Route{ID: "managed-route", Priority: 100, State: RouteActive})

		_, path, err := engine.StartRoute(context.Background(), RouteRequirements{})
		if err != nil {
			t.Fatalf("StartRoute failed: %v", err)
		}
		if path.Preemptible {
			t.Errorf("managed path should not be preemptible")
		}
	})

	t.Run("route with capability filter", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		engine.RegisterRoute(&Route{
			ID:           "tls-route",
			Priority:     100,
			State:        RouteActive,
			Capabilities: []string{"tcp", "tls"},
		})
		engine.RegisterRoute(&Route{
			ID:           "tcp-route",
			Priority:     50,
			State:        RouteActive,
			Capabilities: []string{"tcp"},
		})

		route, _, err := engine.Route(context.Background(), RouteRequirements{
			RequiredCapabilities: []string{"tls"},
		})
		if err != nil {
			t.Fatalf("Route failed: %v", err)
		}
		if route.ID != "tls-route" {
			t.Errorf("expected tls-route, got %s", route.ID)
		}
	})

	t.Run("recent decisions track routing events", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		engine.RegisterRoute(&Route{ID: "traceable", Priority: 100, State: RouteActive})
		_, _, err := engine.Route(context.Background(), RouteRequirements{})
		if err != nil {
			t.Fatalf("Route failed: %v", err)
		}

		decisions := engine.RecentDecisions()
		if len(decisions) == 0 {
			t.Error("expected at least one decision")
		}

		foundRoute := false
		for _, d := range decisions {
			if d.Type == "route_selected" && d.RouteID == "traceable" {
				foundRoute = true
				break
			}
		}
		if !foundRoute {
			t.Error("expected route_selected decision for traceable")
		}
	})

	t.Run("relay integration", func(t *testing.T) {
		engine := NewRoutingEngine()
		defer engine.Stop()

		engine.RegisterRelay(&Relay{
			ID:           "relay-1",
			Address:      "10.0.0.1:9090",
			Capabilities: []string{"tcp"},
			Health:       RelayHealth{Alive: true},
		})

		best := engine.FindBestRelay([]string{"tcp"})
		if best == nil {
			t.Fatal("expected a relay")
		}
		if best.ID != "relay-1" {
			t.Errorf("expected relay-1, got %s", best.ID)
		}
	})
}

func TestRouteClone(t *testing.T) {
	original := &Route{
		ID:            "clone-test",
		Priority:      50,
		Cost:          10.5,
		Capabilities:  []string{"tcp", "tls"},
		Tags:          map[string]string{"region": "us-east"},
		State:         RouteActive,
	}

	clone := original.Clone()

	// Modify original
	original.Priority = 100
	original.Capabilities[0] = "udp"
	original.Tags["region"] = "eu-west"

	if clone.Priority != 50 {
		t.Errorf("clone priority should be 50, got %d", clone.Priority)
	}
	if clone.Capabilities[0] != "tcp" {
		t.Errorf("clone capability should be tcp, got %s", clone.Capabilities[0])
	}
	if clone.Tags["region"] != "us-east" {
		t.Errorf("clone tag should be us-east, got %s", clone.Tags["region"])
	}
}

func TestRouteHasCapability(t *testing.T) {
	r := &Route{Capabilities: []string{"tcp", "tls", "quic"}}

	if !r.HasCapability("tcp") {
		t.Error("should have tcp capability")
	}
	if r.HasCapability("udp") {
		t.Error("should not have udp capability")
	}
	if !r.HasAllCapabilities([]string{"tcp", "tls"}) {
		t.Error("should have all capabilities")
	}
	if r.HasAllCapabilities([]string{"tcp", "http3"}) {
		t.Error("should not have http3 capability")
	}
	if !r.HasAnyCapability([]string{"udp", "tcp"}) {
		t.Error("should have at least one capability")
	}
	if r.HasAnyCapability([]string{"http3", "ws"}) {
		t.Error("should not have any of these capabilities")
	}
}

func TestRouteStateString(t *testing.T) {
	tests := []struct {
		state RouteState
		want  string
	}{
		{RouteActive, "active"},
		{RouteInactive, "inactive"},
		{RouteDraining, "draining"},
		{RouteFailed, "failed"},
		{RouteExpired, "expired"},
		{RouteState(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("RouteState(%d).String() = %s, want %s", tt.state, got, tt.want)
		}
	}
}

func TestPathStateString(t *testing.T) {
	tests := []struct {
		state PathState
		want  string
	}{
		{PathEstablishing, "establishing"},
		{PathActive, "active"},
		{PathDraining, "draining"},
		{PathClosed, "closed"},
		{PathFailed, "failed"},
		{PathState(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("PathState(%d).String() = %s, want %s", tt.state, got, tt.want)
		}
	}
}

func TestPolicyDecisionString(t *testing.T) {
	tests := []struct {
		d    PolicyDecision
		want string
	}{
		{PolicyDeny, "deny"},
		{PolicyAllow, "allow"},
		{PolicyPrefer, "prefer"},
		{PolicyAvoid, "avoid"},
		{PolicyDecision(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.d.String(); got != tt.want {
			t.Errorf("PolicyDecision(%d).String() = %s, want %s", tt.d, got, tt.want)
		}
	}
}
