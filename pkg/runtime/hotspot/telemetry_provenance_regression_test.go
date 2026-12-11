package hotspot

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"
)

type telemetryProvenanceMetrics struct {
	active      int
	activeCalls int
}

func (*telemetryProvenanceMetrics) HotspotOverlayCount(int) {}
func (m *telemetryProvenanceMetrics) HotspotActiveInterfaces(n int) {
	m.active = n
	m.activeCalls++
}
func (*telemetryProvenanceMetrics) HotspotSwitchesInc() {}
func (*telemetryProvenanceMetrics) HotspotFailuresInc() {}

func newTelemetryProvenanceManager(t *testing.T) (*HotspotManager, *telemetryProvenanceMetrics) {
	t.Helper()
	cfg := DefaultHotspotConfig()
	// Inject observation ages rather than waiting for a timer or starting a loop.
	cfg.HealthTTL = time.Hour
	hm := NewHotspotManager(cfg, DefaultConnectivityPolicy(), func(string, ...interface{}) {})
	if err := hm.RegisterInterface(InterfaceInfo{ID: "telemetry-if", Available: true}); err != nil {
		t.Fatal(err)
	}
	metrics := &telemetryProvenanceMetrics{}
	hm.SetMetricsCollector(metrics)
	return hm, metrics
}

func telemetryProvenanceHealth(now time.Time) InterfaceHealth {
	return InterfaceHealth{
		InterfaceID: "telemetry-if",
		Status:      SensorObserved,
		Source:      "regression-provider",
		Latency:     10 * time.Millisecond,
		PacketLoss:  0.001,
		Jitter:      time.Millisecond,
		Bandwidth:   25,
		Stability:   0.99,
		LinkHealth:  0.95,
		Congestion:  0.1,
		CheckedAt:   now,
		Alive:       true,
	}
}

func TestTelemetryProvenanceExpiredInterfacesDoNotCountActive(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*InterfaceHealth)
		active int
	}{
		{name: "fresh", mutate: func(*InterfaceHealth) {}, active: 1},
		{name: "expired", mutate: func(h *InterfaceHealth) { h.CheckedAt = h.CheckedAt.Add(-2 * time.Hour) }},
		{name: "missing_timestamp", mutate: func(h *InterfaceHealth) { h.CheckedAt = time.Time{} }},
		{name: "future_timestamp", mutate: func(h *InterfaceHealth) { h.CheckedAt = h.CheckedAt.Add(2 * time.Hour) }},
		{name: "unknown", mutate: func(h *InterfaceHealth) { h.Status = SensorUnknown }},
		{name: "unsupported", mutate: func(h *InterfaceHealth) { h.Status = SensorUnsupported }},
		{name: "provider_error", mutate: func(h *InterfaceHealth) { h.Error = "provider failed" }},
		{name: "observed_down", mutate: func(h *InterfaceHealth) { h.Alive = false }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, metrics := newTelemetryProvenanceManager(t)
			health := telemetryProvenanceHealth(time.Now())
			tc.mutate(&health)
			hm.UpdateInterfaceHealth(health.InterfaceID, health)
			before, ok := hm.GetInterfaceHealth(health.InterfaceID)
			if !ok {
				t.Fatal("missing retained observation")
			}
			// Exercise the actual periodic evaluator without a background goroutine.
			hm.mu.Lock()
			hm.phase = PhaseRunning
			hm.mu.Unlock()
			hm.evaluateAll()
			if metrics.activeCalls != 1 || metrics.active != tc.active {
				t.Errorf("active gauge = %d (%d calls), want %d (one call)", metrics.active, metrics.activeCalls, tc.active)
			}
			if eligible := hm.meetsQoS(QSBBestEffort, before); eligible != (tc.active == 1) {
				t.Errorf("best-effort eligibility = %v, want %v", eligible, tc.active == 1)
			}
			after, ok := hm.GetInterfaceHealth(health.InterfaceID)
			if !ok || !reflect.DeepEqual(before, after) || !after.CheckedAt.Equal(health.CheckedAt) {
				t.Errorf("evaluation changed historical observation: before=%+v after=%+v", before, after)
			}
		})
	}
}

func TestTelemetryProvenanceRejectInvalidCompleteHealthVectors(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*InterfaceHealth)
	}{
		{name: "negative_latency", mutate: func(h *InterfaceHealth) { h.Latency = -time.Nanosecond }},
		{name: "negative_jitter", mutate: func(h *InterfaceHealth) { h.Jitter = -time.Nanosecond }},
		{name: "review_counterexample", mutate: func(h *InterfaceHealth) {
			h.Latency = -time.Millisecond
			h.PacketLoss = -0.5
			h.Bandwidth = math.Inf(1)
		}},
	}
	badNumbers := []struct {
		name  string
		value float64
	}{
		{name: "negative", value: -0.5},
		{name: "nan", value: math.NaN()},
		{name: "positive_infinity", value: math.Inf(1)},
		{name: "negative_infinity", value: math.Inf(-1)},
	}
	for _, bad := range badNumbers {
		bad := bad
		cases = append(cases, struct {
			name   string
			mutate func(*InterfaceHealth)
		}{name: "bandwidth_" + bad.name, mutate: func(h *InterfaceHealth) { h.Bandwidth = bad.value }})
	}
	fractions := []struct {
		name string
		set  func(*InterfaceHealth, float64)
	}{
		{name: "packet_loss", set: func(h *InterfaceHealth, v float64) { h.PacketLoss = v }},
		{name: "stability", set: func(h *InterfaceHealth, v float64) { h.Stability = v }},
		{name: "link_health", set: func(h *InterfaceHealth, v float64) { h.LinkHealth = v }},
		{name: "congestion", set: func(h *InterfaceHealth, v float64) { h.Congestion = v }},
	}
	for _, field := range fractions {
		field := field
		values := append([]struct {
			name  string
			value float64
		}{}, badNumbers...)
		values = append(values, struct {
			name  string
			value float64
		}{name: "above_one", value: 1.01})
		for _, bad := range values {
			bad := bad
			cases = append(cases, struct {
				name   string
				mutate func(*InterfaceHealth)
			}{name: field.name + "_" + bad.name, mutate: func(h *InterfaceHealth) { field.set(h, bad.value) }})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, _ := newTelemetryProvenanceManager(t)
			health := telemetryProvenanceHealth(time.Now())
			hm.UpdateInterfaceHealth(health.InterfaceID, health)
			hm.mu.Lock()
			hm.ifaceScores[health.InterfaceID] = 0.9
			hm.mu.Unlock()
			tc.mutate(&health)
			// The eligibility boundary must also reject an untrusted raw vector.
			for _, qos := range []QoSClass{QoSRealTime, QoSInteractive, QoSStreaming, QSGBulk, QSBBestEffort} {
				if hm.meetsQoS(qos, &health) {
					t.Errorf("invalid raw vector satisfies %s QoS", qos)
				}
			}
			hm.UpdateInterfaceHealth(health.InterfaceID, health)
			stored, ok := hm.GetInterfaceHealth(health.InterfaceID)
			if !ok {
				t.Fatal("missing explicit invalid-reading result")
			}
			if stored.Status != SensorError || stored.Error == "" || stored.Alive {
				t.Errorf("invalid reading looks observed/healthy: %+v", stored)
			}
			if stored.Source != health.Source || !stored.CheckedAt.Equal(health.CheckedAt) {
				t.Errorf("provider provenance changed: got %+v", stored)
			}
			if _, err := json.Marshal(stored); err != nil {
				t.Errorf("invalid vector poisoned retained JSON: %v", err)
			}
			for _, qos := range []QoSClass{QoSRealTime, QoSInteractive, QoSStreaming, QSGBulk, QSBBestEffort} {
				if hm.meetsQoS(qos, stored) {
					t.Errorf("rejected vector satisfies %s QoS", qos)
				}
			}
			overlay, err := hm.CreateOverlay("telemetry-overlay", QSBBestEffort, "test-peer")
			if err != nil {
				t.Fatal(err)
			}
			overlay.mu.Lock()
			overlay.ActiveOn = health.InterfaceID
			overlay.mu.Unlock()
			exported := hm.Health()
			if len(exported) != 1 {
				t.Fatalf("overlay health count = %d, want 1", len(exported))
			}
			if exported[0].Status != SensorError || exported[0].ScoreStatus != SensorUnknown || exported[0].CurrentScore != 0 || exported[0].Error == "" {
				t.Errorf("invalid vector published as valid/scored health: %+v", exported[0])
			}
			if _, err := json.Marshal(exported); err != nil {
				t.Errorf("invalid vector poisoned public health JSON: %v", err)
			}
		})
	}
}

func TestTelemetryProvenanceValidHealthVectorsAndMissingEvidence(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*InterfaceHealth)
		status SensorStatus
	}{
		{name: "healthy_observation", mutate: func(*InterfaceHealth) {}, status: SensorObserved},
		{name: "observed_zeros", mutate: func(h *InterfaceHealth) {
			*h = InterfaceHealth{Status: SensorObserved, Source: h.Source, CheckedAt: h.CheckedAt, Alive: true}
		}, status: SensorObserved},
		{name: "fraction_upper_bound", mutate: func(h *InterfaceHealth) {
			h.PacketLoss, h.Stability, h.LinkHealth, h.Congestion = 1, 1, 1, 1
		}, status: SensorObserved},
		{name: "omitted_status", mutate: func(h *InterfaceHealth) { h.Status = "" }, status: SensorUnknown},
		{name: "unknown_status", mutate: func(h *InterfaceHealth) { h.Status = SensorUnknown }, status: SensorUnknown},
		{name: "unsupported_status", mutate: func(h *InterfaceHealth) { h.Status = SensorUnsupported }, status: SensorUnsupported},
		{name: "error_status", mutate: func(h *InterfaceHealth) { h.Status = SensorError }, status: SensorError},
		{name: "observed_with_provider_error", mutate: func(h *InterfaceHealth) { h.Error = "measurement failed" }, status: SensorError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, metrics := newTelemetryProvenanceManager(t)
			health := telemetryProvenanceHealth(time.Now())
			tc.mutate(&health)
			hm.UpdateInterfaceHealth("telemetry-if", health)
			stored, ok := hm.GetInterfaceHealth("telemetry-if")
			if !ok {
				t.Fatal("missing health")
			}
			if stored.Status != tc.status || stored.Source != health.Source || !stored.CheckedAt.Equal(health.CheckedAt) {
				t.Errorf("status/provenance = %+v, want status %q and unchanged provenance", stored, tc.status)
			}
			wantObserved := tc.status == SensorObserved
			if got := hm.meetsQoS(QSBBestEffort, stored); got != wantObserved {
				t.Errorf("best-effort eligibility = %v, want %v", got, wantObserved)
			}
			hm.mu.Lock()
			hm.phase = PhaseRunning
			hm.mu.Unlock()
			hm.evaluateAll()
			wantActive := 0
			if wantObserved {
				wantActive = 1
			}
			if metrics.activeCalls != 1 || metrics.active != wantActive {
				t.Errorf("active gauge = %d (%d calls), want %d (one call)", metrics.active, metrics.activeCalls, wantActive)
			}
			if _, err := json.Marshal(stored); err != nil {
				t.Errorf("health JSON: %v", err)
			}
		})
	}
}

// A caller's explicit complete observation is admitted at receipt time without
// claiming that ingestion measured the vector at that instant.
func TestTelemetryProvenanceCallerReceiptCompatibility(t *testing.T) {
	hm, metrics := newTelemetryProvenanceManager(t)
	health := telemetryProvenanceHealth(time.Time{})
	health.Source = ""
	input := health
	before := time.Now()
	hm.UpdateInterfaceHealth(health.InterfaceID, health)
	after := time.Now()
	stored, ok := hm.GetInterfaceHealth(health.InterfaceID)
	if !ok {
		t.Fatal("missing explicit caller observation")
	}
	if !reflect.DeepEqual(health, input) {
		t.Fatal("ingestion changed the caller's value")
	}
	if stored.Status != SensorObserved || stored.Source != "caller" || !stored.CheckedAt.IsZero() {
		t.Fatalf("receipt fabricated measurement provenance: %+v", stored)
	}
	if !hm.hasCurrentInterfaceHealth(stored, after) || !hm.meetsQoS(QoSInteractive, stored) {
		t.Error("valid explicit caller observation is not current/eligible at ingestion")
	}
	if hm.hasCurrentInterfaceHealth(stored, before.Add(-time.Nanosecond)) {
		t.Error("receipt observation was eligible before the update")
	}
	if hm.hasCurrentInterfaceHealth(stored, after.Add(hm.cfg.HealthTTL+time.Nanosecond)) {
		t.Error("receipt observation remained eligible beyond HealthTTL")
	}
	selector := NewAdaptiveRouteSelector(hm)
	best, err := selector.SelectBestInterface(NewOverlaySession("caller-route", QoSInteractive, "peer"), ConnectivityPolicy{})
	if err != nil {
		t.Fatalf("route rejected a current explicit caller observation: %v", err)
	}
	if best.InterfaceID != health.InterfaceID {
		t.Errorf("selected interface %q, want %q", best.InterfaceID, health.InterfaceID)
	}
	overlay, err := hm.CreateOverlay("caller-overlay", QoSInteractive, "peer")
	if err != nil {
		t.Fatal(err)
	}
	overlay.mu.Lock()
	overlay.ActiveOn = health.InterfaceID
	overlay.mu.Unlock()
	hm.mu.Lock()
	hm.phase = PhaseRunning
	hm.mu.Unlock()
	hm.evaluateAll()
	if metrics.activeCalls != 1 || metrics.active != 1 {
		t.Errorf("caller observation active gauge = %d (%d calls), want 1 (one call)", metrics.active, metrics.activeCalls)
	}
	exported := hm.Health()
	if len(exported) != 1 || exported[0].Source != "caller" || !exported[0].CheckedAt.IsZero() {
		t.Fatalf("public health fabricated a measurement timestamp: %+v", exported)
	}
	if _, err := json.Marshal(exported); err != nil {
		t.Errorf("caller observation JSON: %v", err)
	}
}

func TestTelemetryProvenanceCallerReceiptAdmissionBoundaries(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*InterfaceHealth, time.Time)
		current bool
		status  SensorStatus
	}{
		{name: "explicit_caller", mutate: func(*InterfaceHealth, time.Time) {}, current: true, status: SensorObserved},
		{name: "provider_missing_timestamp", mutate: func(h *InterfaceHealth, _ time.Time) { h.Source = "named-provider" }, status: SensorObserved},
		{name: "provider_named_caller_missing_timestamp", mutate: func(h *InterfaceHealth, _ time.Time) { h.Source = "caller" }, status: SensorObserved},
		{name: "caller_supplied_fresh", mutate: func(h *InterfaceHealth, now time.Time) { h.CheckedAt = now.Add(-time.Minute) }, current: true, status: SensorObserved},
		{name: "caller_supplied_stale", mutate: func(h *InterfaceHealth, now time.Time) { h.CheckedAt = now.Add(-2 * time.Hour) }, status: SensorObserved},
		{name: "caller_supplied_future", mutate: func(h *InterfaceHealth, now time.Time) { h.CheckedAt = now.Add(2 * time.Hour) }, status: SensorObserved},
		{name: "provider_supplied_fresh", mutate: func(h *InterfaceHealth, now time.Time) {
			h.Source, h.CheckedAt = "named-provider", now.Add(-time.Minute)
		}, current: true, status: SensorObserved},
		{name: "omitted_status", mutate: func(h *InterfaceHealth, _ time.Time) { h.Status = "" }, status: SensorUnknown},
		{name: "unknown", mutate: func(h *InterfaceHealth, _ time.Time) { h.Status = SensorUnknown }, status: SensorUnknown},
		{name: "unsupported", mutate: func(h *InterfaceHealth, _ time.Time) { h.Status = SensorUnsupported }, status: SensorUnsupported},
		{name: "error", mutate: func(h *InterfaceHealth, _ time.Time) { h.Error = "measurement failed" }, status: SensorError},
		{name: "negative_latency", mutate: func(h *InterfaceHealth, _ time.Time) { h.Latency = -time.Nanosecond }, status: SensorError},
		{name: "negative_loss", mutate: func(h *InterfaceHealth, _ time.Time) { h.PacketLoss = -0.01 }, status: SensorError},
		{name: "infinite_bandwidth", mutate: func(h *InterfaceHealth, _ time.Time) { h.Bandwidth = math.Inf(1) }, status: SensorError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, _ := newTelemetryProvenanceManager(t)
			health := telemetryProvenanceHealth(time.Time{})
			health.Source = ""
			tc.mutate(&health, time.Now())
			hm.UpdateInterfaceHealth(health.InterfaceID, health)
			stored, ok := hm.GetInterfaceHealth(health.InterfaceID)
			if !ok {
				t.Fatal("missing retained update")
			}
			wantSource := health.Source
			if wantSource == "" {
				wantSource = "caller"
			}
			if stored.Status != tc.status || stored.Source != wantSource || !stored.CheckedAt.Equal(health.CheckedAt) {
				t.Errorf("update changed status/provenance: got %+v, want status=%q source=%q checked_at=%v", stored, tc.status, wantSource, health.CheckedAt)
			}
			if current := hm.hasCurrentInterfaceHealth(stored, time.Now()); current != tc.current {
				t.Errorf("current = %v, want %v", current, tc.current)
			}
			if _, err := json.Marshal(stored); err != nil {
				t.Errorf("retained update JSON: %v", err)
			}
		})
	}
}

func TestTelemetryProvenanceCallerReceiptDoesNotTransfer(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*testing.T, *HotspotManager, *InterfaceHealth)
	}{
		{name: "edited_copy", mutate: func(_ *testing.T, _ *HotspotManager, h *InterfaceHealth) { h.Latency += time.Millisecond }},
		{name: "another_interface", mutate: func(_ *testing.T, _ *HotspotManager, h *InterfaceHealth) { h.InterfaceID = "other-interface" }},
		{name: "provider_replacement", mutate: func(t *testing.T, hm *HotspotManager, h *InterfaceHealth) {
			replacement := *h
			replacement.Source = "named-provider"
			hm.UpdateInterfaceHealth(h.InterfaceID, replacement)
		}},
		{name: "invalid_replacement", mutate: func(t *testing.T, hm *HotspotManager, h *InterfaceHealth) {
			replacement := *h
			replacement.Source = ""
			replacement.Bandwidth = math.Inf(1)
			hm.UpdateInterfaceHealth(h.InterfaceID, replacement)
		}},
		{name: "unregistered", mutate: func(t *testing.T, hm *HotspotManager, h *InterfaceHealth) {
			if err := hm.UnregisterInterface(h.InterfaceID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "reregistered", mutate: func(t *testing.T, hm *HotspotManager, h *InterfaceHealth) {
			if err := hm.UnregisterInterface(h.InterfaceID); err != nil {
				t.Fatal(err)
			}
			if err := hm.RegisterInterface(InterfaceInfo{ID: h.InterfaceID, Available: true}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, _ := newTelemetryProvenanceManager(t)
			health := telemetryProvenanceHealth(time.Time{})
			health.Source = ""
			hm.UpdateInterfaceHealth(health.InterfaceID, health)
			stored, ok := hm.GetInterfaceHealth(health.InterfaceID)
			if !ok || !hm.hasCurrentInterfaceHealth(stored, time.Now()) {
				t.Fatal("caller observation was not current before replacement")
			}
			tc.mutate(t, hm, stored)
			if hm.hasCurrentInterfaceHealth(stored, time.Now()) {
				t.Error("old or edited observation borrowed receipt freshness")
			}
		})
	}
}
