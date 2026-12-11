package hotspot

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func qosTelemetryHealthy(at time.Time) InterfaceHealth {
	return InterfaceHealth{
		InterfaceID: "candidate",
		Status:      SensorObserved,
		Source:      "qos-regression-provider",
		Latency:     5 * time.Millisecond,
		Jitter:      time.Millisecond,
		Bandwidth:   100,
		Stability:   1,
		LinkHealth:  1,
		CheckedAt:   at,
		Alive:       true,
	}
}

type qosTelemetryInvalidCase struct {
	name   string
	change func(*InterfaceHealth)
}

func qosTelemetryInvalidCases() []qosTelemetryInvalidCase {
	return []qosTelemetryInvalidCase{
		{"negative_latency", func(h *InterfaceHealth) { h.Latency = -time.Nanosecond }},
		{"negative_jitter", func(h *InterfaceHealth) { h.Jitter = -time.Nanosecond }},
		{"nan_loss", func(h *InterfaceHealth) { h.PacketLoss = math.NaN() }},
		{"negative_loss", func(h *InterfaceHealth) { h.PacketLoss = -0.1 }},
		{"excess_loss", func(h *InterfaceHealth) { h.PacketLoss = 1.1 }},
		{"nan_bandwidth", func(h *InterfaceHealth) { h.Bandwidth = math.NaN() }},
		{"infinite_bandwidth", func(h *InterfaceHealth) { h.Bandwidth = math.Inf(1) }},
		{"negative_bandwidth", func(h *InterfaceHealth) { h.Bandwidth = -1 }},
		{"nan_stability", func(h *InterfaceHealth) { h.Stability = math.NaN() }},
		{"infinite_link_health", func(h *InterfaceHealth) { h.LinkHealth = math.Inf(-1) }},
		{"excess_link_health", func(h *InterfaceHealth) { h.LinkHealth = 1.1 }},
		{"infinite_congestion", func(h *InterfaceHealth) { h.Congestion = math.Inf(1) }},
	}
}

func qosTelemetryComponents(score *InterfaceScore) map[string]float64 {
	return map[string]float64{
		"total": score.Total, "latency": score.Latency, "packet_loss": score.PacketLoss,
		"jitter": score.Jitter, "bandwidth": score.Bandwidth, "stability": score.Stability,
		"link_health": score.LinkHealth, "cost": score.Cost, "power": score.Power,
		"policy_fit": score.PolicyFit,
	}
}

func qosTelemetryAssertJSON(t *testing.T, score *InterfaceScore) {
	t.Helper()
	if score == nil {
		t.Fatal("missing score")
	}
	for name, value := range qosTelemetryComponents(score) {
		if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 1 {
			t.Fatalf("%s is not a finite normalized score: %v", name, value)
		}
	}
	encoded, err := json.Marshal(score)
	if err != nil {
		t.Fatalf("exported score is not JSON-safe: %v", err)
	}
	var decoded InterfaceScore
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("score JSON roundtrip: %v", err)
	}
	if decoded.Status != score.Status || decoded.InterfaceID != score.InterfaceID {
		t.Fatalf("score JSON changed provenance: %s", encoded)
	}
	for name, want := range qosTelemetryComponents(score) {
		if got := qosTelemetryComponents(&decoded)[name]; got != want {
			t.Fatalf("score JSON changed %s: got %v, want %v", name, got, want)
		}
	}
}

func qosTelemetrySelector(t *testing.T) (*HotspotManager, *AdaptiveRouteSelector, *OverlaySession) {
	t.Helper()
	cfg := DefaultHotspotConfig()
	cfg.HealthTTL = time.Hour
	hm := NewHotspotManager(cfg, DefaultConnectivityPolicy(), func(string, ...interface{}) {})
	if err := hm.RegisterInterface(InterfaceInfo{ID: "candidate", Type: InterfaceWiFi, Available: true}); err != nil {
		t.Fatal(err)
	}
	os, err := hm.CreateOverlay("qos-provenance", QSBBestEffort, "peer")
	if err != nil {
		t.Fatal(err)
	}
	return hm, NewAdaptiveRouteSelector(hm), os
}

func TestQoSTelemetryProvenanceSelectionRejectsUntrustedHealth(t *testing.T) {
	cases := append(qosTelemetryInvalidCases(), []qosTelemetryInvalidCase{
		{"expired", func(h *InterfaceHealth) { h.CheckedAt = h.CheckedAt.Add(-2 * time.Hour) }},
		{"future", func(h *InterfaceHealth) { h.CheckedAt = h.CheckedAt.Add(2 * time.Hour) }},
		{"missing_time", func(h *InterfaceHealth) { h.CheckedAt = time.Time{} }},
		{"down", func(h *InterfaceHealth) { h.Alive = false }},
		{"unknown", func(h *InterfaceHealth) { h.Status = SensorUnknown }},
		{"unsupported", func(h *InterfaceHealth) { h.Status = SensorUnsupported }},
		{"provider_error", func(h *InterfaceHealth) { h.Status = SensorError }},
		{"missing_status", func(h *InterfaceHealth) { h.Status = "" }},
		{"nil", nil},
	}...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hm, selector, os := qosTelemetrySelector(t)
			health := qosTelemetryHealthy(time.Now().Add(-time.Minute))
			var raw *InterfaceHealth
			if tc.change != nil {
				tc.change(&health)
				raw = &health
			}
			// Exercise a preexisting raw record, bypassing ingestion sanitization.
			hm.mu.Lock()
			hm.ifaceHealth["candidate"] = raw
			hm.mu.Unlock()
			got, err := selector.SelectBestInterface(os, DefaultConnectivityPolicy())
			if err != ErrNoSuitableInterface || got != nil {
				t.Fatalf("untrusted stored health selected: score=%+v err=%v", got, err)
			}

			if err := hm.RegisterInterface(InterfaceInfo{ID: "fresh", Type: InterfaceWiFi, Available: true}); err != nil {
				t.Fatal(err)
			}
			hm.UpdateInterfaceHealth("fresh", qosTelemetryHealthy(time.Now().Add(-time.Minute)))
			got, err = selector.SelectBestInterface(os, DefaultConnectivityPolicy())
			if err != nil || got == nil || got.InterfaceID != "fresh" || got.Status != SensorObserved {
				t.Fatalf("fresh alternative not selected: score=%+v err=%v", got, err)
			}
			qosTelemetryAssertJSON(t, got)
		})
	}
}

func TestQoSTelemetryProvenanceScoreRejectsInvalidRawHealth(t *testing.T) {
	qm := NewQoSManager()
	for _, tc := range qosTelemetryInvalidCases() {
		t.Run(tc.name, func(t *testing.T) {
			health := qosTelemetryHealthy(time.Now().Add(-time.Minute))
			tc.change(&health)
			got := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
			if got == nil || got.Status != SensorError || got.InterfaceID != health.InterfaceID || len(got.Reasons) == 0 {
				t.Fatalf("invalid raw health published without error provenance: %+v", got)
			}
			for name, value := range qosTelemetryComponents(got) {
				if value != 0 {
					t.Fatalf("invalid raw health published measured %s: %v", name, value)
				}
			}
			qosTelemetryAssertJSON(t, got)
		})
	}
}

func TestQoSTelemetryProvenanceValidZerosAndDefaults(t *testing.T) {
	qm := NewQoSManager()
	ideal := qosTelemetryHealthy(time.Now().Add(-time.Minute))
	for _, qos := range []QoSClass{QoSRealTime, QoSInteractive, QoSStreaming, QSGBulk, QSBBestEffort} {
		t.Run(qos.String(), func(t *testing.T) {
			got := qm.ScoreInterface(qos, &ideal, DefaultConnectivityPolicy())
			if got == nil || got.Status != SensorObserved || math.Abs(got.Total-1) > 1e-12 || got.Power != 0 {
				t.Fatalf("valid default scoring changed: %+v", got)
			}
			qosTelemetryAssertJSON(t, got)
		})
	}
	t.Run("observed_zero_vector", func(t *testing.T) {
		health := InterfaceHealth{Status: SensorObserved, Source: "zero-provider", Alive: true, CheckedAt: time.Now().Add(-time.Minute)}
		got := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
		if got == nil || got.Status != SensorObserved || got.Bandwidth != 0 || got.Stability != 0 || got.LinkHealth != 0 || got.Power != 0 || got.Latency != 1 || got.PacketLoss != 1 || got.Jitter != 1 {
			t.Fatalf("valid zero vector lost measured meaning: %+v", got)
		}
		qosTelemetryAssertJSON(t, got)
		hm, selector, os := qosTelemetrySelector(t)
		hm.UpdateInterfaceHealth("candidate", health)
		got, err := selector.SelectBestInterface(os, DefaultConnectivityPolicy())
		if err != nil || got == nil || got.InterfaceID != "candidate" || got.Status != SensorObserved {
			t.Fatalf("valid zero vector rejected by selection: score=%+v err=%v", got, err)
		}
		qosTelemetryAssertJSON(t, got)
	})
	for _, status := range []SensorStatus{"", SensorUnknown, SensorUnsupported, SensorError} {
		t.Run("unobserved_"+string(status), func(t *testing.T) {
			health := ideal
			health.Status = status
			got := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
			if got == nil || got.Status == SensorObserved || got.Total != 0 {
				t.Fatalf("unobserved vector scored as measured: %+v", got)
			}
			qosTelemetryAssertJSON(t, got)
		})
	}
	t.Run("nil", func(t *testing.T) {
		got := qm.ScoreInterface(QSBBestEffort, nil, DefaultConnectivityPolicy())
		if got == nil || got.Status != SensorUnknown || got.Total != 0 {
			t.Fatalf("nil health scored as measured: %+v", got)
		}
		qosTelemetryAssertJSON(t, got)
	})
}

func TestQoSTelemetryProvenanceWeightsRejectInvalidRetainValid(t *testing.T) {
	cases := []struct {
		name    string
		weights QoSWeights
	}{
		{"nan", QoSWeights{Latency: math.NaN()}},
		{"positive_infinity", QoSWeights{Bandwidth: math.Inf(1)}},
		{"negative_infinity", QoSWeights{Jitter: math.Inf(-1)}},
		{"negative", QoSWeights{Power: -0.1}},
		{"finite_sum_overflow", QoSWeights{Latency: math.MaxFloat64, PacketLoss: math.MaxFloat64}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qm := NewQoSManager()
			prior := QoSWeights{Latency: 0.5, Bandwidth: 0.5, Stability: 0.25}
			qm.SetWeights(prior)
			health := qosTelemetryHealthy(time.Now().Add(-time.Minute))
			before := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
			qm.SetWeights(tc.weights)
			if got := qm.Weights(); got != prior {
				t.Fatalf("invalid weights replaced prior valid weights: got %+v, want %+v", got, prior)
			}
			after := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
			if after == nil || after.Status != SensorObserved || after.Total != before.Total {
				t.Fatalf("invalid weights changed valid score: before=%+v after=%+v", before, after)
			}
			qosTelemetryAssertJSON(t, after)
		})
	}
	t.Run("zero_weights_preserve_policy_bonus", func(t *testing.T) {
		qm := NewQoSManager()
		qm.SetWeights(QoSWeights{})
		if got := qm.Weights(); got != (QoSWeights{}) {
			t.Fatalf("zero weights rejected: %+v", got)
		}
		health := qosTelemetryHealthy(time.Now().Add(-time.Minute))
		got := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
		if got == nil || got.Status != SensorObserved || got.Total != 1 {
			t.Fatalf("zero weights lost existing policy bonus: %+v", got)
		}
		qosTelemetryAssertJSON(t, got)
		health.Bandwidth = 0
		got = qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
		if got == nil || got.Status != SensorObserved || got.Total != 0.5 {
			t.Fatalf("zero weights ignored actual policy mismatch: %+v", got)
		}
		qosTelemetryAssertJSON(t, got)
	})
	t.Run("largest_finite_single_weight", func(t *testing.T) {
		qm := NewQoSManager()
		weights := QoSWeights{Latency: math.MaxFloat64}
		qm.SetWeights(weights)
		if got := qm.Weights(); got != weights {
			t.Fatalf("finite nonoverflowing weight rejected: %+v", got)
		}
		health := qosTelemetryHealthy(time.Now().Add(-time.Minute))
		got := qm.ScoreInterface(QSBBestEffort, &health, DefaultConnectivityPolicy())
		if got == nil || got.Status != SensorObserved || got.Total != 1 {
			t.Fatalf("finite large weight corrupted valid score: %+v", got)
		}
		qosTelemetryAssertJSON(t, got)
	})
}
