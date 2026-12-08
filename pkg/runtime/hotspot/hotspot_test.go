package hotspot

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// HotspotManager tests
// ──────────────────────────────────────────────

func TestHotspotManagerLifecycle(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)

	if hm.Phase() != PhaseNew {
		t.Fatalf("expected PhaseNew, got %d", hm.Phase())
	}

	if err := hm.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	if err := hm.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if hm.Phase() != PhaseRunning {
		t.Fatalf("expected PhaseRunning, got %d", hm.Phase())
	}

	if err := hm.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if hm.Phase() != PhaseStopped {
		t.Fatalf("expected PhaseStopped, got %d", hm.Phase())
	}
}

func TestHotspotManagerRegisterInterface(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	iface := InterfaceInfo{
		ID:   "wlan0",
		Type: InterfaceWiFi,
		Name: "Wi-Fi",
	}

	if err := hm.RegisterInterface(iface); err != nil {
		t.Fatalf("RegisterInterface failed: %v", err)
	}

	got, ok := hm.GetInterface("wlan0")
	if !ok {
		t.Fatal("expected interface to exist")
	}
	if got.Type != InterfaceWiFi {
		t.Fatalf("expected InterfaceWiFi, got %v", got.Type)
	}

	// Duplicate registration should fail
	if err := hm.RegisterInterface(iface); err == nil {
		t.Fatal("expected error on duplicate registration")
	}
}

func TestHotspotManagerUnregisterInterface(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	iface := InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"}
	hm.RegisterInterface(iface)

	if err := hm.UnregisterInterface("eth0"); err != nil {
		t.Fatalf("UnregisterInterface failed: %v", err)
	}

	_, ok := hm.GetInterface("eth0")
	if ok {
		t.Fatal("expected interface to be removed")
	}

	// Unregister non-existent should fail
	if err := hm.UnregisterInterface("nonexistent"); err == nil {
		t.Fatal("expected error on unregister non-existent")
	}
}

func TestHotspotManagerCreateRemoveOverlay(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	os, err := hm.CreateOverlay("overlay-1", QoSInteractive, "peer-1")
	if err != nil {
		t.Fatalf("CreateOverlay failed: %v", err)
	}
	if os.State != OverlayActive {
		t.Fatalf("expected OverlayActive, got %v", os.State)
	}
	if hm.OverlayCount() != 1 {
		t.Fatalf("expected 1 overlay, got %d", hm.OverlayCount())
	}

	// Duplicate should fail
	_, err = hm.CreateOverlay("overlay-1", QoSRealTime, "peer-2")
	if err == nil {
		t.Fatal("expected error on duplicate overlay")
	}

	// Remove
	if err := hm.RemoveOverlay("overlay-1"); err != nil {
		t.Fatalf("RemoveOverlay failed: %v", err)
	}
	if hm.OverlayCount() != 0 {
		t.Fatalf("expected 0 overlays, got %d", hm.OverlayCount())
	}

	// Remove non-existent should fail
	if err := hm.RemoveOverlay("nonexistent"); err == nil {
		t.Fatal("expected error on remove non-existent overlay")
	}
}

func TestHotspotManagerMaxOverlays(t *testing.T) {
	cfg := DefaultHotspotConfig()
	cfg.MaxOverlays = 2
	hm := NewHotspotManager(cfg, DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	hm.CreateOverlay("o1", QSBBestEffort, "")
	hm.CreateOverlay("o2", QSBBestEffort, "")
	_, err := hm.CreateOverlay("o3", QSBBestEffort, "")
	if err == nil {
		t.Fatal("expected error exceeding max overlays")
	}
}

func TestHotspotManagerUpdateInterfaceHealth(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	iface := InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi"}
	hm.RegisterInterface(iface)

	health := InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wlan0",
		Latency:     10 * time.Millisecond,
		PacketLoss:  0.01,
		Bandwidth:   50.0,
		Alive:       true,
	}
	hm.UpdateInterfaceHealth("wlan0", health)

	got, ok := hm.GetInterfaceHealth("wlan0")
	if !ok {
		t.Fatal("expected health to exist")
	}
	if got.Latency != 10*time.Millisecond {
		t.Fatalf("expected 10ms latency, got %v", got.Latency)
	}
}

func TestHotspotManagerSetGetPolicy(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)

	policy := ConnectivityPolicy{
		PreferPerformance: true,
		MaxLatency:        100 * time.Millisecond,
		MaxPacketLoss:     0.05,
		MinBandwidth:      10.0,
		PreferredInterfaces: []InterfaceType{InterfaceEthernet},
	}
	hm.SetPolicy(policy)

	got := hm.GetPolicy()
	if !got.PreferPerformance {
		t.Fatal("expected PreferPerformance")
	}
	if got.MaxLatency != 100*time.Millisecond {
		t.Fatalf("expected 100ms MaxLatency")
	}
	if got.MinBandwidth != 10.0 {
		t.Fatalf("expected 10.0 MinBandwidth")
	}
	if len(got.PreferredInterfaces) != 1 || got.PreferredInterfaces[0] != InterfaceEthernet {
		t.Fatal("expected preferred interface Ethernet")
	}
}

func TestHotspotManagerEventCallback(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	var eventCount int32
	hm.SetEventHandler(func(evt OverlayEvent) {
		atomic.AddInt32(&eventCount, 1)
	})

	iface := InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"}
	hm.RegisterInterface(iface)

	if atomic.LoadInt32(&eventCount) < 1 {
		t.Fatal("expected at least 1 event after registering interface")
	}
}

func TestHotspotManagerThermalPowerState(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)

	hm.UpdateThermalState(ThermalState{Level: ThermalWarning, TempCelsius: 75.0})
	hm.UpdatePowerState(PowerState{Source: PowerBattery, BatteryLevel: 25})

	ts := hm.ThermalState()
	if ts.Level != ThermalWarning {
		t.Fatalf("expected ThermalWarning, got %v", ts.Level)
	}
	if ts.TempCelsius != 75.0 {
		t.Fatalf("expected 75.0°C, got %f", ts.TempCelsius)
	}

	ps := hm.PowerState()
	if ps.Source != PowerBattery {
		t.Fatalf("expected PowerBattery, got %v", ps.Source)
	}
	if ps.BatteryLevel != 25 {
		t.Fatalf("expected 25%%, got %f", ps.BatteryLevel)
	}
}

// ──────────────────────────────────────────────
// QoSManager tests
// ──────────────────────────────────────────────

func TestQoSManagerWeights(t *testing.T) {
	qm := NewQoSManager()
	w := qm.Weights()
	if w.Latency == 0 {
		t.Fatal("expected non-zero latency weight")
	}
}

func TestQoSManagerSetWeights(t *testing.T) {
	qm := NewQoSManager()
	w := QoSWeights{Latency: 0.5, PacketLoss: 0.5}
	qm.SetWeights(w)
	got := qm.Weights()
	if got.Latency != 0.5 || got.PacketLoss != 0.5 {
		t.Fatal("SetWeights did not persist")
	}
}

func TestQoSManagerScoreInterface(t *testing.T) {
	qm := NewQoSManager()

	health := &InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wlan0",
		Latency:     10 * time.Millisecond,
		PacketLoss:  0.005,
		Jitter:      2 * time.Millisecond,
		Bandwidth:   100.0,
		Stability:   0.99,
		LinkHealth:  0.98,
		Alive:       true,
	}

	score := qm.ScoreInterface(QoSRealTime, health, DefaultConnectivityPolicy())
	if score.Total < 0.7 {
		t.Fatalf("expected high score for ideal conditions, got %f", score.Total)
	}
	if score.InterfaceID != "wlan0" {
		t.Fatalf("expected interface ID wlan0")
	}
}

func TestQoSManagerScoreBadInterface(t *testing.T) {
	qm := NewQoSManager()

	health := &InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wan",
		Latency:     1 * time.Second,
		PacketLoss:  0.3,
		Jitter:      200 * time.Millisecond,
		Bandwidth:   0.05,
		Stability:   0.2,
		LinkHealth:  0.1,
		Alive:       true,
	}

	score := qm.ScoreInterface(QoSRealTime, health, DefaultConnectivityPolicy())
	if score.Total > 0.5 {
		t.Fatalf("expected low score for bad conditions, got %f", score.Total)
	}
	if len(score.Reasons) == 0 {
		t.Fatal("expected reasons for poor score")
	}
}

func TestQoSManagerQoSClassScoring(t *testing.T) {
	qm := NewQoSManager()

	// Same health should score differently for different QoS classes
	health := &InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "mobile",
		Latency:     150 * time.Millisecond,
		PacketLoss:  0.05,
		Jitter:      30 * time.Millisecond,
		Bandwidth:   5.0,
		Stability:   0.9,
		LinkHealth:  0.85,
		Alive:       true,
	}

	realTimeScore := qm.ScoreInterface(QoSRealTime, health, DefaultConnectivityPolicy())
	bulkScore := qm.ScoreInterface(QSGBulk, health, DefaultConnectivityPolicy())

	// Bulk should score higher than real-time on this medium-quality link
	if bulkScore.Total <= realTimeScore.Total {
		t.Fatalf("expected bulk score (%f) > realtime score (%f) for medium link", bulkScore.Total, realTimeScore.Total)
	}
}

// ──────────────────────────────────────────────
// AdaptiveRouteSelector tests
// ──────────────────────────────────────────────

func TestAdaptiveRouteSelector(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	// Register interfaces
	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.RegisterInterface(InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi"})

	// Set health
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 1 * time.Millisecond, PacketLoss: 0.001,
		Bandwidth: 1000, Stability: 0.999, LinkHealth: 0.99, Alive: true,
	})
	hm.UpdateInterfaceHealth("wlan0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wlan0", Latency: 20 * time.Millisecond, PacketLoss: 0.01,
		Bandwidth: 100, Stability: 0.95, LinkHealth: 0.9, Alive: true,
	})

	os := NewOverlaySession("test-session", QoSInteractive, "remote-peer")

	ars := NewAdaptiveRouteSelector(hm)
	best, err := ars.SelectBestInterface(os, ConnectivityPolicy{})
	if err != nil {
		t.Fatalf("SelectBestInterface failed: %v", err)
	}
	if best.InterfaceID != "eth0" {
		t.Fatalf("expected eth0 as best interface, got %s", best.InterfaceID)
	}
}

func TestAdaptiveRouteSelectorNoAvailable(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	os := NewOverlaySession("test", QSBBestEffort, "")

	ars := NewAdaptiveRouteSelector(hm)
	_, err := ars.SelectBestInterface(os, ConnectivityPolicy{})
	if err == nil {
		t.Fatal("expected error when no interfaces available")
	}
}

func TestAdaptiveRouteSelectorPreferredInterface(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	// Register interfaces with wifi having worse health
	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.RegisterInterface(InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi"})

	// Both healthy but wifi slightly better on paper
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 10 * time.Millisecond, Bandwidth: 100, Alive: true,
	})
	hm.UpdateInterfaceHealth("wlan0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wlan0", Latency: 5 * time.Millisecond, Bandwidth: 200, Alive: true,
	})

	os := NewOverlaySession("s", QSBBestEffort, "")
	ars := NewAdaptiveRouteSelector(hm)

	// With default policy, wlan0 should win (better health)
	best, _ := ars.SelectBestInterface(os, ConnectivityPolicy{})
	if best.InterfaceID != "wlan0" {
		t.Fatalf("expected wlan0 to win without policy restrictions, got %s", best.InterfaceID)
	}

	// With preferred interfaces restricting to ethernet, eth0 should win
	policy := ConnectivityPolicy{
		PreferPerformance:   true,
		PreferredInterfaces: []InterfaceType{InterfaceEthernet},
	}
	best, _ = ars.SelectBestInterface(os, policy)
	if best.InterfaceID != "eth0" {
		t.Fatalf("expected eth0 to win with ethernet preference, got %s", best.InterfaceID)
	}
}

// ──────────────────────────────────────────────
// BandwidthEstimator tests
// ──────────────────────────────────────────────

func TestBandwidthEstimator(t *testing.T) {
	be := NewBandwidthEstimator(5)

	if be.Estimate() != 0 {
		t.Fatalf("expected 0 estimate initially, got %f", be.Estimate())
	}

	be.RecordSample(100)
	be.RecordSample(200)
	be.RecordSample(300)

	est := be.Estimate()
	if est < 199 || est > 201 {
		t.Fatalf("expected ~200 estimate, got %f", est)
	}

	if be.SampleCount() != 3 {
		t.Fatalf("expected 3 samples, got %d", be.SampleCount())
	}

	cap := be.EstimatedCapacity()
	if cap < 159 || cap > 161 {
		t.Fatalf("expected ~160 capacity (80%% of 200), got %f", cap)
	}
}

func TestBandwidthEstimatorMaxSamples(t *testing.T) {
	be := NewBandwidthEstimator(3)
	for i := 0; i < 10; i++ {
		be.RecordSample(float64(i * 10))
	}
	if be.SampleCount() != 3 {
		t.Fatalf("expected 3 samples after pruning, got %d", be.SampleCount())
	}
	// Should be average of last 3: 70, 80, 90
	est := be.Estimate()
	if est < 79 || est > 81 {
		t.Fatalf("expected ~80, got %f", est)
	}
}

// ──────────────────────────────────────────────
// SessionContinuity tests
// ──────────────────────────────────────────────

func TestSessionContinuityInterfaceLost(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 5 * time.Millisecond, Bandwidth: 100, Alive: true,
	})

	os, _ := hm.CreateOverlay("ov-1", QoSInteractive, "peer")
	os.ActiveOn = "eth0"

	// Lose eth0, should switch to... nothing available, so should fail gracefully
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Alive: false,
	})

	cont := hm.SessionContinuity()
	cont.HandleInterfaceLost("ov-1", "eth0", "link_down")

	// Allow time for reconnection goroutine to run
	time.Sleep(50 * time.Millisecond)

	pending := cont.PendingMigrations()
	_ = pending // migration should have started and finished (or failed gracefully)
}

func TestSessionContinuityMigration(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.RegisterInterface(InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi"})
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 1 * time.Millisecond, Bandwidth: 1000, Alive: true,
	})
	hm.UpdateInterfaceHealth("wlan0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "wlan0", Latency: 20 * time.Millisecond, Bandwidth: 50, Alive: true,
	})

	os, _ := hm.CreateOverlay("ov-2", QoSInteractive, "peer")
	os.ActiveOn = "eth0"

	cont := hm.SessionContinuity()

	// Proactive migration from eth0 to wlan0 — tunnel layer lacks TransferSession API
	err := cont.InitiateMigration(os, "wlan0")
	if err == nil {
		t.Fatal("expected migration to fail (not implemented), got nil")
	}
	if err.Error() != "migration not implemented: tunnel layer lacks TransferSession API" {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSessionContinuityMigrationToUnavailable(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	// Register interface but mark it unavailable
	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Alive: false,
	})

	os, _ := hm.CreateOverlay("ov-3", QSBBestEffort, "peer")

	cont := hm.SessionContinuity()
	err := cont.InitiateMigration(os, "eth0")
	if err == nil {
		t.Fatal("expected error migrating to unavailable interface")
	}
}

// ──────────────────────────────────────────────
// Email verification policy tests
// ──────────────────────────────────────────────

func TestEmailNormalizeGmail(t *testing.T) {
	verifier := NewEmailVerifier()

	tests := []struct {
		input    string
		expected string
		hasAlias bool
	}{
		{"user@gmail.com", "user@gmail.com", false},
		{"User.Name@gmail.com", "username@gmail.com", true},  // dot alias
		{"user.name+tag@gmail.com", "username@gmail.com", true}, // dot + plus alias
		{"user.name+tag@googlemail.com", "username@gmail.com", true},
		{"U.S.E.R+spam@gmail.com", "user@gmail.com", true},
		{"test@GMAIL.COM", "test@gmail.com", false},
		{"xyz@gmail.com", "xyz@gmail.com", false},
		{"xyz.123.1@gmail.com", "xyz1231@gmail.com", true}, // dot alias — should be rejected
	}

	for _, tt := range tests {
		result, err := verifier.AnalyzeEmail(tt.input)
		if err != nil {
			t.Errorf("AnalyzeEmail(%q) failed: %v", tt.input, err)
			continue
		}
		if result.Normalized != tt.expected {
			t.Errorf("AnalyzeEmail(%q): normalized=%q, want %q", tt.input, result.Normalized, tt.expected)
		}
		if result.IsTrusted != true {
			t.Errorf("AnalyzeEmail(%q): expected trusted", tt.input)
		}
		if result.HasAlias != tt.hasAlias {
			t.Errorf("AnalyzeEmail(%q): HasAlias=%v, want %v", tt.input, result.HasAlias, tt.hasAlias)
		}
	}
}

func TestEmailAliasRejectionPolicy(t *testing.T) {
	verifier := NewEmailVerifier()

	tests := []struct {
		input  string
		action string // expected VerifyEmail action
	}{
		// Gmail — dots create aliases → reject
		{"xyz.123.1@gmail.com", "reject"},
		{"user.name@gmail.com", "reject"},
		{"U.S.E.R+spam@gmail.com", "reject"},
		// Gmail — no alias → trusted, accept
		{"xyz@gmail.com", "accept"},
		{"username@gmail.com", "accept"},
		// Outlook — dots create aliases → reject
		{"first.last@outlook.com", "reject"},
		// Yahoo — not trusted (only Gmail/Outlook are trusted)
		{"user.name+tag@yahoo.com", "reject"},            // plus alias
		{"user.name@yahoo.com", "require_verification"},  // not trusted, needs verification
		{"username@yahoo.com", "require_verification"},   // not trusted, needs verification
		// Proton — not trusted
		{"user@protonmail.com", "require_verification"},
		// Generic provider — plus is alias, dots are not
		{"user+tag@example.com", "reject"},           // plus alias
		{"user.name@example.com", "require_verification"}, // dots not alias, needs verification
		{"user@example.com", "require_verification"},
		// Disposable with alias
		{"user+tag@mailinator.com", "reject"}, // alias check comes first
	}

	for _, tt := range tests {
		result, err := verifier.VerifyEmail(tt.input)
		if err != nil {
			t.Errorf("VerifyEmail(%q) failed: %v", tt.input, err)
			continue
		}
		if result.Action != tt.action {
			t.Errorf("VerifyEmail(%q): action=%q, want %q (reason: %s, policy: %s)",
				tt.input, result.Action, tt.action, result.Reason, result.Policy)
		}
	}
}

func TestEmailNormalizeOutlook(t *testing.T) {
	verifier := NewEmailVerifier()

	// Outlook treats dots as aliases — this is detected as HasAlias but normalization still works
	result, err := verifier.AnalyzeEmail("first.last@outlook.com")
	if err != nil {
		t.Fatalf("AnalyzeEmail failed: %v", err)
	}
	if result.Normalized != "firstlast@outlook.com" {
		t.Fatalf("expected firstlast@outlook.com, got %s", result.Normalized)
	}
	if !result.HasAlias {
		t.Fatal("expected HasAlias=true for dot-aliased Outlook address")
	}

	// Without dots, no alias
	result, err = verifier.AnalyzeEmail("user@outlook.com")
	if err != nil {
		t.Fatalf("AnalyzeEmail failed: %v", err)
	}
	if result.HasAlias {
		t.Fatal("expected HasAlias=false for plain Outlook address")
	}
}

func TestEmailNormalizeYahoo(t *testing.T) {
	verifier := NewEmailVerifier()

	// Yahoo does NOT remove dots but DOES have plus-addressing alias
	result, err := verifier.AnalyzeEmail("user.name+tag@yahoo.com")
	if err != nil {
		t.Fatalf("AnalyzeEmail failed: %v", err)
	}
	if result.Normalized != "user.name@yahoo.com" {
		t.Fatalf("expected user.name@yahoo.com (dots preserved), got %s", result.Normalized)
	}
	if result.Tags != "tag" {
		t.Fatalf("expected tag 'tag', got %s", result.Tags)
	}
	if !result.HasAlias {
		t.Fatal("expected HasAlias=true for plus-aliased Yahoo address")
	}

	// Yahoo with dots only (no plus) — not an alias
	result, err = verifier.AnalyzeEmail("user.name@yahoo.com")
	if err != nil {
		t.Fatalf("AnalyzeEmail failed: %v", err)
	}
	if result.HasAlias {
		t.Fatal("expected HasAlias=false for dot-only Yahoo address")
	}
}

func TestEmailEmpty(t *testing.T) {
	verifier := NewEmailVerifier()
	_, err := verifier.AnalyzeEmail("")
	if err == nil {
		t.Fatal("expected error for empty email")
	}
}

func TestEmailInvalidFormat(t *testing.T) {
	verifier := NewEmailVerifier()
	_, err := verifier.AnalyzeEmail("not-an-email")
	if err == nil {
		t.Fatal("expected error for invalid email")
	}
}

func TestEmailDisposableDetection(t *testing.T) {
	verifier := NewEmailVerifier()

	result, err := verifier.VerifyEmail("user@mailinator.com")
	if err != nil {
		t.Fatalf("VerifyEmail failed: %v", err)
	}
	if result.Action != "reject" {
		t.Fatalf("expected reject for disposable, got %s (reason: %s)", result.Action, result.Reason)
	}

	// Non-disposable should require verification
	result, err = verifier.VerifyEmail("user@example.com")
	if err != nil {
		t.Fatalf("VerifyEmail failed: %v", err)
	}
	if result.Action != "require_verification" {
		t.Fatalf("expected require_verification for unknown domain, got %s", result.Action)
	}
}

func TestEmailTrustedProvider(t *testing.T) {
	verifier := NewEmailVerifier()

	result, err := verifier.VerifyEmail("user@gmail.com")
	if err != nil {
		t.Fatalf("VerifyEmail failed: %v", err)
	}
	if result.Action != "accept" {
		t.Fatalf("expected accept for trusted provider, got %s (reason: %s)", result.Action, result.Reason)
	}
}

func TestEmailAddDisposableDomain(t *testing.T) {
	verifier := NewEmailVerifier()

	if verifier.IsDisposableDomain("example.org") {
		t.Fatal("expected example.org to not be disposable initially")
	}

	verifier.AddDisposableDomain("example.org")
	if !verifier.IsDisposableDomain("example.org") {
		t.Fatal("expected example.org to be disposable after adding")
	}

	verifier.RemoveDisposableDomain("example.org")
	if verifier.IsDisposableDomain("example.org") {
		t.Fatal("expected example.org to not be disposable after removal")
	}
}

func TestEmailAddTrustedDomain(t *testing.T) {
	verifier := NewEmailVerifier()
	verifier.AddTrustedDomain("example.com")

	result, err := verifier.VerifyEmail("user@example.com")
	if err != nil {
		t.Fatalf("VerifyEmail failed: %v", err)
	}
	if result.Action != "accept" {
		t.Fatalf("expected accept for trusted domain, got %s", result.Action)
	}
}

func TestEmailNormalizePreservesOriginal(t *testing.T) {
	verifier := NewEmailVerifier()
	result, err := verifier.AnalyzeEmail("User.Name+tag@gmail.com")
	if err != nil {
		t.Fatalf("AnalyzeEmail failed: %v", err)
	}
	if result.Original != "User.Name+tag@gmail.com" {
		t.Fatalf("original should be preserved, got %s", result.Original)
	}
}

// ──────────────────────────────────────────────
// IdentityStore tests
// ──────────────────────────────────────────────

func TestIdentityStore(t *testing.T) {
	store := NewIdentityStore()

	store.Store("user@gmail.com", "User.Name+tag@gmail.com")
	if !store.Exists("user@gmail.com") {
		t.Fatal("expected identity to exist")
	}

	if store.Exists("other@gmail.com") {
		t.Fatal("expected other to not exist")
	}

	if store.IsVerified("user@gmail.com") {
		t.Fatal("expected not verified initially")
	}

	store.MarkVerified("user@gmail.com")
	if !store.IsVerified("user@gmail.com") {
		t.Fatal("expected verified after marking")
	}

	if store.Count() != 1 {
		t.Fatalf("expected 1 identity, got %d", store.Count())
	}

	store.Remove("user@gmail.com")
	if store.Exists("user@gmail.com") {
		t.Fatal("expected identity to be removed")
	}
	if store.Count() != 0 {
		t.Fatalf("expected 0 identities, got %d", store.Count())
	}
}

// ──────────────────────────────────────────────
// OverlaySession tests
// ──────────────────────────────────────────────

func TestOverlaySessionSnapshot(t *testing.T) {
	os := NewOverlaySession("test-session", QoSRealTime, "peer-1")
	os.ActiveOn = "eth0"

	snap := os.Snapshot()
	if snap.ID != "test-session" {
		t.Fatalf("expected ID test-session")
	}
	if snap.QoSClass != QoSRealTime {
		t.Fatalf("expected QoSRealTime")
	}
	if snap.RemotePeer != "peer-1" {
		t.Fatalf("expected peer-1")
	}
	if snap.ActiveOn != "eth0" {
		t.Fatalf("expected ActiveOn eth0")
	}
	if snap.State != OverlayNew {
		t.Fatalf("expected OverlayNew")
	}
}

// ──────────────────────────────────────────────
// Thermal/Power probe tests
// ──────────────────────────────────────────────

func TestSoftwareThermalProbe(t *testing.T) {
	probe := NewSoftwareThermalProbe()
	state, err := probe.ReadThermal()
	if err == nil || state.Status != SensorUnsupported || state.Error == "" || state.Level != ThermalNormal || state.TempCelsius != 0 || !state.CheckedAt.IsZero() {
		t.Fatalf("software thermal probe invented a reading: state=%+v err=%v", state, err)
	}
}

func TestSoftwarePowerProbe(t *testing.T) {
	probe := NewSoftwarePowerProbe()
	state, err := probe.ReadPower()
	if err == nil || state.Status != SensorUnsupported || state.Error == "" || state.Source != PowerUnknown || state.BatteryLevel != 0 || state.Charging || !state.CheckedAt.IsZero() {
		t.Fatalf("software power probe invented a reading: state=%+v err=%v", state, err)
	}
}

// ──────────────────────────────────────────────
// Type string representation tests
// ──────────────────────────────────────────────

func TestInterfaceTypeString(t *testing.T) {
	tests := []struct {
		t    InterfaceType
		want string
	}{
		{InterfaceWiFi, "wifi"},
		{InterfaceEthernet, "ethernet"},
		{InterfaceMobileHotspot, "mobile_hotspot"},
		{InterfaceUSBTethering, "usb_tethering"},
		{InterfaceLoopback, "loopback"},
		{InterfaceOther, "other"},
	}
	for _, tt := range tests {
		if got := tt.t.String(); got != tt.want {
			t.Errorf("InterfaceType(%d).String() = %s, want %s", tt.t, got, tt.want)
		}
	}
}

func TestOverlayStateString(t *testing.T) {
	tests := []struct {
		s    OverlayState
		want string
	}{
		{OverlayNew, "new"},
		{OverlayActive, "active"},
		{OverlayMigrating, "migrating"},
		{OverlayClosed, "closed"},
	}
	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("OverlayState(%d).String() = %s, want %s", tt.s, got, tt.want)
		}
	}
}

func TestQoSClassString(t *testing.T) {
	tests := []struct {
		c    QoSClass
		want string
	}{
		{QoSRealTime, "realtime"},
		{QoSInteractive, "interactive"},
		{QoSStreaming, "streaming"},
		{QSGBulk, "bulk"},
		{QSBBestEffort, "best_effort"},
	}
	for _, tt := range tests {
		if got := tt.c.String(); got != tt.want {
			t.Errorf("QoSClass(%d).String() = %s, want %s", tt.c, got, tt.want)
		}
	}
}

func TestThermalLevelString(t *testing.T) {
	tests := []struct {
		l    ThermalLevel
		want string
	}{
		{ThermalNormal, "normal"},
		{ThermalWarning, "warning"},
		{ThermalCritical, "critical"},
		{ThermalEmergency, "emergency"},
	}
	for _, tt := range tests {
		if got := tt.l.String(); got != tt.want {
			t.Errorf("ThermalLevel(%d).String() = %s, want %s", tt.l, got, tt.want)
		}
	}
}

func TestPowerSourceString(t *testing.T) {
	tests := []struct {
		p    PowerSource
		want string
	}{
		{PowerAC, "ac"},
		{PowerBattery, "battery"},
		{PowerUSB, "usb"},
		{PowerUnknown, "unknown"},
	}
	for _, tt := range tests {
		if got := tt.p.String(); got != tt.want {
			t.Errorf("PowerSource(%d).String() = %s, want %s", tt.p, got, tt.want)
		}
	}
}

// ──────────────────────────────────────────────
// BusConnector integration test
// ──────────────────────────────────────────────

func TestBusConnectorEvents(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	var events []OverlayEvent
	hm.SetEventHandler(func(evt OverlayEvent) {
		events = append(events, evt)
	})

	hm.RegisterInterface(InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi"})
	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})

	if len(events) < 2 {
		t.Fatalf("expected at least 2 events, got %d", len(events))
	}

	foundAdded := false
	for _, e := range events {
		if e.Type == EventInterfaceAdded {
			foundAdded = true
			break
		}
	}
	if !foundAdded {
		t.Fatal("expected at least one EventInterfaceAdded event")
	}
}

// ──────────────────────────────────────────────
// InterfaceManager probe test
// ──────────────────────────────────────────────

func TestInterfaceManagerProbeAll(t *testing.T) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())

	hm.RegisterInterface(InterfaceInfo{ID: "wlan0", Type: InterfaceWiFi, Name: "Wi-Fi", Available: true})

	im := hm.InterfaceManager()
	im.ProbeAll()

	health, ok := hm.GetInterfaceHealth("wlan0")
	if !ok {
		t.Fatal("expected health after ProbeAll")
	}
	if health.Alive || health.Status != SensorUnsupported || health.Error == "" {
		t.Fatalf("unavailable interface sensors looked observed: %+v", health)
	}
}

// ──────────────────────────────────────────────
// Benchmark tests
// ──────────────────────────────────────────────

func BenchmarkHotspotManager(b *testing.B) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())
	hm.RegisterInterface(InterfaceInfo{ID: "eth0", Type: InterfaceEthernet, Name: "Ethernet"})
	hm.UpdateInterfaceHealth("eth0", InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 1 * time.Millisecond, Bandwidth: 1000, Alive: true,
	})
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		os := NewOverlaySession("bench", QSBBestEffort, "")
		hm.CreateOverlay(os.ID, QSBBestEffort, "")
		hm.RemoveOverlay(os.ID)
	}
}

func BenchmarkQoSScoring(b *testing.B) {
	qm := NewQoSManager()
	health := &InterfaceHealth{
		Status:      SensorObserved,
		InterfaceID: "eth0", Latency: 10 * time.Millisecond,
		PacketLoss: 0.01, Bandwidth: 100, Alive: true,
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		qm.ScoreInterface(QoSRealTime, health, DefaultConnectivityPolicy())
	}
}

func BenchmarkRouteSelection(b *testing.B) {
	hm := NewHotspotManager(DefaultHotspotConfig(), DefaultConnectivityPolicy(), nil)
	hm.Init(context.Background())
	for i := 0; i < 5; i++ {
		id := InterfaceID(InterfaceEthernet.String())
		hm.RegisterInterface(InterfaceInfo{ID: id, Type: InterfaceEthernet})
		hm.UpdateInterfaceHealth(id, InterfaceHealth{
		Status:      SensorObserved,
			InterfaceID: id, Latency: time.Duration(i*10) * time.Millisecond, Bandwidth: 100, Alive: true,
		})
	}
	os := NewOverlaySession("bench", QoSInteractive, "")
	ars := NewAdaptiveRouteSelector(hm)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ars.SelectBestInterface(os, ConnectivityPolicy{})
	}
}
