package hotspot

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync/atomic"
	"testing"
	"testing/quick"
	"time"
)

type sensorsThermalProbe struct {
	state ThermalState
	err   error
	calls int
}

func (p *sensorsThermalProbe) ReadThermal() (ThermalState, error) {
	p.calls++
	return p.state, p.err
}
func (*sensorsThermalProbe) Name() string { return "test-thermal" }

type sensorsPowerProbe struct {
	state PowerState
	err   error
	calls int
}

func (p *sensorsPowerProbe) ReadPower() (PowerState, error) {
	p.calls++
	return p.state, p.err
}
func (*sensorsPowerProbe) Name() string { return "test-power" }

type sensorsBandwidthProbe struct {
	bw  float64
	err error
}

func (p sensorsBandwidthProbe) ProbeBW(InterfaceID) (float64, error) { return p.bw, p.err }
func (sensorsBandwidthProbe) Name() string                           { return "test-bandwidth" }

type sensorsMetrics struct {
	failures atomic.Int64
	active   atomic.Int64
}

func (*sensorsMetrics) HotspotOverlayCount(int)         {}
func (m *sensorsMetrics) HotspotActiveInterfaces(n int) { m.active.Store(int64(n)) }
func (*sensorsMetrics) HotspotSwitchesInc()             {}
func (m *sensorsMetrics) HotspotFailuresInc()           { m.failures.Add(1) }

func sensorsManager(t *testing.T, cfg HotspotConfig) *HotspotManager {
	t.Helper()
	hm := NewHotspotManager(cfg, DefaultConnectivityPolicy(), func(string, ...interface{}) {})
	if err := hm.RegisterInterface(InterfaceInfo{ID: "test0", Type: InterfaceMobileHotspot, Available: true}); err != nil {
		t.Fatal(err)
	}
	return hm
}

func TestSensorsPropertyFallbacksAreUnsupported(t *testing.T) {
	ts, err := NewSoftwareThermalProbe().ReadThermal()
	if !errors.Is(err, errors.ErrUnsupported) || ts.Status != SensorUnsupported || ts.Source != "software-thermal" || ts.Error == "" || ts.TempCelsius != 0 || !ts.CheckedAt.IsZero() {
		t.Fatalf("thermal fallback invented a reading: %+v, %v", ts, err)
	}
	ps, err := NewSoftwarePowerProbe().ReadPower()
	if !errors.Is(err, errors.ErrUnsupported) || ps.Status != SensorUnsupported || ps.SourceName != "software-power" || ps.Error == "" || ps.Source != PowerUnknown || ps.BatteryLevel != 0 || ps.Charging || !ps.CheckedAt.IsZero() {
		t.Fatalf("power fallback invented a reading: %+v, %v", ps, err)
	}
}

func TestSensorsPropertyRegistrationIsNotObservation(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	h, ok := hm.GetInterfaceHealth("test0")
	if !ok || h.Status != SensorUnknown || h.Alive || h.Stability != 0 || h.LinkHealth != 0 || !h.CheckedAt.IsZero() || h.Source != "registration" || h.Error == "" {
		t.Fatalf("registration invented health: %+v", h)
	}
	if _, ok := hm.ifaceScores["test0"]; ok {
		t.Fatal("registration assigned a score without measurements")
	}
	if ts, ps := hm.ThermalState(), hm.PowerState(); ts.Status != SensorUnknown || ts.TempCelsius != 0 || ps.Status != SensorUnknown || ps.Source != PowerUnknown || ps.BatteryLevel != 0 || ps.Charging {
		t.Fatalf("manager invented thermal/power state: %+v %+v", ts, ps)
	}
	hm.InterfaceManager().ProbeAll()
	h, _ = hm.GetInterfaceHealth("test0")
	if h.Status != SensorUnsupported || h.Alive || h.Error == "" || !h.CheckedAt.IsZero() {
		t.Fatalf("missing interface probes look observed: %+v", h)
	}
}

func TestSensorsPropertyUnknownNeverScoresOrTriggersRecovery(t *testing.T) {
	property := func(alive bool, raw uint32, which uint8) bool {
		hm := sensorsManager(t, DefaultHotspotConfig())
		statuses := []SensorStatus{"", SensorUnknown, SensorUnsupported, SensorError, "invalid"}
		h := InterfaceHealth{Status: statuses[int(which)%len(statuses)], Alive: alive,
			Bandwidth: float64(raw), Stability: 1, LinkHealth: 1}
		hm.UpdateInterfaceHealth("test0", h)
		stored, _ := hm.GetInterfaceHealth("test0")
		qm := NewQoSManager()
		for _, qos := range []QoSClass{QoSRealTime, QoSInteractive, QoSStreaming, QSGBulk, QSBBestEffort} {
			score := qm.ScoreInterface(qos, stored, DefaultConnectivityPolicy())
			if score.Total != 0 || score.Status == SensorObserved || hm.meetsQoS(qos, stored) {
				return false
			}
		}
		os, err := hm.CreateOverlay("test-overlay", QSBBestEffort, "peer")
		if err != nil {
			return false
		}
		os.ActiveOn = "test0"
		if _, err := NewAdaptiveRouteSelector(hm).SelectBestInterface(os, ConnectivityPolicy{}); !errors.Is(err, ErrNoSuitableInterface) {
			return false
		}
		if err := hm.SessionContinuity().InitiateMigration(os, "test0"); !errors.Is(err, ErrInterfaceNotAvailable) {
			return false
		}
		mc := &sensorsMetrics{}
		hm.SetMetricsCollector(mc)
		hm.phase = PhaseRunning
		hm.evaluateAll()
		os.mu.RLock()
		state := os.State
		os.mu.RUnlock()
		return state == OverlayActive && mc.failures.Load() == 0 && mc.active.Load() == 0
	}
	if err := quick.Check(property, &quick.Config{MaxCount: 128, Rand: rand.New(rand.NewSource(20261207))}); err != nil {
		t.Fatal(err)
	}
}

func TestSensorsPropertyBandwidthAloneCannotInventReachability(t *testing.T) {
	for _, bw := range []float64{0, 1, 1000} {
		hm := sensorsManager(t, DefaultHotspotConfig())
		hm.InterfaceManager().RegisterBandwidthProbe(sensorsBandwidthProbe{bw: bw})
		hm.InterfaceManager().ProbeAll()
		h, _ := hm.GetInterfaceHealth("test0")
		if h.Bandwidth != bw || h.Status != SensorUnsupported || h.Alive || h.Stability != 0 || h.LinkHealth != 0 || h.Source != "test-bandwidth" || h.CheckedAt.IsZero() || h.Error == "" {
			t.Fatalf("bandwidth-only probe invented full health: %+v", h)
		}
		if score := NewQoSManager().ScoreInterface(QSBBestEffort, h, ConnectivityPolicy{}); score.Total != 0 {
			t.Fatalf("partial measurement earned a full-health score: %+v", score)
		}
	}
}

func TestSensorsPropertyBandwidthErrorsAndInvalidValuesAreNotMeasurements(t *testing.T) {
	for _, probe := range []sensorsBandwidthProbe{
		{bw: 100, err: errors.New("sensor I/O failure")},
		{bw: 100, err: fmt.Errorf("backend: %w", errors.ErrUnsupported)},
		{bw: math.NaN()}, {bw: math.Inf(1)}, {bw: -1},
	} {
		hm := sensorsManager(t, DefaultHotspotConfig())
		hm.InterfaceManager().RegisterBandwidthProbe(probe)
		hm.InterfaceManager().ProbeAll()
		h, _ := hm.GetInterfaceHealth("test0")
		want := SensorError
		if errors.Is(probe.err, errors.ErrUnsupported) {
			want = SensorUnsupported
		}
		if h.Status != want || h.Alive || h.Bandwidth != 0 || h.Error == "" || !h.CheckedAt.IsZero() {
			t.Fatalf("failed probe invented data: %+v", h)
		}
	}
}

func TestSensorsPropertyProbeFallbackRetainsOnlySuccessfulBandwidth(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	im := hm.InterfaceManager()
	im.RegisterBandwidthProbe(sensorsBandwidthProbe{err: errors.New("first provider failed")})
	im.RegisterBandwidthProbe(sensorsBandwidthProbe{bw: 42})
	im.ProbeAll()
	h, _ := hm.GetInterfaceHealth("test0")
	if h.Bandwidth != 42 || h.Status != SensorUnsupported || h.Alive || h.Error == "first provider failed" {
		t.Fatalf("fallback corrupted measurement provenance: %+v", h)
	}
}

func TestSensorsPropertyFailedProvidersInvalidatePriorReadings(t *testing.T) {
	cfg := DefaultHotspotConfig()
	cfg.EnableThermal, cfg.EnablePower = true, true
	for _, failure := range []error{errors.New("sensor I/O failure"), fmt.Errorf("backend: %w", errors.ErrUnsupported)} {
		hm := sensorsManager(t, cfg)
		hm.UpdateThermalState(ThermalState{Level: ThermalWarning, TempCelsius: 75})
		hm.UpdatePowerState(PowerState{Source: PowerBattery, BatteryLevel: 80, Charging: true})
		im := hm.InterfaceManager()
		im.SetThermalProbe(&sensorsThermalProbe{state: ThermalState{TempCelsius: 99}, err: failure})
		im.SetPowerProbe(&sensorsPowerProbe{state: PowerState{Source: PowerAC, BatteryLevel: 100}, err: failure})
		im.ProbeAll()
		ts, ps := hm.ThermalState(), hm.PowerState()
		want := SensorError
		if errors.Is(failure, errors.ErrUnsupported) {
			want = SensorUnsupported
		}
		if ts.Status != want || ps.Status != want || ts.Error != failure.Error() || ps.Error != failure.Error() || ts.Source != "test-thermal" || ps.SourceName != "test-power" || ts.TempCelsius != 0 || ps.Source != PowerUnknown || ps.BatteryLevel != 0 || ps.Charging || !ts.CheckedAt.IsZero() || !ps.CheckedAt.IsZero() {
			t.Fatalf("failed probes retained or invented readings: %+v %+v", ts, ps)
		}
	}
}

func TestSensorsPropertyDisabledAndMissingProvidersAreExplicit(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	tprobe, pprobe := &sensorsThermalProbe{}, &sensorsPowerProbe{}
	hm.InterfaceManager().SetThermalProbe(tprobe)
	hm.InterfaceManager().SetPowerProbe(pprobe)
	hm.InterfaceManager().ProbeAll()
	if tprobe.calls != 0 || pprobe.calls != 0 || hm.ThermalState().Status != SensorUnknown || hm.PowerState().Status != SensorUnknown {
		t.Fatal("disabled probes were called or looked measured")
	}
	cfg := DefaultHotspotConfig()
	cfg.EnableThermal, cfg.EnablePower = true, true
	hm = sensorsManager(t, cfg)
	hm.InterfaceManager().SetThermalProbe(nil)
	hm.InterfaceManager().SetPowerProbe(nil)
	hm.InterfaceManager().ProbeAll()
	if hm.ThermalState().Status != SensorUnsupported || hm.PowerState().Status != SensorUnsupported || hm.PowerState().Source != PowerUnknown {
		t.Fatal("missing providers looked measured")
	}
}

func TestSensorsPropertyObservedZeroAndProviderTimeArePreserved(t *testing.T) {
	cfg := DefaultHotspotConfig()
	cfg.EnableThermal, cfg.EnablePower = true, true
	hm := sensorsManager(t, cfg)
	stamp := time.Unix(1700000000, 123).UTC()
	hm.InterfaceManager().SetThermalProbe(&sensorsThermalProbe{state: ThermalState{Status: SensorObserved, TempCelsius: 0, CheckedAt: stamp}})
	hm.InterfaceManager().SetPowerProbe(&sensorsPowerProbe{state: PowerState{Status: SensorObserved, Source: PowerBattery, BatteryLevel: 0, CheckedAt: stamp}})
	hm.InterfaceManager().ProbeAll()
	ts, ps := hm.ThermalState(), hm.PowerState()
	if ts.Status != SensorObserved || ps.Status != SensorObserved || ts.TempCelsius != 0 || ps.BatteryLevel != 0 || !ts.CheckedAt.Equal(stamp) || !ps.CheckedAt.Equal(stamp) {
		t.Fatalf("valid zero or provider timestamp was replaced: %+v %+v", ts, ps)
	}
}

func TestSensorsPropertyHealthDoesNotRefreshObservationTime(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	stamp := time.Unix(1700000000, 123).UTC()
	hm.UpdateInterfaceHealth("test0", InterfaceHealth{Status: SensorObserved, Alive: true, Bandwidth: 10, CheckedAt: stamp, Source: "test-sensor"})
	os, err := hm.CreateOverlay("test-overlay", QSBBestEffort, "peer")
	if err != nil {
		t.Fatal(err)
	}
	os.ActiveOn = "test0"
	h, _ := hm.GetInterfaceHealth("test0")
	if !h.CheckedAt.Equal(stamp) {
		t.Fatalf("update refreshed measurement timestamp: %+v", h)
	}
	for i := 0; i < 3; i++ {
		health := hm.Health()
		if len(health) != 1 || !health[0].CheckedAt.Equal(stamp) || health[0].Status != SensorObserved || health[0].ScoreStatus != SensorUnknown || health[0].Source != "test-sensor" {
			t.Fatalf("health read invented a fresh observation: %+v", health)
		}
	}
	// A returned snapshot cannot silently rewrite the manager's evidence.
	h.Alive = false
	again, _ := hm.GetInterfaceHealth("test0")
	if !again.Alive {
		t.Fatal("health accessor exposed mutable stored evidence")
	}
}

func TestSensorsPropertyUnobservedThermalAndPowerDoNotChangeRouting(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	hm.UpdateInterfaceHealth("test0", InterfaceHealth{Status: SensorObserved, Alive: true, Latency: time.Millisecond, Bandwidth: 100, Stability: 1, LinkHealth: 1})
	os := NewOverlaySession("test-overlay", QoSInteractive, "peer")
	selector := NewAdaptiveRouteSelector(hm)
	baseline, err := selector.SelectBestInterface(os, ConnectivityPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []SensorStatus{SensorUnknown, SensorUnsupported, SensorError} {
		hm.UpdateThermalState(ThermalState{Status: status, Level: ThermalEmergency, TempCelsius: 100})
		hm.UpdatePowerState(PowerState{Status: status, Source: PowerBattery, BatteryLevel: 0})
		got, err := selector.SelectBestInterface(os, ConnectivityPolicy{})
		if err != nil || got.Total != baseline.Total {
			t.Fatalf("unobserved policy inputs changed routing: %+v, %v", got, err)
		}
	}
	hm.UpdateThermalState(ThermalState{Status: SensorObserved, Level: ThermalWarning, TempCelsius: 75})
	hm.UpdatePowerState(PowerState{Status: SensorUnknown, Source: PowerUnknown})
	observed, err := selector.SelectBestInterface(os, ConnectivityPolicy{})
	if err != nil || observed.Total != baseline.Total*0.5 {
		t.Fatalf("observed thermal policy stopped working: %+v, %v", observed, err)
	}
}

func TestSensorsPropertyExplicitErrorsCannotLookHealthy(t *testing.T) {
	h := &InterfaceHealth{Status: SensorObserved, Alive: true, Bandwidth: 1000, Error: "sensor I/O failure"}
	if interfaceSensorStatus(h) != SensorError || NewQoSManager().ScoreInterface(QSBBestEffort, h, ConnectivityPolicy{}).Total != 0 {
		t.Fatal("sensor error was treated as an observed healthy vector")
	}
	if score := NewQoSManager().ScoreInterface(QSBBestEffort, nil, ConnectivityPolicy{}); score.Status != SensorUnknown || score.Total != 0 {
		t.Fatalf("nil health invented a score: %+v", score)
	}
}

func TestSensorsPropertyOmittedStatusDoesNotCertifyZeroValues(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	hm.UpdateThermalState(ThermalState{})
	hm.UpdatePowerState(PowerState{})
	hm.UpdateInterfaceHealth("test0", InterfaceHealth{Alive: true, Bandwidth: 100})
	h, _ := hm.GetInterfaceHealth("test0")
	if hm.ThermalState().Status != SensorUnknown || hm.PowerState().Status != SensorUnknown || h.Status != SensorUnknown {
		t.Fatal("omitted provenance was promoted to an observation")
	}
}

func TestSensorsPropertyObservedHealthStillSupportsQoSAndKnownDown(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	h := InterfaceHealth{Status: SensorObserved, Alive: true, Bandwidth: 100, Stability: 1, LinkHealth: 1}
	score := NewQoSManager().ScoreInterface(QoSRealTime, &h, DefaultConnectivityPolicy())
	if score.Status != SensorObserved || score.Total < 0.7 || !hm.meetsQoS(QoSRealTime, &h) {
		t.Fatalf("declared observations, including measured zero latency/loss, were discarded: %+v", score)
	}
	h.Alive = false
	score = NewQoSManager().ScoreInterface(QoSRealTime, &h, DefaultConnectivityPolicy())
	if score.Status != SensorObserved || score.Total != 0 || len(score.Reasons) != 1 || score.Reasons[0] != "interface_down" {
		t.Fatalf("explicit down observation confused with missing data: %+v", score)
	}
}

func TestSensorsPropertyPartialPollingPreservesFreshCompleteObservation(t *testing.T) {
	hm := sensorsManager(t, DefaultHotspotConfig())
	stamp := time.Now().Add(-time.Millisecond)
	hm.UpdateInterfaceHealth("test0", InterfaceHealth{Status: SensorObserved, Source: "external-probe", Alive: true, CheckedAt: stamp, Bandwidth: 123})
	hm.InterfaceManager().RegisterBandwidthProbe(sensorsBandwidthProbe{bw: 456})
	hm.InterfaceManager().ProbeAll()
	got, _ := hm.GetInterfaceHealth("test0")
	if got.Status != SensorObserved || got.Source != "external-probe" || !got.CheckedAt.Equal(stamp) || got.Bandwidth != 123 {
		t.Fatalf("partial polling replaced complete observation: %+v", got)
	}
	hm.UpdateInterfaceHealth("test0", InterfaceHealth{Status: SensorObserved, Source: "external-probe", Alive: true, CheckedAt: time.Now().Add(-2 * DefaultHotspotConfig().HealthTTL)})
	hm.InterfaceManager().ProbeAll()
	got, _ = hm.GetInterfaceHealth("test0")
	if got.Status == SensorObserved || got.Alive {
		t.Fatalf("expired observation remained authoritative: %+v", got)
	}
}
