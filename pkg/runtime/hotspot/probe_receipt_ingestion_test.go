package hotspot

import (
	"errors"
	"testing"
	"time"
)

type probeReceiptBandwidthProbe struct {
	calls int
	bandwidth float64
	err error
}

func (p *probeReceiptBandwidthProbe) ProbeBW(InterfaceID) (float64, error) {
	p.calls++
	return p.bandwidth, p.err
}

func (*probeReceiptBandwidthProbe) Name() string { return "receipt-bandwidth-provider" }

func newProbeReceiptManager(t *testing.T, alive bool) (*HotspotManager, InterfaceID) {
	t.Helper()
	cfg := DefaultHotspotConfig()
	cfg.HealthTTL = time.Hour
	cfg.EnableThermal = false
	cfg.EnablePower = false
	hm := NewHotspotManager(cfg, DefaultConnectivityPolicy(), func(string, ...interface{}) {})
	id := InterfaceID("probe-receipt-if")
	if err := hm.RegisterInterface(InterfaceInfo{ID: id, Available: true}); err != nil {
		t.Fatal(err)
	}
	hm.UpdateInterfaceHealth(id, InterfaceHealth{
		Status: SensorObserved,
		Latency: 10 * time.Millisecond,
		PacketLoss: 0.001,
		Jitter: time.Millisecond,
		Bandwidth: 25,
		Stability: 0.99,
		LinkHealth: 0.95,
		Congestion: 0.1,
		Alive: alive,
	})
	return hm, id
}

func TestProbeAllPreservesCurrentCallerReceipt(t *testing.T) {
	for _, tc := range []struct {
		name string
		alive bool
	}{
		{name: "observed_up", alive: true},
		{name: "observed_down", alive: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hm, id := newProbeReceiptManager(t, tc.alive)
			probe := &probeReceiptBandwidthProbe{bandwidth: 64}
			hm.InterfaceManager().RegisterBandwidthProbe(probe)
			before, ok := hm.GetInterfaceHealth(id)
			if !ok || before.Status != SensorObserved || !before.CheckedAt.IsZero() {
				t.Fatalf("missing caller observation without measurement time: %+v", before)
			}
			receiptBefore, ok := hm.GetInterfaceHealthReceipt(id)
			if !ok || receiptBefore.Health != *before || receiptBefore.TimeBasis != InterfaceHealthTimeCallerReceipt || receiptBefore.ReceivedAt.IsZero() {
				t.Fatalf("receipt and health API snapshots disagree: %+v, %+v", receiptBefore, before)
			}

			hm.InterfaceManager().ProbeAll()

			after, ok := hm.GetInterfaceHealth(id)
			if !ok || *after != *before {
				t.Fatalf("partial polling replaced current complete caller observation: before=%+v after=%+v", before, after)
			}
			if probe.calls != 0 {
				t.Errorf("polled partial bandwidth provider %d times for current complete observation", probe.calls)
			}
			receiptAfter, ok := hm.GetInterfaceHealthReceipt(id)
			if !ok || receiptAfter != receiptBefore || receiptAfter.Health != *after {
				t.Errorf("polling changed receipt provenance or separated API snapshots: before=%+v after=%+v", receiptBefore, receiptAfter)
			}
			if !hm.hasCurrentInterfaceHealth(after, time.Now()) {
				t.Error("preserved caller receipt is no longer current")
			}
		})
	}
}

func TestProbeAllDoesNotPreserveExpiredCallerReceipt(t *testing.T) {
	for _, tc := range []struct {
		name string
		err error
		status SensorStatus
		bandwidth float64
	}{
		{name: "partial_bandwidth", status: SensorUnsupported, bandwidth: 64},
		{name: "provider_failure", err: errors.New("bandwidth probe failed"), status: SensorError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hm, id := newProbeReceiptManager(t, true)
			// Age receipt provenance directly; the measured timestamp stays absent.
			// No background manager or wall-clock wait is needed to cross HealthTTL.
			hm.healthReceiptsMu.Lock()
			receipt := hm.healthReceipts[id]
			receipt.ReceivedAt = receipt.ReceivedAt.Add(-2 * hm.cfg.HealthTTL)
			hm.healthReceipts[id] = receipt
			hm.healthReceiptsMu.Unlock()
			previous, ok := hm.GetInterfaceHealth(id)
			if !ok || !previous.CheckedAt.IsZero() || hm.hasCurrentInterfaceHealth(previous, time.Now()) {
				t.Fatalf("expired receipt fixture is unexpectedly current: %+v", previous)
			}
			probe := &probeReceiptBandwidthProbe{bandwidth: tc.bandwidth, err: tc.err}
			hm.InterfaceManager().RegisterBandwidthProbe(probe)

			hm.InterfaceManager().ProbeAll()

			after, ok := hm.GetInterfaceHealth(id)
			if !ok {
				t.Fatal("missing replacement probe result")
			}
			if probe.calls != 1 || after.Status != tc.status || after.Source != probe.Name() || after.Error == "" || after.Alive || after.Bandwidth != tc.bandwidth {
				t.Fatalf("expired caller receipt was preserved or probe claimed complete health: calls=%d health=%+v", probe.calls, after)
			}
			if tc.err != nil && !after.CheckedAt.IsZero() {
				t.Error("failed probe manufactured a measurement timestamp")
			}
			if tc.err == nil && after.CheckedAt.IsZero() {
				t.Error("successful bandwidth measurement lost its timestamp")
			}
			if hm.hasCurrentInterfaceHealth(after, time.Now()) {
				t.Error("partial or failed probe became eligible complete health")
			}
			receiptAfter, ok := hm.GetInterfaceHealthReceipt(id)
			if !ok || receiptAfter.Health != *after || receiptAfter.TimeBasis == InterfaceHealthTimeCallerReceipt {
				t.Errorf("replacement probe inherited caller receipt eligibility: %+v", receiptAfter)
			}
		})
	}
}
