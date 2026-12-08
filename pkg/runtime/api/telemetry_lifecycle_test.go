package api

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
)

func TestRuntimeOwnsObservabilitySamplers(t *testing.T) {
	rt, err := NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	rt.perfRecorder = observability.NewPerformanceRecorder(time.Millisecond, time.Minute, 64)
	rt.health = observability.NewHealthRegistry(time.Millisecond)
	var probes atomic.Int64
	rt.health.Register(observability.NewHealthCheckFn("measured", func(context.Context) core.HealthStatus { probes.Add(1); return core.HealthCritical }))
	startup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Init(startup); err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown(context.Background())
	cancel() // successful initialization transfers sampler ownership to Shutdown
	deadline := time.Now().Add(2 * time.Second)
	for rt.perfRecorder.SampleCount() == 0 || probes.Load() == 0 || rt.health.Status() != core.HealthCritical {
		if time.Now().After(deadline) {
			t.Fatal("running runtime did not collect actual health/performance samples")
		}
		time.Sleep(time.Millisecond)
	}
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	samples, checks := rt.perfRecorder.SampleCount(), probes.Load()
	time.Sleep(10 * time.Millisecond)
	if got := rt.perfRecorder.SampleCount(); got != samples {
		t.Fatalf("recorder continued after shutdown: %d -> %d", samples, got)
	}
	if got := probes.Load(); got != checks {
		t.Fatalf("health checks continued after shutdown: %d -> %d", checks, got)
	}
}

func TestRuntimeMetricsEnforceLabelBound(t *testing.T) {
	rt, err := NewRuntimeBuilder(t.Name()).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown(context.Background())
	descriptor := observability.MetricDescriptor{Name: "hostile_labels", MetricType: observability.TypeCounter, LabelNames: []string{"peer"}}
	// Each new label after the configured bound must aggregate in one overflow series.
	for i := 0; i < 10000; i++ {
		rt.metrics.NewCounter(descriptor, observability.MetricLabel{Name: "peer", Value: time.Duration(i).String()}).Inc()
	}
	if got := rt.metrics.RegistrationOverflowCount("hostile_labels", observability.TypeCounter); got != 9901 {
		t.Fatalf("overflow registrations = %d, want 9901", got)
	}
}

func TestSchedulerCompletionDeltasReachPerformanceRecorder(t *testing.T) {
	registry := observability.NewMetricsRegistry()
	collector := observability.NewMetricsCollector(registry)
	recorder := observability.NewPerformanceRecorder(time.Hour, time.Minute, 8)
	recorder.Start()
	var state schedMetricsPollState
	for _, snapshot := range []map[string]int64{{"tasks_completed": 4}, {"tasks_completed": 4}, {"tasks_completed": -1}, {}, {"tasks_completed": 7}, {"tasks_completed": 2}} {
		state.publishWithRecorder(collector, recorder, snapshot)
	}
	recorder.Stop()
	sample, ok := recorder.Window().Latest()
	if !ok || sample.ThroughputEvents != 9 {
		t.Fatalf("retained completion delta = %+v, present=%v; want 9 events", sample, ok)
	}
	if sample.LatencyCount != 0 || sample.CPUStatus != "unknown" {
		t.Fatalf("completion counters invented latency or CPU: %+v", sample)
	}
}
