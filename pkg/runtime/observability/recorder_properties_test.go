package observability

import (
	"encoding/json"
	"math"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
)

func recorderPropertyFixture() (*PerformanceRecorder, time.Time, memSnapshot) {
	pr := NewPerformanceRecorder(time.Hour, time.Hour, 32)
	base := time.Now().Add(-time.Minute)
	mem := memSnapshot{Alloc: 100, TotalAlloc: 1000, Sys: 2000, NumGC: 5, PauseTotalNs: 10}
	pr.lastTime, pr.lastMem = base, mem
	return pr, base, mem
}

func recorderPropertySample(t *testing.T, pr *PerformanceRecorder, at time.Time, mem memSnapshot) PerformanceSample {
	t.Helper()
	if !pr.sampleAt(at, mem, 3) {
		t.Fatal("positive interval was not persisted")
	}
	s, ok := pr.Window().latestAt(at)
	if !ok || !s.Timestamp.Equal(at) {
		t.Fatalf("persisted sample missing at %v: %+v, %v", at, s, ok)
	}
	return s
}

func recorderPropertyHistogram(t *testing.T, s PerformanceSample, values []float64) {
	t.Helper()
	if len(s.LatencyHistogram) == 0 || len(s.LatencyHistogram) > 32 {
		t.Fatalf("histogram size is not bounded: %d", len(s.LatencyHistogram))
	}
	var previous uint64
	previousBound := math.Inf(-1)
	for i, b := range s.LatencyHistogram {
		bound, err := strconv.ParseFloat(b.UpperBound, 64)
		if err != nil || bound <= previousBound {
			t.Fatalf("unordered/invalid bucket: %+v, previous=%v, err=%v", b, previousBound, err)
		}
		var want uint64
		for _, v := range values {
			if v <= bound {
				want++
			}
		}
		if b.Count != want || b.Count < previous || b.Count > s.LatencyCount {
			t.Fatalf("bucket %+v, want=%d, previous=%d, count=%d", b, want, previous, s.LatencyCount)
		}
		if i == len(s.LatencyHistogram)-1 && (b.UpperBound != "+Inf" || b.Count != s.LatencyCount) {
			t.Fatalf("terminal bucket does not equal retained count: %+v", b)
		}
		previous, previousBound = b.Count, bound
	}
}

func TestRecorderPropertiesPersistedIntervalsAndProvenance(t *testing.T) {
	pr, base, mem := recorderPropertyFixture()
	for i := 0; i < 10; i++ {
		pr.RecordThroughput()
	}
	pr.RecordAllocation(13)
	pr.RecordAllocation(27)
	pr.RecordFree()
	values := make([]float64, 100)
	for i := range values {
		values[i] = float64(i + 1)
		pr.RecordLatency(values[i])
	}
	mem.Alloc, mem.TotalAlloc, mem.Sys, mem.NumGC, mem.PauseTotalNs = 200, 1400, 3000, 7, 30
	s := recorderPropertySample(t, pr, base.Add(2*time.Second), mem)
	if !s.IntervalStart.Equal(base) || s.IntervalSeconds != 2 || s.ThroughputEvents != 10 || s.Throughput != 5 {
		t.Fatalf("incorrect measured interval/throughput: %+v", s)
	}
	if s.AllocOps != 2 || s.FreeOps != 1 || s.RecordedAllocBytes != 40 || s.MetricValue != 200 ||
		s.AllocBytes != 200 || s.TotalAlloc != 1400 || s.SysBytes != 3000 || s.NumGC != 2 || s.PauseNs != 20 {
		t.Fatalf("incorrect runtime/caller counters: %+v", s)
	}
	if s.LatencyCount != 100 || s.LatencyP50 != 50 || s.LatencyP90 != 90 || s.LatencyP99 != 99 {
		t.Fatalf("nearest-rank interval percentiles were lost: %+v", s)
	}
	if s.MemorySource != "runtime.ReadMemStats" || s.ThroughputSource != "recorded_event_observations" ||
		s.LatencySource != "RecordLatency" || s.CPUStatus != "unknown" || s.CPUSource != "not_measured" ||
		s.ThroughputStatus != "observed" || s.LatencyStatus != "observed" || s.LatencyMethod != "nearest_rank_retained_interval" {
		t.Fatalf("missing or misleading provenance: %+v", s)
	}
	recorderPropertyHistogram(t, s, values)
	encoded, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("persisted histogram must be JSON-safe: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["throughput"] != float64(5) || decoded["latency_p99_ms"] != float64(99) ||
		decoded["cpu_status"] != "unknown" || decoded["timestamp"] == nil || decoded["latency_histogram"] == nil {
		t.Fatalf("measurements not available to the existing JSON/window consumer: %s", encoded)
	}
	empty := recorderPropertySample(t, pr, base.Add(4*time.Second), mem)
	if empty.ThroughputEvents != 0 || empty.Throughput != 0 || empty.AllocOps != 0 || empty.FreeOps != 0 ||
		empty.RecordedAllocBytes != 0 || empty.LatencyCount != 0 || empty.LatencyP50 != 0 ||
		empty.LatencyP90 != 0 || empty.LatencyP99 != 0 || empty.MetricValue != 0 || empty.NumGC != 0 || empty.PauseNs != 0 ||
		empty.ThroughputStatus != "no_events_recorded" || empty.LatencyStatus != "no_observations" {
		t.Fatalf("previous interval leaked into an empty interval: %+v", empty)
	}
	recorderPropertyHistogram(t, empty, nil)
	if pr.SampleCount() != 2 {
		t.Fatalf("SampleCount=%d, want 2 persisted samples", pr.SampleCount())
	}
}

func TestRecorderPropertiesLatencyBoundInvalidAndZero(t *testing.T) {
	pr, base, mem := recorderPropertyFixture()
	pr.maxLatencySamples = 4
	pr.RecordLatency(0)
	zero := recorderPropertySample(t, pr, base.Add(time.Second), mem)
	if zero.LatencyCount != 1 || zero.LatencyStatus != "observed" || zero.LatencyP99 != 0 {
		t.Fatalf("zero latency must be a real observation: %+v", zero)
	}
	recorderPropertyHistogram(t, zero, []float64{0})
	for i := 1; i <= 20; i++ {
		pr.RecordLatency(float64(i))
	}
	for _, v := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		pr.RecordLatency(v)
	}
	p50, p90, p99 := pr.computeLatencyPercentiles()
	if p50 != 18 || p90 != 20 || p99 != 20 {
		t.Fatalf("pending bounded quantiles=%v/%v/%v, want 18/20/20", p50, p90, p99)
	}
	s := recorderPropertySample(t, pr, base.Add(2*time.Second), mem)
	if s.LatencyCount != 4 || s.LatencyDropped != 16 || s.LatencyInvalid != 4 || s.LatencyP50 != 18 ||
		s.LatencyP90 != 20 || s.LatencyP99 != 20 {
		t.Fatalf("bounded observations/drop diagnostics: %+v", s)
	}
	recorderPropertyHistogram(t, s, []float64{17, 18, 19, 20})
	if _, err := json.Marshal(s); err != nil {
		t.Fatalf("invalid latency poisoned the exported sample: %v", err)
	}
	pr.mu.Lock()
	length, capacity := len(pr.latencyValues), cap(pr.latencyValues)
	pr.mu.Unlock()
	if length != 0 || capacity > 8 {
		t.Fatalf("latency storage not drained/bounded: len=%d cap=%d", length, capacity)
	}
	empty := recorderPropertySample(t, pr, base.Add(3*time.Second), mem)
	if empty.LatencyDropped != 0 || empty.LatencyInvalid != 0 || empty.LatencyCount != 0 {
		t.Fatalf("interval diagnostics did not reset: %+v", empty)
	}
	pr.RecordLatency(120000)
	wide := recorderPropertySample(t, pr, base.Add(4*time.Second), mem)
	if wide.LatencyCount != 1 || wide.LatencyP99 != 120000 {
		t.Fatalf("large finite latency was lost: %+v", wide)
	}
	recorderPropertyHistogram(t, wide, []float64{120000})
}

func TestRecorderPropertiesNonpositiveIntervalsDoNotConsume(t *testing.T) {
	pr, base, mem := recorderPropertyFixture()
	pr.RecordAllocation(7)
	pr.RecordFree()
	pr.RecordThroughput()
	pr.RecordLatency(2)
	for _, at := range []time.Time{base, base.Add(-time.Second)} {
		if pr.sampleAt(at, mem, 1) {
			t.Fatal("nonpositive interval must not produce an invalid rate/sample")
		}
	}
	if pr.SampleCount() != 0 || pr.throughputCount.Load() != 1 || pr.allocOps.Load() != 1 || pr.freeOps.Load() != 1 {
		t.Fatal("rejected interval consumed pending events")
	}
	mem.TotalAlloc, mem.NumGC, mem.PauseTotalNs = 3, 1, 2
	s := recorderPropertySample(t, pr, base.Add(time.Second), mem)
	if s.ThroughputEvents != 1 || s.AllocOps != 1 || s.FreeOps != 1 || s.RecordedAllocBytes != 7 ||
		s.LatencyCount != 1 || s.MetricValue != 3 || s.NumGC != 1 || s.PauseNs != 2 {
		t.Fatalf("pending events lost or counter reset underflowed: %+v", s)
	}
}

func TestRecorderPropertiesThroughputCountPositiveOnly(t *testing.T) {
	pr, base, mem := recorderPropertyFixture()
	pr.RecordThroughputCount(0)
	pr.RecordThroughputCount(-1)
	pr.RecordThroughputCount(-1 << 63)
	empty := recorderPropertySample(t, pr, base.Add(time.Second), mem)
	if empty.ThroughputEvents != 0 || empty.Throughput != 0 || empty.ThroughputStatus != "no_events_recorded" {
		t.Fatalf("nonpositive counts changed the interval: %+v", empty)
	}

	const batch int64 = 1 << 40
	pr.RecordThroughputCount(batch)
	pr.RecordThroughput()
	pr.RecordThroughputCount(37)
	pr.RecordThroughputCount(0)
	pr.RecordThroughputCount(-100)
	s := recorderPropertySample(t, pr, base.Add(3*time.Second), mem)
	const want = batch + 38
	if s.ThroughputEvents != want || s.Throughput != float64(want)/2 || s.IntervalSeconds != 2 ||
		s.ThroughputStatus != "observed" || s.ThroughputSource != "recorded_event_observations" {
		t.Fatalf("batched observations were lost or counted as API calls: %+v", s)
	}
	if s.LatencyCount != 0 || s.LatencyDropped != 0 || s.LatencyInvalid != 0 ||
		s.LatencyP50 != 0 || s.LatencyP90 != 0 || s.LatencyP99 != 0 || s.LatencyStatus != "no_observations" {
		t.Fatalf("completion counts fabricated latency: %+v", s)
	}
	recorderPropertyHistogram(t, s, nil)
	empty = recorderPropertySample(t, pr, base.Add(4*time.Second), mem)
	if empty.ThroughputEvents != 0 || empty.Throughput != 0 || empty.ThroughputStatus != "no_events_recorded" {
		t.Fatalf("batched observations repeated in the next interval: %+v", empty)
	}
}

func TestRecorderPropertiesConcurrentCounterConservation(t *testing.T) {
	pr, base, mem := recorderPropertyFixture()
	pr.window = NewRollingWindow(3, time.Hour)
	const writers, perWriter = 12, 1000
	var producers sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < writers; w++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			<-start
			for i := 0; i < perWriter; i++ {
				pr.RecordAllocation(7)
				pr.RecordFree()
				pr.RecordThroughput()
				pr.RecordThroughputCount(3)
				pr.RecordThroughputCount(0)
				pr.RecordThroughputCount(-17)
				pr.RecordLatency(float64(i % 100))
				if i%7 == 0 {
					pr.RecordLatency(-1)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { producers.Wait(); close(done) }()
	close(start)
	var allocOps, freeOps, events int64
	var bytes, latencies, invalid uint64
	var samples int64
	drain := func() {
		samples++
		s := recorderPropertySample(t, pr, base.Add(time.Duration(samples)*time.Millisecond), mem)
		allocOps += s.AllocOps
		freeOps += s.FreeOps
		events += s.ThroughputEvents
		bytes += s.RecordedAllocBytes
		latencies += s.LatencyCount + s.LatencyDropped
		invalid += s.LatencyInvalid
		if s.Throughput != float64(s.ThroughputEvents)/s.IntervalSeconds {
			t.Fatalf("rate disagrees with persisted count/duration: %+v", s)
		}
		if last := s.LatencyHistogram[len(s.LatencyHistogram)-1]; last.Count != s.LatencyCount {
			t.Fatalf("concurrent histogram snapshot disagrees with its count: %+v", s)
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
collect:
	for {
		drain()
		select {
		case <-done:
			break collect
		case <-deadline.C:
			t.Fatal("concurrent producers failed to finish")
		default:
			runtime.Gosched()
		}
	}
	drain()
	const want = writers * perWriter
	if allocOps != want || freeOps != want || events != 4*want || bytes != 7*want || latencies != want ||
		invalid != writers*((perWriter+6)/7) {
		t.Fatalf("concurrent events lost: alloc=%d free=%d throughput=%d bytes=%d latency=%d invalid=%d",
			allocOps, freeOps, events, bytes, latencies, invalid)
	}
	if pr.SampleCount() != samples || len(pr.window.queryAt(base.Add(time.Duration(samples)*time.Millisecond), time.Time{}, time.Time{}, 0)) > 3 {
		t.Fatal("sample accounting or rolling retention violated")
	}
}

func TestRecorderPropertiesWindowRetentionAndOwnership(t *testing.T) {
	t.Run("retention_and_inclusive_query", func(t *testing.T) {
		now := time.Now()
		rw := NewRollingWindow(5, 10*time.Second)
		for i, offset := range []time.Duration{-11 * time.Second, -10 * time.Second, -4 * time.Second, 0, time.Second} {
			rw.Record(PerformanceSample{Timestamp: now.Add(offset), AllocBytes: uint64(i + 1)})
		}
		got := rw.queryAt(now, now.Add(-10*time.Second), now.Add(-4*time.Second), 0)
		if len(got) != 2 || got[0].AllocBytes != 3 || got[1].AllocBytes != 2 {
			t.Fatalf("inclusive bounds/retention/order: %+v", got)
		}
		if got := rw.queryAt(now, time.Time{}, time.Time{}, 2); len(got) != 2 || got[0].AllocBytes != 4 {
			t.Fatalf("limit/future filtering: %+v", got)
		}
		latest, ok := rw.latestAt(now)
		if !ok || latest.AllocBytes != 4 {
			t.Fatalf("future/expired sample selected as Latest: %+v, %v", latest, ok)
		}
		_, _, _, count := rw.statsAt(now)
		if count != 3 {
			t.Fatalf("Stats count=%d, want 3 retained samples", count)
		}
		if _, ok := rw.latestAt(now.Add(12 * time.Second)); ok {
			t.Fatal("Latest returned an expired sample")
		}
		if got := rw.queryAt(now.Add(12*time.Second), time.Time{}, time.Time{}, 0); len(got) != 0 {
			t.Fatal("Query returned expired samples")
		}
		if _, _, _, count := rw.statsAt(now.Add(12 * time.Second)); count != 0 {
			t.Fatal("Stats returned expired samples")
		}
	})
	t.Run("ring_capacity", func(t *testing.T) {
		now := time.Now()
		rw := NewRollingWindow(3, time.Minute)
		for i := 0; i < 10; i++ {
			rw.Record(PerformanceSample{Timestamp: now, AllocBytes: uint64(i)})
		}
		got := rw.queryAt(now, time.Time{}, time.Time{}, 0)
		if len(got) != 3 || got[0].AllocBytes != 9 || got[1].AllocBytes != 8 || got[2].AllocBytes != 7 {
			t.Fatalf("ring did not retain exactly its last 3 records: %+v", got)
		}
	})
	t.Run("deep_copies_and_mean", func(t *testing.T) {
		now := time.Now()
		rw := NewRollingWindow(2, time.Minute)
		input := PerformanceSample{Timestamp: now, AllocBytes: ^uint64(0), NumGoroutine: 3,
			LatencyP99: 123, LatencyHistogram: []LatencyBucket{{UpperBound: "+Inf", Count: 1}}}
		rw.Record(input)
		input.LatencyHistogram[0].Count = 999
		latest, ok := rw.Latest()
		if !ok || latest.LatencyHistogram[0].Count != 1 {
			t.Fatal("Record retained caller-owned histogram memory")
		}
		latest.LatencyHistogram[0].Count = 999
		query := rw.Query(time.Time{}, time.Time{}, 0)
		if len(query) != 1 || query[0].LatencyHistogram[0].Count != 1 {
			t.Fatal("Latest returned recorder-owned histogram memory")
		}
		query[0].LatencyHistogram[0].Count = 999
		min, max, avg, count := rw.Stats()
		if count != 1 || min.LatencyHistogram[0].Count != 1 || max.LatencyHistogram[0].Count != 1 {
			t.Fatal("Query/Stats returned shared histogram memory")
		}
		min.LatencyHistogram[0].Count = 999
		if max.LatencyHistogram[0].Count != 1 || avg.LatencyHistogram != nil || avg.LatencyP99 != 0 || avg.LatencyStatus != "not_aggregated" {
			t.Fatal("Stats aliases results or invents an averaged percentile")
		}
		rw.Record(PerformanceSample{Timestamp: now, AllocBytes: ^uint64(0) - 2, NumGoroutine: 5})
		_, _, avg, count = rw.Stats()
		if count != 2 || avg.AllocBytes != ^uint64(0)-1 || avg.NumGoroutine != 4 {
			t.Fatalf("window mean overflowed or was not averaged: %+v, count=%d", avg, count)
		}
	})
}

func TestRecorderPropertiesConcurrentWindowCopies(t *testing.T) {
	rw := NewRollingWindow(16, time.Minute)
	var workers sync.WaitGroup
	for w := 0; w < 8; w++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			s := PerformanceSample{LatencyHistogram: []LatencyBucket{{UpperBound: "+Inf", Count: 1}}}
			for i := 0; i < 100; i++ {
				s.Timestamp = time.Now()
				s.LatencyHistogram[0].Count = 1
				rw.Record(s)
				s.LatencyHistogram[0].Count = 999
				for _, got := range rw.Query(time.Time{}, time.Time{}, 0) {
					if got.LatencyHistogram[0].Count != 1 {
						t.Error("caller mutation escaped into window")
					}
					got.LatencyHistogram[0].Count = 999
				}
				if got, ok := rw.Latest(); ok {
					got.LatencyHistogram[0].Count = 999
				}
				min, max, _, count := rw.Stats()
				if count > 0 {
					min.LatencyHistogram[0].Count = 999
					max.LatencyHistogram[0].Count = 999
				}
			}
		}()
	}
	workers.Wait()
	if got := rw.Query(time.Time{}, time.Time{}, 0); len(got) != 16 {
		t.Fatalf("concurrent window size=%d, want 16", len(got))
	}
}

func recorderPropertyWait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestRecorderPropertiesStopJoinsAndRestart(t *testing.T) {
	pr := NewPerformanceRecorder(time.Hour, time.Minute, 100)
	pr.Stop()
	if pr.SampleCount() != 0 {
		t.Fatal("Stop before Start created a sample")
	}
	pr.RecordThroughput()
	var starters sync.WaitGroup
	for i := 0; i < 20; i++ {
		starters.Add(1)
		go func() { defer starters.Done(); pr.Start() }()
	}
	starters.Wait()
	pr.lifecycleMu.Lock()
	stopCh, doneCh := pr.stopCh, pr.doneCh
	pr.lifecycleMu.Unlock()
	pr.window.mu.Lock()
	locked := true
	defer func() {
		if locked {
			pr.window.mu.Unlock()
		}
		pr.Stop()
	}()
	stopped := make(chan struct{})
	go func() { pr.Stop(); close(stopped) }()
	recorderPropertyWait(t, stopCh, "stop signal")
	select {
	case <-doneCh:
		t.Fatal("sampler joined before its blocked final write completed")
	default:
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned before its blocked sampler joined")
	default:
	}
	pr.window.mu.Unlock()
	locked = false
	recorderPropertyWait(t, stopped, "joined Stop")
	recorderPropertyWait(t, doneCh, "sampler completion")
	if pr.running.Load() || pr.SampleCount() != 1 {
		t.Fatalf("duplicate/unjoined sampler: running=%v samples=%d", pr.running.Load(), pr.SampleCount())
	}
	first, ok := pr.Window().Latest()
	if !ok || first.ThroughputEvents != 1 {
		t.Fatal("Stop did not persist its final events")
	}
	pr.Stop()
	if pr.SampleCount() != 1 {
		t.Fatal("repeated Stop sampled twice")
	}
	pr.RecordThroughput()
	pr.Start()
	pr.Stop()
	second, ok := pr.Window().Latest()
	if !ok || second.ThroughputEvents != 1 || !second.IntervalStart.Equal(first.Timestamp) || pr.SampleCount() != 2 {
		t.Fatalf("restart lost pending events or reset its interval: %+v", second)
	}
}

func TestRecorderPropertiesConcurrentStartStop(t *testing.T) {
	pr := NewPerformanceRecorder(time.Hour, time.Minute, 4096)
	const workers, loops = 8, 15
	var group sync.WaitGroup
	for w := 0; w < workers; w++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := 0; i < loops; i++ {
				pr.Start()
				pr.RecordThroughput()
				pr.RecordAllocation(1)
				pr.RecordFree()
				pr.RecordLatency(float64(i))
				pr.Stop()
			}
		}()
	}
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	recorderPropertyWait(t, done, "concurrent Start/Stop callers")
	pr.Start()
	pr.Stop()
	pr.lifecycleMu.Lock()
	completed := pr.doneCh
	pr.lifecycleMu.Unlock()
	recorderPropertyWait(t, completed, "last sampler generation")
	var events, allocOps, freeOps int64
	var bytes, latencies uint64
	samples := pr.Window().Query(time.Time{}, time.Time{}, 0)
	for _, s := range samples {
		events += s.ThroughputEvents
		allocOps += s.AllocOps
		freeOps += s.FreeOps
		bytes += s.RecordedAllocBytes
		latencies += s.LatencyCount + s.LatencyDropped
	}
	const want = workers * loops
	if events != want || allocOps != want || freeOps != want || bytes != want || latencies != want ||
		pr.running.Load() || int64(len(samples)) != pr.SampleCount() {
		t.Fatalf("generation lifecycle lost measurements: events=%d alloc=%d free=%d bytes=%d latency=%d samples=%d/%d running=%v",
			events, allocOps, freeOps, bytes, latencies, len(samples), pr.SampleCount(), pr.running.Load())
	}
}

func TestRecorderPropertiesPeriodicSampling(t *testing.T) {
	pr := NewPerformanceRecorder(time.Millisecond, time.Minute, 4096)
	pr.RecordThroughput()
	pr.RecordLatency(3)
	pr.Start()
	defer pr.Stop()
	check := time.NewTicker(time.Millisecond)
	defer check.Stop()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for pr.SampleCount() == 0 {
		select {
		case <-check.C:
		case <-deadline.C:
			t.Fatal("periodic sampler never persisted a sample")
		}
	}
	pr.Stop()
	var events int64
	var latencies uint64
	for _, s := range pr.Window().Query(time.Time{}, time.Time{}, 0) {
		events += s.ThroughputEvents
		latencies += s.LatencyCount
		if s.CPUStatus != "unknown" || s.MemorySource != "runtime.ReadMemStats" || s.NumGoroutine <= 0 {
			t.Fatalf("real sampler provenance/measurement missing: %+v", s)
		}
	}
	if events != 1 || latencies != 1 {
		t.Fatalf("periodic/final sampling lost or repeated observations: events=%d latency=%d", events, latencies)
	}
}
