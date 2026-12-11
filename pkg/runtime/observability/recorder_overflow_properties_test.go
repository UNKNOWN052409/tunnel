package observability

import (
	"encoding/json"
	"math"
	"sync"
	"testing"
	"time"
)

func recorderOverflowPropertyAssert(t *testing.T, sample PerformanceSample) {
	t.Helper()
	const maxCount int64 = 1<<63 - 1
	if sample.ThroughputEvents != maxCount || sample.ThroughputStatus != "saturated_lower_bound" ||
		sample.ThroughputSource != "recorded_event_observations" || sample.Throughput <= 0 ||
		sample.Throughput != float64(maxCount)/sample.IntervalSeconds || math.IsNaN(sample.Throughput) || math.IsInf(sample.Throughput, 0) {
		t.Fatalf("positive overflow must remain an observed lower bound: %+v", sample)
	}
	if sample.LatencyCount != 0 || sample.LatencyStatus != "no_observations" {
		t.Fatalf("overflowed event counts fabricated latency observations: %+v", sample)
	}
	encoded, err := json.Marshal(sample)
	if err != nil {
		t.Fatalf("saturated sample must remain JSON-safe: %v", err)
	}
	var decoded PerformanceSample
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.ThroughputEvents != maxCount ||
		decoded.ThroughputStatus != "saturated_lower_bound" || decoded.Throughput != sample.Throughput {
		t.Fatalf("saturation provenance was lost through the JSON consumer: sample=%+v err=%v", decoded, err)
	}
}

func TestRecorderOverflowPropertiesSaturationAndRecovery(t *testing.T) {
	const maxCount int64 = 1<<63 - 1
	cases := []struct {
		name   string
		counts []int64
	}{
		{name: "one_past_max", counts: []int64{maxCount, 1}},
		{name: "wrap_to_zero", counts: []int64{maxCount, maxCount, 2}},
		{name: "two_large_batches", counts: []int64{1 << 62, 1 << 62}},
		{name: "remains_saturated", counts: []int64{maxCount, 1, maxCount, 17}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pr, base, mem := recorderPropertyFixture()
			pr.RecordThroughputCount(maxCount)
			exact := recorderPropertySample(t, pr, base.Add(time.Second), mem)
			if exact.ThroughputEvents != maxCount || exact.ThroughputStatus != "observed" || exact.Throughput != float64(maxCount) {
				t.Fatalf("the largest representable count must remain an exact observed count: %+v", exact)
			}
			for _, count := range tc.counts {
				pr.RecordThroughputCount(count)
			}
			pr.RecordThroughputCount(0)
			pr.RecordThroughputCount(-1)
			pr.RecordThroughputCount(-1 << 63)
			saturated := recorderPropertySample(t, pr, base.Add(2*time.Second), mem)
			recorderOverflowPropertyAssert(t, saturated)
			empty := recorderPropertySample(t, pr, base.Add(3*time.Second), mem)
			if empty.ThroughputEvents != 0 || empty.Throughput != 0 || empty.ThroughputStatus != "no_events_recorded" {
				t.Fatalf("saturation leaked into a genuinely empty next interval: %+v", empty)
			}
			pr.RecordThroughputCount(7)
			recovered := recorderPropertySample(t, pr, base.Add(4*time.Second), mem)
			if recovered.ThroughputEvents != 7 || recovered.Throughput != 7 || recovered.ThroughputStatus != "observed" {
				t.Fatalf("an overflowed interval poisoned later exact observations: %+v", recovered)
			}
		})
	}
}

func TestRecorderOverflowPropertiesConcurrentBoundary(t *testing.T) {
	const maxCount int64 = 1<<63 - 1
	const writers = 8
	pr, base, mem := recorderPropertyFixture()
	pr.RecordThroughputCount(maxCount - (writers - 1))
	start := make(chan struct{})
	var producers sync.WaitGroup
	for i := 0; i < writers; i++ {
		producers.Add(1)
		go func() {
			defer producers.Done()
			<-start
			pr.RecordThroughput()
		}()
	}
	close(start)
	producers.Wait()
	sample := recorderPropertySample(t, pr, base.Add(time.Second), mem)
	recorderOverflowPropertyAssert(t, sample)
}

func TestRecorderOverflowPropertiesRejectedInterval(t *testing.T) {
	const maxCount int64 = 1<<63 - 1
	pr, base, mem := recorderPropertyFixture()
	pr.RecordThroughputCount(maxCount)
	pr.RecordThroughput()
	for _, at := range []time.Time{base, base.Add(-time.Second)} {
		if pr.sampleAt(at, mem, 1) {
			t.Fatal("nonpositive interval persisted or consumed a saturated observation")
		}
	}
	if pr.SampleCount() != 0 {
		t.Fatal("rejected intervals were counted as persisted samples")
	}
	sample := recorderPropertySample(t, pr, base.Add(time.Second), mem)
	recorderOverflowPropertyAssert(t, sample)
}
