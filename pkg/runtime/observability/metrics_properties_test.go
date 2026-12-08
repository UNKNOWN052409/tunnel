package observability

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/quick"
	"time"
)

type metricsPropertySample struct {
	name   string
	labels map[string]string
	value  float64
}

func metricsPropertyKey(name string, labels map[string]string) string {
	encoded, _ := json.Marshal(labels)
	return name + string(encoded)
}

// Parse the emitted samples independently of the registry's label formatter.
// In particular, reject duplicate samples/labels and unescaped string contents.
func metricsPropertyParse(output string) (map[string]metricsPropertySample, error) {
	samples := make(map[string]metricsPropertySample)
	for _, line := range strings.Split(output, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		space := strings.LastIndexByte(line, ' ')
		if space < 1 {
			return nil, fmt.Errorf("invalid sample %q", line)
		}
		value, err := strconv.ParseFloat(line[space+1:], 64)
		if err != nil {
			return nil, fmt.Errorf("sample value in %q: %w", line, err)
		}
		identity := line[:space]
		name := identity
		labels := make(map[string]string)
		if open := strings.IndexByte(identity, '{'); open >= 0 {
			if !strings.HasSuffix(identity, "}") {
				return nil, fmt.Errorf("unterminated labels in %q", line)
			}
			name = identity[:open]
			body := identity[open+1 : len(identity)-1]
			for body != "" {
				equal := strings.IndexByte(body, '=')
				if equal < 1 || equal+1 >= len(body) || body[equal+1] != '"' {
					return nil, fmt.Errorf("invalid label in %q", line)
				}
				labelName := body[:equal]
				quoted := body[equal+1:]
				end, escaped := -1, false
				for i := 1; i < len(quoted); i++ {
					if escaped {
						escaped = false
						continue
					}
					if quoted[i] == '\\' {
						escaped = true
					} else if quoted[i] == '"' {
						end = i
						break
					}
				}
				if end < 0 {
					return nil, fmt.Errorf("unterminated label value in %q", line)
				}
				labelValue, err := strconv.Unquote(quoted[:end+1])
				if err != nil {
					return nil, fmt.Errorf("label value in %q: %w", line, err)
				}
				if _, exists := labels[labelName]; exists {
					return nil, fmt.Errorf("duplicate label %q in %q", labelName, line)
				}
				labels[labelName] = labelValue
				body = quoted[end+1:]
				if body != "" {
					if body[0] != ',' || len(body) == 1 {
						return nil, fmt.Errorf("invalid label separator in %q", line)
					}
					body = body[1:]
				}
			}
		}
		key := metricsPropertyKey(name, labels)
		if _, exists := samples[key]; exists {
			return nil, fmt.Errorf("duplicate sample in %q", line)
		}
		samples[key] = metricsPropertySample{name: name, labels: labels, value: value}
	}
	return samples, nil
}

func metricsPropertySamples(t *testing.T, registry *MetricsRegistry) map[string]metricsPropertySample {
	t.Helper()
	samples, err := metricsPropertyParse(registry.Collect())
	if err != nil {
		t.Fatal(err)
	}
	return samples
}

func metricsPropertyValue(t *testing.T, samples map[string]metricsPropertySample, name string, labels map[string]string) float64 {
	t.Helper()
	if labels == nil {
		labels = map[string]string{}
	}
	sample, ok := samples[metricsPropertyKey(name, labels)]
	if !ok {
		t.Fatalf("missing sample %s %v", name, labels)
	}
	return sample.value
}

func metricsPropertyRegister(registry *MetricsRegistry, metricType, name string, labels []MetricLabel) any {
	desc := MetricDescriptor{Name: name, MetricType: metricType, Buckets: []float64{0.5, 1}}
	switch metricType {
	case TypeCounter:
		return registry.NewCounter(desc, labels...)
	case TypeGauge:
		return registry.NewGauge(desc, labels...)
	case TypeHistogram:
		return registry.NewHistogram(desc, labels...)
	default:
		panic("unknown metric type")
	}
}

func metricsPropertyAddOne(metric any) {
	switch m := metric.(type) {
	case *CounterMetric:
		m.Inc()
	case *GaugeMetric:
		m.Add(1)
	case *HistogramMetric:
		m.Observe(1)
	}
}

func TestMetricsPropertiesBoundedRegistration(t *testing.T) {
	for _, kind := range []string{TypeCounter, TypeGauge, TypeHistogram} {
		for _, limit := range []int{1, 2, 7} {
			t.Run(fmt.Sprintf("%s/limit=%d", kind, limit), func(t *testing.T) {
				registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: limit})
				name := "bounded_" + kind
				ordinary := make([]any, limit-1)
				for i := range ordinary {
					ordinary[i] = metricsPropertyRegister(registry, kind, name, []MetricLabel{{Name: "peer", Value: strconv.Itoa(i)}})
					metricsPropertyAddOne(ordinary[i])
				}
				var overflow any
				const rejected = 512
				for round := 0; round < 2; round++ {
					for i := 0; i < rejected; i++ {
						metric := metricsPropertyRegister(registry, kind, name, []MetricLabel{{Name: "peer", Value: fmt.Sprintf("rejected-%d", i)}})
						if overflow == nil {
							overflow = metric
						} else if metric != overflow {
							t.Fatal("rejected labels allocated a separate metric")
						}
						metricsPropertyAddOne(metric)
					}
				}
				for i, want := range ordinary {
					got := metricsPropertyRegister(registry, kind, name, []MetricLabel{{Name: "peer", Value: strconv.Itoa(i)}})
					if got != want || got == overflow {
						t.Fatal("overflow replaced an admitted series")
					}
					metricsPropertyAddOne(got)
				}
				if got := len(registry.counters) + len(registry.gauges) + len(registry.histos); got != limit {
					t.Fatalf("retained %d series, want %d", got, limit)
				}
				if len(registry.families) != 1 {
					t.Fatalf("rejected labels grew family state: %d", len(registry.families))
				}
				if got := registry.RegistrationOverflowCount(name, kind); got != 2*rejected {
					t.Fatalf("overflow calls = %d, want %d", got, 2*rejected)
				}
				samples := metricsPropertySamples(t, registry)
				valueName := name
				if kind == TypeHistogram {
					valueName += "_count"
				}
				for i := range ordinary {
					if got := metricsPropertyValue(t, samples, valueName, map[string]string{"peer": strconv.Itoa(i)}); got != 2 {
						t.Fatalf("ordinary series %d = %g, want 2", i, got)
					}
				}
				if got := metricsPropertyValue(t, samples, valueName, map[string]string{"fabric_metric_overflow": "true"}); got != 2*rejected {
					t.Fatalf("overflow updates = %g, want %d", got, 2*rejected)
				}
				if got := metricsPropertyValue(t, samples, "fabric_metrics_registration_overflow_total", map[string]string{"metric_name": name, "metric_type": kind}); got != 2*rejected {
					t.Fatalf("exported overflow diagnostic = %g", got)
				}
				metricsPropertyAddOne(overflow)
				if got := registry.RegistrationOverflowCount(name, kind); got != 2*rejected {
					t.Fatal("an update through an existing pointer counted as registration")
				}
			})
		}
	}
}

func TestMetricsPropertiesPolicyCopyAndUnlimited(t *testing.T) {
	overrides := map[string]int{"small": 1, "large": 3, "unlimited": 0}
	policy := LabelCardinalityPolicy{DefaultLimit: 2, PerMetric: overrides}
	registry := NewMetricsRegistryWithPolicy(policy)
	overrides["small"], overrides["large"], overrides["unlimited"] = 0, 0, 1
	policy.DefaultLimit = 0
	for name, limit := range map[string]int{"small": 1, "large": 3, "default": 2, "unlimited": 0} {
		for i := 0; i < 64; i++ {
			registry.NewCounter(MetricDescriptor{Name: name}, MetricLabel{Name: "peer", Value: strconv.Itoa(i)}).Inc()
		}
		wantSeries, wantOverflow := 64, uint64(0)
		if limit > 0 {
			wantSeries, wantOverflow = limit, uint64(64-(limit-1))
		}
		series := 0
		for _, counter := range registry.counters {
			if counter.name == name {
				series++
			}
		}
		if series != wantSeries || registry.RegistrationOverflowCount(name, TypeCounter) != wantOverflow {
			t.Fatalf("%s: series=%d overflow=%d, want %d/%d", name, series, registry.RegistrationOverflowCount(name, TypeCounter), wantSeries, wantOverflow)
		}
	}
	if got := registry.RegistrationOverflowCount("absent", TypeCounter); got != 0 {
		t.Fatalf("unregistered metric overflow = %d", got)
	}
	unlimited := NewMetricsRegistry()
	for i := 0; i < 128; i++ {
		unlimited.NewGauge(MetricDescriptor{Name: "default_unlimited"}, MetricLabel{Name: "peer", Value: strconv.Itoa(i)})
	}
	if len(unlimited.gauges) != 128 || unlimited.RegistrationOverflowCount("default_unlimited", TypeGauge) != 0 {
		t.Fatal("the default registry no longer preserves its unlimited contract")
	}
}

func TestMetricsPropertiesLimitIsPerNameAndType(t *testing.T) {
	registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: 2})
	for _, kind := range []string{TypeCounter, TypeGauge, TypeHistogram} {
		for _, familyName := range []string{"first_family", "second_family"} {
			name := familyName + "_" + kind
			kept := metricsPropertyRegister(registry, kind, name, []MetricLabel{{Name: "peer", Value: "kept"}})
			overflow := metricsPropertyRegister(registry, kind, name, []MetricLabel{{Name: "peer", Value: "overflow"}})
			if kept == overflow {
				t.Fatalf("%s/%s consumed another family's ordinary capacity", name, kind)
			}
			if got := registry.RegistrationOverflowCount(name, kind); got != 1 {
				t.Fatalf("%s/%s overflow calls = %d, want 1", name, kind, got)
			}
		}
	}
	if len(registry.counters) != 4 || len(registry.gauges) != 4 || len(registry.histos) != 4 || len(registry.families) != 6 {
		t.Fatal("the name/type limits did not reserve independent bounded capacities")
	}
}

func TestMetricsPropertiesConcurrentAdmissionBound(t *testing.T) {
	const workers, registrations = 16, 32
	for _, limit := range []int{1, 2, 8} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: limit})
			start := make(chan struct{})
			var done sync.WaitGroup
			for worker := 0; worker < workers; worker++ {
				done.Add(1)
				go func(worker int) {
					defer done.Done()
					<-start
					for i := 0; i < registrations; i++ {
						labels := []MetricLabel{{Name: "peer", Value: fmt.Sprintf("%d-%d", worker, i)}}
						for _, kind := range []string{TypeCounter, TypeGauge, TypeHistogram} {
							metricsPropertyAddOne(metricsPropertyRegister(registry, kind, "admission_"+kind, labels))
						}
					}
				}(worker)
			}
			close(start)
			finished := make(chan struct{})
			go func() { done.Wait(); close(finished) }()
			select {
			case <-finished:
			case <-time.After(10 * time.Second):
				t.Fatal("concurrent first registrations did not finish")
			}
			if len(registry.counters) != limit || len(registry.gauges) != limit || len(registry.histos) != limit {
				t.Fatalf("admission exceeded limit %d: %d/%d/%d", limit, len(registry.counters), len(registry.gauges), len(registry.histos))
			}
			samples := metricsPropertySamples(t, registry)
			for _, kind := range []string{TypeCounter, TypeGauge, TypeHistogram} {
				name := "admission_" + kind
				wantOverflow := uint64(workers*registrations - (limit - 1))
				if got := registry.RegistrationOverflowCount(name, kind); got != wantOverflow {
					t.Fatalf("%s overflow calls = %d, want %d", kind, got, wantOverflow)
				}
				if kind == TypeHistogram {
					name += "_count"
				}
				var total float64
				for _, sample := range samples {
					if sample.name == name {
						total += sample.value
					}
				}
				if total != workers*registrations {
					t.Fatalf("%s lost admitted/overflow updates: %g", kind, total)
				}
			}
		})
	}
}

func TestMetricsPropertiesInputOwnershipAndEscaping(t *testing.T) {
	registry := NewMetricsRegistry()
	labels := []MetricLabel{{Name: "zone", Value: "west"}, {Name: "route", Value: " /\"quoted\"\\tail\nnext"}}
	wantLabels := append([]MetricLabel(nil), labels...)
	buckets := []float64{1, 0.001, 0.1}
	wantBuckets := append([]float64(nil), buckets...)
	desc := MetricDescriptor{Name: "owned_latency_seconds", Help: "Path\\clock\nseconds", Buckets: buckets}
	counter := registry.NewCounter(MetricDescriptor{Name: "owned_counter"}, labels...)
	gauge := registry.NewGauge(MetricDescriptor{Name: "owned_gauge"}, labels...)
	histogram := registry.NewHistogram(desc, labels...)
	_ = formatLabels(labels)
	_ = metricKey(desc.Name, labels)
	if !reflect.DeepEqual(labels, wantLabels) || !reflect.DeepEqual(buckets, wantBuckets) {
		t.Fatal("registration or formatting mutated caller-owned slices")
	}
	labels[0] = MetricLabel{Name: "changed", Value: "changed"}
	labels[1].Value = "changed"
	for i := range buckets {
		buckets[i] = 99
	}
	mutationDone := make(chan struct{})
	go func() {
		defer close(mutationDone)
		for i := 0; i < 256; i++ {
			labels[0].Value = strconv.Itoa(i)
			buckets[0] = float64(i)
		}
	}()
	for i := 0; i < 16; i++ {
		_ = registry.Collect()
		histogram.Observe(0)
	}
	<-mutationDone
	reversed := []MetricLabel{wantLabels[1], wantLabels[0]}
	if registry.NewCounter(MetricDescriptor{Name: "owned_counter"}, reversed...) != counter ||
		registry.NewGauge(MetricDescriptor{Name: "owned_gauge"}, reversed...) != gauge ||
		registry.NewHistogram(desc, reversed...) != histogram {
		t.Fatal("caller mutation changed registered identities")
	}
	// Further label sets in the same family use the original family boundaries.
	registry.NewHistogram(desc, MetricLabel{Name: "route", Value: "second"}).Observe(0.05)
	counter.Inc()
	gauge.Set(9)
	histogram.Observe(0.00025)
	output := registry.Collect()
	samples, err := metricsPropertyParse(output)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"route": wantLabels[1].Value, "zone": "west"}
	if metricsPropertyValue(t, samples, "owned_counter", want) != 1 || metricsPropertyValue(t, samples, "owned_gauge", want) != 9 {
		t.Fatal("labels no longer round-trip after caller mutation")
	}
	if got := metricsPropertyValue(t, samples, "owned_latency_seconds_sum", want); got != 0.00025 {
		t.Fatalf("histogram sum lost seconds precision: %g", got)
	}
	for _, bound := range []string{"0.001", "0.1", "1", "+Inf"} {
		bucketLabels := map[string]string{"route": wantLabels[1].Value, "zone": "west", "le": bound}
		if got := metricsPropertyValue(t, samples, "owned_latency_seconds_bucket", bucketLabels); got != 17 {
			t.Fatalf("bucket %s = %g, want 17", bound, got)
		}
	}
	if !strings.Contains(output, "# HELP owned_latency_seconds Path\\\\clock\\nseconds\n") {
		t.Fatal("HELP did not preserve and escape the original help text")
	}
	for _, directive := range []string{"# HELP owned_latency_seconds ", "# TYPE owned_latency_seconds histogram\n"} {
		if strings.Count(output, directive) != 1 {
			t.Fatalf("duplicate family metadata %q", directive)
		}
	}
}

func TestMetricsPropertiesLabelIdentityAndPermutation(t *testing.T) {
	property := func(first, second string) bool {
		labels := []MetricLabel{{Name: "z", Value: first}, {Name: "a", Value: second}}
		before := append([]MetricLabel(nil), labels...)
		reversed := []MetricLabel{labels[1], labels[0]}
		registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: 2})
		desc := MetricDescriptor{Name: "permutation"}
		one, two := registry.NewCounter(desc, labels...), registry.NewCounter(desc, reversed...)
		return one == two && reflect.DeepEqual(labels, before) && registry.RegistrationOverflowCount(desc.Name, TypeCounter) == 0
	}
	if err := quick.Check(property, &quick.Config{MaxCount: 200, Rand: rand.New(rand.NewSource(703))}); err != nil {
		t.Fatal(err)
	}
	registry := NewMetricsRegistry()
	desc := MetricDescriptor{Name: "escaped_identity"}
	one := registry.NewCounter(desc, MetricLabel{Name: "a", Value: "x\",b=\"y"})
	two := registry.NewCounter(desc, MetricLabel{Name: "a", Value: "x"}, MetricLabel{Name: "b", Value: "y"})
	if one == two {
		t.Fatal("label delimiters inside a value collided with a distinct label set")
	}
	one.Inc()
	two.Add(2)
	samples := metricsPropertySamples(t, registry)
	if metricsPropertyValue(t, samples, desc.Name, map[string]string{"a": "x\",b=\"y"}) != 1 ||
		metricsPropertyValue(t, samples, desc.Name, map[string]string{"a": "x", "b": "y"}) != 2 {
		t.Fatal("escaped identities were not independently exported")
	}
}

func TestMetricsPropertiesHistogramMatchesReference(t *testing.T) {
	for seed := int64(0); seed < 16; seed++ {
		registry := NewMetricsRegistry()
		desc := MetricDescriptor{Name: "reference_seconds", Buckets: []float64{1, 0.001, 0, 0.5, 0.001, math.Inf(1), math.NaN()}}
		histogram := registry.NewHistogram(desc, MetricLabel{Name: "peer", Value: "reference"})
		rng := rand.New(rand.NewSource(seed))
		observations := []float64{0, 0.00025, 0.001, 0.5, 1, 2, -1}
		for i := 0; i < 200; i++ {
			observations = append(observations, rng.Float64()*4-1)
		}
		var sum float64
		for _, value := range observations {
			histogram.Observe(value)
			sum += value
		}
		samples := metricsPropertySamples(t, registry)
		for _, bound := range []float64{0, 0.001, 0.5, 1, math.Inf(1)} {
			want := 0
			for _, value := range observations {
				if value <= bound {
					want++
				}
			}
			labels := map[string]string{"peer": "reference", "le": strconv.FormatFloat(bound, 'g', -1, 64)}
			if got := metricsPropertyValue(t, samples, desc.Name+"_bucket", labels); got != float64(want) {
				t.Fatalf("seed %d boundary %g: count %g, want %d", seed, bound, got, want)
			}
		}
		labels := map[string]string{"peer": "reference"}
		if got := metricsPropertyValue(t, samples, desc.Name+"_count", labels); got != float64(len(observations)) {
			t.Fatalf("seed %d count = %g", seed, got)
		}
		if got := metricsPropertyValue(t, samples, desc.Name+"_sum", labels); math.Abs(got-sum) > 1e-12*math.Max(1, math.Abs(sum)) {
			t.Fatalf("seed %d sum = %g, want %g", seed, got, sum)
		}
	}
}

func TestMetricsPropertiesHistogramSecondsFromCollector(t *testing.T) {
	registry := NewMetricsRegistry()
	collector := NewMetricsCollector(registry)
	for _, duration := range []time.Duration{250 * time.Microsecond, 1250 * time.Microsecond, 500 * time.Millisecond} {
		collector.SchedTaskLatency(duration)
		collector.TransportLatency(duration)
		collector.OrchExecutionLatency(duration)
	}
	samples := metricsPropertySamples(t, registry)
	for _, name := range []string{MetricTaskLatency, "transport_latency_seconds", "orchestration_execution_latency_seconds"} {
		if got := metricsPropertyValue(t, samples, name+"_sum", nil); math.Abs(got-0.5015) > 1e-12 {
			t.Errorf("%s sum = %g seconds, want 0.5015", name, got)
		}
		if got := metricsPropertyValue(t, samples, name+"_count", nil); got != 3 {
			t.Errorf("%s count = %g, want 3", name, got)
		}
		if got := metricsPropertyValue(t, samples, name+"_bucket", map[string]string{"le": "+Inf"}); got != 3 {
			t.Errorf("%s +Inf count = %g, want 3", name, got)
		}
	}
}

func TestMetricsPropertiesHistogramNonFiniteObservations(t *testing.T) {
	registry := NewMetricsRegistry()
	histogram := registry.NewHistogram(MetricDescriptor{Name: "nonfinite_seconds", Buckets: []float64{0, math.Inf(-1), 1, math.Inf(1)}})
	for _, value := range []float64{math.Inf(-1), math.Inf(1), math.NaN()} {
		histogram.Observe(value)
	}
	samples := metricsPropertySamples(t, registry)
	if !math.IsNaN(metricsPropertyValue(t, samples, "nonfinite_seconds_sum", nil)) {
		t.Fatal("non-finite observations were silently converted to a finite sum")
	}
	for bound, want := range map[string]float64{"-Inf": 1, "0": 1, "1": 1, "+Inf": 3} {
		if got := metricsPropertyValue(t, samples, "nonfinite_seconds_bucket", map[string]string{"le": bound}); got != want {
			t.Fatalf("bucket %s = %g, want %g", bound, got, want)
		}
	}
	if metricsPropertyValue(t, samples, "nonfinite_seconds_count", nil) != 3 {
		t.Fatal("non-finite observations were omitted from the observation count")
	}
	// A caller supplying only implicit/invalid boundaries still gets a valid
	// histogram with a single +Inf bucket, rather than duplicate +Inf samples.
	registry.NewHistogram(MetricDescriptor{Name: "implicit_seconds", Buckets: []float64{math.Inf(1), math.NaN()}}).Observe(0.00025)
	samples = metricsPropertySamples(t, registry)
	if metricsPropertyValue(t, samples, "implicit_seconds_bucket", map[string]string{"le": "+Inf"}) != 1 ||
		metricsPropertyValue(t, samples, "implicit_seconds_sum", nil) != 0.00025 {
		t.Fatal("histogram without explicit finite boundaries lost its observation")
	}
}

func TestMetricsPropertiesDiagnosticsCannotBeOverwritten(t *testing.T) {
	registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: 2})
	registry.NewCounter(MetricDescriptor{Name: "real_total"}, MetricLabel{Name: "peer", Value: "kept"})
	registry.NewCounter(MetricDescriptor{Name: "real_total"}, MetricLabel{Name: "peer", Value: "overflow"}).Add(7)
	for _, name := range []string{"fabric_metrics_registration_overflow_total", "fabric_metrics_registration_dropped_total"} {
		counter := registry.NewCounter(MetricDescriptor{Name: name}, MetricLabel{Name: "spoof", Value: "counter"})
		counter.Add(1000)
		counter.Inc()
		gauge := registry.NewGauge(MetricDescriptor{Name: name}, MetricLabel{Name: "spoof", Value: "gauge"})
		gauge.Set(1000)
		gauge.Add(1000)
		registry.NewHistogram(MetricDescriptor{Name: name}, MetricLabel{Name: "spoof", Value: "histogram"}).Observe(1000)
		if counter.Value() != 0 || gauge.Value() != 0 {
			t.Fatal("a suppressed registration did not return a no-op handle")
		}
	}
	if registry.RegistrationDropCount() != 6 {
		t.Fatalf("dropped registration calls = %d, want 6", registry.RegistrationDropCount())
	}
	if len(registry.counters) != 2 || len(registry.gauges) != 0 || len(registry.histos) != 0 || len(registry.families) != 1 {
		t.Fatal("suppressed registrations retained caller labels or series")
	}
	samples := metricsPropertySamples(t, registry)
	if metricsPropertyValue(t, samples, "fabric_metrics_registration_dropped_total", nil) != 6 ||
		metricsPropertyValue(t, samples, "fabric_metrics_registration_overflow_total", map[string]string{"metric_name": "real_total", "metric_type": TypeCounter}) != 1 {
		t.Fatal("caller updates falsified registry-owned diagnostics")
	}
}

func TestMetricsPropertiesReservedLabelsAndGaugeOverflow(t *testing.T) {
	registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: 2})
	desc := MetricDescriptor{Name: "overflow_gauge"}
	ordinary := registry.NewGauge(desc, MetricLabel{Name: "peer", Value: "kept"})
	first := registry.NewGauge(desc, MetricLabel{Name: "peer", Value: "first"})
	second := registry.NewGauge(desc, MetricLabel{Name: "fabric_metric_overflow", Value: "false"}, MetricLabel{Name: "peer", Value: "second"})
	if first != second || first == ordinary {
		t.Fatal("overflow did not have one isolated identity")
	}
	first.Set(10)
	second.Set(3)
	first.Add(2)
	if first.Value() != 5 || ordinary.Value() != 0 {
		t.Fatal("overflow gauge did not preserve shared Set/Add semantics")
	}
	if registry.RegistrationOverflowCount(desc.Name, TypeGauge) != 2 {
		t.Fatal("reserved-label redirection was not counted")
	}
	histDesc := MetricDescriptor{Name: "reserved_seconds", Buckets: []float64{1}}
	histogram := registry.NewHistogram(histDesc, MetricLabel{Name: "le", Value: "caller"}, MetricLabel{Name: "peer", Value: "lost"})
	histogram.Observe(0.5)
	if histogram != registry.NewHistogram(histDesc, MetricLabel{Name: "le", Value: "another"}) {
		t.Fatal("reserved histogram labels allocated distinct overflow series")
	}
	registry.NewHistogram(histDesc, MetricLabel{Name: "peer", Value: "kept"}).Observe(2)
	samples := metricsPropertySamples(t, registry)
	if metricsPropertyValue(t, samples, histDesc.Name+"_bucket", map[string]string{"fabric_metric_overflow": "true", "le": "1"}) != 1 {
		t.Fatal("reserved le label corrupted histogram bucket labels")
	}
	if registry.RegistrationOverflowCount(histDesc.Name, TypeHistogram) != 2 || len(registry.histos) != 2 {
		t.Fatal("reserved labels consumed ordinary capacity or escaped the bound")
	}
}

func metricsPropertyHistogramInvariant(samples map[string]metricsPropertySample, name string) error {
	for _, count := range samples {
		if count.name != name+"_count" {
			continue
		}
		if count.value < 0 || math.Trunc(count.value) != count.value {
			return fmt.Errorf("invalid count %g", count.value)
		}
		labels := make(map[string]string, len(count.labels)+1)
		for key, value := range count.labels {
			labels[key] = value
		}
		var previous float64
		for _, bound := range []string{"0.001", "0.01", "0.1", "1", "+Inf"} {
			labels["le"] = bound
			bucket, ok := samples[metricsPropertyKey(name+"_bucket", labels)]
			if !ok || bucket.value < previous || bucket.value > count.value || math.Trunc(bucket.value) != bucket.value {
				return fmt.Errorf("incoherent bucket %s for %v: %+v, count %g", bound, count.labels, bucket, count.value)
			}
			previous = bucket.value
		}
		if previous != count.value {
			return fmt.Errorf("+Inf %g != count %g", previous, count.value)
		}
		sum, ok := samples[metricsPropertyKey(name+"_sum", count.labels)]
		if !ok || sum.value < count.value/1024 || sum.value > count.value*16/1024 {
			return fmt.Errorf("incoherent sum %g for count %g", sum.value, count.value)
		}
	}
	return nil
}

func TestMetricsPropertiesConcurrentRegistrationAndScrapes(t *testing.T) {
	const limit, workers, iterations = 3, 24, 128
	registry := NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{DefaultLimit: limit})
	counterDesc := MetricDescriptor{Name: "concurrent_total"}
	gaugeDesc := MetricDescriptor{Name: "concurrent_active"}
	histDesc := MetricDescriptor{Name: "concurrent_seconds", Buckets: []float64{0.001, 0.01, 0.1, 1}}
	known := make([][]MetricLabel, limit-1)
	for i := range known {
		known[i] = []MetricLabel{{Name: "service", Value: "same"}, {Name: "peer", Value: fmt.Sprintf("kept-%d", i)}}
		registry.NewCounter(counterDesc, known[i]...)
		registry.NewGauge(gaugeDesc, known[i]...)
		registry.NewHistogram(histDesc, known[i]...)
	}
	before := append([]MetricLabel(nil), known[0]...)
	start := make(chan struct{})
	var updates sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		updates.Add(1)
		go func(worker int) {
			defer updates.Done()
			<-start
			for i := 0; i < iterations; i++ {
				labels := known[(worker+i)%len(known)]
				if i%4 != 0 {
					labels = []MetricLabel{{Name: "service", Value: "same"}, {Name: "peer", Value: fmt.Sprintf("overflow-%d-%d", worker, i)}}
				}
				registry.NewCounter(counterDesc, labels...).Inc()
				registry.NewGauge(gaugeDesc, labels...).Add(1)
				registry.NewHistogram(histDesc, labels...).Observe(float64(i%16+1) / 1024)
			}
		}(worker)
	}
	scrapes := make(chan error, 1)
	go func() {
		<-start
		for i := 0; i < 64; i++ {
			samples, err := metricsPropertyParse(registry.Collect())
			if err == nil {
				err = metricsPropertyHistogramInvariant(samples, histDesc.Name)
			}
			if err != nil {
				scrapes <- err
				return
			}
		}
		scrapes <- nil
	}()
	close(start)
	done := make(chan struct{})
	go func() { updates.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent registrations did not finish")
	}
	select {
	case err := <-scrapes:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent scrapes did not finish")
	}
	if !reflect.DeepEqual(known[0], before) {
		t.Fatal("concurrent registration reordered shared caller labels")
	}
	if len(registry.counters) != limit || len(registry.gauges) != limit || len(registry.histos) != limit || len(registry.families) != 3 {
		t.Fatalf("unbounded registry state: counters=%d gauges=%d histograms=%d families=%d", len(registry.counters), len(registry.gauges), len(registry.histos), len(registry.families))
	}
	wantOverflow := uint64(workers * iterations * 3 / 4)
	for _, family := range []metricFamilyKey{{counterDesc.Name, TypeCounter}, {gaugeDesc.Name, TypeGauge}, {histDesc.Name, TypeHistogram}} {
		if got := registry.RegistrationOverflowCount(family.name, family.metricType); got != wantOverflow {
			t.Fatalf("%v overflow = %d, want %d", family, got, wantOverflow)
		}
	}
	samples := metricsPropertySamples(t, registry)
	if err := metricsPropertyHistogramInvariant(samples, histDesc.Name); err != nil {
		t.Fatal(err)
	}
	var counterTotal, gaugeTotal, histogramTotal, histogramSum float64
	for _, sample := range samples {
		switch sample.name {
		case counterDesc.Name:
			counterTotal += sample.value
		case gaugeDesc.Name:
			gaugeTotal += sample.value
		case histDesc.Name + "_count":
			histogramTotal += sample.value
		case histDesc.Name + "_sum":
			histogramSum += sample.value
		}
	}
	wantTotal := float64(workers * iterations)
	wantSum := float64(workers*(iterations/16)*136) / 1024
	if counterTotal != wantTotal || gaugeTotal != wantTotal || histogramTotal != wantTotal || histogramSum != wantSum {
		t.Fatalf("lost updates: counter=%g gauge=%g histogram=%g sum=%g, want %g/%g", counterTotal, gaugeTotal, histogramTotal, histogramSum, wantTotal, wantSum)
	}
}
