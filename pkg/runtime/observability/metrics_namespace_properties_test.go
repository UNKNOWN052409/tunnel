package observability

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func metricsNamespaceTypesAndSamples(output string) (map[string]string, map[string]metricsPropertySample, error) {
	types := make(map[string]string)
	for _, line := range strings.Split(output, "\n") {
		if !strings.HasPrefix(line, "# TYPE ") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 4 || fields[0] != "#" || fields[1] != "TYPE" {
			return nil, nil, fmt.Errorf("invalid TYPE line %q", line)
		}
		if _, exists := types[fields[2]]; exists {
			return nil, nil, fmt.Errorf("duplicate TYPE for %q", fields[2])
		}
		types[fields[2]] = fields[3]
	}
	samples, err := metricsPropertyParse(output)
	if err != nil {
		return nil, nil, err
	}
	return types, samples, nil
}

func metricsNamespaceRegister(registry *MetricsRegistry, metricType, name string) any {
	desc := MetricDescriptor{Name: name, MetricType: metricType, Help: "namespace property", Buckets: []float64{1}}
	switch metricType {
	case TypeCounter:
		return registry.NewCounter(desc)
	case TypeGauge:
		return registry.NewGauge(desc)
	case TypeHistogram:
		return registry.NewHistogram(desc)
	default:
		panic("unknown metric type")
	}
}

func metricsNamespaceTouch(metric any) {
	switch m := metric.(type) {
	case *CounterMetric:
		m.Inc()
	case *GaugeMetric:
		m.Set(1)
	case *HistogramMetric:
		m.Observe(0.5)
	}
}

func metricsNamespaceBaseSampleName(metricType, name string) string {
	if metricType == TypeHistogram {
		return name + "_count"
	}
	return name
}

func TestMetricsNamespacePropertiesTypePairsAndHistogramSuffixes(t *testing.T) {
	types := []string{TypeCounter, TypeGauge, TypeHistogram}
	for _, firstType := range types {
		for _, secondType := range types {
			if firstType == secondType {
				continue
			}
			t.Run(fmt.Sprintf("base/%s_then_%s", firstType, secondType), func(t *testing.T) {
				name := "namespace_base_" + firstType + "_" + secondType
				registry := NewMetricsRegistry()
				first := metricsNamespaceRegister(registry, firstType, name)
				metricsNamespaceTouch(first)
				wrong := metricsNamespaceRegister(registry, secondType, name)
				metricsNamespaceTouch(wrong)
				if wrong == first {
					t.Fatal("cross-type registration reused the first family's handle")
				}
				typesFound, samples, err := metricsNamespaceTypesAndSamples(registry.Collect())
				if err != nil {
					t.Fatal(err)
				}
				if got := typesFound[name]; got != firstType {
					t.Fatalf("first family TYPE = %q, want %q", got, firstType)
				}
				if _, exists := typesFound[name+"_bucket"]; firstType != TypeHistogram && exists {
					t.Fatal("non-histogram registration emitted a histogram suffix TYPE")
				}
				if got := samples[metricsPropertyKey(metricsNamespaceBaseSampleName(firstType, name), map[string]string{})].value; got != 1 {
					t.Fatalf("first family value = %g, want 1", got)
				}
				if registry.RegistrationDropCount() != 1 {
					t.Fatalf("dropped registrations = %d, want 1", registry.RegistrationDropCount())
				}
			})

			if firstType != TypeHistogram && secondType != TypeHistogram {
				continue
			}
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				t.Run(fmt.Sprintf("suffix/%s_then_%s/%s", firstType, secondType, suffix), func(t *testing.T) {
					stem := "namespace_suffix_" + firstType + "_" + secondType
					base := stem + suffix
					registry := NewMetricsRegistry()
					if firstType == TypeHistogram {
						first := metricsNamespaceRegister(registry, firstType, stem)
						metricsNamespaceTouch(first)
						wrong := metricsNamespaceRegister(registry, secondType, base)
						metricsNamespaceTouch(wrong)
						if wrong == first {
							t.Fatal("suffix registration reused histogram handle")
						}
						typesFound, samples, err := metricsNamespaceTypesAndSamples(registry.Collect())
						if err != nil {
							t.Fatal(err)
						}
						if got := samples[metricsPropertyKey(stem+"_count", map[string]string{})].value; got != 1 {
							t.Fatalf("histogram count = %g, want 1", got)
						}
						if _, exists := typesFound[base]; exists {
							t.Fatalf("discarded explicit suffix registration emitted TYPE %q", base)
						}
					} else {
						first := metricsNamespaceRegister(registry, firstType, base)
						metricsNamespaceTouch(first)
						wrong := metricsNamespaceRegister(registry, secondType, stem)
						metricsNamespaceTouch(wrong)
						if wrong == first {
							t.Fatal("histogram registration reused suffix handle")
						}
						typesFound, samples, err := metricsNamespaceTypesAndSamples(registry.Collect())
						if err != nil {
							t.Fatal(err)
						}
						if got := samples[metricsPropertyKey(base, map[string]string{})].value; got != 1 {
							t.Fatalf("explicit suffix value = %g, want 1", got)
						}
						if _, exists := typesFound[stem]; exists {
							t.Fatalf("discarded histogram registration emitted TYPE %q", stem)
						}
					}
					if registry.RegistrationDropCount() != 1 {
						t.Fatalf("dropped registrations = %d, want 1", registry.RegistrationDropCount())
					}
				})
			}
		}
	}
}

func TestMetricsNamespacePropertiesConcurrentWrongRegistrations(t *testing.T) {
	registry := NewMetricsRegistry()
	first := registry.NewHistogram(MetricDescriptor{Name: "concurrent_namespace", Help: "first", Buckets: []float64{1}})
	first.Observe(0.5)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for worker := 0; worker < 18; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			<-start
			wrongRegistrations := []struct {
				metricType string
				name       string
			}{
				{TypeCounter, "concurrent_namespace"},
				{TypeGauge, "concurrent_namespace_bucket"},
				{TypeCounter, "concurrent_namespace_count"},
			}
			for _, registration := range wrongRegistrations {
				wrong := metricsNamespaceRegister(registry, registration.metricType, registration.name)
				metricsNamespaceTouch(wrong)
			}
		}(worker)
	}
	close(start)
	workers.Wait()

	typesFound, samples, err := metricsNamespaceTypesAndSamples(registry.Collect())
	if err != nil {
		t.Fatal(err)
	}
	if got := typesFound["concurrent_namespace"]; got != TypeHistogram {
		t.Fatalf("concurrent first family TYPE = %q, want histogram", got)
	}
	if got := samples[metricsPropertyKey("concurrent_namespace_count", map[string]string{})].value; got != 1 {
		t.Fatalf("concurrent first family count = %g, want 1", got)
	}
	if len(typesFound) != 2 || typesFound[metricDropDiagnostic] != TypeCounter {
		t.Fatalf("TYPE families = %#v, want histogram plus drop diagnostic", typesFound)
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if _, exists := typesFound["concurrent_namespace"+suffix]; exists {
			t.Fatalf("generated suffix %q received a duplicate TYPE", suffix)
		}
	}
	if registry.RegistrationDropCount() != 54 {
		t.Fatalf("dropped registrations = %d, want 54", registry.RegistrationDropCount())
	}
}
