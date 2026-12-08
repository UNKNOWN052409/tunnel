package observability

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Metric types supported by the metrics registry.
const (
	TypeCounter   = "counter"
	TypeGauge     = "gauge"
	TypeHistogram = "histogram"
)

// MetricLabel is a key-value pair attached to a metric.
type MetricLabel struct {
	Name  string
	Value string
}

// MetricDescriptor defines a metric's metadata.
type MetricDescriptor struct {
	Name       string
	MetricType string
	Help       string
	LabelNames []string
	Buckets    []float64 // only for histograms
}

// CounterMetric is an increment-only counter.
type CounterMetric struct {
	name    string
	labels  []MetricLabel
	value   atomic.Int64
	discard bool
}

// Add increments the counter by n.
func (c *CounterMetric) Add(n int64) {
	if n < 0 || c.discard {
		return // counters should not decrease
	}
	c.value.Add(n)
}

// Inc increments the counter by 1.
func (c *CounterMetric) Inc() {
	if c.discard {
		return
	}
	c.value.Add(1)
}

// Value returns the current count.
func (c *CounterMetric) Value() int64 {
	return c.value.Load()
}

// GaugeMetric is a value that can go up and down.
type GaugeMetric struct {
	name    string
	labels  []MetricLabel
	value   atomic.Int64
	discard bool
}

// Set sets the gauge to the given value.
func (g *GaugeMetric) Set(v int64) {
	if g.discard {
		return
	}
	g.value.Store(v)
}

// Add adds n to the gauge value.
func (g *GaugeMetric) Add(n int64) {
	if g.discard {
		return
	}
	g.value.Add(n)
}

// Value returns the current gauge value.
func (g *GaugeMetric) Value() int64 {
	return g.value.Load()
}

// HistogramMetric records observations in the units supplied to Observe.
// Collect exports cumulative buckets and a sum in those same units.
type HistogramMetric struct {
	name    string
	labels  []MetricLabel
	buckets []float64
	mu      sync.Mutex
	counts  []int64 // disjoint buckets, including overflow
	sum     float64
	count   int64
	discard bool
}

// Observe records a single observation.
func (h *HistogramMetric) Observe(v float64) {
	if h.discard {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.count++
	h.sum += v

	// Find bucket
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i]++
			return
		}
	}
	// Overflow bucket (last+1)
	if len(h.counts) > len(h.buckets) {
		h.counts[len(h.counts)-1]++
	}
}

type histogramSnapshot struct {
	counts []int64
	sum    float64
	count  int64
}

func (h *HistogramMetric) snapshot() histogramSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return histogramSnapshot{
		counts: append([]int64(nil), h.counts...),
		sum:    h.sum,
		count:  h.count,
	}
}

const (
	metricOverflowLabel      = "fabric_metric_overflow"
	metricOverflowDiagnostic = "fabric_metrics_registration_overflow_total"
	metricDropDiagnostic     = "fabric_metrics_registration_dropped_total"
)

// LabelCardinalityPolicy bounds label sets per metric name and type.
// A positive limit includes one reserved slot for a shared overflow series,
// labeled fabric_metric_overflow="true". At most limit-1 ordinary label sets are
// retained. A limit of one aggregates every registration into overflow. Rejected
// label sets are not retained.
// Counters and histograms aggregate overflow updates. Overflow gauges share one
// value: Add is additive and Set replaces the shared value, as for any gauge.
type LabelCardinalityPolicy struct {
	// DefaultLimit is the maximum unique label-value combinations per metric
	// name and type, including overflow, when no override exists.
	// Nonpositive values mean unlimited (the default).
	DefaultLimit int
	// PerMetric overrides the default limit for specific metric names.
	PerMetric map[string]int
}

// DefaultLabelCardinalityPolicy returns a policy with safe defaults:
// At most 100 series per name/type, including the reserved overflow slot.
func DefaultLabelCardinalityPolicy() LabelCardinalityPolicy {
	return LabelCardinalityPolicy{
		DefaultLimit: 100,
		PerMetric:    nil,
	}
}

// MetricsRegistry manages all runtime metrics.
type MetricsRegistry struct {
	mu          sync.RWMutex
	counters    map[string]*CounterMetric
	gauges      map[string]*GaugeMetric
	histos      map[string]*HistogramMetric
	labelPolicy LabelCardinalityPolicy
	families    map[metricFamilyKey]*metricFamilyState
	// exportedNames reserves every emitted metric name for its first family.
	// Histogram families reserve their base name and all generated suffix names.
	exportedNames map[string]metricFamilyKey
	// Registry-owned diagnostics cannot be overwritten by caller registrations.
	droppedRegistrations uint64
	discardCounter       CounterMetric
	discardGauge         GaugeMetric
	discardHistogram     HistogramMetric
}

type metricFamilyKey struct {
	name       string
	metricType string
}

type metricFamilyState struct {
	help                  string
	buckets               []float64
	limit                 int
	series                int
	overflowRegistrations uint64
}

// NewMetricsRegistry creates a new metrics registry.
func NewMetricsRegistry() *MetricsRegistry {
	return NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{})
}

// NewMetricsRegistryWithPolicy creates a registry with a private copy of policy.
// Overflow registration calls are counted in
// fabric_metrics_registration_overflow_total{metric_name,metric_type}, also
// available through RegistrationOverflowCount. This counts calls, not distinct
// rejected label sets or subsequent updates through a retained metric pointer.
// The fabric_metric_overflow label is reserved; attempts to supply it are routed
// to overflow too. Histogram labels named le are likewise routed to overflow,
// since le belongs to the histogram bucket exposition.
// Both fabric_metrics_registration_overflow_total and
// fabric_metrics_registration_dropped_total are registry-owned names. Attempts
// to register them, or to claim an exported name already owned by another family,
// return shared no-op pointers and increment the dropped-registration diagnostic
// once per registration call; updates through those pointers are discarded.
func NewMetricsRegistryWithPolicy(policy LabelCardinalityPolicy) *MetricsRegistry {
	if policy.PerMetric != nil {
		overrides := make(map[string]int, len(policy.PerMetric))
		for name, limit := range policy.PerMetric {
			overrides[name] = limit
		}
		policy.PerMetric = overrides
	}
	return &MetricsRegistry{
		counters:         make(map[string]*CounterMetric),
		gauges:           make(map[string]*GaugeMetric),
		histos:           make(map[string]*HistogramMetric),
		labelPolicy:      policy,
		families:         make(map[metricFamilyKey]*metricFamilyState),
		exportedNames:    make(map[string]metricFamilyKey),
		discardCounter:   CounterMetric{discard: true},
		discardGauge:     GaugeMetric{discard: true},
		discardHistogram: HistogramMetric{discard: true},
	}
}

// RegistrationDropCount returns registration calls discarded because the caller
// used a registry-owned diagnostic name or an exported name owned by another
// metric family. It does not count subsequent updates.
func (r *MetricsRegistry) RegistrationDropCount() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.droppedRegistrations
}

func (r *MetricsRegistry) dropReservedName(name string) bool {
	if name != metricOverflowDiagnostic && name != metricDropDiagnostic {
		return false
	}
	r.droppedRegistrations++
	return true
}

func exportedMetricNames(name, metricType string) []string {
	if metricType == TypeHistogram {
		return []string{name, name + "_bucket", name + "_sum", name + "_count"}
	}
	return []string{name}
}

// claimFamily reserves every exported name for the first family that emits it.
// It is called with r.mu held for writing. A failed claim leaves all ownership
// unchanged so a rejected registration cannot corrupt the first family.
func (r *MetricsRegistry) claimFamily(desc MetricDescriptor, metricType string) bool {
	owner := metricFamilyKey{desc.Name, metricType}
	for _, name := range exportedMetricNames(desc.Name, metricType) {
		if existing, ok := r.exportedNames[name]; ok && existing != owner {
			return false
		}
	}
	for _, name := range exportedMetricNames(desc.Name, metricType) {
		r.exportedNames[name] = owner
	}
	return true
}

// RegistrationOverflowCount returns registration calls redirected to overflow.
// Existing ordinary series remain usable without incrementing this count.
func (r *MetricsRegistry) RegistrationOverflowCount(metricName, metricType string) uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if family := r.families[metricFamilyKey{metricName, metricType}]; family != nil {
		return family.overflowRegistrations
	}
	return 0
}

// familyFor and reserveLabels are called with r.mu held for writing.
func (r *MetricsRegistry) familyFor(desc MetricDescriptor, metricType string) *metricFamilyState {
	key := metricFamilyKey{desc.Name, metricType}
	if family := r.families[key]; family != nil {
		return family
	}
	limit := r.labelPolicy.DefaultLimit
	if override, ok := r.labelPolicy.PerMetric[desc.Name]; ok {
		limit = override
	}
	family := &metricFamilyState{help: desc.Help, limit: limit}
	if metricType == TypeHistogram {
		family.buckets = normalizedHistogramBuckets(desc.Buckets)
	}
	r.families[key] = family
	return family
}

func reservedMetricLabels(metricType string, labels []MetricLabel) bool {
	for _, label := range labels {
		if label.Name == metricOverflowLabel || (metricType == TypeHistogram && label.Name == "le") {
			return true
		}
	}
	return false
}

func (r *MetricsRegistry) reserveLabels(family *metricFamilyState, metricType string, labels []MetricLabel) []MetricLabel {
	if reservedMetricLabels(metricType, labels) || (family.limit > 0 && family.series >= family.limit-1) {
		family.overflowRegistrations++
		return []MetricLabel{{Name: metricOverflowLabel, Value: "true"}}
	}
	family.series++
	return labels
}

// NewCounter creates or returns a counter, aggregating excess labels in overflow.
func (r *MetricsRegistry) NewCounter(desc MetricDescriptor, labels ...MetricLabel) *CounterMetric {
	labels = sortedMetricLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropReservedName(desc.Name) {
		return &r.discardCounter
	}
	if !r.claimFamily(desc, TypeCounter) {
		r.droppedRegistrations++
		return &r.discardCounter
	}

	key := metricKey(desc.Name, labels)
	if c, ok := r.counters[key]; ok && !reservedMetricLabels(TypeCounter, labels) {
		return c
	}

	labels = r.reserveLabels(r.familyFor(desc, TypeCounter), TypeCounter, labels)
	key = metricKey(desc.Name, labels)
	if c := r.counters[key]; c != nil {
		return c
	}

	c := &CounterMetric{
		name:   desc.Name,
		labels: labels,
	}
	r.counters[key] = c
	return c
}

// NewGauge creates or returns a gauge. Excess labels share one overflow gauge;
// Set replaces its shared value, while Add accumulates into that value.
func (r *MetricsRegistry) NewGauge(desc MetricDescriptor, labels ...MetricLabel) *GaugeMetric {
	labels = sortedMetricLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropReservedName(desc.Name) {
		return &r.discardGauge
	}
	if !r.claimFamily(desc, TypeGauge) {
		r.droppedRegistrations++
		return &r.discardGauge
	}

	key := metricKey(desc.Name, labels)
	if g, ok := r.gauges[key]; ok && !reservedMetricLabels(TypeGauge, labels) {
		return g
	}

	labels = r.reserveLabels(r.familyFor(desc, TypeGauge), TypeGauge, labels)
	key = metricKey(desc.Name, labels)
	if g := r.gauges[key]; g != nil {
		return g
	}

	g := &GaugeMetric{
		name:   desc.Name,
		labels: labels,
	}
	r.gauges[key] = g
	return g
}

// NewHistogram creates or returns a histogram. The first registration for a
// name/type fixes its help and bucket boundaries, including its overflow series.
// Boundaries are copied, sorted, and deduplicated; NaN is omitted and +Inf is
// implicit. Excess labels share observations in one overflow histogram.
func (r *MetricsRegistry) NewHistogram(desc MetricDescriptor, labels ...MetricLabel) *HistogramMetric {
	labels = sortedMetricLabels(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropReservedName(desc.Name) {
		return &r.discardHistogram
	}
	if !r.claimFamily(desc, TypeHistogram) {
		r.droppedRegistrations++
		return &r.discardHistogram
	}

	key := metricKey(desc.Name, labels)
	if h, ok := r.histos[key]; ok && !reservedMetricLabels(TypeHistogram, labels) {
		return h
	}

	family := r.familyFor(desc, TypeHistogram)
	labels = r.reserveLabels(family, TypeHistogram, labels)
	key = metricKey(desc.Name, labels)
	if h := r.histos[key]; h != nil {
		return h
	}

	buckets := append([]float64(nil), family.buckets...)
	h := &HistogramMetric{
		name:    desc.Name,
		labels:  labels,
		buckets: buckets,
		counts:  make([]int64, len(buckets)+1), // +1 for overflow
	}
	r.histos[key] = h
	return h
}

func normalizedHistogramBuckets(input []float64) []float64 {
	if len(input) == 0 {
		input = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}
	}
	buckets := make([]float64, 0, len(input))
	for _, boundary := range input {
		if !math.IsNaN(boundary) && !math.IsInf(boundary, 1) {
			buckets = append(buckets, boundary)
		}
	}
	sort.Float64s(buckets)
	unique := buckets[:0]
	for _, boundary := range buckets {
		if len(unique) == 0 || boundary != unique[len(unique)-1] {
			unique = append(unique, boundary)
		}
	}
	return unique
}

// Collect returns metrics in Prometheus exposition format. Each histogram is a
// coherent snapshot; separate metrics are not sampled at one global instant.
func (r *MetricsRegistry) Collect() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var b strings.Builder
	emitted := make(map[metricFamilyKey]bool)
	header := func(name, metricType string) {
		key := metricFamilyKey{name, metricType}
		if emitted[key] {
			return
		}
		emitted[key] = true
		family := r.families[key]
		fmt.Fprintf(&b, "# HELP %s %s\n", name, escapeMetricHelp(family.help))
		fmt.Fprintf(&b, "# TYPE %s %s\n", name, metricType)
	}

	// Counters
	for _, key := range sortedMetricKeys(r.counters) {
		c := r.counters[key]
		header(c.name, TypeCounter)
		fmt.Fprintf(&b, "%s%s %d\n", c.name, formatLabels(c.labels), c.Value())
	}

	// Gauges
	for _, key := range sortedMetricKeys(r.gauges) {
		g := r.gauges[key]
		header(g.name, TypeGauge)
		fmt.Fprintf(&b, "%s%s %d\n", g.name, formatLabels(g.labels), g.Value())
	}

	// Histograms
	for _, key := range sortedMetricKeys(r.histos) {
		h := r.histos[key]
		header(h.name, TypeHistogram)
		snapshot := h.snapshot()
		var cumulative int64
		for i, bucket := range h.buckets {
			cumulative += snapshot.counts[i]
			labels := append(append([]MetricLabel(nil), h.labels...), MetricLabel{Name: "le", Value: strconv.FormatFloat(bucket, 'g', -1, 64)})
			fmt.Fprintf(&b, "%s_bucket%s %d\n", h.name, formatLabels(labels), cumulative)
		}
		labels := append(append([]MetricLabel(nil), h.labels...), MetricLabel{Name: "le", Value: "+Inf"})
		fmt.Fprintf(&b, "%s_bucket%s %d\n", h.name, formatLabels(labels), snapshot.count)
		fmt.Fprintf(&b, "%s_sum%s %s\n", h.name, formatLabels(h.labels), strconv.FormatFloat(snapshot.sum, 'g', -1, 64))
		fmt.Fprintf(&b, "%s_count%s %d\n", h.name, formatLabels(h.labels), snapshot.count)
	}

	// One diagnostic series per overflowing name/type, never per rejected label.
	var overflowFamilies []metricFamilyKey
	for key, family := range r.families {
		if family.overflowRegistrations > 0 {
			overflowFamilies = append(overflowFamilies, key)
		}
	}
	sort.Slice(overflowFamilies, func(i, j int) bool {
		if overflowFamilies[i].name == overflowFamilies[j].name {
			return overflowFamilies[i].metricType < overflowFamilies[j].metricType
		}
		return overflowFamilies[i].name < overflowFamilies[j].name
	})
	if len(overflowFamilies) > 0 {
		fmt.Fprintf(&b, "# HELP %s Registration calls redirected to shared overflow because of cardinality limits or reserved labels\n", metricOverflowDiagnostic)
		fmt.Fprintf(&b, "# TYPE %s counter\n", metricOverflowDiagnostic)
	}
	for _, key := range overflowFamilies {
		labels := []MetricLabel{{Name: "metric_name", Value: key.name}, {Name: "metric_type", Value: key.metricType}}
		fmt.Fprintf(&b, "%s%s %d\n", metricOverflowDiagnostic, formatLabels(labels), r.families[key].overflowRegistrations)
	}
	if r.droppedRegistrations > 0 {
		fmt.Fprintf(&b, "# HELP %s Registration calls discarded for registry-owned names or exported-name family conflicts\n", metricDropDiagnostic)
		fmt.Fprintf(&b, "# TYPE %s counter\n", metricDropDiagnostic)
		fmt.Fprintf(&b, "%s %d\n", metricDropDiagnostic, r.droppedRegistrations)
	}

	return b.String()
}

func sortedMetricKeys[T any](metrics map[string]T) []string {
	keys := make([]string, 0, len(metrics))
	for key := range metrics {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func metricKey(name string, labels []MetricLabel) string {
	return strconv.Itoa(len(name)) + ":" + name + formatLabels(labels)
}

func sortedMetricLabels(labels []MetricLabel) []MetricLabel {
	labels = append([]MetricLabel(nil), labels...)
	sort.Slice(labels, func(i, j int) bool {
		if labels[i].Name == labels[j].Name {
			return labels[i].Value < labels[j].Value
		}
		return labels[i].Name < labels[j].Name
	})
	return labels
}

func formatLabels(labels []MetricLabel) string {
	if len(labels) == 0 {
		return ""
	}
	labels = sortedMetricLabels(labels)
	escape := strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"")
	var b strings.Builder
	b.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(l.Name)
		b.WriteString("=\"")
		b.WriteString(escape.Replace(l.Value))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func escapeMetricHelp(help string) string {
	return strings.NewReplacer("\\", "\\\\", "\n", "\\n").Replace(help)
}

// Pre-defined metric names.
const (
	MetricTasksSubmitted    = "fabric_tasks_submitted_total"
	MetricTasksCompleted    = "fabric_tasks_completed_total"
	MetricTasksFailed       = "fabric_tasks_failed_total"
	MetricTasksCancelled    = "fabric_tasks_cancelled_total"
	MetricTasksTimedOut     = "fabric_tasks_timedout_total"
	MetricWorkersActive     = "fabric_workers_active"
	MetricWorkersParked     = "fabric_workers_parked"
	MetricGlobalQueueDepth  = "fabric_global_queue_depth"
	MetricArenaBytes        = "fabric_memory_arena_bytes"
	MetricSlabBytes         = "fabric_memory_slab_bytes"
	MetricTaskLatency       = "fabric_task_latency_seconds"
	MetricScheduleDelay     = "fabric_schedule_delay_seconds"
	MetricErrorsFatal       = "fabric_errors_fatal_total"
	MetricErrorsRecoverable = "fabric_errors_recoverable_total"
)
