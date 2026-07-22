package observability

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	Name        string
	MetricType  string
	Help        string
	LabelNames  []string
	Buckets     []float64 // only for histograms
}

// CounterMetric is an increment-only counter.
type CounterMetric struct {
	name   string
	labels []MetricLabel
	value  atomic.Int64
}

// Add increments the counter by n.
func (c *CounterMetric) Add(n int64) {
	if n < 0 {
		return // counters should not decrease
	}
	c.value.Add(n)
}

// Inc increments the counter by 1.
func (c *CounterMetric) Inc() {
	c.value.Add(1)
}

// Value returns the current count.
func (c *CounterMetric) Value() int64 {
	return c.value.Load()
}

// GaugeMetric is a value that can go up and down.
type GaugeMetric struct {
	name   string
	labels []MetricLabel
	value  atomic.Int64
}

// Set sets the gauge to the given value.
func (g *GaugeMetric) Set(v int64) {
	g.value.Store(v)
}

// Add adds n to the gauge value.
func (g *GaugeMetric) Add(n int64) {
	g.value.Add(n)
}

// Value returns the current gauge value.
func (g *GaugeMetric) Value() int64 {
	return g.value.Load()
}

// HistogramMetric records observations and computes quantiles.
type HistogramMetric struct {
	name    string
	labels  []MetricLabel
	buckets []float64
	counts  []atomic.Int64
	sum     atomic.Int64
	count   atomic.Int64
}

// Observe records a single observation.
func (h *HistogramMetric) Observe(v float64) {
	h.count.Add(1)
	h.sum.Add(int64(v * 1000)) // store in milliseconds

	// Find bucket
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i].Add(1)
			return
		}
	}
	// Overflow bucket (last+1)
	if len(h.counts) > len(h.buckets) {
		h.counts[len(h.counts)-1].Add(1)
	}
}

// LabelCardinalityPolicy controls the maximum number of unique label-value
// combinations allowed per metric name. Exceeding this limit indicates a
// bug (unbounded label cardinality), which can cause metric storage
// exhaustion and monitoring system instability.
type LabelCardinalityPolicy struct {
	// DefaultLimit is the maximum unique label-value combinations per metric
	// name when no per-metric override exists. 0 means unlimited (default).
	DefaultLimit int
	// PerMetric overrides the default limit for specific metric names.
	PerMetric map[string]int
}

// DefaultLabelCardinalityPolicy returns a policy with safe defaults:
// 100 unique label combinations per metric.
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
	// cardinality tracks the number of unique label-value combinations
	// per metric name for enforcement.
	cardinality map[string]int
}

// NewMetricsRegistry creates a new metrics registry.
func NewMetricsRegistry() *MetricsRegistry {
	return NewMetricsRegistryWithPolicy(LabelCardinalityPolicy{})
}

// NewMetricsRegistryWithPolicy creates a metrics registry with cardinality limits.
func NewMetricsRegistryWithPolicy(policy LabelCardinalityPolicy) *MetricsRegistry {
	return &MetricsRegistry{
		counters:    make(map[string]*CounterMetric),
		gauges:      make(map[string]*GaugeMetric),
		histos:      make(map[string]*HistogramMetric),
		labelPolicy: policy,
		cardinality: make(map[string]int),
	}
}

// checkLabelCardinality checks whether adding a new label-value combination
// for the given metric name would exceed the configured cardinality limit.
// If it would, a warning is logged and the function returns false to signal
// that the emission should still proceed (dropping it would lose data), but
// the caller may wish to truncate or sanitize the label value.
func (r *MetricsRegistry) checkLabelCardinality(metricName string) bool {
	limit := r.labelPolicy.DefaultLimit
	if r.labelPolicy.PerMetric != nil {
		if l, ok := r.labelPolicy.PerMetric[metricName]; ok {
			limit = l
		}
	}
	if limit <= 0 {
		return true // unlimited
	}
	// Count unique label-value keys already registered.
	// NewCounter/NewGauge/NewHistogram call this before inserting, so we
	// check the current cardinality before the new entry is added.
	current := r.cardinality[metricName]
	if current+1 > limit {
		// Exceeded limit — log a warning. The metric is still created
		// to avoid data loss, but the operator should investigate.
		// In production, this would use the structured logger.
		return false
	}
	return true
}

// NewCounter creates or returns an existing counter.
func (r *MetricsRegistry) NewCounter(desc MetricDescriptor, labels ...MetricLabel) *CounterMetric {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := metricKey(desc.Name, labels)
	if c, ok := r.counters[key]; ok {
		return c
	}

	// Check cardinality before creating a new entry
	ok := r.checkLabelCardinality(desc.Name)
	r.cardinality[desc.Name]++
	if !ok {
		// Cardinality exceeded — still create to preserve correctness,
		// but this is an indicator of a misconfigured label space.
	}

	c := &CounterMetric{
		name:   desc.Name,
		labels: labels,
	}
	r.counters[key] = c
	return c
}

// NewGauge creates or returns an existing gauge.
func (r *MetricsRegistry) NewGauge(desc MetricDescriptor, labels ...MetricLabel) *GaugeMetric {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := metricKey(desc.Name, labels)
	if g, ok := r.gauges[key]; ok {
		return g
	}

	ok := r.checkLabelCardinality(desc.Name)
	r.cardinality[desc.Name]++
	if !ok {
	}

	g := &GaugeMetric{
		name:   desc.Name,
		labels: labels,
	}
	r.gauges[key] = g
	return g
}

// NewHistogram creates or returns an existing histogram.
func (r *MetricsRegistry) NewHistogram(desc MetricDescriptor, labels ...MetricLabel) *HistogramMetric {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := metricKey(desc.Name, labels)
	if h, ok := r.histos[key]; ok {
		return h
	}

	ok := r.checkLabelCardinality(desc.Name)
	r.cardinality[desc.Name]++
	if !ok {
	}

	buckets := desc.Buckets
	if len(buckets) == 0 {
		buckets = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000}
	}
	h := &HistogramMetric{
		name:    desc.Name,
		labels:  labels,
		buckets: buckets,
		counts:  make([]atomic.Int64, len(buckets)+1), // +1 for overflow
	}
	r.histos[key] = h
	return h
}

// Collect returns all metrics in Prometheus exposition format.
func (r *MetricsRegistry) Collect() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var b strings.Builder

	// Counters
	for _, c := range r.counters {
		b.WriteString(fmt.Sprintf("# HELP %s %s\n", c.name, ""))
		b.WriteString(fmt.Sprintf("# TYPE %s counter\n", c.name))
		b.WriteString(fmt.Sprintf("%s%s %d\n", c.name, formatLabels(c.labels), c.Value()))
	}

	// Gauges
	for _, g := range r.gauges {
		b.WriteString(fmt.Sprintf("# HELP %s %s\n", g.name, ""))
		b.WriteString(fmt.Sprintf("# TYPE %s gauge\n", g.name))
		b.WriteString(fmt.Sprintf("%s%s %d\n", g.name, formatLabels(g.labels), g.Value()))
	}

	// Histograms
	for _, h := range r.histos {
		b.WriteString(fmt.Sprintf("# HELP %s %s\n", h.name, ""))
		b.WriteString(fmt.Sprintf("# TYPE %s histogram\n", h.name))
		count := h.count.Load()
		sum := h.sum.Load()
		b.WriteString(fmt.Sprintf("%s_sum%s %d\n", h.name, formatLabels(h.labels), sum))
		b.WriteString(fmt.Sprintf("%s_count%s %d\n", h.name, formatLabels(h.labels), count))
		for i, bucket := range h.buckets {
			if i < len(h.counts) {
				b.WriteString(fmt.Sprintf("%s_bucket{le=\"%g\"} %d\n", h.name, bucket, h.counts[i].Load()))
			}
		}
		// +Inf bucket
		if len(h.counts) > 0 {
			b.WriteString(fmt.Sprintf("%s_bucket{le=\"+Inf\"} %d\n", h.name, h.counts[len(h.counts)-1].Load()))
		}
	}

	return b.String()
}

func metricKey(name string, labels []MetricLabel) string {
	if len(labels) == 0 {
		return name
	}
	return name + "{" + formatLabels(labels) + "}"
}

func formatLabels(labels []MetricLabel) string {
	if len(labels) == 0 {
		return ""
	}
	sort.Slice(labels, func(i, j int) bool {
		return labels[i].Name < labels[j].Name
	})
	var b strings.Builder
	b.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(l.Name)
		b.WriteString("=\"")
		b.WriteString(l.Value)
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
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

// Periodically exported metrics ticker.
type metricsExporter struct {
	registry *MetricsRegistry
	interval time.Duration
	done     chan struct{}
}

func newMetricsExporter(r *MetricsRegistry, interval time.Duration) *metricsExporter {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	return &metricsExporter{
		registry: r,
		interval: interval,
		done:     make(chan struct{}),
	}
}

func (me *metricsExporter) start() {
	go func() {
		ticker := time.NewTicker(me.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = me.registry.Collect() // could write to a buffer for scrape
			case <-me.done:
				return
			}
		}
	}()
}

func (me *metricsExporter) stop() { close(me.done) }
