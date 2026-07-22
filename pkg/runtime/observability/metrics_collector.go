package observability

import (
	"sync"
	"sync/atomic"
	"time"
)

// MetricsCollector is a convenience wrapper around MetricsRegistry that
// provides typed, pre-registered metric accessors for all runtime subsystems.
// It reduces boilerplate and ensures consistent label conventions.
type MetricsCollector struct {
	registry *MetricsRegistry

	// Subsystem metric groups (lazily initialized)
	dcfeOnce       sync.Once
	resilienceOnce sync.Once
	orchOnce       sync.Once
	transportOnce  sync.Once
	schedOnce      sync.Once
	securityOnce   sync.Once
	hotspotOnce    sync.Once
	twinOnce       sync.Once
	iceeOnce       sync.Once
	genomeOnce     sync.Once
	platformOnce   sync.Once

	// DCFE metrics
	dcfeNodeCount        *GaugeMetric
	dcfeFederationCount  *GaugeMetric
	dcfeSyncCount        *CounterMetric
	dcfeSyncErrors       *CounterMetric
	dcfeClusterHealth    *GaugeMetric
	dcfeLeaderChanges    *CounterMetric
	dcfeMembershipSize   *GaugeMetric
	dcfeSuspectedNodes   *GaugeMetric

	// Resilience metrics
	resilienceFailuresTotal   *CounterMetric
	resilienceRecoveriesTotal *CounterMetric
	resilienceRecoverySuccess *CounterMetric
	resilienceRecoveryFailed  *CounterMetric
	resilienceHealthScore     *GaugeMetric
	resilienceSystemMode      *GaugeMetric
	resilienceCircuitOpen     *GaugeMetric
	resilienceIsolations      *GaugeMetric

	// Orchestration metrics
	orchWorkflowStarted    *CounterMetric
	orchWorkflowCompleted  *CounterMetric
	orchWorkflowFailed     *CounterMetric
	orchWorkflowCancelled  *CounterMetric
	orchExecutionLatency   *HistogramMetric
	orchActiveWorkflows    *GaugeMetric
	orchActiveNodes        *GaugeMetric

	// Scheduler metrics
	schedTasksSubmitted *CounterMetric
	schedTasksStarted  *CounterMetric
	schedTasksCompleted *CounterMetric
	schedTasksFailed    *CounterMetric
	schedTasksTimedOut  *CounterMetric
	schedTasksCancelled *CounterMetric
	schedWorkersActive  *GaugeMetric
	schedWorkersParked  *GaugeMetric
	schedGlobalQDepth   *GaugeMetric
	schedTaskLatency    *HistogramMetric
	schedInflight       *GaugeMetric

	// Transport metrics
	transportBytesSent     *CounterMetric
	transportBytesReceived *CounterMetric
	transportConnsActive   *GaugeMetric
	transportConnsTotal    *CounterMetric
	transportErrors        *CounterMetric
	transportLatency       *HistogramMetric

	// Security metrics
	securityAuthTotal    *CounterMetric
	securityAuthDenied   *CounterMetric
	securityAuthzDenied  *CounterMetric

	// Hotspot metrics
	hotspotOverlayCount      *GaugeMetric
	hotspotActiveInterfaces  *GaugeMetric
	hotspotSwitchesTotal     *CounterMetric
	hotspotFailuresTotal     *CounterMetric

	// Digital Twin metrics
	twinEntitiesTotal    *GaugeMetric
	twinSyncCount        *CounterMetric
	twinPredictionErrors *CounterMetric

	// ICEE metrics
	iceeIntentsClassified    *CounterMetric
	iceeContextsCaptured     *CounterMetric
	iceeExperiencesRecorded  *CounterMetric
	iceeRecommendations     *CounterMetric

	// Genome metrics
	genomeProfilesTotal        *GaugeMetric
	genomeEvolutionsTotal      *CounterMetric
	genomeSelectorsTotal       *GaugeMetric
	genomeCompatibilityChecks  *CounterMetric

	// Platform metrics
	platformCPUsTotal      *GaugeMetric
	platformMemoryMB       *GaugeMetric
	platformAccelerators   *GaugeMetric
	platformFallbacksTotal *CounterMetric
}

// NewMetricsCollector creates a MetricsCollector backed by the given registry.
func NewMetricsCollector(registry *MetricsRegistry) *MetricsCollector {
	return &MetricsCollector{registry: registry}
}

// Registry returns the underlying MetricsRegistry.
func (mc *MetricsCollector) Registry() *MetricsRegistry {
	return mc.registry
}

// ──────────────────────────────────────────────
// DCFE Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initDCFE() {
	mc.dcfeOnce.Do(func() {
		mc.dcfeNodeCount = mc.registry.NewGauge(MetricDescriptor{
			Name: "dcfe_node_count", MetricType: TypeGauge,
			Help: "Number of nodes in the cluster",
		})
		mc.dcfeFederationCount = mc.registry.NewGauge(MetricDescriptor{
			Name: "dcfe_federation_count", MetricType: TypeGauge,
			Help: "Number of active federation connections",
		})
		mc.dcfeSyncCount = mc.registry.NewCounter(MetricDescriptor{
			Name: "dcfe_sync_total", MetricType: TypeCounter,
			Help: "Total synchronization operations",
		})
		mc.dcfeSyncErrors = mc.registry.NewCounter(MetricDescriptor{
			Name: "dcfe_sync_errors_total", MetricType: TypeCounter,
			Help: "Total synchronization errors",
		})
		mc.dcfeClusterHealth = mc.registry.NewGauge(MetricDescriptor{
			Name: "dcfe_cluster_health", MetricType: TypeGauge,
			Help: "Cluster health score (0=critical, 1=ok, 2=degraded)",
		})
		mc.dcfeLeaderChanges = mc.registry.NewCounter(MetricDescriptor{
			Name: "dcfe_leader_changes_total", MetricType: TypeCounter,
			Help: "Total leader election changes",
		})
		mc.dcfeMembershipSize = mc.registry.NewGauge(MetricDescriptor{
			Name: "dcfe_membership_size", MetricType: TypeGauge,
			Help: "Current membership size",
		})
		mc.dcfeSuspectedNodes = mc.registry.NewGauge(MetricDescriptor{
			Name: "dcfe_suspected_nodes", MetricType: TypeGauge,
			Help: "Number of suspected nodes",
		})
	})
}

// DCFENodeCount sets the current cluster node count.
func (mc *MetricsCollector) DCFENodeCount(n int) {
	mc.initDCFE()
	mc.dcfeNodeCount.Set(int64(n))
}

// DCFEFederationCount sets the current federation count.
func (mc *MetricsCollector) DCFEFederationCount(n int) {
	mc.initDCFE()
	mc.dcfeFederationCount.Set(int64(n))
}

// DCFESyncInc increments the sync counter.
func (mc *MetricsCollector) DCFESyncInc() {
	mc.initDCFE()
	mc.dcfeSyncCount.Inc()
}

// DCFESyncErrorInc increments the sync error counter.
func (mc *MetricsCollector) DCFESyncErrorInc() {
	mc.initDCFE()
	mc.dcfeSyncErrors.Inc()
}

// DCFEClusterHealth sets the cluster health value.
func (mc *MetricsCollector) DCFEClusterHealth(v int64) {
	mc.initDCFE()
	mc.dcfeClusterHealth.Set(v)
}

// DCFELeaderChangeInc increments the leader change counter.
func (mc *MetricsCollector) DCFELeaderChangeInc() {
	mc.initDCFE()
	mc.dcfeLeaderChanges.Inc()
}

// DCFEMembershipSize sets the membership size.
func (mc *MetricsCollector) DCFEMembershipSize(n int) {
	mc.initDCFE()
	mc.dcfeMembershipSize.Set(int64(n))
}

// DCFESuspectedNodes sets the suspected nodes count.
func (mc *MetricsCollector) DCFESuspectedNodes(n int) {
	mc.initDCFE()
	mc.dcfeSuspectedNodes.Set(int64(n))
}

// ──────────────────────────────────────────────
// Resilience Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initResilience() {
	mc.resilienceOnce.Do(func() {
		mc.resilienceFailuresTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "resilience_failures_total", MetricType: TypeCounter,
			Help: "Total failures detected",
		})
		mc.resilienceRecoveriesTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "resilience_recoveries_total", MetricType: TypeCounter,
			Help: "Total recovery attempts",
		})
		mc.resilienceRecoverySuccess = mc.registry.NewCounter(MetricDescriptor{
			Name: "resilience_recoveries_success_total", MetricType: TypeCounter,
			Help: "Total successful recoveries",
		})
		mc.resilienceRecoveryFailed = mc.registry.NewCounter(MetricDescriptor{
			Name: "resilience_recoveries_failed_total", MetricType: TypeCounter,
			Help: "Total failed recoveries",
		})
		mc.resilienceHealthScore = mc.registry.NewGauge(MetricDescriptor{
			Name: "resilience_health_score", MetricType: TypeGauge,
			Help: "Aggregate system health score (0.0-1.0)",
		})
		mc.resilienceSystemMode = mc.registry.NewGauge(MetricDescriptor{
			Name: "resilience_system_mode", MetricType: TypeGauge,
			Help: "Current system mode (0=normal,1=degraded,2=maint,3=emergency)",
		})
		mc.resilienceCircuitOpen = mc.registry.NewGauge(MetricDescriptor{
			Name: "resilience_circuits_open", MetricType: TypeGauge,
			Help: "Number of open circuit breakers",
		})
		mc.resilienceIsolations = mc.registry.NewGauge(MetricDescriptor{
			Name: "resilience_isolations_active", MetricType: TypeGauge,
			Help: "Number of active isolations",
		})
	})
}

// ResilienceFailureInc increments the failure counter.
func (mc *MetricsCollector) ResilienceFailureInc() {
	mc.initResilience()
	mc.resilienceFailuresTotal.Inc()
}

// ResilienceRecoveryInc increments the recovery attempt counter.
func (mc *MetricsCollector) ResilienceRecoveryInc() {
	mc.initResilience()
	mc.resilienceRecoveriesTotal.Inc()
}

// ResilienceRecoverySuccessInc increments the successful recovery counter.
func (mc *MetricsCollector) ResilienceRecoverySuccessInc() {
	mc.initResilience()
	mc.resilienceRecoverySuccess.Inc()
}

// ResilienceRecoveryFailedInc increments the failed recovery counter.
func (mc *MetricsCollector) ResilienceRecoveryFailedInc() {
	mc.initResilience()
	mc.resilienceRecoveryFailed.Inc()
}

// ResilienceHealthScore sets the aggregate health score.
func (mc *MetricsCollector) ResilienceHealthScore(v float64) {
	mc.initResilience()
	mc.resilienceHealthScore.Set(int64(v * 100))
}

// ResilienceSystemMode sets the current system mode.
func (mc *MetricsCollector) ResilienceSystemMode(mode int) {
	mc.initResilience()
	mc.resilienceSystemMode.Set(int64(mode))
}

// ResilienceCircuitsOpen sets the open circuit count.
func (mc *MetricsCollector) ResilienceCircuitsOpen(n int) {
	mc.initResilience()
	mc.resilienceCircuitOpen.Set(int64(n))
}

// ResilienceIsolationsActive sets the active isolation count.
func (mc *MetricsCollector) ResilienceIsolationsActive(n int) {
	mc.initResilience()
	mc.resilienceIsolations.Set(int64(n))
}

// ──────────────────────────────────────────────
// Orchestration Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initOrch() {
	mc.orchOnce.Do(func() {
		mc.orchWorkflowStarted = mc.registry.NewCounter(MetricDescriptor{
			Name: "orchestration_workflow_started_total", MetricType: TypeCounter,
			Help: "Total workflows started",
		})
		mc.orchWorkflowCompleted = mc.registry.NewCounter(MetricDescriptor{
			Name: "orchestration_workflow_completed_total", MetricType: TypeCounter,
			Help: "Total workflows completed successfully",
		})
		mc.orchWorkflowFailed = mc.registry.NewCounter(MetricDescriptor{
			Name: "orchestration_workflow_failed_total", MetricType: TypeCounter,
			Help: "Total workflows failed",
		})
		mc.orchWorkflowCancelled = mc.registry.NewCounter(MetricDescriptor{
			Name: "orchestration_workflow_cancelled_total", MetricType: TypeCounter,
			Help: "Total workflows cancelled",
		})
		mc.orchExecutionLatency = mc.registry.NewHistogram(MetricDescriptor{
			Name: "orchestration_execution_latency_seconds", MetricType: TypeHistogram,
			Help: "Workflow execution latency in seconds",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0},
		})
		mc.orchActiveWorkflows = mc.registry.NewGauge(MetricDescriptor{
			Name: "orchestration_active_workflows", MetricType: TypeGauge,
			Help: "Number of currently active workflows",
		})
		mc.orchActiveNodes = mc.registry.NewGauge(MetricDescriptor{
			Name: "orchestration_active_nodes", MetricType: TypeGauge,
			Help: "Number of currently active execution nodes",
		})
	})
}

// OrchWorkflowStartedInc increments the workflow started counter.
func (mc *MetricsCollector) OrchWorkflowStartedInc() {
	mc.initOrch()
	mc.orchWorkflowStarted.Inc()
}

// OrchWorkflowCompletedInc increments the workflow completed counter.
func (mc *MetricsCollector) OrchWorkflowCompletedInc() {
	mc.initOrch()
	mc.orchWorkflowCompleted.Inc()
}

// OrchWorkflowFailedInc increments the workflow failed counter.
func (mc *MetricsCollector) OrchWorkflowFailedInc() {
	mc.initOrch()
	mc.orchWorkflowFailed.Inc()
}

// OrchWorkflowCancelledInc increments the workflow cancelled counter.
func (mc *MetricsCollector) OrchWorkflowCancelledInc() {
	mc.initOrch()
	mc.orchWorkflowCancelled.Inc()
}

// OrchExecutionLatency records a workflow execution latency observation.
func (mc *MetricsCollector) OrchExecutionLatency(d time.Duration) {
	mc.initOrch()
	mc.orchExecutionLatency.Observe(d.Seconds())
}

// OrchActiveWorkflows sets the active workflow count.
func (mc *MetricsCollector) OrchActiveWorkflows(n int) {
	mc.initOrch()
	mc.orchActiveWorkflows.Set(int64(n))
}

// OrchActiveNodes sets the active execution node count.
func (mc *MetricsCollector) OrchActiveNodes(n int) {
	mc.initOrch()
	mc.orchActiveNodes.Set(int64(n))
}

// ──────────────────────────────────────────────
// Scheduler Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initSched() {
	mc.schedOnce.Do(func() {
		mc.schedTasksSubmitted = mc.registry.NewCounter(MetricDescriptor{
			Name: MetricTasksSubmitted, MetricType: TypeCounter,
			Help: "Total tasks submitted",
		})
		mc.schedTasksStarted = mc.registry.NewCounter(MetricDescriptor{
			Name: "fabric_tasks_started_total", MetricType: TypeCounter,
			Help: "Total tasks started execution",
		})
		mc.schedTasksCompleted = mc.registry.NewCounter(MetricDescriptor{
			Name: MetricTasksCompleted, MetricType: TypeCounter,
			Help: "Total tasks completed",
		})
		mc.schedTasksFailed = mc.registry.NewCounter(MetricDescriptor{
			Name: MetricTasksFailed, MetricType: TypeCounter,
			Help: "Total tasks failed",
		})
		mc.schedTasksTimedOut = mc.registry.NewCounter(MetricDescriptor{
			Name: MetricTasksTimedOut, MetricType: TypeCounter,
			Help: "Total tasks timed out",
		})
		mc.schedTasksCancelled = mc.registry.NewCounter(MetricDescriptor{
			Name: MetricTasksCancelled, MetricType: TypeCounter,
			Help: "Total tasks cancelled",
		})
		mc.schedWorkersActive = mc.registry.NewGauge(MetricDescriptor{
			Name: MetricWorkersActive, MetricType: TypeGauge,
			Help: "Currently active worker count",
		})
		mc.schedWorkersParked = mc.registry.NewGauge(MetricDescriptor{
			Name: MetricWorkersParked, MetricType: TypeGauge,
			Help: "Currently parked worker count",
		})
		mc.schedGlobalQDepth = mc.registry.NewGauge(MetricDescriptor{
			Name: MetricGlobalQueueDepth, MetricType: TypeGauge,
			Help: "Current global queue depth",
		})
		mc.schedTaskLatency = mc.registry.NewHistogram(MetricDescriptor{
			Name: MetricTaskLatency, MetricType: TypeHistogram,
			Help: "Task execution latency in seconds",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0},
		})
		mc.schedInflight = mc.registry.NewGauge(MetricDescriptor{
			Name: "fabric_tasks_inflight", MetricType: TypeGauge,
			Help: "Currently inflight tasks",
		})
	})
}

// SchedTasksSubmittedInc increments the submitted counter.
func (mc *MetricsCollector) SchedTasksSubmittedInc() {
	mc.initSched()
	mc.schedTasksSubmitted.Inc()
}

// SchedTasksSubmittedAdd adds n to the submitted counter.
func (mc *MetricsCollector) SchedTasksSubmittedAdd(n int64) {
	mc.initSched()
	mc.schedTasksSubmitted.Add(n)
}

// SchedTasksStartedInc increments the started counter.
func (mc *MetricsCollector) SchedTasksStartedInc() {
	mc.initSched()
	mc.schedTasksStarted.Inc()
}

// SchedTasksStartedAdd adds n to the started counter.
func (mc *MetricsCollector) SchedTasksStartedAdd(n int64) {
	mc.initSched()
	mc.schedTasksStarted.Add(n)
}

// SchedTasksCompletedInc increments the completed counter.
func (mc *MetricsCollector) SchedTasksCompletedInc() {
	mc.initSched()
	mc.schedTasksCompleted.Inc()
}

// SchedTasksCompletedAdd adds n to the completed counter.
func (mc *MetricsCollector) SchedTasksCompletedAdd(n int64) {
	mc.initSched()
	mc.schedTasksCompleted.Add(n)
}

// SchedTasksFailedInc increments the failed counter.
func (mc *MetricsCollector) SchedTasksFailedInc() {
	mc.initSched()
	mc.schedTasksFailed.Inc()
}

// SchedTasksFailedAdd adds n to the failed counter.
func (mc *MetricsCollector) SchedTasksFailedAdd(n int64) {
	mc.initSched()
	mc.schedTasksFailed.Add(n)
}

// SchedTasksTimedOutInc increments the timed out counter.
func (mc *MetricsCollector) SchedTasksTimedOutInc() {
	mc.initSched()
	mc.schedTasksTimedOut.Inc()
}

// SchedTasksTimedOutAdd adds n to the timed out counter.
func (mc *MetricsCollector) SchedTasksTimedOutAdd(n int64) {
	mc.initSched()
	mc.schedTasksTimedOut.Add(n)
}

// SchedTasksCancelledInc increments the cancelled counter.
func (mc *MetricsCollector) SchedTasksCancelledInc() {
	mc.initSched()
	mc.schedTasksCancelled.Inc()
}

// SchedTasksCancelledAdd adds n to the cancelled counter.
func (mc *MetricsCollector) SchedTasksCancelledAdd(n int64) {
	mc.initSched()
	mc.schedTasksCancelled.Add(n)
}

// SchedWorkersActive sets the active worker count.
func (mc *MetricsCollector) SchedWorkersActive(n int) {
	mc.initSched()
	mc.schedWorkersActive.Set(int64(n))
}

// SchedWorkersParked sets the parked worker count.
func (mc *MetricsCollector) SchedWorkersParked(n int) {
	mc.initSched()
	mc.schedWorkersParked.Set(int64(n))
}

// SchedGlobalQDepth sets the global queue depth.
func (mc *MetricsCollector) SchedGlobalQDepth(n int) {
	mc.initSched()
	mc.schedGlobalQDepth.Set(int64(n))
}

// SchedTaskLatency records a task latency observation.
func (mc *MetricsCollector) SchedTaskLatency(d time.Duration) {
	mc.initSched()
	mc.schedTaskLatency.Observe(d.Seconds())
}

// SchedInflight sets the inflight task count.
func (mc *MetricsCollector) SchedInflight(n int) {
	mc.initSched()
	mc.schedInflight.Set(int64(n))
}

// ──────────────────────────────────────────────
// Transport Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initTransport() {
	mc.transportOnce.Do(func() {
		mc.transportBytesSent = mc.registry.NewCounter(MetricDescriptor{
			Name: "transport_bytes_sent_total", MetricType: TypeCounter,
			Help: "Total bytes sent",
		})
		mc.transportBytesReceived = mc.registry.NewCounter(MetricDescriptor{
			Name: "transport_bytes_received_total", MetricType: TypeCounter,
			Help: "Total bytes received",
		})
		mc.transportConnsActive = mc.registry.NewGauge(MetricDescriptor{
			Name: "transport_connections_active", MetricType: TypeGauge,
			Help: "Currently active connections",
		})
		mc.transportConnsTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "transport_connections_total", MetricType: TypeCounter,
			Help: "Total connections established",
		})
		mc.transportErrors = mc.registry.NewCounter(MetricDescriptor{
			Name: "transport_errors_total", MetricType: TypeCounter,
			Help: "Total transport errors",
		})
		mc.transportLatency = mc.registry.NewHistogram(MetricDescriptor{
			Name: "transport_latency_seconds", MetricType: TypeHistogram,
			Help: "Transport round-trip latency in seconds",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0},
		})
	})
}

// TransportBytesSent adds to the bytes sent counter.
func (mc *MetricsCollector) TransportBytesSent(n int64) {
	mc.initTransport()
	mc.transportBytesSent.Add(n)
}

// TransportBytesReceived adds to the bytes received counter.
func (mc *MetricsCollector) TransportBytesReceived(n int64) {
	mc.initTransport()
	mc.transportBytesReceived.Add(n)
}

// TransportConnsActive sets the active connection count.
func (mc *MetricsCollector) TransportConnsActive(n int) {
	mc.initTransport()
	mc.transportConnsActive.Set(int64(n))
}

// TransportConnsTotalInc increments the total connections counter.
func (mc *MetricsCollector) TransportConnsTotalInc() {
	mc.initTransport()
	mc.transportConnsTotal.Inc()
}

// TransportErrorInc increments the error counter.
func (mc *MetricsCollector) TransportErrorInc() {
	mc.initTransport()
	mc.transportErrors.Inc()
}

// TransportLatency records a transport latency observation.
func (mc *MetricsCollector) TransportLatency(d time.Duration) {
	mc.initTransport()
	mc.transportLatency.Observe(d.Seconds())
}

// ──────────────────────────────────────────────
// Security Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initSecurity() {
	mc.securityOnce.Do(func() {
		mc.securityAuthTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "security_auth_total", MetricType: TypeCounter,
			Help: "Total authentication attempts",
		})
		mc.securityAuthDenied = mc.registry.NewCounter(MetricDescriptor{
			Name: "security_auth_denied_total", MetricType: TypeCounter,
			Help: "Total denied authentication attempts",
		})
		mc.securityAuthzDenied = mc.registry.NewCounter(MetricDescriptor{
			Name: "security_authz_denied_total", MetricType: TypeCounter,
			Help: "Total denied authorization attempts",
		})
	})
}

// SecurityAuthInc increments the auth attempt counter.
func (mc *MetricsCollector) SecurityAuthInc() {
	mc.initSecurity()
	mc.securityAuthTotal.Inc()
}

// SecurityAuthDeniedInc increments the denied auth counter.
func (mc *MetricsCollector) SecurityAuthDeniedInc() {
	mc.initSecurity()
	mc.securityAuthDenied.Inc()
}

// SecurityAuthzDeniedInc increments the denied authorization counter.
func (mc *MetricsCollector) SecurityAuthzDeniedInc() {
	mc.initSecurity()
	mc.securityAuthzDenied.Inc()
}

// ──────────────────────────────────────────────
// Hotspot Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initHotspot() {
	mc.hotspotOnce.Do(func() {
		mc.hotspotOverlayCount = mc.registry.NewGauge(MetricDescriptor{
			Name: "hotspot_overlays_total", MetricType: TypeGauge,
			Help: "Number of active hotspot overlays",
		})
		mc.hotspotActiveInterfaces = mc.registry.NewGauge(MetricDescriptor{
			Name: "hotspot_active_interfaces", MetricType: TypeGauge,
			Help: "Number of active hotspot interfaces",
		})
		mc.hotspotSwitchesTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "hotspot_switches_total", MetricType: TypeCounter,
			Help: "Total overlay switches",
		})
		mc.hotspotFailuresTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "hotspot_failures_total", MetricType: TypeCounter,
			Help: "Total hotspot failures",
		})
	})
}

// HotspotOverlayCount sets the overlay count.
func (mc *MetricsCollector) HotspotOverlayCount(n int) {
	mc.initHotspot()
	mc.hotspotOverlayCount.Set(int64(n))
}

// HotspotActiveInterfaces sets the active interfaces count.
func (mc *MetricsCollector) HotspotActiveInterfaces(n int) {
	mc.initHotspot()
	mc.hotspotActiveInterfaces.Set(int64(n))
}

// HotspotSwitchInc increments the overlay switch counter.
func (mc *MetricsCollector) HotspotSwitchInc() {
	mc.initHotspot()
	mc.hotspotSwitchesTotal.Inc()
}

// HotspotSwitchesInc increments the overlay switch counter (alias for interface compat).
func (mc *MetricsCollector) HotspotSwitchesInc() {
	mc.initHotspot()
	mc.hotspotSwitchesTotal.Inc()
}

// HotspotFailureInc increments the failure counter.
func (mc *MetricsCollector) HotspotFailureInc() {
	mc.initHotspot()
	mc.hotspotFailuresTotal.Inc()
}

// HotspotFailuresInc increments the failure counter (alias for interface compat).
func (mc *MetricsCollector) HotspotFailuresInc() {
	mc.initHotspot()
	mc.hotspotFailuresTotal.Inc()
}

// ──────────────────────────────────────────────
// Digital Twin Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initTwin() {
	mc.twinOnce.Do(func() {
		mc.twinEntitiesTotal = mc.registry.NewGauge(MetricDescriptor{
			Name: "twin_entities_total", MetricType: TypeGauge,
			Help: "Number of digital twin entities",
		})
		mc.twinSyncCount = mc.registry.NewCounter(MetricDescriptor{
			Name: "twin_sync_total", MetricType: TypeCounter,
			Help: "Total digital twin sync operations",
		})
		mc.twinPredictionErrors = mc.registry.NewCounter(MetricDescriptor{
			Name: "twin_prediction_errors_total", MetricType: TypeCounter,
			Help: "Total digital twin prediction errors",
		})
	})
}

// TwinEntitiesTotal sets the entity count.
func (mc *MetricsCollector) TwinEntitiesTotal(n int) {
	mc.initTwin()
	mc.twinEntitiesTotal.Set(int64(n))
}

// TwinSyncInc increments the sync counter.
func (mc *MetricsCollector) TwinSyncInc() {
	mc.initTwin()
	mc.twinSyncCount.Inc()
}

// TwinPredictionErrorInc increments the prediction error counter.
func (mc *MetricsCollector) TwinPredictionErrorInc() {
	mc.initTwin()
	mc.twinPredictionErrors.Inc()
}

// ──────────────────────────────────────────────
// ICEE Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initICEE() {
	mc.iceeOnce.Do(func() {
		mc.iceeIntentsClassified = mc.registry.NewCounter(MetricDescriptor{
			Name: "icee_intents_classified_total", MetricType: TypeCounter,
			Help: "Total intents classified",
		})
		mc.iceeContextsCaptured = mc.registry.NewCounter(MetricDescriptor{
			Name: "icee_contexts_captured_total", MetricType: TypeCounter,
			Help: "Total contexts captured",
		})
		mc.iceeExperiencesRecorded = mc.registry.NewCounter(MetricDescriptor{
			Name: "icee_experiences_recorded_total", MetricType: TypeCounter,
			Help: "Total experiences recorded",
		})
		mc.iceeRecommendations = mc.registry.NewCounter(MetricDescriptor{
			Name: "icee_recommendations_total", MetricType: TypeCounter,
			Help: "Total recommendations generated",
		})
	})
}

// ICEEIntentsClassifiedInc increments the intents classified counter.
func (mc *MetricsCollector) ICEEIntentsClassifiedInc() {
	mc.initICEE()
	mc.iceeIntentsClassified.Inc()
}

// ICEContextsCapturedInc increments the contexts captured counter.
func (mc *MetricsCollector) ICEContextsCapturedInc() {
	mc.initICEE()
	mc.iceeContextsCaptured.Inc()
}

// ICEEExperiencesRecordedInc increments the experiences recorded counter.
func (mc *MetricsCollector) ICEEExperiencesRecordedInc() {
	mc.initICEE()
	mc.iceeExperiencesRecorded.Inc()
}

// ICEERecommendationsInc increments the recommendations counter.
func (mc *MetricsCollector) ICEERecommendationsInc() {
	mc.initICEE()
	mc.iceeRecommendations.Inc()
}

// ──────────────────────────────────────────────
// FGTGE Genome Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initGenome() {
	mc.genomeOnce.Do(func() {
		mc.genomeProfilesTotal = mc.registry.NewGauge(MetricDescriptor{
			Name: "genome_profiles_total", MetricType: TypeGauge,
			Help: "Number of registered genome profiles",
		})
		mc.genomeEvolutionsTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "genome_evolutions_total", MetricType: TypeCounter,
			Help: "Total genome evolution operations",
		})
		mc.genomeSelectorsTotal = mc.registry.NewGauge(MetricDescriptor{
			Name: "genome_selectors_total", MetricType: TypeGauge,
			Help: "Number of registered selectors",
		})
		mc.genomeCompatibilityChecks = mc.registry.NewCounter(MetricDescriptor{
			Name: "genome_compatibility_checks_total", MetricType: TypeCounter,
			Help: "Total compatibility checks performed",
		})
	})
}

// GenomeProfilesTotal sets the profile count.
func (mc *MetricsCollector) GenomeProfilesTotal(n int) {
	mc.initGenome()
	mc.genomeProfilesTotal.Set(int64(n))
}

// GenomeEvolutionInc increments the evolution counter.
func (mc *MetricsCollector) GenomeEvolutionInc() {
	mc.initGenome()
	mc.genomeEvolutionsTotal.Inc()
}

// GenomeSelectorsTotal sets the selector count.
func (mc *MetricsCollector) GenomeSelectorsTotal(n int) {
	mc.initGenome()
	mc.genomeSelectorsTotal.Set(int64(n))
}

// GenomeCompatibilityCheckInc increments the compatibility check counter.
func (mc *MetricsCollector) GenomeCompatibilityCheckInc() {
	mc.initGenome()
	mc.genomeCompatibilityChecks.Inc()
}

// ──────────────────────────────────────────────
// Platform Metrics
// ──────────────────────────────────────────────

func (mc *MetricsCollector) initPlatform() {
	mc.platformOnce.Do(func() {
		mc.platformCPUsTotal = mc.registry.NewGauge(MetricDescriptor{
			Name: "platform_cpus_total", MetricType: TypeGauge,
			Help: "Total logical CPUs detected",
		})
		mc.platformMemoryMB = mc.registry.NewGauge(MetricDescriptor{
			Name: "platform_memory_mb", MetricType: TypeGauge,
			Help: "Total system memory in MB",
		})
		mc.platformAccelerators = mc.registry.NewGauge(MetricDescriptor{
			Name: "platform_accelerators_total", MetricType: TypeGauge,
			Help: "Number of detected accelerators",
		})
		mc.platformFallbacksTotal = mc.registry.NewCounter(MetricDescriptor{
			Name: "platform_fallbacks_total", MetricType: TypeCounter,
			Help: "Total accelerator fallback activations",
		})
	})
}

// PlatformCPUsTotal sets the CPU count.
func (mc *MetricsCollector) PlatformCPUsTotal(n int) {
	mc.initPlatform()
	mc.platformCPUsTotal.Set(int64(n))
}

// PlatformMemoryMB sets the memory value.
func (mc *MetricsCollector) PlatformMemoryMB(n int64) {
	mc.initPlatform()
	mc.platformMemoryMB.Set(n)
}

// PlatformAccelerators sets the accelerator count.
func (mc *MetricsCollector) PlatformAccelerators(n int) {
	mc.initPlatform()
	mc.platformAccelerators.Set(int64(n))
}

// PlatformFallbackInc increments the fallback counter.
func (mc *MetricsCollector) PlatformFallbackInc() {
	mc.initPlatform()
	mc.platformFallbacksTotal.Inc()
}

// Unused-variable suppression for atomic import.
var _ atomic.Int64
