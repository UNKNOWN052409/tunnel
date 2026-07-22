# Monitoring Setup

This document describes the current monitoring capabilities of the Fabric Runtime and guidance for integration with external monitoring systems.

## Current Monitoring (Built-in)

The runtime collects the following metrics internally via `observability.MetricsRegistry`:

### Runtime Metrics (`observability.CollectRuntimeMetrics()`)

| Metric | Type | Description |
|--------|------|-------------|
| `goroutines` | Gauge | Current number of goroutines |
| `heap_alloc_bytes` | Gauge | Heap memory currently allocated (bytes) |
| `heap_sys_bytes` | Gauge | Heap memory obtained from OS (bytes) |
| `heap_idle_bytes` | Gauge | Heap memory idle (bytes) |
| `heap_inuse_bytes` | Gauge | Heap memory in use (bytes) |
| `heap_objects` | Gauge | Total number of allocated objects |
| `gc_total` | Counter | Total number of GC cycles completed |
| `gc_pause_total_ns` | Counter | Total GC pause time (nanoseconds) |
| `sys_bytes` | Gauge | Total bytes obtained from OS |
| `malloc_total` | Counter | Total number of malloc calls |
| `free_total` | Counter | Total number of free calls |

### Platform Metrics (`platform.CollectPlatformMetrics()`)

| Metric | Type | Description |
|--------|------|-------------|
| `platform_cpu_cores` | Gauge | Number of CPU cores |
| `platform_memory_bytes` | Gauge | Total system memory (bytes) |
| `platform_load_avg` | Gauge | System load average |
| `platform_process_count` | Gauge | Number of running processes |
| `platform_open_fds` | Gauge | Number of open file descriptors |
| `platform_thread_count` | Gauge | Number of OS threads |
| `platform_cgroup_version` | Gauge | Cgroup version (0=none, 1=v1, 2=v2) |
| `platform_container` | Gauge | 1 if running in container, 0 otherwise |

### Acceleration Metrics (`acceleration.AccelerationManager.Stats()`)

| Metric | Type | Description |
|--------|------|-------------|
| `accel_used_count` | Counter | Number of times acceleration was used |
| `accel_fallback_count` | Counter | Number of times fallback was activated |
| `accel_total_duration_ns` | Counter | Total time spent in acceleration |

### Scheduler Metrics (via `scheduler.Health()`)

| Metric | Type | Description |
|--------|------|-------------|
| `scheduler_queue_depth` | Gauge | Current global queue depth |
| `scheduler_inflight_tasks` | Gauge | Currently executing tasks |
| `scheduler_task_throughput` | Rate | Tasks completed per second |

## Health Checks

The health registry tracks:

| Check | Interval | Type |
|-------|----------|------|
| `scheduler` | 10s | Periodic (via HealthRegistry) |
| `runtime` | 10s | Periodic (via HealthRegistry) |
| `deploy` | Configurable | Deployment health |

## Alert Rules

Hardcoded in `api/runtime.go` (three default rules):

```go
// 1. Memory pressure
Rule:    "memory_high"
Metric:  allocBytes / sysBytes
Alert:   > 0.85 (85%)
Check:   Every 30 seconds
Output:  "Runtime memory usage is high"
Severity: WARNING

// 2. Goroutine surge
Rule:    "goroutine_surge"
Metric:  goroutine count
Alert:   > 10,000
Check:   Every 30 seconds
Output:  "Goroutine count is unusually high"
Severity: WARNING

// 3. GC pressure
Rule:    "gc_pressure"
Metric:  GC rate
Alert:   > 10 GC cycles per 30 seconds
Check:   Every 60 seconds
Output:  "Garbage collection rate is high"
Severity: WARNING
```

### Alert Sinks

| Sink | Status | Description |
|------|--------|-------------|
| Log sink | ✅ Active | Alerts written to structured log |
| External (webhook) | 📋 Planned | HTTP POST to configurable endpoint |
| External (email) | 📋 Planned | SMTP-based email alerts |

## Prometheus / OpenTelemetry Integration

> **Status:** NOT IMPLEMENTED  
> The runtime collects metrics but does not currently expose them in Prometheus
> or OpenTelemetry format. This is a known gap (see RELEASE_GATES.md Gate 7).

### Planned Integration

```go
// Future — Prometheus HTTP endpoint
http.Handle("/metrics", promhttp.Handler())
http.ListenAndServe(":9090", nil)

// Future — OpenTelemetry gRPC exporter
exporter, _ := otlp.New(ctx, opts)
provider := trace.NewTracerProvider(
    trace.WithBatcher(exporter),
)
```

### Workaround (Current)

For now, metrics can be extracted programmatically:

```go
runtime := /* get FabricRuntime instance */

// Runtime metrics
snapshot := observability.CollectRuntimeMetrics()
fmt.Printf("Goroutines: %d\n", snapshot.Goroutines)
fmt.Printf("Heap Alloc: %d bytes\n", snapshot.AllocBytes)

// Platform metrics
platformMetrics := platform.CollectPlatformMetrics()
fmt.Printf("CPU Cores: %d\n", platformMetrics["platform_cpu_cores"])

// Write to stdout/file as structured JSON
json.NewEncoder(os.Stdout).Encode(snapshot)
```

## Recommended Monitoring Stack

Given the current limitations, we recommend:

1. **Log collection**: Filebeat or Fluentd to collect structured logs
2. **Process monitoring**: systemd (Linux) or NSSM (Windows) for process health
3. **Resource monitoring**: OS-level tools (top, htop, perf, WMI)
4. **Alerting**: Configure OS-level alerts on process crash or resource exhaustion

## Dashboard Recommendations

### Key Metrics to Display

1. **Runtime phase** — Should be RUNNING
2. **Health status** — All checks OK
3. **Goroutine count** — Alert if > 10,000
4. **Memory usage** — Alert if > 85%
5. **GC rate** — Alert if > 10 per 30s
6. **Queue depth** — Trending upward indicates backpressure
7. **Task throughput** — Requests per second
8. **Active connections** — Per transport type

### Sample Grafana Dashboard (Planned)

```
+--------------------------------------------------+
|  Uptime: 7d  |  Phase: RUNNING  |  Version: x.x.x |
+--------------------------------------------------+
|  Health: OK  |  Goroutines: 245  |  Memory: 42%   |
+--------------------------------------------------+
|  Throughput       |  Error Rate     |  GC Rate     |
|  1,234 req/s      |  0.02%          |  2/min       |
+--------------------------------------------------+
|  Connections:     |  Queue Depth:    |  Workers:   |
|  TCP: 45          |  Global: 12     |  8 active    |
|  TLS: 12          |  Local: 3/pkg   |              |
+--------------------------------------------------+
```

## Runbook Commands

```bash
# Quick health check
./fabricd --version
pgrep fabricd

# Check runtime logs
tail -f fabricd.log | grep -E "ERROR|WARN|CRITICAL"

# Monitor resource usage
top -p $(pgrep fabricd)

# Check port listening
netstat -an | grep 9090  # API server
netstat -an | grep 8443  # TLS transport (if configured)

# Goroutine dump (Linux)
kill -QUIT $(pgrep fabricd)
# Look for "goroutine" in log file
```
