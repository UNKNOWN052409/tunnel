# Benchmark Plan — Phase 19

This document defines the benchmarking methodology for Phase 19 (post-Phase 18 Release Candidate preparation).

> **Status:** DRAFT — created as part of Phase 18 Release Gates  
> **Gate Result:** FAIL — Benchmark Planning Gate requires this plan before RC approval

## Objectives

1. Establish baseline performance metrics for all subsystems
2. Validate accelerator fallback correctness and overhead
3. Measure scalability characteristics (latency, throughput, resource usage)
4. Compare against industry-standard systems
5. Identify optimization targets for Phase 20+

## Benchmark Scenarios

### Scheduler Throughput

**Goal:** Measure task scheduling and execution throughput

**Metrics:**
- Tasks submitted per second
- Tasks completed per second
- Queue depth over time
- Worker utilization

**Methodology:**
```go
// Submit N tasks of varying priority and measure completion time
func BenchmarkSchedulerThroughput(b *testing.B) {
    s := scheduler.New(scheduler.DefaultConfig(), func() core.RuntimePhase { return core.PhaseRunning })
    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        s.Submit(scheduler.Task{
            ID: fmt.Sprintf("bench-%d", i),
            Priority: core.PriorityNormal,
            Execute: func(ctx context.Context) error {
                return nil
            },
        })
    }
}
```

**Scenarios:**
- 10, 100, 1K, 10K, 100K, 1M tasks
- Mixed priority (80% normal, 10% high, 10% low)
- Contention: submit from multiple goroutines (1, 4, 8, 16, 64)

### Transport Latency & Throughput

**Goal:** Measure transport-layer performance for each protocol

**Metrics:**
- Latency p50, p95, p99, p99.9 (microseconds)
- Throughput (messages/sec, bytes/sec)
- Connection establishment time

**Methodology:**
- Loopback benchmark (same host, localhost)
- Cross-host benchmark (two hosts, wired 1Gbps)
- Message sizes: 64B, 1KB, 64KB, 1MB
- Concurrent connections: 1, 10, 100, 1000

**Transports to benchmark:**
- TCP (Go net)
- TLS 1.3
- UDS (Unix Domain Socket)
- UDP (datagram)
- QUIC (if available)

### Router Performance

**Goal:** Measure routing engine throughput

**Metrics:**
- Routes evaluated per second
- Rule matching latency
- Backend selection latency
- Transform overhead

**Methodology:**
- Register N routes with varying rule complexity
- Benchmark rule evaluation: simple, medium, complex rules
- Concurrent route evaluations

### Resilience Overhead

**Goal:** Measure circuit breaker, failure detector, and health check overhead

**Metrics:**
- Circuit breaker state transition latency
- Failure detection time (correct + false positives)
- Health check overhead (CPU, latency per check)
- Recovery orchestration time

### Security Overhead

**Goal:** Measure Zero Trust authentication, authorization, and encryption overhead

**Metrics:**
- Token creation/validation latency
- RBAC evaluation time (1, 10, 100, 1000 roles)
- ABAC policy evaluation time (1, 10, 100 policies)
- TLS handshake overhead

### Acceleration Overhead

**Goal:** Measure accelerators vs. software fallback

**Metrics:**
- Accelerator detection time
- Fallback chain overhead
- Acceleration vs. fallback throughput (where measurable)
- ZeroCopy: splice vs io.CopyN throughput

**Methodology:**
- Compare accelerator implementation vs. pure-Go fallback
- Measure overhead of availability check
- Test fallback chain (preferred → fallback1 → fallback2 → software)

### End-to-End Scenario

**Goal:** Measure full-stack performance

**Metrics:**
- End-to-end request latency (connection → transport → routing → response)
- Maximum concurrent connections
- CPU and memory at saturation

**Scenario:**
- Start runtime with all subsystems enabled
- Establish N TCP connections
- Send messages through transport → router → response
- Measure p50/p95/p99 latency
- Ramp up connections until saturation

## Hardware Configurations

### Development (minimum)

| Component | Specification |
|-----------|---------------|
| CPU | 2 cores, x86_64 |
| RAM | 4 GB |
| Disk | SSD, 50 GB |
| Network | 1 Gbps |
| OS | Linux 5.4+, Windows 10/11, macOS 12+ |

### Benchmark (recommended)

| Component | Specification |
|-----------|---------------|
| CPU | 16+ cores, x86_64 (Intel Xeon / AMD EPYC) |
| RAM | 64+ GB |
| Disk | NVMe SSD, 500 GB |
| Network | 10+ Gbps (dual NIC for client/server) |
| OS | Linux 6.x |

### Cloud (CI)

| Provider | Instance | Spec |
|----------|----------|------|
| AWS | c5.4xlarge | 16 vCPU, 32 GB RAM, 10 Gbps |
| GCP | c3-standard-16 | 16 vCPU, 32 GB RAM, 10 Gbps |
| Azure | F16s_v2 | 16 vCPU, 32 GB RAM, Accelerated Networking |

## Comparison Targets

| System | Focus | Metrics |
|--------|-------|---------|
| Go `net/http` (stdlib) | Baseline HTTP throughput | Requests/sec, latency, memory |
| Go `net.TCPConn` | Baseline transport throughput | Messages/sec, latency |
| Envoy (when in scope) | Full proxy comparison | End-to-end latency, throughput |
| gRPC-Go | Baseline RPC comparison | Messages/sec, latency |

> **Note:** Comparison targets are for Phase 19+ — exact scope depends on available infrastructure.

## Success Criteria

### Performance SLOs (Phase 19 targets)

| Subsystem | Metric | Target | Stretch Goal |
|-----------|--------|--------|--------------|
| Scheduler | Task throughput (1M tasks) | > 500K tasks/sec | > 1M tasks/sec |
| Scheduler | p99 task submission latency | < 10µs | < 5µs |
| Transport (TCP) | p99 latency (64B, localhost) | < 50µs | < 20µs |
| Transport (TCP) | Throughput (64KB, 1Gbps) | Line rate | Line rate |
| Router | Rule evaluation (1000 rules) | < 100µs | < 50µs |
| Circuit breaker | State transition overhead | < 1µs | < 500ns |
| Security (RBAC) | Authorization (100 roles) | < 10µs | < 5µs |
| Security (ZT eval) | Policy evaluation | < 100µs | < 50µs |
| Acceleration | Fallback chain overhead | < 5% | < 2% |
| ZeroCopy | splice vs io.CopyN | < 10% overhead | < 5% overhead |
| Memory | Per-connection overhead | < 10KB | < 5KB |
| Startup | Time to RUNNING phase | < 100ms | < 50ms |

## Benchmark Infrastructure

### Required Tooling

- `go test -bench=.` — Standard Go benchmarks
- `benchstat` — Statistical analysis of benchmark results
- `pprof` — CPU and memory profiling
- `perf` (Linux) — Hardware performance counters
- Custom benchmark harness (Go program that sets up scenarios)

### Required Data Collection

For each benchmark run:

1. **System info**: OS, kernel version, CPU model, RAM, disk type
2. **Go version**: `go version`
3. **Build info**: Go build settings, compiler flags
4. **Runtime state**: GC stats during benchmark
5. **Results**: Raw benchmark data, statistical summary
6. **Profiles**: CPU profile, heap profile, mutex profile (on significant runs)

### Baseline Establishment

1. Run each benchmark 5 times
2. Calculate mean and stddev
3. Identify outliers
4. Establish 95% confidence intervals
5. Record baseline in report.md

## Reporting

Each benchmark result should include:

```markdown
### Benchmark: <Name>

**Date:** YYYY-MM-DD
**Hardware:** <Config>
**Go version:** 1.26.x

| Metric | Value | vs Baseline | vs Target |
|--------|-------|-------------|-----------|
| Throughput | X req/s | +Y% | ✓/✗ |
| p50 latency | X µs | +Y% | ✓/✗ |
| p99 latency | X µs | +Y% | ✓/✗ |
| Memory | X MB | +Y% | ✓/✗ |

**Notes:**
- <Observations about performance characteristics>
- <Anomalies or edge cases>
- <Recommendations for optimization>

**Profiling:** [Link to pprof output]
```

## Phase 19 Execution Plan

1. **Setup benchmark infrastructure** — harness, scripts, hardware provisioning
2. **Establish baselines** — run all scenarios, record results
3. **Identify bottlenecks** — analyze profiles, find hot paths
4. **Optimize** — implement evidence-backed optimizations
5. **Verify** — re-benchmark, validate improvements
6. **Report** — document results in report.md, update ARCHITECTURE.md
