# Fabric Runtime Roadmap

> **Last updated:** Phase 18  
> **Current version:** 0.1.0-rc.1 (NOT READY FOR BENCHMARKING)

---

## Completed Phases

| Phase | Name | Status | Packages |
|-------|------|--------|----------|
| 1 | Runtime Kernel Foundation | ✅ Complete | core, scheduler, eventloop, memory, config, errors, plugin, transport, automation |
| 2 | Universal Transport Layer | ✅ Complete | transport/tcp, transport/udp, transport/uds, transport/tls, transport/quic |
| 3 | Universal Tunnel & Session Layer | ✅ Complete | tunnel |
| 4 | Network Intelligence & Routing | ✅ Complete | router |
| 5 | Performance Optimization | ✅ Complete | optimize |
| 6 | Knowledge & Decision Engine | ✅ Complete | knowledge (7 sub-packages) |
| 7 | Self-Healing & Recovery | ✅ Complete | resilience |
| 8 | Execution & Orchestration | ✅ Complete | orchestration |
| 9 | Distributed Coordination | ✅ Complete | distributed (17 files) |
| 10 | Adaptive Intelligence | ✅ Complete | optimize (extended) |
| 11 | Security & Zero Trust | ✅ Complete | security (14 files) |
| 12 | Plugin & SDK Framework | ✅ Complete | plugin (extended), sdk |
| 13 | Control Plane & CLI | ✅ Complete | control, cli |
| 14 | Observability & Diagnostics | ✅ Complete | observability (extended) |
| 15 | Deployment & Lifecycle | ✅ Complete | deploy |
| 16 | Cross-Platform Runtime | ✅ Complete (unwired) | platform, hardware, acceleration, capabilities (extended) |
| 17 | Global Architecture Audit | ✅ Complete | All packages reviewed |
| 18 | Production Readiness & Release Governance | ✅ Complete | Release gates, risk register, documentation, governance |

## Phase 19 — Benchmarking & Performance Validation (Planned)

The next development phase focuses on benchmarking and performance validation:

### Objectives

- Establish baseline performance metrics for all subsystems
- Implement benchmark test suite
- Define SLOs/SLAs for throughput, latency, and resource usage
- Compare against reference systems (Go net/http, Envoy, etc.)
- Validate accelerator fallback correctness
- Measure and optimize hot paths

### Key Deliverables

- Benchmark test harness (Go benchmark suite)
- Throughput measurements (requests/sec, messages/sec)
- Latency measurements (p50, p95, p99, p99.9)
- Resource usage profiles (CPU, memory, goroutines, allocations)
- Comparison against industry-standard systems
- Identified optimization targets for Phase 20

### Prerequisites

- [ ] Phase 18 gates resolved (Documentation, Operational Readiness, Benchmark Planning)
- [ ] Phase 16 packages wired into runtime startup
- [ ] Integration test suite created
- [ ] CI/CD pipeline operational

## Phase 20+ — Optimization & Hardening (Future)

### Planned Work

- **Phase 16 wiring**: Connect platform detection, hardware acceleration, and feature negotiation into runtime startup
- **EventType collision resolution**: Rename `eventloop.EventType` to `eventloop.IOMask`
- **Optimizer interface unification**: Merge `optimize.Optimizer` and `adapt.Optimizer`
- **Distributed package refactoring**: Split into sub-packages
- **Configuration schema validation**: Add schema validation to config.Manager
- **Prometheus metrics endpoint**: Expose metrics in standard format
- **Container image**: Multi-stage Dockerfile
- **CI/CD pipeline**: GitHub Actions with goreleaser
- **Plugin Wasm support**: Wasm-based plugin isolation
- **Distributed tracing**: W3C TraceContext propagation
- **Audit event signing**: HMAC-SHA256 audit log integrity

## Long-term Vision

- **Self-tuning runtime**: Automatic resource optimization based on workload patterns
- **Multi-cluster federation**: Cross-datacenter coordination and routing
- **eBPF integration**: Kernel-level packet processing for ultra-low latency
- **SmartNIC/DPU offload**: Hardware-level transport acceleration
- **WebAssembly plugin ecosystem**: Sandboxed, language-agnostic plugin development
- **Declarative configuration**: Kubernetes CRD-based runtime management

## Governance

See [RELEASE_GOVERNANCE.md](./RELEASE_GOVERNANCE.md) for:
- Version policy (Semantic Versioning 2.0.0)
- Release approval process
- Hotfix/patch/LTS policies
- Deprecation policy
- Emergency release process
