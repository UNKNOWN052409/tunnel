# Release Notes — v0.1.0-rc.1

## Executive Summary

Fabric Cognitive Transport Runtime v0.1.0-rc.1 is the first Release Candidate after 18 phases of development. This release represents the complete audited architecture of a cognitive transport runtime with Zero Trust security, distributed coordination, workload orchestration, and deployment lifecycle management.

> **RC Status:** NOT READY FOR BENCHMARKING  
> 3 release gates (Documentation, Operational Readiness, Benchmark Planning) currently FAIL. See [RELEASE_GATES.md](./RELEASE_GATES.md) for details.

## What's New Since Inception

### Runtime Kernel (Phase 1–3)
- Work-stealing scheduler with priority queues and goroutine-local storage
- TCP, UDP, Unix Domain Sockets, TLS 1.3, and QUIC transports
- Tunnel and session management with multiple tunnel topologies

### Network Intelligence (Phase 4–5)
- Rule-based routing engine with programmable rules and fallback chains
- Adaptive performance optimization framework

### Decision Engine (Phase 6)
- Knowledge store, policy engine, rule engine, decision pipeline
- Conflict resolution and experience-based learning

### Resilience (Phase 7)
- Circuit breaker, failure detection/classification, recovery orchestration
- Health monitoring with adaptive timeout (EMA-based)

### Orchestration (Phase 8)
- DAG-based workflow execution with 8-state lifecycle
- Compensation-based rollback, resource tracking, step-level security

### Distributed Coordination (Phase 9)
- SWIM-based failure detection, leader election, federation
- Mesh routing, session management, data synchronization

### Security (Phase 11)
- Zero Trust engine with RBAC + ABAC, JWT tokens, API keys
- Certificate management, audit logging, threat model (22 scenarios)

### Plugin System (Phase 12)
- In-process and subprocess plugin loading with hot-reload
- Dependency management, capability registration, sandbox

### Control Plane (Phase 13)
- REST API with Zero Trust middleware, CLI tool
- Lifecycle management with dependency-aware shutdown

### Observability (Phase 14)
- Diagnostics engine, profiler, alert manager, performance recorder
- Event bus with correlation, trace store, retention management

### Deployment (Phase 15)
- Environment detection, bootstrap, config profiles with secrets
- Upgrade, migration, backup/restore managers with 14-state lifecycle

### Cross-Platform (Phase 16)
- Platform abstraction, hardware detection, acceleration framework
- Feature negotiation with compatibility matrix (unwired — see known limitations)

### Architecture Audit (Phase 17)
- Comprehensive audit of all 46 packages
- 9 findings documented, 2 placeholders fixed, 4 new debt items
- Optimization register with 8 evidence-backed targets

### Release Preparation (Phase 18 — this release)
- 13 release gates evaluated (3 FAIL, 5 CONDITIONAL PASS, 5 PASS)
- Production risk register (36 risks: 5 critical, 9 high, 16 medium, 6 low)
- 19 new documentation files, governance policies, compliance review
- Requirements Traceability Matrix

## Key Metrics

| Metric | Value |
|--------|-------|
| Total Go files | 211 (148 source + 63 test) |
| Packages | 46 across 28 directories |
| Source lines | ~54,200 |
| Test lines | ~17,700 |
| Test files | 63 |
| Test pass rate | 100% (32/32 packages, `-race`) |
| Build/vet | Clean |
| External dependencies | None (Go stdlib only) |
| Findings | 52 (FCTR-001 through FCTR-148+) |
| Architecture debt items | 35 (D-001 through D-035) |
| Production risks | 36 (R-001 through R-036) |

## Known Limitations

### Architectural
- **Phase 16 packages are unwired**: Hardware detection and acceleration are never activated during normal runtime operation. See FCTR-140.
- **EventType naming collision**: `eventloop.EventType` and `observability.EventType` are identically named but semantically different. See FCTR-141.
- **Optimizer interface duplication**: `optimize.Optimizer` → `adapt.Optimizer` conversion layer with metric copying. See FCTR-142.
- **Distributed monolith**: 17 files, ~6K lines, no sub-packaging. See D-033.

### Security
- **Plugin isolation**: In-process plugins provide zero isolation — use subprocess mode for untrusted plugins.
- **No audit signing**: Audit entries are not cryptographically signed.
- **No rate limiting**: Control plane API lacks request rate limiting.
- **Secrets in memory**: Resolved secrets cached as plain strings.

### Operations
- **No runbooks or incident response procedures** — operational documentation is a FAIL gate.
- **No Prometheus metrics endpoint** — metrics are collected internally but not exposable.
- **No container image** — Dockerfile not yet created.
- **No CI/CD pipeline** — all builds and tests are manual.

### Testing
- **No integration test suite** — all 63 test files are package-level unit tests.
- **No benchmark suite** — benchmarking methodology not yet defined.
- **No Windows ARM64 testing** — only x86_64 Linux/Windows tested.

## Supported Platforms

| Platform | Architecture | Status |
|----------|-------------|--------|
| Linux (kernel 5.4+) | x86_64 | ✅ Tested |
| Linux (kernel 5.4+) | ARM64 | ✅ Cross-compiled |
| Windows 10/11 (build 19041+) | x86_64 | ✅ Tested |
| Windows 11 | ARM64 | ⚠️ Cross-compiled only |
| macOS 12+ | x86_64 | ⚠️ Cross-compiled only |
| macOS 14+ | ARM64 | ⚠️ Cross-compiled only |

## Upgrade & Migration

This is the first release candidate. No upgrade path exists from earlier development versions.

- **Fresh install**: Follow README.md build instructions
- **Configuration**: See CONFIGURATION_GUIDE.md for all supported keys
- **Migration from pre-RC**: Not supported — this is the first versioned release

## Support

- **Documentation**: See README.md for full document index
- **Issues**: GitHub Issues
- **Security**: See SECURITY.md for vulnerability reporting
- **Governance**: See RELEASE_GOVERNANCE.md for release policies

## Contributors

Fabric Cognitive Transport Runtime is developed by the Fabric team with contributions from the open source community.

## License

MIT License
