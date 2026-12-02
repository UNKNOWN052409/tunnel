# Fabric Cognitive Transport Runtime (FCTR)

**Version:** 0.1.0-rc.1  
**Module:** `github.com/fabric/fabric-runtime`  
**Language:** Go 1.26.3+  
**License:** MIT  

[![Go Reference](https://pkg.go.dev/badge/github.com/fabric/fabric-runtime.svg)](https://pkg.go.dev/github.com/fabric/fabric-runtime)
[![Go Report Card](https://goreportcard.com/badge/github.com/fabric/fabric-runtime)](https://goreportcard.com/report/github.com/fabric/fabric-runtime)

Fabric is a cognitive transport runtime — a self-optimizing, Zero Trust-aware networking substrate with built-in resilience, observability, and deployment lifecycle management. It runs on Linux, Windows, and macOS across x86_64 and ARM64, in containers, VMs, bare metal, edge, and cloud environments.

---

## Quick Start

```bash
# Build the daemon
go build -o fabricd ./cmd/fabricd/

# Run with default configuration
./fabricd

# Enable optimization engine
./fabricd -o

# Enable REST API server
./fabricd -a --config fabric.toml
```

## Architecture at a Glance

Fabric is organized into 46 packages across 17 phases of development:

```
fabricd (daemon)
 └── api/runtime.go (RuntimeBuilder + FabricRuntime)
      ├── core/             — Fundamental types (Phase 1)
      ├── scheduler/        — Work-stealing task scheduler (Phase 1)
      ├── eventloop/        — Platform event drivers (Phase 1)
      ├── memory/           — Slab/buddy/arena allocators (Phase 1)
      ├── config/           — Configuration management (Phase 1)
      ├── transport/        — TCP/UDP/TLS/QUIC/UDS transports (Phase 2)
      ├── tunnel/           — Tunnel & session management (Phase 3)
      ├── router/           — Network intelligence & routing (Phase 4)
      ├── optimize/         — Performance optimization (Phase 5)
      ├── knowledge/        — Knowledge, policy & decision engine (Phase 6)
      ├── resilience/       — Self-healing & recovery (Phase 7)
      ├── orchestration/    — Workflow orchestration (Phase 8)
      ├── distributed/      — Distributed coordination & federation (Phase 9)
      ├── security/         — Zero Trust security (Phase 11)
      ├── plugin/ + sdk/    — Plugin & SDK framework (Phase 12)
      ├── control/ + cli/   — Control plane & CLI (Phase 13)
      ├── observability/    — Telemetry & diagnostics (Phase 14)
      ├── deploy/           — Deployment lifecycle (Phase 15)
      ├── platform/         — Platform abstraction (Phase 16)
      ├── hardware/         — Hardware detection (Phase 16)
      ├── acceleration/     — Hardware acceleration (Phase 16)
      ├── capabilities/     — Feature negotiation (Phase 16)
      ├── api/              — Public API
      ├── errors/           — Error handling
      └── automation/       — Automation triggers
```

## Key Features

| Feature | Status | Phase |
|---------|--------|-------|
| Work-stealing scheduler with priority queues | ✅ Complete | 1 |
| TCP/UDP/TLS/UDS transport | ✅ Complete | 2 |
| QUIC transport (CGO) | ✅ Complete | 2 |
| Tunnel & session management | ✅ Complete | 3 |
| Rule-based routing engine | ✅ Complete | 4 |
| Adaptive performance optimization | ✅ Complete | 5 |
| Knowledge & decision engine | ✅ Complete | 6 |
| Circuit breaker & self-healing | ✅ Complete | 7 |
| Workflow orchestration | ✅ Complete | 8 |
| Distributed coordination (SWIM) | ✅ Complete | 9 |
| Zero Trust security (RBAC/ABAC) | ✅ Complete | 11 |
| Plugin system with hot-reload | ✅ Complete | 12 |
| REST API control plane | ✅ Complete | 13 |
| Diagnostics, profiling, alerting | ✅ Complete | 14 |
| Deployment lifecycle management | ✅ Complete | 15 |
| Platform abstraction & hardware detection | ✅ Complete (unwired) | 16 |
| Global architecture audit | ✅ Complete | 17 |
| Release gates & governance | ✅ Complete | 18 |

## Documentation

| Document | Description |
|----------|-------------|
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Complete architecture reference (17 phases) |
| [RELEASE_GATES.md](./RELEASE_GATES.md) | Production readiness gate evaluation |
| [PRODUCTION_RISK_REGISTER.md](./PRODUCTION_RISK_REGISTER.md) | Consolidated risk register (36 items) |
| [RELEASE_GOVERNANCE.md](./RELEASE_GOVERNANCE.md) | Release policies and procedures |
| [BENCHMARK_PLAN.md](./BENCHMARK_PLAN.md) | Benchmarking methodology (Phase 19) |
| [CONFIGURATION_GUIDE.md](./CONFIGURATION_GUIDE.md) | Configuration reference |
| [OPERATIONS_RUNBOOK.md](./OPERATIONS_RUNBOOK.md) | Operational procedures |
| [TROUBLESHOOTING_GUIDE.md](./TROUBLESHOOTING_GUIDE.md) | Common issues and solutions |
| [SECURITY.md](./SECURITY.md) | Security policies and vulnerability reporting |
| [CONTRIBUTING.md](./CONTRIBUTING.md) | How to contribute |
| [report.md](./report.md) | Comprehensive findings (FCTR-001–FCTR-148+) |
| [Architecture_Debt.md](./Architecture_Debt.md) | Technical debt registry (D-001–D-035) |

## System Requirements

- **Go:** 1.26.3 or later
- **OS:** Linux (kernel 5.4+), Windows 10/11 (build 19041+), macOS 12+
- **Architecture:** x86_64 (Intel/AMD), ARM64
- **Disk:** ~50MB for binaries
- **Memory:** 128MB minimum, 512MB recommended
- **No external dependencies** — Go stdlib only

## Build

```bash
# Build all packages
go build ./...

# Run all tests with race detection
go test -count=1 -race ./pkg/runtime/...

# Run vet
go vet ./...

# Build daemon binary
go build -o fabricd ./cmd/fabricd/
```

## Status

> **Release Candidate:** v0.1.0-rc.1 — NOT READY FOR BENCHMARKING  
> 3 release gates FAIL, 5 CONDITIONAL PASS, 5 PASS — see [RELEASE_GATES.md](./RELEASE_GATES.md)

Key gaps blocking GA:
1. Documentation (19 essential files missing)
2. Operational readiness (no runbooks, incident response, DR procedures)
3. Benchmark plan (no benchmarking methodology defined)

## License

MIT License — see [LICENSE](./LICENSE) file.
