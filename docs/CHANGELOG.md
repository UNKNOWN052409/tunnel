# Changelog

All notable changes to the Fabric Cognitive Transport Runtime (FCTR) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
starting from v0.1.0-rc.1.

---

## [Unreleased]

### Added (planned)

- Platform detection and acceleration manager wiring into runtime startup (Phase 16 activation)
- Integration test suite (`pkg/runtime/tests/`)
- Prometheus `/metrics` HTTP endpoint
- Configuration schema validation
- Distributed package sub-packaging
- Optimizer interface unification
- EventType collision resolution (rename `eventloop.EventType` → `eventloop.IOMask`)
- Compatibility matrix expansion (all Phases 1–15 features)
- Makefile with release build targets
- Docker multi-stage container image
- CI/CD pipeline (GitHub Actions)
- Benchmark suite (Phase 19)

### Changed (planned)

- All implementation changes deferred to Phase 19+ per governance policy

---

## Phase 17 — Global Architecture Audit, Refactoring & System Optimization (GAARSO)

**Released:** Not yet (part of Phase 18 RC preparation)

### Added

- Global architecture audit across all 46 packages (147 source files, 63 test files, ~72,000 total lines)
- 9 new findings (FCTR-140 through FCTR-148) in report.md — 3 HIGH, 4 MEDIUM, 2 LOW
- 4 new architecture debt items (D-032 through D-035)
- Optimization register with 8 entries (evidence-backed, not executed)
- Brutally Honest Evaluation identifying 5 biggest design mistakes

### Fixed

- `pkg/runtime/observability/diagnostics.go`: Misleading "placeholder" doc comment corrected to reflect actual working implementation
- `pkg/runtime/plugin/plugin.go`: Bare `// TODO` in `RegisterCapability` replaced with documented no-op

### Changed

- Architecture_Debt.md: All 31 existing debt items reclassified (Resolved/Accepted/Deferred/Must-Fix)
- report.md: Risk assessment section, SOTA comparison, Future Compatibility Review
- ARCHITECTURE.md: Phase 17 section with audit scope, findings, refactoring log, exit criteria

---

## Phase 16 — Cross-Platform Runtime, Hardware Acceleration & Portability Framework (CPHAPF)

### Added

- `pkg/runtime/platform/` (4 source + 1 test, 28 tests): Platform Abstraction Layer — FileSystem, ProcessManager, Timer, Signals, MemoryMapper, Scheduler, Permissions, EnvironmentProvider, PlatformProbe, PlatformInfo
- `pkg/runtime/platform/detection.go`: Kernel version (syscall.Uname), libc detection (glibc/musl/mingw), security features (seccomp/AppArmor/SELinux), cgroup v1/v2, CPU features (x86 CPUID, ARM SVE/SVE2), container runtime detection. Portability Validation Engine with 16-entry compatibility matrix.
- `pkg/runtime/platform/resource.go`: ResourceAdaptiveConfig with auto-tuning for CPU, memory, network, storage, power state detection, embedded/edge detection.
- `pkg/runtime/platform/observability.go`: PlatformHealthChecker (HealthCheck interface), event types 1000-1006, 10+ platform metrics, PlatformDiagnostics.
- `pkg/runtime/hardware/` (1 source + 1 test, 12 tests): HardwareProfile with CPU topology (sockets/cores/threads), NUMA, cache hierarchy (L1/L2/L3), storage (rotational/NVMe), network interfaces (driver info, offload features, ring sizes), GPU/VFIO accelerator detection, hardware timers (TSC constant_tsk/nonstop_tsc, HPET).
- `pkg/runtime/acceleration/` (1 source + 1 test, 14 tests): AccelerationManager with 5 accelerators (SIMDVector, KernelBypass, ZeroCopy, NICOffload, AsyncIO), each with pure-Go fallback, fallback chain, stats, enable/disable.
- `pkg/runtime/capabilities/negotiation.go` (1 test, 9 tests): FeatureNegotiator with CompatMatrix, Negotiate(), RegisterCapabilityVariant(), CheckCompatibilityMatrix().
- Documentation: ARCHITECTURE.md (Phase 16 section), report.md (FCTR-135–139), Architecture_Debt.md (D-027–031)

### Key Decisions

- **Stdlib only**: No external dependencies — platform detection uses runtime probes with software fallbacks
- **No build tags**: OS-specific operations via runtime probes, not compile-time `//go:build` files
- **Fallback required**: Every accelerator has semantically identical pure-Go fallback
- **Unwired**: Phase 16 packages are not connected to the runtime startup path (known gap, documented as FCTR-140)

---

## Phase 15 — Deployment, Packaging & Lifecycle Management (DPCLM)

### Added

- `pkg/runtime/deploy/`: 10 source files, 1 test file (49 tests)
- Environment detection (`EnvironmentDetector`): OS, arch, container, cloud, edge
- Bootstrap manager: environment preparation, artifact validation, health checks
- Configuration profiles with secret references (`${env:VAR}`, `${file:path}`)
- Packaging: semver + channel (stable/rc/beta/alpha/dev) support
- Upgrade manager: step-based, reverse-order rollback, channel-aware downgrade protection
- Migration manager: pending migrations, dry-run, sequential execution
- Backup/restore managers: sync/async, filters, progress tracking, gzip compression for >1KB
- 14-state deployment lifecycle: `DeploymentState` enum with state machine
- `DeploymentManager`: 7 sub-managers + diagnostics + health checks
- Documentation: ARCHITECTURE.md (Phase 15), report.md (FCTR-129–134), Architecture_Debt.md (D-024–026)

---

## Phase 14 — Observability, Telemetry & Diagnostic Platform (OTDP)

### Added

- Extended `pkg/runtime/observability/`: DiagnosticsEngine, Profiler, AlertManager, PerformanceRecorder, TraceStore, EventRetention, RetentionManager, EventRegistry, EventCorrelator
- Event types 200+ with type-safe registration and correlation
- Diagnostics engine with multi-system diagnosis
- Profiler with snapshot history and leak detection
- Alert manager with rule registration, severity levels, throttling, multiple sinks
- Performance recorder with periodic collection and configurable window
- Trace store with span tree support (10000 entries)
- Event retention with type-indexed ring buffers (10000 entries, 30min TTL)
- Alert rules: resource exhaustion, goroutine surge, GC pressure
- Integration into api/runtime.go: all observability components initialized in Build()
- Documentation: ARCHITECTURE.md, report.md (FCTR-119–128), Architecture_Debt.md (D-020–023)

---

## Phase 13 — Control Plane & Management API (CPMA)

### Added

- `pkg/runtime/control/`: 7 source files, 4 test files. ControlPlane, APIServer, Dispatcher, LifecycleManager, ErrorHandler
- ControlPlane: Mux with handler registration, phase-aware execution, subsystem state management
- APIServer: net/http-based REST API with Zero Trust middleware, observability middleware, structured error responses
- Dispatcher: command dispatch, handler registry, phase validation, combined control+data capabilities
- LifecycleManager: subsystem lifecycle registry, start/stop/drain, health validation, dependency-aware shutdown
- ErrorHandler: structured error classification, error responses, audit logging, severity escalation
- REST endpoints: /status, /ready, /health, /config (all behind ZT authentication)
- CLI: `fabric` command-line tool with `start`, `stop`, `status`, `config`, `version` subcommands
- Documentation: ARCHITECTURE.md, report.md (FCTR-109–118), Architecture_Debt.md (D-019)

---

## Phase 12 — Plugin & SDK Framework (PSF)

### Added

- `pkg/runtime/plugin/`: 8 source files, 4 test files. Plugin lifecycle: registry, host, extension management, dependency manager, capability registration, event handling, hot-reload, sandbox
- `pkg/runtime/sdk/`: SDK package (Plugin interface, Context, Config)
- Plugin types: core, transport, tunnel, router, security, observer
- HotReloadManager: file watcher, state preservation, zero-downtime reload
- DependencyManager: topological sort, cycle detection, diamond handling
- Sandbox: resource limits (memory, goroutines, CPU), timeout enforcement, panic recovery
- EventBus integration: plugin lifecycle events, capability events, error events
- Documentation: ARCHITECTURE.md, report.md (FCTR-099–108), Architecture_Debt.md (D-018)

---

## Phase 11 — Security & Zero Trust Architecture (SZTA)

### Added

- `pkg/runtime/security/`: 14 source files, 8 test files. Complete Zero Trust engine
- IdentityProvider: identity creation, verification, lifecycle
- TokenManager: JWT creation, validation, caching (configurable TTL/max entries)
- APIKeyManager: key generation, hashing, scopes, prefix-based lookup
- RBACEngine: role-permission mapping, hierarchical roles, role assignments
- ABACEngine: attribute-based policy evaluation with nested conditions and type coercion
- AccessController: unified RBAC+ABAC access control
- AuditLog: event types, severity levels, entry limits, entry expiry
- ZTEngine: policy evaluation cache, score-based decision, dynamic policy updates
- CertManager: self-signed CA, server/client cert issuance, certificate pools
- KeyManager: AES-256-GCM/ChaCha20-Poly1305 envelope, key derivation, rotation
- PluginSecurityManager: sandbox creation, capability checking, signing verification
- ThreatModel: 22 documented threat scenarios with MITRE ATT&CK mappings
- Documentation: ARCHITECTURE.md, report.md (FCTR-088–098), Architecture_Debt.md (D-016–017)

---

## Phase 10 — Adaptive Intelligence & Optimization (AIO)

### Added

- `pkg/runtime/optimize/`: 4 source files (cpu, resource, optimize.go). Adaptive performance optimization framework
- AdaptiveFramework: config-driven optimizer, metric collection, advice generation, feedback loop
- CPUOptimizer: core allocation, cache topology, frequency scaling hints
- ResourceOptimizer: goroutine pool sizing, buffer pool sizing, GC tuning hints
- Advice struct: type (CPU/Resource/Memory), component, action, priority, metric, value
- Documentation: ARCHITECTURE.md, report.md (FCTR-079–087), Architecture_Debt.md (D-015)

---

## Phase 9 — Distributed Coordination & Federation Engine (DCFE)

### Added

- `pkg/runtime/distributed/`: 17 source files, 6 test files. Full distributed coordination
- Node: identity, state, metadata, capabilities, lifecycle
- Membership: SWIM-style failure detection, join/leave, suspect/confirm/alive protocol
- Leader: election with terms, heartbeats, cluster state management
- Federation: trust evaluation, capability exchange, connection management, policy enforcement
- Mesh: routing, topology exchange, metrics collection, health checks
- Session: creation, state machine, heartbeat, timeout, bonding
- Config: transport configuration, federation configuration, cluster configuration
- Security: trust policy, attestation verification, token exchange, capability verification
- Sync: data synchronization, delta exchange, conflict resolution, reconciliation
- DCFE: top-level coordinator, initialization, start/stop, Join/Leave, configuration management
- SWIM transport: gossip-based UDP failure detection with ping/ping-req/ack
- TCP transport: reliable node-to-node communication
- Node lifecycle: 4-state node lifecycle (Joining/Active/Leaving/Left)
- Documentation: ARCHITECTURE.md, report.md (FCTR-072–078), Architecture_Debt.md (D-013–014)

---

## Phase 8 — Execution & Orchestration Engine (EOE)

### Added

- `pkg/runtime/orchestration/`: 11 source files, 9 test files. Complete workflow orchestration engine
- WorkflowDefinition: ID, name, version, steps (with type: standard/parallel/condition/loop/subworkflow), error handling policies, timeout
- WorkflowEngine: definition registry, execution management, lifecycle (start/pause/resume/cancel/timeout)
- WorkflowInstance: 8-state lifecycle (Pending→Running→Paused→...→Completed/Failed/Cancelled/TimedOut)
- Context: workflow+step context, input/output data, metadata, cancellation propagation
- Graph: DAG-based step scheduling with topological sort, critical path detection, parallel execution
- Dependency: prerequisite management, dependency graphs, satisfaction checks, step ordering
- History: execution history with filtering, pagination, event sourcing
- Rollback: compensation-based rollback, reverse-order execution, compensation state tracking
- Resource: resource tracking (CPU, memory, I/O), budget enforcement, concurrent execution limits
- Security: step-level authentication, authorization checks, audit logging
- Documentation: ARCHITECTURE.md, report.md (FCTR-064–071), Architecture_Debt.md (D-012)

---

## Phase 7 — Self-Healing, Fault Recovery & Resilience Engine (SHFRE)

### Added

- `pkg/runtime/resilience/`: 14 source files, 8 test files. Comprehensive resilience framework
- CircuitBreaker: configurable thresholds (error rate, min requests), half-open probe interval, state transitions (Closed/Open/HalfOpen), metrics (success/failure/total counts, error rate)
- FailureDetector: adaptive timeout (EMA-based), health scoring, suspicion tracking
- FailureClassifier: error type (transient/persistent/unknown), severity mapping, classification rules
- PolicyEngine: policy evaluation, action selection, chain-of-responsibility execution
- IsolationStrategy: instance isolation, tenant isolation, saturation detection
- RecoveryOrchestrator: coordinated multi-strategy recovery, escalation, stabilization
- HealthMonitor: health check management, response time tracking, status determination
- HistoryRecorder: sliding window of recovery actions, success/failure tracking, trend analysis
- ActionInjector: wire up real recovery actions to router, scheduler, and transport
- Modes: configurable operational modes (Passive/Active/Simulate)
- ResourceLimiter: connection rate limiting, concurrency limiting, queuing with backpressure
- SecurityActions: credential rotation, certificate reissuance, security policy reload
- ResilienceManager: top-level coordinator, subsystem registration, lifecycle management
- Documentation: ARCHITECTURE.md, report.md (FCTR-054–063), Architecture_Debt.md (D-011)

---

## Phase 6 — Knowledge, Policy & Decision Engine (KPDE)

### Added

- `pkg/runtime/knowledge/`: 7 sub-packages (conflict, decision, experience, policy, rule, store, main facade)
- KnowledgeEngine: config-driven, metric collection, subsystem registration
- DecisionRegistry: decision registration, conflict detection, resolution policies
- InMemoryKnowledgeStore: versioned entries with metadata, subscription support
- PolicyRegistry: policy definition/registration/evaluation, conflict detection
- RuleEngine: fact assertion/retraction, rule evaluation, action scheduling
- ExperienceDB: experiential learning storage, pattern recognition, reinforcement
- ConflictResolver: strategy-based (override, merge, timestamp, priority, custom) conflict resolution
- DecisionPipeline: end-to-end decision processing with policy enforcement and learning integration
- Documentation: ARCHITECTURE.md, report.md (FCTR-045–053), Architecture_Debt.md (D-009–010)

---

## Phase 5 — Performance Optimization & Resource Efficiency (PORE)

### Added

- `pkg/runtime/optimize/`: Adaptive optimization framework
- Optimizer interface: name, description, metrics requirements, advice generation
- MetricSample: timestamp, name, value, labels, source — for cross-subsystem metric collection
- Config-driven optimizer registration and lifecycle management
- Documentation: ARCHITECTURE.md, report.md (FCTR-041–044), Architecture_Debt.md (D-008)

---

## Phase 4 — Network Intelligence & Routing Layer (NIRL)

### Added

- `pkg/runtime/router/`: 5 source files, 1 test file. Complete routing engine
- RoutingEngine: rule-based routing, transforms, backends, health awareness
- Registry: programmable rule sets with priority ordering
- Fallback: fallback rules, last-resort backends, error handling
- Persistence: rule set serialization (JSON)
- Rule types: path-based, header-based, capability-based, predicate-based routing
- Load balancing: round-robin backend selection with health awareness
- Documentation: ARCHITECTURE.md, report.md (FCTR-036–040), Architecture_Debt.md (D-007)

---

## Phase 3 — Universal Tunnel & Session Layer (UTSL)

### Added

- `pkg/runtime/tunnel/`: Tunnel registry, manager, lifecycle
- Tunnel types: direct, relay, mesh, encrypted (with protocol selection)
- Session management: creation, state (pending, active, closing, closed), lifecycle hooks
- Registry: tunnel type registration, capability-based protocol selection
- Manager: tunnel lifecycle (create/open/close), registry integration
- Documentation: ARCHITECTURE.md, report.md (FCTR-031–035), Architecture_Debt.md (D-006)

---

## Phase 2 — Universal Transport Layer (UTL)

### Added

- `pkg/runtime/transport/`: Transport manager, registry, 5 transport implementations
- Transport interface: Listen, Dial, Close, Addr
- transport/tcp: TCP with dual-stack support, keepalive, configurable buffer sizes
- transport/udp: UDP with dual-stack, read/write timeouts
- transport/uds: Unix Domain Sockets with optional fd passing
- transport/tls: TLS 1.3 wrapper with mutual auth, configurable cipher suites
- transport/quic: QUIC-based transport (requires CGO + libquic — separate build tag)
- Registry: transport type registration, protocol detection, default configuration
- Manager: lifecycle management, health checks (active connections, error rates)
- Documentation: ARCHITECTURE.md, report.md (FCTR-025–030), Architecture_Debt.md (D-005)

---

## Phase 1 — Runtime Kernel Foundation (RKF)

### Added

- `pkg/runtime/core/`: Fundamental types — RuntimePhase, Priority, TaskState, LogLevel, HealthStatus, MetricKind, Capability, ResourceType
- `pkg/runtime/scheduler/`: Work-stealing scheduler with global/local priority queues, worker pool, goroutine-local storage (workerMap), task lifecycle management
- `pkg/runtime/eventloop/`: Event driver interface (IO/Error/Hangup events), poller abstraction, platform extensibility (epoll/kqueue/IOCP placeholders)
- `pkg/runtime/memory/`: Slab/buddy/arena allocators, memory pool, buffer management
- `pkg/runtime/config/`: Configuration manager with TOML loading, typed accessors, history tracking with snapshots/diffs
- `pkg/runtime/errors/`: Sentinel errors, error codes, context enrichment, error classification
- `pkg/runtime/plugin/`: Registry, loader (Linux plugin.Open, Windows subprocess RPC), capability declarations
- `pkg/runtime/transport/`: Transport interface and basic registry (foundation for Phase 2)
- `pkg/runtime/automation/`: Config-driven automation triggers, action handler registration
- Documentation: ARCHITECTURE.md, report.md (FCTR-001–024), Architecture_Debt.md (D-001–004)

### Key Decisions

- **Go stdlib only**: No external dependencies — entire runtime uses only Go standard library
- **Work-stealing scheduler**: Goroutine-local worker ID via sync.Map for local queue fast path (FCTR-002 fix)
- **In-process plugin loading**: Linux uses `plugin.Open()`, Windows uses subprocess RPC (FCTR-001 — no sandbox)
- **No build tags**: Platform-specific code uses runtime probes, not compile-time conditional compilation

---

## Phase 18 — Production Readiness, Release Candidate & Release Governance (PRRCRG)

**Released:** This version (v0.1.0-rc.1)

### Added

- 13 release gates evaluation (3 FAIL, 5 CONDITIONAL PASS, 5 PASS)
- Production risk register (36 risks: 5 critical, 9 high, 16 medium, 6 low)
- 19 release documentation files:
  - `README.md`, `CONTRIBUTING.md`, `SECURITY.md`, `SUPPORT.md`, `ROADMAP.md`
  - `RELEASE_NOTES.md`, `VERSION`, `CHANGELOG.md` (this file)
  - `MIGRATION_GUIDE.md`, `UPGRADE_GUIDE.md`, `DOWNGRADE_GUIDE.md`
  - `OPERATIONS_RUNBOOK.md`, `INCIDENT_RESPONSE_DISASTER_RECOVERY.md`, `MONITORING_SETUP.md`
  - `TROUBLESHOOTING_GUIDE.md`, `CONFIGURATION_GUIDE.md`, `BENCHMARK_PLAN.md`
  - `RELEASE_GOVERNANCE.md`, `COMPLIANCE_REVIEW.md`
- Requirements Traceability Matrix (RTM.md)
- Final evaluation with Brutally Honest Release Assessment
- Release decision: NOT READY FOR BENCHMARKING (blocked by 3 FAIL gates)
- Architecture_Debt.md finalized with all 35 items classified
- report.md updated with Phase 18 findings (FCTR-149+)

## Phase 18.1 — Cognitive Connectivity Fabric (CCF)

**Released:** This version (v0.1.0-rc.1)

### Added

- `pkg/runtime/cognitive/`: 9 source files, 2 test files (~1,300 src + ~600 test lines)
- Cognitive runtime with BusRegistry and lifecycle (New→Running→Stopped)
- Global EventBus with priority (EMERGENCY→BACKGROUND), type/source/priority filtering, backpressure (drop/block), replay (1000 event ring buffer), correlation
- DecisionBus, KnowledgeBus, PolicyBus, ExperienceBus wrapping existing knowledge interfaces with explainability enforcement
- OptimizationBus with safety-validated lifecycle (Propose→Apply→Rollback) and RecentProposals
- TelemetryBus with unified drain for structured metrics
- IntentBus for declarative intent registration
- CoordinationBus for point-to-point messages between subsystems
- PredictionBus for result registration
- Cognitive memory (12 ring-buffer categories with GC), cognitive pipeline (10 stages with optional simulation)
- HotspotDetector, DigitalTwinProvider, LearningEngine foundation interfaces
- SubsystemConnector with DefaultWiring for all 16+17 subsystems
- SOTA research (RESEARCH_FINDINGS.md) — NOT VERIFIED
- Architecture review, Removal Test, BHE (COGNITIVE_REVIEW.md)
- 27 new tests, all 33/33 packages PASS under `-race`
- report.md updated with Phase 18.1 findings (FCTR-157–164)
- Architecture_Debt.md items D-036–D-040

## Phase 18.2 — Adaptive Hotspot Overlay Engine (AHOE)

**Released:** This version (v0.1.0-rc.1)

### Added

- `pkg/runtime/hotspot/`: 9 source files, 1 test file (~1,500 src + ~800 test lines)
- HotspotManager with Init/Start/Stop lifecycle, interface registry, overlay session registry, event handling
- QoSManager with class-specific scoring (RealTime, Interactive, Streaming, Bulk, BestEffort) across 8 dimensions
- AdaptiveRouteSelector with thermal/power-aware scoring, preferred/blocked interface filtering, policy enforcement
- SessionContinuity with Prepare→Switch→Verify→Rollback→Complete migration, exponential backoff reconnection
- BandwidthEstimator with moving average and capacity calculation
- Software thermal and power probes (constant fallback — requires platform implementation)
- InterfaceManager with registered probes for BandwidthProbe, ThermalProbe, PowerProbe
- Email verification policy: Gmail dot normalization, plus-address handling, 50+ disposable email domains, trusted providers, IdentityStore
- CCF integration: SubHotspotOverlay subsystem ID, BusConnector interface, api/runtime.go WithHotspot() builder
- SOTA research (RESEARCH_FINDINGS_18_2.md) — NOT VERIFIED
- Architecture review, Removal Test, BHE (HOTSPOT_REVIEW.md)
- 35+ new tests + 3 benchmarks, hotspot package builds/vets/tests clean under `-race`
- report.md updated with Phase 18.2 findings (FCTR-165–171)
- Architecture_Debt.md items D-041–D-044
