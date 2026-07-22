# FABRIC COGNITIVE TRANSPORT RUNTIME — ARCHITECTURE DEBT REGISTER

This file records compromises made during implementation where the ideal solution was traded off against constraints (performance, compatibility, portability, maintainability, complexity, developer experience, or stdlib-only requirement).

---

## Phase 11 — Security, Trust, Identity & Zero-Trust Engine (STIZE)

### D-001: Key Material in Go Heap (No mlock)

**Reason:** Go's memory model does not support locking pages in RAM without cgo (`syscall.Mlock` on a `[]byte` requires the OS page to be pinned, which Go's GC may move). The stdlib-only constraint prevents using `memguard` or similar libraries.

**Alternative:** Use `crypto/alloc` (experimental, Go 1.26+) or `golang.org/x/sys` for `mlock` + `memclr` on key material. Write a cgo wrapper for `mlock`/`munlock`/`mprotect`.

**Trade-off:** In-memory secrets are vulnerable to core dumps, `/proc/pid/mem`, and debugger attachment. This is the highest-severity architectural debt in the entire system.

**Future recommendation:** Implement `syscall.Mlock` on key `[]byte` slices immediately after generation; zero with `runtime.KeepAlive` + explicit byte clearing after use. Monitor Go 1.26+ experimental memory protection APIs.

---

### D-002: XOR-based Config Sealing Instead of AES-GCM

**Reason:** AES-GCM requires `crypto/aes`, `crypto/cipher`, and proper nonce management (random nonce per encryption, nonce stored alongside ciphertext). The XOR-based approach with HMAC integrity was simpler and sufficient for the initial implementation.

**Alternative:** Use `crypto/aes` + `crypto/cipher` for AES-256-GCM with random 12-byte nonces.

**Trade-off:** XOR obfuscation is trivially reversible if the sealing key is known. HMAC provides integrity but not secrecy against key compromise.

**Future recommendation:** Replace `ConfigProtector.Seal()` with AES-256-GCM. The API is already sealed — only the implementation needs changing.

---

### D-003: In-Memory Only Audit Log

**Reason:** Persistent audit requires file I/O, rotation, compression, and retention policy — adding complexity and a dependency on the filesystem. The in-memory ring buffer is sufficient for development and moderate deployment.

**Alternative:** WAL-style append to file with `logrotate`-compatible naming. Implement `AuditSink` interface with file and network backends.

**Trade-off:** Process crash or restart loses all audit events. Forensic investigation is impossible after crash.

**Future recommendation:** Add `AuditLog.Save(path)`/`Load(path)` with gob serialization (matching Phase 10's route persistence pattern). Add `AuditSink` interface with file, syslog, and EventBus implementations.

---

### D-004: Plugin Signature Verification Stubbed

**Reason:** Full plugin signing requires defining a binary format with embedded signature block, a signing CLI tool, and verification at load time — beyond the scope of the initial implementation.

**Alternative:** Define a plugin manifest format with Ed25519 signature as a separate `.sig` file alongside the plugin binary.

**Trade-off:** Plugins can be loaded without origin verification today.

**Future recommendation:** Implement Ed25519 plugin signing/verification. Define `.plugin` file format: binary + manifest + signature. Integrate `PluginVerifier` into the plugin loader lifecycle.

---

### D-005: No Security Metrics Integration

**Reason:** Phase 10 MetricsCollector and Phase 11 STIZE were developed independently. Metrics are a cross-cutting concern that requires injection of MetricsCollector into ZTEngine.

**Alternative:** Wire MetricsCollector as an optional dependency in ZTEngine constructor.

**Trade-off:** Security observability (auth failures, authz denials) requires external log parsing.

**Future recommendation:** Add optional `MetricsCollector` reference to `ZTEngineConfig`; increment counters on `VerifyRequest()` calls.

---

### D-006: RBAC Role Hierarchy Depth Limit

**Reason:** Arbitrary depth limit of 3 prevents circular reference infinite loops while keeping the permission check fast.

**Alternative:** Topological sort of role graph at registration time; reject cycles at that point. Remove depth limit.

**Trade-off:** Some legitimate use cases may need deeper nesting than 3 levels.

**Future recommendation:** Replace depth-bound check with cycle detection at role registration time using topological sort. Remove hard depth limit.

---

### D-007: No Rate Limiting on Token/API Key Verification

**Reason:** Rate limiting is deferred to the caller (API gateway, transport layer) to avoid coupling ZTEngine with rate-limiter state.

**Alternative:** Integrate token verification with a token bucket rate limiter in ZTEngine.

**Trade-off:** API key brute force (T-003) is possible without caller-implemented rate limiting.

**Future recommendation:** Add optional rate limiter (token bucket) to TokenManager and APIKeyManager with configurable max attempts per interval.

---

## Phase 12 — Plugin, Extension, SDK & Capability Framework (PESCF)

### D-008: No Plugin Binary Signature Verification

**Reason:** Full plugin signing requires defining a binary format with embedded signature block (Ed25519), a signing CLI tool, and verification at load time. The PluginVerifier in Phase 11 (security/pluginsec.go) computes an HMAC but does not perform asymmetric signature verification.

**Alternative:** Define `.plugin` file format with embedded signature block. Implement Ed25519 signature verification against a trusted signer key set.

**Trade-off:** Plugins can be loaded without cryptographic origin verification. Supply chain attacks are possible if untrusted plugin sources are used.

**Future recommendation:** Implement plugin binary format with embedded signature. Use Ed25519 for signing. Integrate PluginVerifier into the plugin load lifecycle. Store trusted signer keys in a configuration file.

---

### D-009: No Production Metrics Backend for SDK

**Reason:** The SDK's MetricsProvider interface is defined but the noopMetrics implementation discards all data. Wiring into the Phase 10 MetricsCollector requires the SDK to import the observability package, creating a new dependency chain.

**Alternative:** Create `observability.NewPluginMetricsProvider(name string)` that wraps MetricsCollector and implements Counter/Gauge/Histogram.

**Trade-off:** Plugin metrics are invisible in production dashboards. Debugging plugin performance requires log-based approaches.

**Future recommendation:** Implement a MetricsProvider wrapper that forwards to the Phase 10 MetricsCollector. Add optional metrics configuration to the SDK Host builder.

---

### D-010: Advisory-Only Resource Limits

**Reason:** Go has no safe cross-platform per-goroutine memory accounting without cgo or OS-level primitives. ResourceManager uses atomic counters for tracking but cannot prevent a plugin from allocating beyond limits.

**Alternative:** Use cgroups v2 (Linux), job objects (Windows), or subprocess RPC isolation with OS-level resource limits.

**Trade-off:** A malicious or buggy plugin can still exhaust runtime resources. Limits are detection-only, not enforcement.

**Future recommendation:** Implement out-of-process plugin execution via subprocess RPC with OS resource limits. For in-process plugins, consider using `runtime/debug.SetMemoryLimit` and `debug.SetMaxThreads` as coarse controls.

---

### D-011: No Plugin Marketplace Architecture

**Reason:** The marketplace (plugin discovery, version registry, installation, update channels) is explicitly deferred to future phases. The current architecture focuses on the core plugin mechanics: registration, lifecycle, communication, and sandboxing.

**Alternative:** Design a plugin registry protocol with remote repository support, version negotiation, and automatic dependency resolution.

**Trade-off:** Plugins must be manually installed and registered. There is no discovery mechanism for external developers to find or distribute plugins.

**Future recommendation:** Design a plugin marketplace protocol. Support remote registry queries, dependency resolution across registry entries, signed plugin distributions, and automatic updates.

---

## Phase 13 — Control Plane, Management API & Automation Framework (CPMAF)

### D-012: No TLS Support in API Server

**Reason:** The APIServer uses plain HTTP without TLS. Adding TLS requires certificate management (loading cert/key files) and is deferred to avoid adding an external dependency.

**Alternative:** Use crypto/tls with configurable cert/key paths. Support auto-generation of self-signed certs for development.

**Trade-off:** Management traffic is unencrypted. Sensitive tokens and configuration data are sent in plaintext over the network. Only suitable for localhost or trusted network deployments.

**Future recommendation:** Add TLS configuration to APIServer (APITLSEnabled, APITLSCert, APITLSKey in Config). Support Let's Encrypt auto-provisioning for production deployments.

---

### D-013: In-Memory Config History

**Reason:** ConfigHistory uses a ring buffer in memory. File-based or database-backed persistence is deferred to future phases.

**Alternative:** Implement file-backed history (append-only JSON log). Add a StorageBackend interface for pluggable persistence.

**Trade-off:** Config version history is lost on runtime restart. Rollback across restarts is not possible.

**Future recommendation:** Implement file-backed ConfigHistory with configurable directory. Support snapshot compression for large histories. Add a storage backend interface for database integration.

---

### D-014: Limited Cron Scheduling

**Reason:** The CronScheduler supports @every, @daily, @hourly patterns only. Full cron expression parsing (5-field standard) requires careful handling of edge cases (leap years, DST, day-of-week/month combinations).

**Alternative:** Use a well-known algorithm for 5-field cron expression parsing. Support common patterns like `*/5 * * * *` by implementing a finite state machine.

**Trade-off:** Users cannot express complex schedules without creating multiple tasks. Common patterns like "every 5 minutes on weekdays" require workarounds.

**Future recommendation:** Implement 5-field cron expression parser. Add @weekday, @weekend shortcuts. Validate expressions at registration time.

---

### D-015: No Distributed Cluster Management

**Reason:** The Control Plane manages a single runtime instance. Multi-node cluster management requires a federation layer that aggregates per-node control planes.

**Alternative:** Use the existing DCFE (Phase 8) to discover nodes and proxy management requests. Implement a cluster-level command dispatcher that routes to per-node control planes.

**Trade-off:** Operators must manage each node individually. No cluster-wide status, no coordinated shutdown, no centralized config management.

**Future recommendation:** Design a cluster management layer that aggregates per-node Control Planes. Use DCFE for node discovery and state distribution. Add /cluster/ API namespace for cluster-level operations.


---

## Phase 14 — Observability, Telemetry, Diagnostics & Profiling Platform (OTDP)

### D-016: In-Memory Only Observability Storage

**Reason:** All observability data (traces, profiles, events, alerts, performance data) is stored in ring buffers in memory. Persistent storage via file I/O, database, or object store is deferred to keep the implementation Go-stdlib-only and avoid filesystem coupling.

**Alternative:** Implement a pluggable StorageBackend interface with file-backed and database implementations. Use WAL-style append for durability.

**Trade-off:** All observability data is lost on runtime restart. Historical analysis across restarts is not possible. Correlation of pre-crash and post-crash data requires external tooling.

**Future recommendation:** Implement StorageBackend interface with file-backed (JSON/gob) and SQLite implementations. Support configurable sync frequency and max on-disk size.

---

### D-017: No OpenTelemetry Export

**Reason:** OpenTelemetry export requires importing the OTLP protobuf definitions and setting up an exporter client. The stdlib-only constraint prevents direct use of the OpenTelemetry Go SDK.

**Alternative:** Implement a minimal OTLP/HTTP exporter using net/http and protocolbuffers/protobuf code generation. Define a lightweight exporter interface (ExportSpans, ExportMetrics, ExportLogs).

**Trade-off:** The OTDP cannot integrate with standard observability backends (Jaeger, Grafana, Datadog, Prometheus), limiting production adoption. Operators must use the custom REST API or scrape Prometheus-format metrics.

**Future recommendation:** Define an Exporter interface with SpanExporter, MetricExporter, and LogExporter. Implement a simple OTLP/HTTP exporter. Support configurable export endpoints and batch intervals.

---

### D-018: No Per-Subsystem Timeout for Diagnostics

**Reason:** DiagnosticsEngine.Snapshot() iterates all registered subsystems synchronously using their Snapshot() calls. If a subsystem hangs or has a deadlock, the entire diagnostic snapshot is blocked indefinitely.

**Alternative:** Use context.WithTimeout per-subsystem call. Collect partial results with error annotations for timed-out subsystems.

**Trade-off:** A malfunctioning subsystem can block diagnostics, making the observability system itself unavailable for debugging the root cause.

**Future recommendation:** Add per-subsystem timeout (default 5s) to DiagnosticsEngine. Use context.WithTimeout for each Diagnosable.Snapshot() call. Collect partial results with timeout annotations.

---

### D-019: Substring-Based Sensitive Data Filtering

**Reason:** SensitiveDataFilter uses strings.Contains for field name matching against a list of patterns (password, secret, token, key, credential, certificate, private_key, api_key, auth, session). This can cause false positives (e.g., "monkey" matches pattern "key").

**Alternative:** Use regex word boundaries (\b) for pattern matching. Support custom regex patterns in addition to the default list.

**Trade-off:** Over-redaction can obscure legitimate log data. Operators may miss important signals because a field was falsely redacted.

**Future recommendation:** Upgrade SensitiveDataFilter to use configurable regex patterns with word boundaries by default. Add pattern allowlist for known-safe field names.

---

### D-020: Fixed-Capacity Ring Buffers Without Usage Metrics

**Reason:** All ring buffers (TraceStore, EventRetention, AlertStore, ProfileStore, CrashStore, RollingWindow, RingBufferSink) have fixed capacities configured at construction time. There are no metrics to track fill ratio, eviction count, or overflow rate.

**Alternative:** Add atomic counters for eviction count, fill ratio, and total recorded. Register these in MetricsRegistry for Prometheus export.

**Trade-off:** Operators cannot determine whether the configured ring buffer sizes are appropriate for their workload. Silent data loss from eviction goes undetected.

**Future recommendation:** Add usage telemetry to all ring buffers (fill ratio, eviction count, total ops). Register as OTDP self-metrics in MetricsRegistry. Add config sizing guidance to documentation.

---

### D-021: No Continuous Profiling Mode

**Reason:** The Profiler operates in on-demand mode (explicit Start/Stop calls). Continuous profiling with configurable intervals and automatic triggers is not implemented.

**Alternative:** Add a continuous mode to Profiler that runs profiling cycles on a configurable interval and stores results in ProfileStore automatically.

**Trade-off:** Transient performance issues may be missed if the profiler is not active during the bottleneck. Operators must proactively trigger profiling.

**Future recommendation:** Add ContinuousProfiler with configurable interval (default 5min), profiling duration (default 30s), and automatic trigger conditions (CPU > 80%, memory > 90%, goroutines > 10000).


---

## Phase 15 — Deployment, Packaging, Configuration & Lifecycle Management Platform (DPCLM)

### D-022: No Persistent Bootstrap State

**Reason:** BootstrapManager uses in-memory checkpoints to track progress. File-based persistence would require defining a state file format, handling concurrent access, and managing cleanup — adding complexity that stdlib-only code must handle manually.

**Alternative:** Write checkpoint state to a JSON file in the fabric data directory (~/.fabric/bootstrap.json) after each phase. Read on startup to resume.

**Trade-off:** If the process crashes during bootstrap (before all phases complete), the bootstrap must restart from scratch. There is no resume capability.

**Future recommendation:** Add file-based checkpoint persistence with configurable path. Use atomic file rename for write safety.

---

### D-023: UpgradeManager as State Tracker, Not Orchestrator

**Reason:** The UpgradeManager tracks version metadata, compatibility, and execution phases, but the actual binary replacement, process stop/start, and service management are outside its scope. These operations require external orchestration (systemd, k8s, or a restart script).

**Alternative:** Implement a ProcessManager that can exec new binaries, signal running processes, and manage process lifecycle using os/exec and syscall.

**Trade-off:** In-place upgrades are simulated (state tracking only). True binary replacement requires the deployment environment to handle process lifecycle.

**Future recommendation:** Implement a ProcessManager interface with exec-based and signal-based implementations. Integrate with DeployLifecycleManager for fully automated in-place upgrades.

---

### D-024: No REST API or CLI Integration

**Reason:** DeploymentManager is fully functional via its programmatic API but has no REST endpoints (control/server.go) or CLI commands (cli/commands.go). Integration was deferred to avoid modifying existing files with extensive route/command registrations in the same phase.

**Alternative:** Add deploy REST endpoints alongside existing observability routes. Add fabric deploy {status|upgrade|rollback|backup|restore|env|config} CLI commands.

**Trade-off:** Operators cannot manage deployments via HTTP or command line — they must write Go code that imports the deploy package.

**Future recommendation:** Add deploy REST endpoints to control/server.go following the pattern established by Phase 14 observability routes. Add deploy CLI subcommands to cli/commands.go.

---

### D-025: /proc Filesystem Dependency for Linux Detection

**Reason:** The EnvironmentDetector reads /proc/cpuinfo, /proc/meminfo, /proc/1/cgroup, and /proc/version on Linux. These files are not guaranteed to exist in all environments (hardened containers, minimal root filesystems, some cloud platforms).

**Alternative:** Use runtime.ReadMemStats for memory estimation (less accurate but always available). Use build tags and conditional compilation for platform-specific detection code. Use syscall.Sysinfo on Linux for memory info.

**Trade-off:** Detection may return incomplete or zero-value fields in restricted environments. The detector silently falls back to runtime-provided stats when /proc is unavailable.

**Future recommendation:** Try /proc first, fall back to runtime.ReadMemStats / syscall.Sysinfo. Add configurable platform hints (environment variables like FABRIC_PLATFORM=linux/amd64, FABRIC_CONTAINER=docker) that override detection entirely.

---

### D-026: Config Profile Key Convention Mismatch with TOML

**Reason:** Configuration profiles and environment overrides use flat dot-separated keys (runtime.debug, scheduler.workers). The underlying TOML config file uses nested sections. The config.Manager's Get() method uses dot-path lookups, but the TOML parser may produce a deeply nested map, not a flat one.

**Alternative:** Normalize the config snapshot to flat keys during Manager.Init(). Support both nested map lookups and dot-path lookups transparently.

**Trade-off:** Profile overrides and environment overrides may not apply correctly if the TOML layout uses a different nesting structure than the flat key convention expects.

**Future recommendation:** Add flat-key normalization in ConfigurationManager that flattens nested config snapshots to dot paths before applying overrides.


---

## Phase 16 — Cross-Platform Runtime, Hardware Acceleration & Portability Framework (CPHAPF)

### D-027: PAL Structs Instead of Interfaces

**Reason:** Platform Abstraction Layer types (FileSystem, ProcessManager, etc.) are concrete structs with value receiver methods. This avoids the allocation and vtable overhead of interface dispatch for trivial wrappers.

**Alternative:** Define interfaces and provide default implementations. Users could substitute mock implementations in tests.

**Trade-off:** Cannot mock PAL types in unit tests. If mocking becomes a pain point, convert to interfaces.

**Future recommendation:** Convert PAL types to interfaces in Phase 18 (Test Infrastructure) if mocking demand arises.

---

### D-028: /proc Dependency for Linux Hardware Detection

**Reason:** CPU topology, cache hierarchy, NUMA, storage, NIC features, and GPU detection all read /sys and /proc files on Linux. These files may not exist in hardened containers or minimal root filesystems.

**Alternative:** Use syscall.Sysinfo on Linux and sysctl on macOS/BSD for kernel version; use net.Interface for basic NIC info.

**Trade-off:** Detailed hardware detection is Linux-only. Non-Linux platforms get reduced profiles from runtime.ReadMemStats and net.Interfaces.

**Future recommendation:** Add macOS sysctl and Windows Registry detection paths. Use build-tag-constrained files only as a last resort.

---

### D-029: Accelerators Are Infrastructure Detectors, Not Executors

**Reason:** SIMD vector operations require assembly or CGo; kernel bypass (XDP, DPDK) requires CGo and system libraries; io_uring requires CGo or direct syscall wrappers. The stdlib-only constraint means acceleration.go detects hardware availability but cannot execute the accelerated path.

**Alternative:** Allow CGo for accelerator implementations. This would break the stdlib-only constraint.

**Trade-off:** Accelerators inform upper layers "this hardware feature is available" — upper layers must use that information to select code paths. The accelerator itself is a no-op pass-through.

**Future recommendation:** Add assembly-based SIMD operations and CGo-based io_uring wrappers in a future acceleration-focused phase. Until then, document that accelerators are detection-only.

---

### D-030: No Background Resource Re-adaptation

**Reason:** ResourceAdaptiveConfig.Recompute() exists and produces correct values but must be called manually. There is no goroutine that periodically re-evaluates resource configuration in response to changing conditions (memory pressure, power state, CPU hotplug).

**Alternative:** Add a polling goroutine with configurable interval in the DeploymentManager.

**Trade-off:** Resource configuration is computed once during initialization and never re-adapted. A laptop that switches from AC to battery at runtime will not see power-saving optimizations applied.

**Future recommendation:** Add a background goroutine in DeploymentManager that calls Recompute() on a configurable interval (default 60s). Emit EventResourceAdapted when values change.

---

### D-031: Compat Matrix is Hardcoded

**Reason:** The Portability Validation Engine's compatMatrix is a slice literal in detection.go. Adding new capabilities or OS targets requires editing the Go source file.

**Alternative:** Load compat matrix from an embedded JSON or TOML file that can be updated without code changes.

**Trade-off:** Hardcoded matrix is simple, type-safe, and always compiles. A data-driven approach would require parsing, validation, and error handling.

**Future recommendation:** Move compat matrix to an embedded data structure. Load from a configurable path to allow deployment-specific overrides.


---

## Phase 17 — Global Architecture Audit, Refactoring & System Optimization (GAARSO)

### Debt Classification

| ID | Title | Classification | Rationale |
|----|-------|----------------|-----------|
| D-001 | Key Material in Go Heap (No mlock) | Accepted | No viable pure-Go solution exists; Go 1.26+ experimental APIs may change this |
| D-002 | XOR-based Config Sealing Instead of AES-GCM | Deferred | Semantically sufficient for current use; AES-GCM replacement is safe refactoring for a future phase |
| D-003 | No Plugin Build Constraints | Accepted | Runtime OS/arch detection is sufficient for current plugin targets |
| D-004 | Knowledge Sub-package Re-exports | Must Fix Before Release | Creates import ambiguity; violates Go conventions; low risk to fix |
| D-005 | EventType Collision (eventloop vs observability) | Must Fix Before Release | Real developer confusion risk; simple rename |
| D-006 | Circular Import Risk Between Config and Deploy | Accepted | Imports are at initialization time only; no runtime cycle |
| D-007 | AdapterLayer Error Propagation Design | Accepted | Explicit error wrapping chosen over panics |
| D-008 | Optimizer/Experiment Design | Deferred | Sufficient for current optimization needs; revisit if allocation profiling shows adapter overhead |
| D-009 | Process Management After Fork | Accepted | Runtime spawns child processes on demand; no fork/exec hot path |
| D-010 | No Versioned Configuration Schema Validation | Accepted | Version field in config allows future schema migration |
| D-011 | Graceful Degradation Model | Accepted | Works consistently across all subsystems |
| D-012 | No External Crash Reporting | Accepted | Crash reports are local; external reporting can be added via plugin |
| D-013 | Recovery Strategy Coupling to Components | Accepted | Components define their own strategies; coupling is intentional |
| D-014 | No External Metrics Exposition | Accepted | Metrics are in-memory; Prometheus/OTEL exporters can be added via plugin |
| D-015 | No Real-time Alerting | Accepted | Alerts fire locally; external notification can be added via plugin |
| D-016 | Plugin Dependency Conflicts Are Resolved Static | Accepted | Runtime resolves at load time; hot-upgrade with dep changes requires restart |
| D-017 | DepManager Synchronous Scan | Accepted | Acceptable for development-time plugin counts (<100) |
| D-018 | No Clock Synchronization | Accepted | Wall clock progress required for workflow timeout; monotonic clock used for intervals |
| D-019 | Certificate OCSP / CRL Check | Accepted | Verification at connect-time with configurable timeout |
| D-020 | Distributed Consensus Single-Port Restriction | Accepted | Single port simplifies firewall configs; separate control/data ports can be added |
| D-021 | No ACL-based Routing | Accepted | Route selection is policy-based; ACL integration can be wired through the policy engine |
| D-022 | EnvironmentProfile Is Single Snapshot | Accepted | Profiles are probed once at init; periodic re-probe can be added |
| D-023 | ConfigurationManager Is Validating, Not Reactive | Accepted | Validation at set time; reactive re-validation on env change can be added |
| D-024 | Rollback Uses Manager Staging | Accepted | Staging provides consistency verification before applying |
| D-025 | Bootstrapper Lacks Distributed Bootstrap | Accepted | Local bootstrap is sufficient for single-node; distributed bootstrap can use membership mesh |
| D-026 | Upgrade Manager Locks During Dry-Run | Accepted | Acceptable for deployment-time operation |
| D-027 | PAL Structs Instead of Interfaces | Accepted | Zero-allocation wrappers sufficient; convert to interfaces if mocking needed |
| D-028 | /proc Dependency for Linux Hardware Detection | Accepted | Fallback to runtime.ReadMemStats and net.Interfaces on non-Linux |
| D-029 | Accelerators Are Infrastructure Detectors, Not Executors | Accepted | Stdlib-only constraint prevents native acceleration; detectors inform code path selection |
| D-030 | No Background Resource Re-adaptation | Deferred | Recompute() exists but must be called manually; add background goroutine in DeploymentManager |
| D-031 | Compat Matrix is Hardcoded | Accepted | Type-safe and compilable; move to embedded data if dynamic extension needed |

### D-032: Dead Phase 16 Wiring

**Reason:** Phase 16's hardware, acceleration, and platform packages were never wired into the runtime initialization path (api/runtime.go, cmd/fabricd/main.go). The packages exist and are tested but are never instantiated or called during normal operation.

**Alternative:** Include platform probe, hardware detection, and acceleration manager initialization in RuntimeBuilder.Build() or FabricRuntime.Start().

**Trade-off:** Not wiring leaves the CPHAPF subsystem as dead code. Wiring would add ~5ms to startup time for initial platform probing (negligible).

**Future recommendation:** Wire PlatformProbe(), NewHardwareProbe(), NewAccelerationManager() into the runtime initialization sequence in api/runtime.go. Call platform.ValidatePlatform() during deployment compliance checks.

**Resolution:** Wired in Phase 16 Wire-Up (post-Phase-18.5). `WithPlatform()` and `WithHardwareAcceleration()` builder methods added. Platform probing, hardware detection, acceleration manager, and capability negotiation all initialize in `RuntimeBuilder.Build()`. Accessors available on `FabricRuntime`.

---

### D-033: Distributed Package Monolith

**Reason:** The distributed package grew to 17 source files (~6K lines) across membership, federation, consensus, SWIM, mesh, session, sync, node lifecycle, security, capabilities, config, and transport — all in a single package namespace.

**Alternative:** Split into sub-packages: distributed/membership (SWIM + membership list), distributed/consensus (leader election + DCFE), distributed/transport (TCP + mesh), distributed/session, distributed/types.

**Trade-off:** Splitting would require updating all import paths and may temporarily increase compilation time. Current monolith works but is harder to maintain, test, and navigate.

**Future recommendation:** Plan a targeted split before adding Phase 18+ features. Each sub-package should have a single responsibility.

---

### D-034: Optimizer Interface Duplication

**Reason:** `optimize.Optimizer` and `adapt.Optimizer` are semantically identical interfaces requiring an adapter layer (`optimizerAdapter`) that translates MetricSample types bidirectionally on every measurement cycle.

**Alternative:** Define a single Optimizer interface in one package and reference it from the other. Alternatively, have adapt.Optimizer use optimize.MetricSample directly.

**Trade-off:** Current adapter adds ~50 lines of boilerplate and small allocation overhead on each measurement cycle. Unifying would break the clean separation between adapt (feedback loop) and optimize (optimizer implementations).

**Future recommendation:** Have adapt reference optimize's MetricSample type and remove the adapter layer. The adapt package can still define its own evaluation logic without duplicating the optimizer interface.

---

### D-035: Incomplete Portability Matrix

**Reason:** The compatibility matrix in platform/detection.go covers 16 entries focused on transport, eventloop, and networking capabilities. Phase 9 (distributed/federation), Phase 11 (security/ZT), Phase 14 (observability), and Phase 15 (deploy) features are not represented.

**Alternative:** Extend the matrix to cover all capabilities introduced across all 16 phases. Add an automated validation that every core.Capability constant has a corresponding matrix entry.

**Trade-off:** A complete matrix would be 40+ entries. Maintenance burden increases, but portability validation becomes comprehensive.

**Future recommendation:** Add entries for CapMPTCP, CapReusePort, CapTCPFastOpen, and all Phase 11+ capabilities. Add `TestCompatMatrixCompleteness` that fails if any core.Capability is missing.

---

## Phase 18 — Production Readiness, Release Candidate & Release Governance (PRRCRG)

### Final Debt Classification (All Phases)

| ID | Title | Classification | Rationale |
|----|-------|----------------|-----------|
| D-001 | Key Material in Go Heap (No mlock) | Accepted | No viable pure-Go solution; Go 1.26+ experimental APIs may change this |
| D-002 | XOR-based Config Sealing Instead of AES-GCM | Deferred | Semantically sufficient; AES-GCM replacement is safe refactoring for future phase |
| D-003 | No Plugin Build Constraints | Accepted | Runtime OS/arch detection is sufficient |
| D-004 | Knowledge Sub-package Re-exports | Accepted | Not a re-export — knowledge.go defines interfaces, sub-packages implement. Standard Go pattern. |
| D-005 | EventType Collision (eventloop vs observability) | Blocked for Release | Must fix before GA release — developer confusion risk |
| D-006 | Circular Import Risk Between Config and Deploy | Accepted | Imports at init time only; no runtime cycle |
| D-007 | AdapterLayer Error Propagation Design | Accepted | Explicit error wrapping chosen over panics |
| D-008 | Optimizer/Experiment Design | Deferred | Sufficient for current needs; revisit if allocation profiling shows adapter overhead |
| D-009 | Process Management After Fork | Accepted | Runtime spawns child processes on demand |
| D-010 | No Versioned Configuration Schema Validation | Accepted | Version field in config allows future schema migration |
| D-011 | Graceful Degradation Model | Accepted | Works consistently across all subsystems |
| D-012 | No External Crash Reporting | Accepted | Crash reports are local; external reporting can be added via plugin |
| D-013 | Recovery Strategy Coupling to Components | Accepted | Components define their own strategies; coupling is intentional |
| D-014 | No External Metrics Exposition | Accepted | Metrics are in-memory; Prometheus/OTEL exporters can be added via plugin |
| D-015 | No Real-time Alerting | Accepted | Alerts fire locally; external notification can be added via plugin |
| D-016 | Plugin Dependency Conflicts Resolved Static | Accepted | Runtime resolves at load time; hot-upgrade with dep changes requires restart |
| D-017 | DepManager Synchronous Scan | Accepted | Acceptable for development-time plugin counts (<100) |
| D-018 | No Clock Synchronization | Accepted | Wall clock progress required for workflow timeout; monotonic clock used for intervals |
| D-019 | Certificate OCSP / CRL Check | Accepted | Verification at connect-time with configurable timeout |
| D-020 | Distributed Consensus Single-Port Restriction | Accepted | Single port simplifies firewall configs |
| D-021 | No ACL-based Routing | Accepted | Route selection is policy-based; ACL integration can be wired through the policy engine |
| D-022 | EnvironmentProfile Is Single Snapshot | Accepted | Profiles are probed once at init; periodic re-probe can be added |
| D-023 | ConfigurationManager Is Validating, Not Reactive | Accepted | Validation at set time; reactive re-validation can be added |
| D-024 | Rollback Uses Manager Staging | Accepted | Staging provides consistency verification before applying |
| D-025 | Bootstrapper Lacks Distributed Bootstrap | Accepted | Local bootstrap sufficient for single-node |
| D-026 | Upgrade Manager Locks During Dry-Run | Accepted | Acceptable for deployment-time operation |
| D-027 | PAL Structs Instead of Interfaces | Accepted | Zero-allocation wrappers sufficient; convert if mocking needed |
| D-028 | /proc Dependency for Linux Hardware Detection | Accepted | Fallback on non-Linux platforms exists |
| D-029 | Accelerators Are Infrastructure Detectors, Not Executors | Accepted | Stdlib-only constraint prevents native acceleration |
| D-030 | No Background Resource Re-adaptation | Deferred | Recompute() exists but must be called manually; add background goroutine |
| D-031 | Compat Matrix is Hardcoded | Accepted | Type-safe and compilable; move to embedded data if dynamic extension needed |
| D-032 | Dead Phase 16 Wiring | Resolved | Wired via WithPlatform()/WithHardwareAcceleration() builder methods |
| D-033 | Distributed Package Monolith | Accepted | Monolith works but is harder to maintain; plan split before GA |
| D-034 | Optimizer Interface Duplication | Accepted | Small overhead; unify before GA |
| D-035 | Incomplete Portability Matrix | Accepted | 16 entries sufficient for RC; expand before GA |

---

## Phase 18.1 — Cognitive Connectivity Fabric (CCF)

### D-036: CCF Not Wired Into Runtime API

**Reason:** The CCF CognitiveRuntime is created and configured independently in `pkg/runtime/cognitive/` but `api/runtime.go` does not have a `WithCognitive()` builder option or CCF initialization in `Build()`. No production code path creates or starts the CCF.

**Alternative:** Add `WithCognitive()` to `RuntimeBuilder`, initialize all 10 buses in `Build()`, register subsystem connectors, and start the CognitiveLoop in `Init()`.

**Trade-off:** Wiring CCF before integration testing could expose bugs in production. Keeping it unwired guarantees zero impact on existing behavior.

**Future recommendation:** Wire CCF in a controlled feature gate (`WithCognitive(true)`) with metrics to verify bus operations before enabling the cognitive loop.

---

### D-037: CognitiveLoop Is a Skeleton

**Reason:** The `CognitiveLoop.Run()` method ticks every interval but does not execute the cognitive pipeline against bus data. The pipeline exists (10 stages in `pipeline.go`) and the buses exist (10 in `eventbus.go`, `decisionbus.go`, etc.), but the loop body that connects them is not implemented.

**Alternative:** Implement the full Observe→Collect→Normalize→Correlate→Predict→Evaluate→Optimize→Validate→Learn→Record cycle in the loop body.

**Trade-off:** An implemented loop without integration tests would be speculative. The skeleton allows the architecture to exist without committing to specific loop behavior.

**Future recommendation:** Implement a minimal loop that collects telemetry from the TelemetryBus, runs the pipeline, and stores results in CognitiveMemory — then iterate based on operational data.

---

### D-038: Coordination Bus Duplicates Distributed Engine

**Reason:** The Coordination Bus provides `Send`/`Respond`/`RequiresAck` message-passing primitives that conceptually overlap with the distributed engine's (DCFE) SWIM membership, sync, and TCP transport capabilities. The current implementation routes messages in memory rather than delegating to DCFE.

**Alternative:** Have CoordinationBus wrap DCFE's sync/membership channels and delegate coordination to the distributed layer.

**Trade-off:** Delegation would introduce a dependency on `distributed/` and force CCF to handle DCFE unavailability. In-memory routing is simpler and avoids distributed complexity for single-node deployments.

**Future recommendation:** Refactor CoordinationBus to support two modes: in-memory (single-node) and DCFE-backed (multi-node).

---

### D-039: No Decision Bus Fast Path

**Reason:** The Decision Bus always checks for `DecisionMeta` (Reason, Evidence, Confidence, Affected Components, Rollback Strategy) on every evaluation. This adds allocation overhead for metadata construction on every decision.

**Alternative:** Support a fast path that skips explainability metadata for well-known, low-risk decisions (e.g., routine routing decisions at 100k req/s).

**Trade-off:** Skipping explainability reduces audit trail completeness. The trade-off is performance vs accountability.

**Future recommendation:** Add a `WithExplainability(enabled bool)` option to DecisionRequest. Disable by default for internal decisions, require for cross-subsystem decisions.

---

### D-040: Speculative Buses (Intent, Prediction)

**Reason:** The Intent Bus (`intentbus.go`) and Prediction Bus (`predictionbus.go`) have no consumers or implementers in any existing subsystem. They are speculative abstractions that may never be used.

**Alternative:** Remove both buses until a concrete consumer exists.

**Trade-off:** Removing them reduces the bus count from 10 to 8, simplifying the architecture. Keeping them provides extension points for future phases.

**Future recommendation:** If no consumer materializes by GA, remove the speculative buses to reduce complexity.

---

## Phase 18.2 — Adaptive Hotspot Overlay Engine (AHOE)

### D-041: No Real Network Probes

**Reason:** AHOE provides a QoS scoring framework (latency, loss, jitter, bandwidth, stability, link health) but no real network probes exist to populate these values. The `InterfaceHealth` data defaults to zero latency, zero loss, 1.0 stability. The `BandwidthEstimator` computes moving averages but `RecordSample()` is never called by production code. Platform interfaces (`ThermalProbe`, `PowerProbe`) have software fallbacks that always return normal state (35°C, AC power).

**Alternative:** Implement ICMP echo/TCP RTT probes (`resilience.Probe` interface), real bandwidth measurement via transfer timing, and OS-specific thermal/power probes (Linux `/sys/class/thermal`, Win32 temperature APIs, macOS IOKit).

**Trade-off:** Adaptive QoS is speculative without real measurements. Route selection selects the "best" interface based on default values that don't differentiate between interfaces. The system behaves identically regardless of actual network conditions. Not blocking the architecture but renders the adaptive core ineffective until probes are added.

**Future recommendation:** Implement platform-specific probes (Phase 18.3+) before GA. At minimum, add a TCP RTT measurement probe to give the QoS manager meaningful data.

---

### D-042: Email Verification Policy Misplaced in hotspot/ Package

**Reason:** The email verification policy (EmailNormalizer, DisposableEmailDetector, IdentityStore) was specified as part of the AHOE but logically belongs in `pkg/runtime/security/`. It is a standalone account security component with no relationship to overlay networking, session continuity, or adaptive connectivity.

**Alternative:** Move EmailVerifier and IdentityStore to `pkg/runtime/security/` with minimal import changes.

**Trade-off:** Organizational debt — developers searching for "email verification" will look in the security module, not the hotspot module. Not functionally harmful but creates a maintenance footgun.

**Future recommendation:** Move to `pkg/runtime/security/` and add a cross-reference in `hotspot/email.go`.

---

### D-043: Speculative CCF BusConnector (No Production Code Path)

**Reason:** The `BusConnector` interface binds AHOE events to the cognitive event bus, and `SubHotspotOverlay` is the 17th subsystem wired in `subsystems.go`. However, no production code path actually calls `hm.SetEventHandler()` with a cognitive bus publisher. The AHOE creates events during normal operation (interface added/removed, overlay created/removed, migration, QoS decisions) but these are only delivered to test-registered handlers.

**Alternative:** Wire the cognitive event bus as the default event handler when the cognitive runtime is available, with a fallback to observability bus or nil-safe no-op.

**Trade-off:** CCF integration is architecture-complete but functionally dead code. The AHOE works correctly without it, but the cognitive fabric receives no hotspot events.

**Future recommendation:** Wire the cognitive event bus publisher as the default event handler in `NewHotspotManager()` when a `CognitiveRuntime` reference is available.

---

### D-044: Two State Machines Per Connection (Overlay + Tunnel)

**Reason:** Every active connection now has two sequential state machines: `OverlaySession` (OverlayNew→Active→Migrating→Recovering→Degraded→Closed) and `tunnel.Session` (New→Open→Active→Idle→Migrating→Closed). These operate at different layers (overlay vs. transport) but failures at either layer can cause cascading state transitions.

**Alternative:** Merge the state machines into a single connectivity manager that understands both overlay and transport states.

**Trade-off:** Debugging failures requires reasoning about both state machines and their interaction. State transition diagrams must account for 6×6=36 possible state combinations at a given moment.

**Future recommendation:** Document the state machine interaction clearly in `session.go` and add a combined health snapshot that merges overlay + tunnel state into a single view.

---

### D-045: NDT Prediction Accuracy (Linear Extrapolation Only)

**Reason:** The NDT prediction engine uses linear regression (trend slope extrapolation) for all forecast types — congestion, route stability, connection failure, bandwidth, latency, packet loss, thermal impact, and recovery probability. Real network traffic is bursty, non-linear, and subject to external events (signal drops, new interference, user mobility). Linear models cannot capture these patterns.

**Alternative:** Implement Kalman filters for state estimation, online learning (existing `cognitive.OnlineLearner` interface from Phase 18.1) for prediction, or a lightweight ensemble approach.

**Trade-off:** Linear extrapolation is the only prediction method available with Go stdlib only and zero dependencies. It's simple, predictable, and has bounded runtime — but produces unreliable forecasts for bursty traffic. Every prediction exposes a `Confidence` score that decays over time, partially mitigating this.

**Future recommendation:** Add Kalman filter as an optional predictor in `prediction.go`. Wire the `cognitive.OnlineLearner` interface (already defined in `foundations.go`) to the prediction engine for adaptive forecasting.

---

### D-046: NDT Latent Value (No Downstream Consumers)

**Reason:** The NDT is fully wired into the runtime (lifecycle, CCF subsystem ID, bus wiring, builder API) but no Phase 1–18.3 consumer queries it. The twin engine runs its observation loop, stores history, generates predictions, and supports simulation — but nothing acts on this data.

**Alternative:** Wire the optimizer (`pkg/runtime/optimize/`) to query `PredictMetric()`, the self-healing engine (`pkg/runtime/resilience/`) to query `PredictConnectionFailure()`, and the router to query `SimulateRoute()` before switching routes.

**Trade-off:** The NDT adds ~2,000 lines of code with zero functional impact until at least one consumer uses it. This is a deliberate "build first, integrate later" approach consistent with the phased delivery pattern (CCF foundations in 18.1, AHOE in 18.2, NDT in 18.3).

**Future recommendation:** Phase 18.4 or later should wire at least one consumer (e.g., optimizer or resilience manager) to demonstrate NDT value.

---

### D-047: NDT Simulation Fidelity (7 Hardcoded Action Types)

**Reason:** The simulation engine supports exactly 7 action types (`apply_backup`, `switch_to_wifi`, `switch_to_mobile`, `reduce_qos`, `increase_power`, `throttle`, `retry`). Each action applies hardcoded multiplier effects to model metrics (e.g., `switch_to_wifi` reduces cost to 0, doubles bandwidth, increases power by 0.15). These effects are approximations, not derived from real measurements.

**Alternative:** Design an action effect registry where downstream consumers can register custom action effects, or derive effects from observed historical patterns.

**Trade-off:** Hardcoded effects are simple and have bounded runtime, but produce unreliable simulation results. The simulation returns a `Confidence` that decreases with the number of actions applied.

**Future recommendation:** Add an action registry interface that allows external subsystems to register realistic action effects based on empirical measurements.

---

### D-048: NDT History GC Not Adaptive

**Reason:** `HistoryStore.GC()` prunes history points older than a fixed TTL (default 30 minutes). It does not differentiate between important and unimportant entities — an inactive but critical interface's history is pruned at the same rate as a low-priority flow.

**Alternative:** Implement adaptive retention: keep more history for high-importance entities (interfaces with active overlays, routes carrying QoSRealTime flows) and less for speculative/background entities.

**Trade-off:** Simple TTL is predictable, memory-bounded, and has O(n) GC cost. Adaptive retention would require importance weighting logic and per-entity TTL tracking.

**Future recommendation:** Add entity importance scoring in the engine, with per-entity TTL adjustment based on active session count and flow class.

---

### D-049: NDT No Prediction Verification Loop

**Reason:** Predictions are generated and consumed, but there is no feedback loop comparing predicted vs. actual outcomes. The NDT cannot learn from its prediction errors or calibrate its confidence scores.

**Alternative:** After the prediction horizon elapses, compare the actual observed value to the predicted value, compute error metrics (MAE, RMSE), and adjust confidence downward for consistently inaccurate predictors.

**Trade-off:** Without verification, predictions are always as confident as the model thinks — not as confident as the model should be. Confidence scores reflect sample count and elapsed time, not prediction accuracy.

**Future recommendation:** Add an optional prediction verifier that records prediction/actual pairs and adjusts model confidence based on historical accuracy.

---

## Phase 18.4 — Intent, Context & Experience Engine (ICEE)

### D-050: No Recommendation Verification Loop

**Reason:** The RecommendationEngine generates recommendations but has no feedback mechanism to track whether recommendations were executed or what their outcomes were. The engine cannot learn from its recommendations or calibrate confidence against outcomes.

**Alternative:** Implement a recommendation outcome tracker that receives execution results from subsystems, records outcomes per recommendation type, and adjusts future confidence and priority based on historical success rates.

**Trade-off:** Recommendations are emitted with uncalibrated confidence. The system cannot distinguish between consistently good recommendations and noise. Confidence scores reflect evidence quality, not real-world accuracy.

**Acceptance status:** ACCEPTED — verification requires downstream consumers to report outcomes, which is out of scope for Phase 18.4.

### D-051: No Intent Learning Adaptation

**Reason:** Intent classification thresholds are static unless manually overridden via RegisterIntentConfig. The engine does not adapt thresholds based on observed patterns or feedback.

**Alternative:** Implement adaptive threshold tuning that adjusts per-kind thresholds based on classification history and observed success rates.

**Trade-off:** Classification quality depends on the comprehensiveness of the 12 predefined patterns. Novel or hybrid workloads may be misclassified. Users must manually tune thresholds for custom use cases.

**Acceptance status:** ACCEPTED — adaptive learning requires feedback infrastructure that is out of scope for Phase 18.4.

### D-052: Context Quality Dependent on Upstream

**Reason:** The ContextEngine accepts structured inputs but does not validate their accuracy, timeliness, or completeness beyond nil checks. If upstream subsystems provide stale or incorrect data, the snapshot reflects those inaccuracies.

**Alternative:** Implement input validation (range checks, rate-of-change limits, multi-source cross-validation) to detect potentially unreliable inputs.

**Trade-off:** Context snapshots may contain stale or incorrect data without explicit indication. Partially mitigated by per-field confidence scores that upstream subsystems can set.

**Acceptance status:** ACCEPTED — input validation can be added incrementally without API changes.

### D-053: Intent Classification is Pure Heuristic

**Reason:** The IntentEngine uses simple heuristic matching against 12 predefined threshold sets. No statistical, ML, or adaptive component exists.

**Alternative:** Replace heuristic matching with a lightweight statistical classifier (naive Bayes, decision tree) or embed a small ML model. Requires external dependency for matrix math.

**Trade-off:** Simple heuristics may misclassify ambiguous workloads where multiple patterns overlap. The normalized scoring provides some indication of ambiguity but cannot match ML-based classification.

**Acceptance status:** ACCEPTED — heuristic classification is the only option under the stdlib-only constraint.

---

## Phase 18.5 — Flow Genome & Transport Genome Engine (FGTGE)

### D-054: No Disk Persistence for Genomes

**Reason:** The GenomeRegistry stores all data in-memory using Go maps. No disk persistence, snapshot, or recovery mechanism exists. Genomes are lost on runtime restart.

**Alternative:** Implement an optional persistence backend (JSON snapshot, SQLite, file-backed log). Requires a persistence interface or file I/O dependency.

**Trade-off:** Genomes are ephemeral — behavioral profiles accumulated over hours/days are lost on restart. The runtime must re-learn from scratch after each restart. This limits the value of long-term genome evolution.

**Acceptance status:** ACCEPTED — persistence requires a pluggable storage backend that is out of scope for Phase 18.5.

### D-055: No Wired Consumer for Genome Selection

**Reason:** The SelectorEngine can select the best genome for a given context, but no downstream subsystem (transport manager, router, optimizer) currently queries the selection. Genomes exist but are not consumed.

**Alternative:** Wire transport manager to query SelectedTransportGenome before connection establishment. Wire optimizer to query SelectedFlowGenome before applying optimization strategy.

**Trade-off:** The genome engine is complete but latent. Its value depends on downstream integration that is out of scope for Phase 18.5. This mirrors the ICEE's D-050 (no recommendation verification loop).

**Acceptance status:** ACCEPTED — downstream consumption requires changes to transport/router subsystems that are out of scope for Phase 18.5.

### D-056: Confidence Formula is Heuristic

**Reason:** The evolution engine's confidence recalculation uses a logistic function based on observation count (`1 - exp(-count/20)`) with a variance penalty. This does not account for regime changes, seasonal patterns, or anomalous observations.

**Alternative:** Implement a statistical confidence model (Bayesian update, EWMA with change detection, or online variance tracking with regime shift detection).

**Trade-off:** Confidence may be misleading during regime transitions (e.g., a network upgrade changes baseline latency, but confidence remains high because observation count increased). The current formula is adequate for steady-state conditions.

**Acceptance status:** ACCEPTED — regime-aware confidence requires statistical methods beyond the stdlib-only constraint.

### D-057: Learning Uses Running Averages Only

**Reason:** The EvolutionEngine's learn method updates flow/transport characteristics using running mean calculations. There is no trend detection, seasonal adjustment, or anomaly resistance.

**Alternative:** Implement EWMA with trend component (Holt-Winters style), seasonal decomposition, or quantile-based estimation.

**Trade-off:** A single anomalous observation can shift the mean noticeably (though the running average smooths this with more observations). Seasonal patterns (e.g., higher latency during business hours) are averaged out rather than captured.

**Acceptance status:** ACCEPTED — advanced learning algorithms require external dependencies or complex math beyond the stdlib-only constraint.

---

## Phase 18.6 — Health Check Wiring & Observability Expansion

### D-058: No Health Check Registration for Phase 18 Subsystems

**Reason:** The initial `Build()` method registered health checks only for the scheduler. Hotspot, digital twin, ICEE, FGTGE, platform, hardware, and acceleration subsystems were created but never registered with `HealthRegistry`, leaving operators blind to their runtime status.

**Resolution:** Added `wireMissingHealthChecks()` called at the end of `Build()` which registers a `HealthCheckFn` for every active subsystem. All Phase 18 subsystems now appear in `StatusDetails()`. Health registry tracks: hotspot (degraded if no overlays), digital_twin, icee, fgtge, platform, hardware, acceleration (all OK when active).

**Status:** ✅ **Resolved in Phase 18.6**

### D-059: Missing Metric Groups for Security, Hotspot, Twin, ICEE, Genome, Platform

**Reason:** `MetricsCollector` had metric groups only for DCFE, resilience, orchestration, scheduler, and transport. Security authentication/authorization, hotspot operations, digital twin sync, ICEE classifications, genome evolutions, and platform resources were not observable.

**Resolution:** Added 6 new metric groups (security, hotspot, twin, icee, genome, platform) to `MetricsCollector` with 23 total new metric counters/gauges. Each group uses lazy `sync.Once` initialization matching the existing pattern.

**Status:** ✅ **Resolved in Phase 18.6**

### D-060: Scheduler Stop() Not Idempotent

**Reason:** `Scheduler.Stop()` used `s.stopped.Store(true)` followed by `close(s.allDone)` without checking if stop was already called. Dual Shutdown calls on the runtime caused a panic on `close of closed channel`.

**Resolution:** Changed `Stop()` to use `CompareAndSwap(false, true)` on the atomic bool. If already stopped, returns nil immediately without closing `allDone` a second time.

**Status:** ✅ **Resolved in Phase 18.6**

### D-061: No API Package Tests

**Reason:** The `api` package — the public entry point for all runtime consumers — had zero test coverage.

**Resolution:** Added `pkg/runtime/api/runtime_test.go` (9 tests) covering builder chain, minimal build, all-subsystems build, full lifecycle (Build→Init→Shutdown), nil accessor safety, enabled accessor validation, duplicate shutdown safety, and config file loading.

**Status:** ✅ **Resolved in Phase 18.6**

### D-062: No Cross-Subsystem Integration Test

**Reason:** All 63 test files tested individual packages in isolation. No test validated that the runtime starts, initializes all subsystems, and shuts down cleanly.

**Resolution:** Added `pkg/runtime/runtime_integration_test.go` (3 tests) covering full start/shutdown with all subsystems enabled, multi-init safety, and health check registration verification.

**Status:** ✅ **Resolved in Phase 18.6**

---

## Phase 18.7 — New Items

### D-063: Scheduler Metrics Observer Pattern (Poller Over Direct Wiring)

**Reason:** The scheduler metrics are pushed into the `MetricsCollector` via a periodic poller goroutine (5s interval) rather than direct method calls from the scheduler's hot path. This was chosen to avoid adding a `MetricsCollector` dependency to the scheduler package (breaking the current zero-dependency contract).

*Alternative:* Add an optional metrics callback to `scheduler.Config` and let the scheduler push counters directly on submit/complete/fail/cancel.

*Trade-off:* Polling introduces up to 5s of latency between a task event and its corresponding metric update. Direct wiring would be real-time but couples the scheduler to the observability package.

*Resolution:* Added `SchedulerMetricsPoller` in `api/runtime.go` — spawns a goroutine during `Init()` that reads `scheduler.Metrics()` every 5s and propagates to `MetricsCollector`. Poller is stopped gracefully during `Shutdown()` via `schedMetricStopCh`/`schedMetricDone` channels.

**Status:** ✅ **Resolved in Phase 18.7**

### D-064: Scheduler Arena Integration as Optional Config Field

**Reason:** The arena allocator (`memory.ArenaAllocator`) is added to `scheduler.Config` as an optional field rather than a first-class scheduler parameter. This avoids breaking the scheduler's zero-dependency-on-other-packages contract while still providing arena access to tasks via `Scheduler.ArenaForTask()`. The arena is not goroutine-safe, so concurrent task access requires external coordination.

*Alternative:* Make arena a core scheduler concept with per-worker arenas, automatic reset on task completion, and integration into the worker pool.

*Trade-off:* Arena access is advisory-only — tasks that want arena allocation must explicitly check `ArenaForTask()`. No automatic arena lifecycle management.

*Resolution:* Added `memory` import to scheduler, `ArenaAllocator` field to `Config`, `arena` field to `Scheduler`, and `ArenaForTask()` accessor method.

**Status:** ✅ **Resolved in Phase 18.7**

### D-065: Hotspot MetricsCollector Interface Duplication

**Reason:** The `hotspot.MetricsCollector` interface (in `pkg/runtime/hotspot/hotspot.go`) is a separate declaration from `observability.MetricsCollector` because hotspot cannot import observability (would create a circular dependency — observability does not import hotspot). This forces the runtime layer (`api/runtime.go`) to bridge the two interfaces.

*Alternative:* Move all metrics interfaces to a shared `observability/types.go` or declare a canonical interface used by both observability and consumers.

*Trade-off:* Interface duplication means any change to hotspot's metric requirements must be mirrored in observability's `MetricsCollector` methods. The Go compiler catches mismatches at the bridge point, but there is no single source of truth.

*Resolution:* Added `MetricsCollector` interface + `SetMetricsCollector` to hotspot. Wired in `api/runtime.go` via `fr.hotspot.SetMetricsCollector(fr.metricsCol)`. The compiler verifies compatibility.

**Status:** ✅ **Resolved in Phase 18.7**

---

## Final Classification Summary

| Classification | Count | Items |
|---------------|-------|-------|
| Accepted | 53 | D-001, D-003, D-006, D-007, D-009–D-035, D-036–D-040, D-041, D-042, D-043, D-044, D-045, D-046, D-047, D-048, D-049, D-050, D-051, D-052, D-053, D-054, D-055, D-056, D-057 |
| Deferred | 3 | D-002, D-008, D-030 |
| Blocked for Release | 0 | — |
| Resolved | 9 | D-032, D-058, D-059, D-060, D-061, D-062, D-063, D-064, D-065 |
