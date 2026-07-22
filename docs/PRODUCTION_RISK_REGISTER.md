# FCTR Production Risk Register

> **Consolidated from:** report.md (52 findings FCTR-001–148), Architecture_Debt.md (35 items D-001–035), threatmodel.go (22 entries), RELEASE_GATES.md (3 FAIL, 5 CONDITIONAL PASS)  
> **Severity:** Likelihood × Impact (1–25)  
> **As-of:** Phase 18 Audit

---

## Critical Risks (Severity 16–25)

| ID | Description | L | I | S | Mitigation | Owner | Rollback Strategy | Residual Risk |
|----|-------------|---|---|---|------------|-------|-------------------|---------------|
| R-001 | **Plugin isolation — in-process plugins provide zero sandbox** — a crash or malicious plugin takes down the entire runtime. Windows subprocess path has IPC overhead. | 4 | 5 | 20 | Use subprocess RPC for untrusted plugins by default (Windows path). In-process loading requires explicit opt-in with capability declaration. Phase 19+ to add Wasm-based isolation. | Plugin | Revert to in-process only by removing subprocess config option | Subprocess RPC adds 50-200µs per call. No memory isolation within subprocess. |
| R-002 | **Phase 16 hardware/acceleration packages are dead code** — the entire CPHAPF subsystem (`hardware/`, `acceleration/`, `platform/` partially) is never wired into `api/runtime.go` or `cmd/fabricd/main.go`. Hardware detection and acceleration never activate. | 5 | 4 | 20 | Wire platform probe and acceleration manager into RuntimeBuilder.Build() and FabricRuntime.Init() in Phase 18+ (beyond current scope). Document as known limitation until wired. | Architecture | Revert wiring commit — zero risk as no code depends on it | Phase 16 represents ~3,200 lines of dead code. Memory overhead: negligible. Developer confusion: moderate. |
| R-003 | **No schema validation for configuration** — unknown config keys silently ignored, missing required keys return zero values. A typo in fabric.toml causes silent misconfiguration. | 4 | 4 | 16 | Add schema validation to config.Manager (required keys, type constraints, value ranges). Document all valid keys in CONFIGURATION_GUIDE.md. | Config | Revert schema changes, restore permissive loading | Schema validation can be too strict for forward compatibility — maintain "unknown keys warn, not fail" policy. |
| R-004 | **No rate limiting on control plane REST API** — an attacker or misconfigured client can flood the API server with requests, causing DoS. | 3 | 5 | 15 | Add token bucket rate limiter to control.APIServer. Default 100 req/s per client IP with configurable burst. | Control | Disable rate limiting via config flag | Rate limiting may reject legitimate burst traffic. Tune thresholds in Phase 19 benchmarking. |
| R-005 | **No audit event signing** — audit log entries are not cryptographically signed. An attacker with filesystem access can modify audit logs without detection. | 3 | 5 | 15 | Add HMAC-SHA256 signature chain to audit log entries. Each entry includes prev_hash, making tampering detectable. | Security | Revert to unsigned logging | Key management for HMAC secret — rotate on compromise. Signature verification adds ~1µs per entry. |

---

## High Risks (Severity 10–15)

| ID | Description | L | I | S | Mitigation | Owner | Rollback Strategy | Residual Risk |
|----|-------------|---|---|---|------------|-------|-------------------|---------------|
| R-006 | **No Prometheus/OTel metrics exposition** — metrics are collected internally but not exposed in standard format. Operators cannot integrate with existing monitoring stacks. | 4 | 4 | 16 | Add HTTP /metrics endpoint to fabricd (Phase 19+). Support OpenTelemetry gRPC export. | Observability | Remove /metrics endpoint | Prometheus pull model requires operators to configure scraping. |
| R-007 | **EventType naming collision** — `eventloop.EventType` and `observability.EventType` are identically named but semantically incompatible. Developer confusion and potential misuse. | 4 | 3 | 12 | Rename `eventloop.EventType` to `eventloop.IOMask`. Add package-level warning comment. | Eventloop | Keep both types (fully-qualified usage works) | Breaking change for any code importing eventloop.EventType — detect via grep pre-migration. |
| R-008 | **No distributed tracing context propagation** — traces are local to process. Cannot debug cross-node request flows in distributed deployment. | 3 | 4 | 12 | Add W3C TraceContext propagation to transport/tunnel layers. Integrate with observability.TraceStore. | Observability/Transport | Disable trace propagation at build time | Trace header overhead on small messages. Sampling rate must be configurable. |
| R-009 | **Optimizer adapter metric copying** — `optimize.Optimizer` → `adapt.Optimizer` conversion copies MetricSample bidirectionally on every cycle, doubling allocations. | 3 | 3 | 9 | Merge the two Optimizer interfaces into one shared type. Remove adapter translation layer. | Optimize | Revert to adapter pattern | Breaking change for any code implementing the adapt.Optimizer interface. |
| R-010 | **Distributed package monolith** — 17 files, ~6K lines, no sub-packaging. Difficult to maintain, test, or reason about. | 4 | 3 | 12 | Split into: membership/, federation/, mesh/, leader/, session/ sub-packages. | Distributed | Keep monolith but add package-level documentation | Refactoring risk: 17 files, 6 tests — each move must preserve import paths and behavior. |
| R-011 | **No integration test suite** — 63 test files all test individual packages. Cross-subsystem interactions are untested. | 4 | 4 | 16 | Create pkg/runtime/tests/ integration test package. Test key flows: scheduler→resilience→router, deploy→config→secrets, etc. | Testing | Remove integration tests (revert to unit-only) | Integration tests are slower and more fragile. Balance: ~50 integration tests, 5s timeout. |
| R-012 | **No configuration migration between versions** — config format changes have no migration path. Upgrading may silently drop or misinterpret configuration. | 3 | 3 | 9 | Add config version field to TOML, migration functions for each version delta, test all migration paths. | Config | Revert to single-version config | Versioned config requires maintaining migration code for all previous versions. |
| R-013 | **Secrets cached in memory as plain strings** — `${env:VAR}` and `${file:path}` secrets are resolved at deploy-init and stored in `map[string]string`. No encryption at rest in memory. | 4 | 3 | 12 | Store secrets in `[]byte` with explicit zeroing on shutdown. Add optional memguard for encrypted memory. | Security/Deploy | Revert to plain string storage | Core dump or memory inspection can still extract secrets. Mitigate with mloclocked pages. |
| R-014 | **No Hardened Build Configuration** — Go binaries built with default flags. No PIE, no stack hardening, no symbol stripping for release builds. | 3 | 4 | 12 | Add Makefile with release build flags: `-buildmode=pie -ldflags="-s -w -buildid="`. Strip debug symbols. | Build | Use debug build flags for development | Static linking of cgo libs can break PIE. Verify with `checksec --file=fabricd`. |

---

## Medium Risks (Severity 5–9)

| ID | Description | L | I | S | Mitigation | Owner | Rollback Strategy | Residual Risk |
|----|-------------|---|---|---|------------|-------|-------------------|---------------|
| R-015 | **Scheduler global queue mutex contention** — external task submissions go through a single `sync.Mutex` priority queue. Under 100K+ tasks/sec, contention adds 5-20% CPU. | 3 | 3 | 9 | Implement sharded global queue (already exists as `ShardStats()` interface — use it). | Scheduler | Revert to single global queue | Sharded queue loses strict global priority ordering. Acceptable for most workloads. |
| R-016 | **EventRetention ring buffer overflow** — per-type tracking with 30+ event types under high throughput can overflow retention buffer. | 2 | 3 | 6 | Make ring buffer size configurable, add backpressure on overflow. | Observability | Increase default buffer size | Ring buffer drops oldest events — acceptable for monitoring, not for auditing. |
| R-017 | **Distributed mutex-based membership with 1000+ nodes** — current membership list uses mutex for all operations. At 1000+ nodes, SWIM protocol will cause measurable latency. | 2 | 4 | 8 | Profile membership operations at 100/500/1000 nodes. Consider lock-free membership list. | Distributed | Increase failure detector interval | 1000-node deployments are future concern — current scale is <100 nodes. |
| R-018 | **/sys-based hardware detection on future kernels** — platform/detection.go parses /sys filesystem paths that may change between kernel versions. | 3 | 2 | 6 | Add kernel version detection and path fallbacks. Document supported kernel versions in CONFIGURATION_GUIDE.md. | Platform | Parse kernel version and use known-good paths | New kernel versions may deprecate /sys paths. Mitigation: add integration tests for each supported kernel. |
| R-019 | **No TLS certificate rotation** — security/certmanager.go issues certificates but has no rotation mechanism. Expired certificates cause silent connection failures. | 2 | 4 | 8 | Add certificate rotation with configurable TTL and pre-expiry renewal. | Security | Disable automatic rotation, use manual renewal | Short TTLs increase CA load. TTL defaults: 30d, renew at 25d. |
| R-020 | **DiagnosticsEngine limited capacity** — max 50 entries, no persistence. Diagnostics data is lost on restart. | 2 | 3 | 6 | Make capacity configurable (default 500), add optional file-based persistence. | Observability | Increase in-memory capacity | Persistence adds disk I/O and privacy concerns (diagnostics may contain sensitive data). |
| R-021 | **No container image** — no Dockerfile, no container build. Deployment in containerized environments requires manual image creation. | 3 | 2 | 6 | Create multi-stage Dockerfile, publish to container registry. | Deploy | Use host installation instead | Container images add ~15MB to artifact size. Must scan for CVEs. |
| R-022 | **No CI/CD pipeline** — no GitHub Actions, no automated tests on push, no release automation. Manual process is error-prone. | 3 | 3 | 9 | Create GitHub Actions workflow for build/test/vet/release. Add goreleaser for release automation. | Build | Use manual release process | CI/CD config drift from local builds. Pin Go version in CI. |
| R-023 | **No go.sum file** — `go.sum` is missing. Builds are not reproducible and supply chain integrity is not verifiable. | 4 | 2 | 8 | Run `go mod tidy` to generate go.sum. Verify with `go mod verify`. | Build | Keep go.mod only (not recommended) | Missing go.sum means MITM on module downloads cannot be detected. |
| R-024 | **No license headers in source files** — no copyright or license notices in Go source files. Unclear licensing provenance. | 3 | 2 | 6 | Add license headers (MIT or Apache-2.0) to all source files. Add LICENSE file. | Legal | Use single LICENSE file with README reference | Header noise vs. clarity — use SPDX short form in headers. |
| R-025 | **9 packages lack doc comments** — api, capabilities, control, core, deploy, memory, observability, orchestration, router have no `// Package` doc comments. | 3 | 2 | 6 | Add `// Package` documentation comments to all packages. | Documentation | Add incrementally | `go doc` output is incomplete without package-level docs. |
| R-026 | **EventType 1000-1006 are registered in platform/observability.go but never emitted** — platform events are defined but the platform detection code never fires them. | 3 | 2 | 6 | Wire platform detection events into platform probe execution. | Platform | Keep event types defined but unemitted (preparation for Phase 18+ wiring) | Events exist in registry but never fire — misleading for operators monitoring event bus. |
| R-027 | **Knowledge re-export pattern** — knowledge.go imports 6 sub-packages and re-exports symbols. Fragile and violates Go best practices. | 2 | 2 | 4 | Restructure: consumers import sub-packages directly. Remove re-exports from knowledge.go facade. | Knowledge | Keep facade for backward compatibility | Breaking change for any code importing from knowledge.go facade. |
| R-028 | **ResourceAdaptiveConfig no background goroutine** — auto-tuning config is computed manually on recompute() but no periodic recomputation loop. | 2 | 2 | 4 | Add background goroutine with configurable interval (default 30s) to ResourceAdaptiveConfig. | Platform | Disable background recomputation | Background goroutine adds 1 goroutine + periodic syscall overhead. |
| R-029 | **No Windows ARM64 testing** — all testing on x86_64 Linux/Mac. ARM64-specific issues not caught. | 2 | 2 | 4 | Add ARM64 CI runner or cross-compilation check in CI. | Build | Defer ARM64 testing to Phase 19 | Go cross-compilation catches compilation errors but not runtime behavior. |
| R-030 | **Compatibility matrix incomplete** — only 16 entries covering platform features. Phase 1-15 features (transports, tunnels, plugins, deploy) not in matrix. | 3 | 2 | 6 | Expand compatibility matrix to cover all features from all phases. | Capabilities | Keep current matrix size | Full matrix is large (200+ entries). Prioritize by phase and severity. |

---

## Low Risks (Severity 1–4)

| ID | Description | L | I | S | Mitigation | Owner | Rollback Strategy | Residual Risk |
|----|-------------|---|---|---|------------|-------|-------------------|---------------|
| R-031 | **No CHANGELOG — release history untracked** | 2 | 2 | 4 | Create CHANGELOG.md with all 17 phases | Docs | Manual history reconstruction | Effort to reconstruct accurate history |
| R-032 | **No VERSION file** | 2 | 1 | 2 | Create VERSION file with semver | Build | Delete file | Version divergence from tag |
| R-033 | **grep of PII/credentials in source — one false positive** | 1 | 1 | 1 | None needed (deploy/config.go uses secret ref syntax, not embedded secrets) | — | — | No actual risk |
| R-034 | **No SUPPORT policy** | 2 | 2 | 4 | Create SUPPORT.md with response tiers | Docs | — | Users have no expectations |
| R-035 | **No CONTRIBUTING guide** | 2 | 2 | 4 | Create CONTRIBUTING.md | Docs | — | Community contribution friction |
| R-036 | **No ROADMAP** | 2 | 2 | 4 | Create ROADMAP.md from MASTER_PROMPT | Docs | — | Users can't see future direction |

---

## Risk Summary

| Severity | Count | Total R-IDs |
|----------|-------|-------------|
| Critical (16-25) | 5 | R-001–R-005 |
| High (10-15) | 9 | R-006–R-014 |
| Medium (5-9) | 16 | R-015–R-030 |
| Low (1-4) | 6 | R-031–R-036 |
| **Total** | **36** | R-001–R-036 |

**Top 5 risks to resolve before RC:**
1. R-002: Phase 16 dead wiring (tolerated for RC, must fix before GA)
2. R-011: No integration test suite (tolerated for RC, must fix before GA)
3. R-023: Missing go.sum (fix now — run `go mod tidy`)
4. R-025: 9 packages without doc comments (fix in Phase 18)
5. R-031/R-032: No VERSION/CHANGELOG (fix in Phase 18)
