# Compliance Review

This document reviews alignment with relevant standards, RFCs, security best practices, and licensing obligations.

---

## RFC Compliance

| RFC | Title | FCTR Alignment | Status |
|-----|-------|---------------|--------|
| RFC 2119 | Key words for use in RFCs (MUST, SHOULD, MAY) | Not used in codebase — recommendation for documentation | ⚠️ Not aligned |
| RFC 3986 | Uniform Resource Identifier (URI) | Not directly used | ✅ N/A |
| RFC 4122 | UUID URN Namespace | Not used | ⚠️ No UUID generation |
| RFC 5280 | Internet X.509 Public Key Infrastructure | `pkg/runtime/security/certmanager.go` issues X.509 certificates | ✅ Implemented |
| RFC 5424 | Syslog Protocol | Structured logging but no syslog format | ⚠️ Not aligned |
| RFC 6125 | DNS-Based Service Identity in TLS | TLS 1.3 wrapper | ✅ Supported |
| RFC 8446 | TLS 1.3 Protocol | `pkg/runtime/transport/tls/` implements TLS 1.3 | ✅ Implemented |
| RFC 7519 | JSON Web Token (JWT) | `pkg/runtime/security/token.go` uses JWT-like tokens | ✅ Implemented |
| RFC 7922 | SWIM Membership Protocol | `pkg/runtime/distributed/membership_swim.go` | ✅ Implemented |

---

## Platform Standards

### Go Compatibility

| Standard | Status | Evidence |
|----------|--------|----------|
| Go 1.26 compatibility | ✅ | `go.mod` requires `go 1.26.3` |
| Go module support | ✅ | `go.mod` with module path |
| Go build tags for platforms | ⚠️ Partial | Used only for eventloop (epoll/kqueue/IOCP). Phase 16 uses runtime probes instead |
| Go doc comments | ⚠️ Partial | 19 of 28 packages have doc comments |
| Go test conventions | ✅ | All tests follow standard conventions |

### POSIX

| Standard | Status | Notes |
|----------|--------|-------|
| POSIX.1-2017 (IEEE 1003.1) | ⚠️ Partial | Platform abstraction layer covers subset. `/sys` parsing is Linux-specific |
| File permissions | ✅ | Standard Go os.FileMode |
| Signals (SIGINT, SIGTERM) | ✅ | Handled in cmd/fabricd/main.go |
| Unix domain sockets | ✅ | pkg/runtime/transport/uds/ |
| Process management | ⚠️ Partial | No process creation/spawning (subprocess plugin RPC planned) |

### Windows

| Standard | Status | Notes |
|----------|--------|-------|
| Windows API conventions | ⚠️ Partial | IOCP stubs exist but empty. Subprocess RPC works |
| Windows services | ❌ Not implemented | No Windows Service integration |
| Windows ARM64 | ⚠️ Cross-compiled only | No runtime testing |

---

## Security Best Practices

### OWASP Top 10 (2021)

| OWASP Category | FCTR Coverage | Status |
|----------------|--------------|--------|
| A01: Broken Access Control | RBAC + ABAC engines | ✅ Covered |
| A02: Cryptographic Failures | TLS 1.3, AES-256-GCM, ChaCha20-Poly1305 | ✅ Covered |
| A03: Injection | No SQL/command injection surface | ✅ N/A (no external input parsers) |
| A04: Insecure Design | Threat model (22 scenarios) | ✅ Covered |
| A05: Security Misconfiguration | No config schema validation | ⚠️ Gap |
| A06: Vulnerable Components | No external dependencies | ✅ Mitigated |
| A07: Identification/Auth Failures | JWT, API keys, certificates | ✅ Covered |
| A08: Software/Data Integrity | No software update mechanism | ⚠️ Gap |
| A09: Security Logging Failures | Audit logging with levels | ⚠️ No log signing |
| A10: Server-Side Request Forgery | Minimal network exposure | ✅ Low risk |

### NIST 800-53 Controls (Relevant)

| Control | FCTR Coverage | Status |
|---------|--------------|--------|
| AC-2: Account Management | Identity provider | ✅ Partial |
| AC-3: Access Enforcement | RBAC + ABAC | ✅ |
| AC-6: Least Privilege | Plugin capability system | ✅ |
| AU-2: Audit Events | Audit log with event types | ✅ |
| AU-3: Audit Content | Structured audit entries | ✅ |
| AU-8: Time Stamps | Time-stamped events | ✅ |
| AU-11: Audit Record Retention | Retention manager | ✅ |
| IA-2: Identification/Auth | JWT, API keys, certs | ✅ |
| SC-8: Transmission Confidentiality | TLS 1.3 | ✅ |
| SC-12: Cryptographic Key Management | Key manager with rotation | ✅ |
| SC-13: Cryptographic Protection | AES-256-GCM, ChaCha20-Poly1305 | ✅ |
| SI-4: System Monitoring | Metrics collection, health checks | ✅ |
| SI-7: Software Integrity | No software integrity verification | ❌ Gap |
| SI-12: Information Handling | Data backup/restore | ✅ |

---

## Cryptographic Usage

| Algorithm | Use | FCTR Location | Standard Compliance | Status |
|-----------|-----|---------------|-------------------|--------|
| AES-256-GCM | Secret encryption | `pkg/runtime/security/keymanager.go` | FIPS 197, NIST SP 800-38D | ✅ |
| ChaCha20-Poly1305 | Alternative cipher | `pkg/runtime/security/keymanager.go` | RFC 8439 | ✅ |
| ECDSA P-256 | Certificate signing | `pkg/runtime/security/certmanager.go` | FIPS 186-4 | ✅ |
| TLS 1.3 | Transport security | `pkg/runtime/transport/tls/` | RFC 8446 | ✅ |
| SHA-256 | Checksums | `crypto/sha256` | FIPS 180-4 | ✅ |
| HMAC (planned) | Audit signing | `crypto/hmac` | FIPS 198-1 | 📋 Planned |

### Crypto Guidance Deviations

| Standard | Deviation | Risk | Justification |
|----------|-----------|------|---------------|
| Use of Go's `crypto/rand` for key generation | None | — | Go's crypto/rand is well-audited |
| No post-quantum algorithms | Not implemented | Long-term traffic can be recorded for future decryption | Quantum-safe ciphers not yet standardized |
| Self-signed CA by default | Not production best practice | Trust distribution challenge | Appropriate for development. Enterprise deployment should use external CA |

---

## Licensing

### Project License

The Fabric Cognitive Transport Runtime does not currently have a `LICENSE` file. The following license is recommended:

**Recommended:** MIT License — permissive, widely used in Go ecosystem, compatible with commercial use.

### Dependency Licensing

| Dependency | Type | License | Status |
|-----------|------|---------|--------|
| Go standard library | stdlib | BSD-style Go license | ✅ Compliant |
| No external dependencies | — | — | ✅ No third-party license obligations |

**Risk:** Zero — Go stdlib only means no external dependency licensing obligations.

### Source File Headers

Currently, no Go source files contain license headers or SPDX identifiers. Recommendation:

```go
// SPDX-License-Identifier: MIT
// Copyright (c) 2025 Fabric Contributors
```

---

## Configuration Standards

| Standard | FCTR Alignment | Status |
|----------|---------------|--------|
| TOML configuration format | `config.Manager` uses TOML | ✅ |
| Schema validation | None — unknown keys silently ignored | ⚠️ Gap |
| Config versioning | No config version field | ⚠️ Gap |
| Migration between versions | History tracking but no migration | ⚠️ Gap |
| Secret handling | `${env:VAR}`, `${file:path}` at deploy-init | ✅ Partial |
| Secure defaults | Sensible defaults in core/types.go | ✅ |

---

## Logging & Audit Standards

| Standard | FCTR Alignment | Status |
|----------|---------------|--------|
| Structured logging | Key-value pairs via `observability.Logger` | ✅ |
| Log levels (DEBUG/INFO/WARN/ERROR/FATAL) | Defined in `core/types.go` | ✅ |
| Audit event types | Categorized in `security/audit.go` | ✅ |
| Audit retention | Retention manager with configurable limits | ✅ |
| Audit signing | Not implemented | ❌ Gap |
| Syslog format (RFC 5424) | Not implemented | ⚠️ Not aligned |

---

## Compliance Summary

| Domain | Compliant | Partial | Gap |
|--------|-----------|---------|-----|
| RFC alignment | 4 | 3 | 1 (RFC 2119) |
| Platform standards | 4 | 5 | 1 (Windows services) |
| OWASP Top 10 | 6 | 2 | 2 (A05, A08) |
| NIST 800-53 | 11 | 1 | 1 (SI-7) |
| Cryptographic standards | 5 | 0 | 0 |
| Licensing | 1 | 0 | 1 (no LICENSE file) |
| Configuration standards | 2 | 2 | 2 (schema, versioning) |
| Logging & audit | 4 | 1 | 1 (audit signing) |

**Key Compliance Gaps (must fix before GA):**
1. No `LICENSE` file
2. No configuration schema validation
3. No audit event signing
4. No software integrity verification
5. No RFC 2119 key words in documentation
