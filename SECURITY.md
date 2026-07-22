# Security Policy

## Supported Versions

| Version | Supported |
|---------|-----------|
| 0.1.0-rc.x | ✅ Pre-release support |
| < 0.1.0 | ❌ Not supported |

## Reporting a Vulnerability

**Do not file a public issue for security vulnerabilities.**

Report security vulnerabilities by email to the security team. You should receive a response within 48 hours.

### What to Include

- Description of the vulnerability
- Steps to reproduce
- Potential impact
- Suggested mitigation (if known)
- Your contact information for follow-up

### Response Process

1. **Confirmation**: We acknowledge receipt within 48 hours
2. **Assessment**: We evaluate severity and impact within 5 business days
3. **Fix**: We develop and test a fix
4. **Release**: We release a patched version
5. **Disclosure**: We publish a security advisory after the fix is released

## Security Features

### Current Implementation

- **Zero Trust Engine** (`pkg/runtime/security/ztengine.go`): Policy-based access control with score evaluation
- **Identity Provider** (`pkg/runtime/security/identity.go`): Identity creation, verification, lifecycle management
- **Token Management** (`pkg/runtime/security/token.go`): JWT-based tokens with TTL and caching
- **API Key Management** (`pkg/runtime/security/keymanager.go`): Key generation, hashing, scopes
- **RBAC/ABAC** (`pkg/runtime/security/access.go`): Role-based and attribute-based access control
- **Audit Logging** (`pkg/runtime/security/audit.go`): Event-based audit trail with severity levels
- **Certificate Management** (`pkg/runtime/security/certmanager.go`): Self-signed CA, cert issuance
- **Threat Model** (`pkg/runtime/security/threatmodel.go`): 22 documented threat scenarios with MITRE ATT&CK mappings
- **Plugin Sandbox** (`pkg/runtime/plugin/sandbox.go`): Resource limits, timeout enforcement, panic recovery

### Known Limitations (GA Target)

1. **Plugin isolation**: In-process plugins have no sandbox — use subprocess mode for untrusted plugins
2. **Audit event signing**: Audit entries are not cryptographically signed
3. **Runtime secrets management**: Secrets resolved at deploy-init, cached in memory without encryption
4. **Rate limiting**: Control plane API has no built-in rate limiting
5. **Configuration validation**: No schema validation — invalid config keys silently ignored

See [RELEASE_GATES.md](./RELEASE_GATES.md) (Gate 3: Security) and [PRODUCTION_RISK_REGISTER.md](./PRODUCTION_RISK_REGISTER.md) (R-001, R-004, R-005, R-013) for detailed risk assessments.

## Encryption Standards

| Algorithm | Use Case | Status |
|-----------|----------|--------|
| AES-256-GCM | Secret key encryption | ✅ Implemented |
| ChaCha20-Poly1305 | Alternative cipher | ✅ Implemented |
| ECDSA P-256 | Certificate signing | ✅ Implemented |
| TLS 1.3 | Transport security | ✅ Implemented |
| HMAC-SHA256 | Planned for audit signing | 📋 Planned |
| Argon2id | API key hashing (planned) | 📋 Planned |

## Vulnerability Disclosure

We follow coordinated disclosure. After a fix is released:

1. **Patch release**: Security fix is published in a new version
2. **Advisory**: Security advisory published detailing the vulnerability, impact, and mitigation
3. **Credit**: Reporter credited (if desired)
