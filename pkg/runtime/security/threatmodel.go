package security

// ──────────────────────────────────────────────
// ThreatModel — Formal STRIDE threat documentation
// ──────────────────────────────────────────────

// ThreatCategory classifies threats by STRIDE category.
type ThreatCategory int8

const (
	ThreatSpoofing              ThreatCategory = iota // Impersonation of identity
	ThreatTampering                                   // Unauthorized modification
	ThreatRepudiation                                 // Denying actions
	ThreatInformationDisclosure                       // Leaking data
	ThreatDenialOfService                             // Resource exhaustion
	ThreatPrivilegeEscalation                         // Unauthorized privilege gain
	ThreatSupplyChain                                 // Compromised dependencies
	ThreatPluginCompromise                            // Malicious plugin
	ThreatRuntimeCompromise                           // Runtime takeover
	ThreatConfigurationAttack                         // Exploiting config
	ThreatInsider                                     // Authorized user misuse
)

func (c ThreatCategory) String() string {
	switch c {
	case ThreatSpoofing:
		return "SPOOFING"
	case ThreatTampering:
		return "TAMPERING"
	case ThreatRepudiation:
		return "REPUDIATION"
	case ThreatInformationDisclosure:
		return "INFORMATION_DISCLOSURE"
	case ThreatDenialOfService:
		return "DENIAL_OF_SERVICE"
	case ThreatPrivilegeEscalation:
		return "PRIVILEGE_ESCALATION"
	case ThreatSupplyChain:
		return "SUPPLY_CHAIN"
	case ThreatPluginCompromise:
		return "PLUGIN_COMPROMISE"
	case ThreatRuntimeCompromise:
		return "RUNTIME_COMPROMISE"
	case ThreatConfigurationAttack:
		return "CONFIGURATION_ATTACK"
	case ThreatInsider:
		return "INSIDER"
	default:
		return "UNKNOWN"
	}
}

// ThreatSeverity rates the severity of a threat.
type ThreatSeverity int8

const (
	SeverityCritical ThreatSeverity = iota
	SeverityHigh
	SeverityMedium
	SeverityLow
	SeverityInfo
)

func (s ThreatSeverity) String() string {
	switch s {
	case SeverityCritical:
		return "CRITICAL"
	case SeverityHigh:
		return "HIGH"
	case SeverityMedium:
		return "MEDIUM"
	case SeverityLow:
		return "LOW"
	case SeverityInfo:
		return "INFO"
	default:
		return "UNKNOWN"
	}
}

// ThreatRecord documents a single threat and its mitigation.
type ThreatRecord struct {
	ID           string         `json:"id"`
	Category     ThreatCategory `json:"category"`
	Severity     ThreatSeverity `json:"severity"`
	Title        string         `json:"title"`
	Description  string         `json:"description"`
	Component    string         `json:"component"`
	AttackVector string         `json:"attack_vector"`
	Impact       string         `json:"impact"`
	Mitigation   string         `json:"mitigation"`
	Residual     string         `json:"residual_risk"`
}

// DocumentedThreats returns the formal threat model for Phase 11 STIZE.
func DocumentedThreats() []ThreatRecord {
	return []ThreatRecord{
		// ── SPOOFING ──
		{
			ID: "T-001", Category: ThreatSpoofing, Severity: SeverityCritical,
			Title:        "Identity Spoofing via Weak Key Generation",
			Description:  "An attacker generates a key pair that matches an existing identity's fingerprint, impersonating that identity.",
			Component:    "identity.go",
			AttackVector: "Crypto random generator weakness or insufficient entropy at startup",
			Impact:       "Full identity impersonation; unauthorized access to all resources assigned to the spoofed identity",
			Mitigation:   "Use crypto/rand for all key generation; enforce minimum key sizes (Ed25519, ECDSA P-256, RSA 2048); fingerprint verification via SHA-256",
			Residual:     "crypto/rand is OS-backed; on embedded systems without hardware RNG, entropy may be insufficient",
		},
		{
			ID: "T-002", Category: ThreatSpoofing, Severity: SeverityHigh,
			Title:        "Token Forgery via Weak HMAC Key",
			Description:  "An attacker forges a session/access token if they recover the HMAC signing key.",
			Component:    "token.go",
			AttackVector: "Key exfiltration from memory, disk, or backup",
			Impact:       "Unlimited token issuance; bypass all authentication",
			Mitigation:   "Keys generated via crypto/rand; key rotation every 15 minutes; revoked tokens invalidated immediately",
			Residual:     "HMAC key is in process memory; a runtime compromise exposes all keys",
		},
		{
			ID: "T-003", Category: ThreatSpoofing, Severity: SeverityMedium,
			Title:        "API Key Brute Force",
			Description:  "An attacker enumerates API keys via the Verify() endpoint.",
			Component:    "token.go",
			AttackVector: "Leaked API key prefix or timing side-channel",
			Impact:       "Unauthorized access if key is guessed",
			Mitigation:   "32-byte random keys (256 bits); constant-time comparison via hmac.Equal; no key prefix enumeration",
			Residual:     "No rate limiting on verification attempts (deferred to caller)",
		},

		// ── TAMPERING ──
		{
			ID: "T-004", Category: ThreatTampering, Severity: SeverityCritical,
			Title:        "Audit Log Tampering",
			Description:  "An attacker modifies audit log entries to cover their tracks.",
			Component:    "audit.go",
			AttackVector: "Direct file access, memory access, or process compromise",
			Impact:       "Undetectable security breaches; loss of forensic evidence",
			Mitigation:   "Hash chain: each event contains SHA-256 of previous event; IntegrityCheck() verifies the entire chain; events are append-only",
			Residual:     "Hash chain is in-memory; if attacker gains memory access they can modify events and recompute hashes",
		},
		{
			ID: "T-005", Category: ThreatTampering, Severity: SeverityHigh,
			Title:        "Configuration Tampering",
			Description:  "An attacker modifies configuration files to disable security controls.",
			Component:    "pluginsec.go (ConfigProtector)",
			AttackVector: "File system access, deployment pipeline compromise",
			Impact:       "Security controls disabled; secrets exposed; runtime behavior altered",
			Mitigation:   "Seal+Open with HMAC integrity check; tampered configs detected on Open()",
			Residual:     "Sealing key must be stored securely (out of band); key compromise defeats protection",
		},

		// ── REPUDIATION ──
		{
			ID: "T-006", Category: ThreatRepudiation, Severity: SeverityHigh,
			Title:        "Action Repudiation without Audit",
			Description:  "An operator performs a privileged action and denies it, with no audit record.",
			Component:    "audit.go",
			AttackVector: "Audit logging disabled or bypassed",
			Impact:       "No accountability for security-sensitive actions",
			Mitigation:   "AuditLog.Append() is called by ZTEngine on every verification; audit events include identity, action, resource, result, and timestamp",
			Residual:     "Audit is in-memory only; process crash loses events; no persistent storage yet",
		},

		// ── INFORMATION DISCLOSURE ──
		{
			ID: "T-007", Category: ThreatInformationDisclosure, Severity: SeverityHigh,
			Title:        "Key Material in Memory Dumps",
			Description:  "Private keys and HMAC secrets are recoverable from process core dumps or /proc/mem.",
			Component:    "keymanager.go",
			AttackVector: "Process crash dump, /proc/pid/mem, debugger attachment",
			Impact:       "Complete loss of cryptographic security; all keys compromised",
			Mitigation:   "Keys are stored in Go heap (no mlock); explicit zeroing not implemented (Go GC limitation)",
			Residual:     "CRITICAL: No memory locking or explicit zeroing. Keys persist in heap after GC. Future: use memguard or syscall.Mlock",
		},

		// ── DENIAL OF SERVICE ──
		{
			ID: "T-008", Category: ThreatDenialOfService, Severity: SeverityMedium,
			Title:        "Audit Log Ring Buffer Overflow",
			Description:  "An attacker floods the audit system with events, causing old events to be evicted.",
			Component:    "audit.go",
			AttackVector: "High-volume event generation (e.g., repeated auth failures)",
			Impact:       "Loss of historical audit data; inability to investigate past events",
			Mitigation:   "Ring buffer with configurable max size; Query() can filter to reduce noise",
			Residual:     "Max size is fixed at construction time; no persistent offload",
		},
		{
			ID: "T-009", Category: ThreatDenialOfService, Severity: SeverityLow,
			Title:        "RBAC Permission Cache Exhaustion",
			Description:  "An attacker creates many role assignments, consuming memory.",
			Component:    "access.go",
			AttackVector: "Unbounded identity-to-role assignments",
			Impact:       "Memory exhaustion; degraded permission check performance",
			Mitigation:   "No explicit limit on assignments; role hierarchy depth bounded at 3",
			Residual:     "Production deployments should set max identities and roles",
		},

		// ── PRIVILEGE ESCALATION ──
		{
			ID: "T-010", Category: ThreatPrivilegeEscalation, Severity: SeverityCritical,
			Title:        "Role Inheritance Bypass via Deep Nesting",
			Description:  "An attacker exploits deeply nested role hierarchies to gain unintended permissions.",
			Component:    "access.go",
			AttackVector: "Many levels of role parents; circular role references",
			Impact:       "Identity acquires permissions from deeply nested parent roles",
			Mitigation:   "Role hierarchy depth bounded at 3; circular reference detection via seen map; Administer wildcard implies all permissions",
			Residual:     "Depth limit is arbitrary; some legitimate use cases may require deeper nesting",
		},
		{
			ID: "T-011", Category: ThreatPrivilegeEscalation, Severity: SeverityHigh,
			Title:        "Zero Trust Bypass via Disabled Engine",
			Description:  "An attacker discovers ZTEngine is disabled and bypasses all checks.",
			Component:    "ztengine.go",
			AttackVector: "Configuration attack, admin mistake, or runtime compromise",
			Impact:       "Complete loss of access control",
			Mitigation:   "ZTEngine.Enabled is checked on every VerifyRequest(); default is enabled (true); audit records when disabled",
			Residual:     "If an attacker can change the config, they can disable ZT. Config tamper detection mitigates this",
		},

		// ── SUPPLY CHAIN ──
		{
			ID: "T-012", Category: ThreatSupplyChain, Severity: SeverityHigh,
			Title:        "Plugin Dependency Compromise",
			Description:  "A plugin declares a dependency on a compromised capability.",
			Component:    "pluginsec.go",
			AttackVector: "Plugin developer account compromise; package repository compromise",
			Impact:       "Plugin gains capabilities it should not have",
			Mitigation:   "PluginVerifier.VerifyDependencies() checks required capabilities against an allow-list; PluginPermissionManifest is validated on load",
			Residual:     "No cryptographic plugin signing verification (binary signature check is stubbed)",
		},

		// ── INSIDER ──
		{
			ID: "T-013", Category: ThreatInsider, Severity: SeverityHigh,
			Title:        "Admin Over-Privilege",
			Description:  "An administrator has access to all resources via the admin role, with no separation of duties.",
			Component:    "access.go",
			AttackVector: "Legitimate admin credentials used maliciously",
			Impact:       "Complete system compromise by a single insider",
			Mitigation:   "Admin role can be partitioned: multiple admin sub-roles (read-only admin, security admin, operator admin); audit logging of all admin actions",
			Residual:     "Role design is deployment-specific; built-in RoleAdmin is all-powerful",
		},

		// ── RUNTIME COMPROMISE ──
		{
			ID: "T-014", Category: ThreatRuntimeCompromise, Severity: SeverityCritical,
			Title:        "Full Key Material Exfiltration",
			Description:  "If the runtime process is compromised, all keys, tokens, and secrets in memory are readable.",
			Component:    "keymanager.go, token.go, pluginsec.go",
			AttackVector: "RCE vulnerability, plugin vulnerability, supply chain attack",
			Impact:       "Complete loss of all cryptographic secrets; attacker can issue valid tokens, decrypt configs, impersonate any identity",
			Mitigation:   "In-process only; no persistent storage of plaintext keys; key rotation limits window of compromise; audit records show key usage",
			Residual:     "CRITICAL: No hardware security module (HSM) or TPM integration. All secrets are in process memory. This is an accepted limitation of the stdlib-only constraint.",
		},
	}
}
