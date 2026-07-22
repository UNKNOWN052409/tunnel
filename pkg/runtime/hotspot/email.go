package hotspot

import (
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// EmailVerificationPolicy — account verification
// with anti-abuse measures.
//
// Privacy requirements:
//   - Purpose: Verify account ownership, reduce duplicates
//   - Retention: Normalized identity stored for uniqueness only
//   - Deletion: Removed on account deletion
//   - Consent: User must consent before verification
//   - Access: Only the identity subsystem accesses stored data
// ──────────────────────────────────────────────

// EmailVerifier implements the email verification policy.
type EmailVerifier struct {
	mu sync.RWMutex

	normalizer     *EmailNormalizer
	disposableSet  map[string]bool // lowercase domain → disposable
	trustedDomains map[string]bool // lowercase domain → trusted
}

// NewEmailVerifier creates a new email verifier.
func NewEmailVerifier() *EmailVerifier {
	ev := &EmailVerifier{
		normalizer:     NewEmailNormalizer(),
		disposableSet:  make(map[string]bool),
		trustedDomains: make(map[string]bool),
	}
	// Initialize with common disposable domains
	ev.initDisposableList()
	// Initialize with common trusted providers
	ev.initTrustedDomains()
	return ev
}

// NormalizedEmail holds the results of email normalization.
type NormalizedEmail struct {
	Original         string `json:"original"`          // original email for communication
	Normalized       string `json:"normalized"`        // normalized for uniqueness checks
	LocalPart        string `json:"local_part"`        // before @
	Domain           string `json:"domain"`            // after @ (lowercase)
	Tags             string `json:"tags,omitempty"`    // plus-address tag if present
	HasAlias         bool   `json:"has_alias"`         // true if email contains alias indicators (dots for Gmail, plus for any)
	IsDisposable     bool   `json:"is_disposable"`
	IsTrusted        bool   `json:"is_trusted"`
	NeedsVerification bool  `json:"needs_verification"`
}

// VerifyResult captures the outcome of email verification.
type VerifyResult struct {
	Normalized NormalizedEmail  `json:"normalized"`
	Action     string           `json:"action"`     // "accept", "reject", "require_verification"
	Reason     string           `json:"reason"`
	Policy     string           `json:"policy"`     // which policy rule triggered
}

// AnalyzeEmail performs email analysis without side effects.
func (ev *EmailVerifier) AnalyzeEmail(email string) (*NormalizedEmail, error) {
	ev.mu.RLock()
	defer ev.mu.RUnlock()

	normalized, err := ev.normalizer.Normalize(email)
	if err != nil {
		return nil, err
	}

	// Check if disposable
	_, isDisposable := ev.disposableSet[strings.ToLower(normalized.Domain)]
	normalized.IsDisposable = isDisposable

	// Check if trusted
	_, isTrusted := ev.trustedDomains[strings.ToLower(normalized.Domain)]
	normalized.IsTrusted = isTrusted

	// Verification policy
	normalized.NeedsVerification = !isTrusted

	return normalized, nil
}

// VerifyEmail runs the full email verification policy and returns the action.
func (ev *EmailVerifier) VerifyEmail(email string) (*VerifyResult, error) {
	normalized, err := ev.AnalyzeEmail(email)
	if err != nil {
		return nil, err
	}

	result := &VerifyResult{
		Normalized: *normalized,
		Action:     "accept",
		Reason:     "email accepted",
		Policy:     "default",
	}

	// Rule 1: Reject alias addresses (dots for Gmail/Outlook, plus for all providers).
	// Aliases enable duplicate accounts and can be used to bypass bans.
	if normalized.HasAlias {
		result.Action = "reject"
		result.Reason = "email aliases (dots or plus-addressing) are not permitted — use the base address"
		result.Policy = "no_aliases"
		return result, nil
	}

	// Rule 2: Reject disposable email providers
	if normalized.IsDisposable {
		result.Action = "reject"
		result.Reason = "disposable email provider not allowed"
		result.Policy = "disposable_block"
		return result, nil
	}

	// Rule 3: Trusted providers may bypass verification
	if normalized.IsTrusted {
		result.Action = "accept"
		result.Reason = "trusted email provider"
		result.Policy = "trusted_provider"
		return result, nil
	}

	// Rule 4: Require ownership verification before activation
	result.Action = "require_verification"
	result.Reason = "ownership verification required before activation"
	result.Policy = "verify_ownership"

	return result, nil
}

// IsDisposableDomain checks if a domain is a known disposable provider.
func (ev *EmailVerifier) IsDisposableDomain(domain string) bool {
	ev.mu.RLock()
	defer ev.mu.RUnlock()
	return ev.disposableSet[strings.ToLower(domain)]
}

// AddDisposableDomain adds a domain to the disposable list.
func (ev *EmailVerifier) AddDisposableDomain(domain string) {
	ev.mu.Lock()
	defer ev.mu.Unlock()
	ev.disposableSet[strings.ToLower(domain)] = true
}

// RemoveDisposableDomain removes a domain from the disposable list.
func (ev *EmailVerifier) RemoveDisposableDomain(domain string) {
	ev.mu.Lock()
	defer ev.mu.Unlock()
	delete(ev.disposableSet, strings.ToLower(domain))
}

// AddTrustedDomain adds a domain to the trusted list.
func (ev *EmailVerifier) AddTrustedDomain(domain string) {
	ev.mu.Lock()
	defer ev.mu.Unlock()
	ev.trustedDomains[strings.ToLower(domain)] = true
}

// ListDisposableDomains returns all known disposable domains.
func (ev *EmailVerifier) ListDisposableDomains() []string {
	ev.mu.RLock()
	defer ev.mu.RUnlock()
	result := make([]string, 0, len(ev.disposableSet))
	for d := range ev.disposableSet {
		result = append(result, d)
	}
	return result
}

// initDisposableList populates the initial disposable provider list.
// This is a minimal seed list. In production, this would be loaded from
// an updatable data file or fetched from a reputation service.
func (ev *EmailVerifier) initDisposableList() {
	domains := []string{
		"mailinator.com",
		"guerrillamail.com",
		"10minutemail.com",
		"tempmail.com",
		"throwaway.email",
		"yopmail.com",
		"sharklasers.com",
		"trashmail.com",
		"temp-mail.org",
		"getnada.com",
		"maildrop.cc",
		"dispostable.com",
		"spambox.us",
		"tempinbox.com",
		"fakemailgenerator.com",
		"mailexpire.com",
		"emailfake.com",
		"tempmailaddress.com",
		"throwaway.email",
		"burnermail.io",
		"mail7.io",
		"mailmetrash.com",
		"mintemail.com",
		"mytrashmail.com",
		"nowmymail.com",
		"spamgourmet.com",
		"spamhereplease.com",
		"spamty.com",
		"spamavert.com",
		"thankyou2010.com",
		"trash2009.com",
		"trashymail.com",
		"tyldd.com",
		"uggsrock.com",
		"wegwas.com",
		"wh4f.org",
		"whyspam.me",
		"willselfdestruct.com",
		"winemaven.info",
		"wronghead.com",
		"wuzup.net",
		"xagloo.com",
		"xemaps.com",
		"xents.com",
		"xmaily.com",
		"xoxy.net",
		"yep.it",
		"yogamaven.com",
		"yopmail.fr",
		"yopmail.net",
		"ypmail.webarnak.fr.eu.org",
		"yuurok.com",
		"zehnminutenmail.de",
		"zippymail.info",
		"zoaxe.com",
		"zoemail.org",
	}
	for _, d := range domains {
		ev.disposableSet[d] = true
	}
}

// initTrustedDomains populates the initial trusted provider list.
// Only Gmail and Outlook are accepted per security policy.
func (ev *EmailVerifier) initTrustedDomains() {
	domains := []string{
		"gmail.com",
		"googlemail.com",
		"outlook.com",
		"hotmail.com",
		"live.com",
	}
	for _, d := range domains {
		ev.trustedDomains[d] = true
	}
}

// ──────────────────────────────────────────────
// EmailNormalizer — handles Gmail dot/plus normalization
// and provider-aware email normalization.
// ──────────────────────────────────────────────

// EmailNormalizer normalizes email addresses for uniqueness checks.
type EmailNormalizer struct{}

// NewEmailNormalizer creates a new email normalizer.
func NewEmailNormalizer() *EmailNormalizer {
	return &EmailNormalizer{}
}

// Normalize performs provider-aware normalization on an email.
// Returns the normalized representation.
func (en *EmailNormalizer) Normalize(email string) (*NormalizedEmail, error) {
	email = strings.TrimSpace(email)
	if email == "" {
		return nil, ErrEmailEmpty
	}

	// Split into local part and domain
	atIndex := strings.LastIndex(email, "@")
	if atIndex < 1 || atIndex >= len(email)-1 {
		return nil, ErrEmailInvalidFormat
	}

	localPart := email[:atIndex]
	domain := strings.ToLower(email[atIndex+1:])

	ne := &NormalizedEmail{
		Original:         email,
		LocalPart:        localPart,
		Domain:           domain,
		NeedsVerification: true,
	}

	// Normalize based on provider.
	// Provider-specific handlers set Normalized themselves and handle plus addressing.
	knownProvider := true
	switch {
	case domain == "gmail.com" || domain == "googlemail.com":
		en.normalizeGmail(ne)
	case domain == "outlook.com" || domain == "hotmail.com" || domain == "live.com":
		en.normalizeOutlook(ne)
	case domain == "yahoo.com" || domain == "yahoo.co.uk":
		en.normalizeYahoo(ne)
	case domain == "protonmail.com" || domain == "proton.me":
		en.normalizeProton(ne)
	default:
		knownProvider = false
		// Generic normalization: lowercase only
		// Dots in generic providers are NOT treated as aliases — they are part of the user name.
		// Plus-addressing IS flagged as an alias.
		ne.HasAlias = containsPlus(localPart)
		ne.Normalized = strings.ToLower(localPart) + "@" + domain
	}

	// Handle plus-addressing for non-provider-specific domains only.
	// Provider-specific handlers already handle plus addressing internally.
	if !knownProvider {
		en.extractPlusTag(ne)
	}

	return ne, nil
}

// containsPlus reports whether the local part contains a plus-address alias tag.
func containsPlus(localPart string) bool {
	return strings.Contains(localPart, "+")
}

// normalizeGmail handles Gmail-specific normalization.
// Gmail ignores dots (.) in local parts and treats them as the same mailbox.
// Plus-addressing (user+tag@gmail.com) routes to user@gmail.com.
// Security policy: aliases via dots or plus are detected as HasAlias.
func (en *EmailNormalizer) normalizeGmail(ne *NormalizedEmail) {
	ne.Domain = "gmail.com" // normalize googlemail.com → gmail.com
	ne.HasAlias = strings.Contains(ne.LocalPart, ".") || containsPlus(ne.LocalPart)

	base := ne.LocalPart

	// Check for plus address
	plusIdx := strings.Index(base, "+")
	if plusIdx >= 0 {
		ne.Tags = base[plusIdx+1:]
		base = base[:plusIdx]
	}

	// Remove all dots from local part for normalization
	base = strings.ReplaceAll(base, ".", "")
	ne.Normalized = strings.ToLower(base) + "@gmail.com"
}

// normalizeOutlook handles Outlook/Hotmail/Live normalization.
// Outlook ignores dots and treats them as the same mailbox.
// Security policy: aliases via dots or plus are detected as HasAlias.
func (en *EmailNormalizer) normalizeOutlook(ne *NormalizedEmail) {
	ne.HasAlias = strings.Contains(ne.LocalPart, ".") || containsPlus(ne.LocalPart)

	base := ne.LocalPart
	plusIdx := strings.Index(base, "+")
	if plusIdx >= 0 {
		ne.Tags = base[plusIdx+1:]
		base = base[:plusIdx]
	}

	base = strings.ReplaceAll(base, ".", "")
	ne.Normalized = strings.ToLower(base) + "@" + ne.Domain
}

// normalizeYahoo handles Yahoo Mail normalization.
// Yahoo does NOT ignore dots but does support plus-addressing.
// Security policy: dots are NOT aliases for Yahoo, but plus-addressing IS.
func (en *EmailNormalizer) normalizeYahoo(ne *NormalizedEmail) {
	ne.HasAlias = containsPlus(ne.LocalPart)

	base := ne.LocalPart
	plusIdx := strings.Index(base, "+")
	if plusIdx >= 0 {
		ne.Tags = base[plusIdx+1:]
		base = base[:plusIdx]
	}
	ne.Normalized = strings.ToLower(base) + "@" + ne.Domain
}

// normalizeProton handles ProtonMail normalization.
// ProtonMail does NOT treat dots as aliases but does support plus-addressing.
// Security policy: dots are NOT aliases for Proton, but plus-addressing IS.
func (en *EmailNormalizer) normalizeProton(ne *NormalizedEmail) {
	ne.HasAlias = containsPlus(ne.LocalPart)

	base := ne.LocalPart
	plusIdx := strings.Index(base, "+")
	if plusIdx >= 0 {
		ne.Tags = base[plusIdx+1:]
		base = base[:plusIdx]
	}
	ne.Normalized = strings.ToLower(base) + "@" + ne.Domain
}

// extractPlusTag extracts the plus-address tag for non-provider-specific handling.
func (en *EmailNormalizer) extractPlusTag(ne *NormalizedEmail) {
	ne.HasAlias = containsPlus(ne.LocalPart)
	base := ne.LocalPart
	plusIdx := strings.Index(base, "+")
	if plusIdx >= 0 {
		ne.Tags = base[plusIdx+1:]
		base = base[:plusIdx]
		ne.Normalized = strings.ToLower(base) + "@" + ne.Domain
	}
}

// ──────────────────────────────────────────────
// Email errors
// ──────────────────────────────────────────────

var (
	ErrEmailEmpty        = &EmailError{"email address is empty"}
	ErrEmailInvalidFormat = &EmailError{"email address format is invalid"}
)

// EmailError represents an email verification error.
type EmailError struct {
	msg string
}

func (e *EmailError) Error() string { return "hotspot: email: " + e.msg }

// ──────────────────────────────────────────────
// IdentityStore — stores normalized identity for
// uniqueness while preserving original for communication.
//
// Privacy:
//   - Purpose: Duplicate detection
//   - Retention: Until account deletion
//   - Deletion: On account deletion request
//   - Consent: User consented to data collection
//   - Access: Only verification subsystem
// ──────────────────────────────────────────────

// StoredIdentity holds the minimum necessary data for duplicate detection.
type StoredIdentity struct {
	Normalized  string `json:"normalized"`   // for uniqueness — no PII
	Original    string `json:"original"`     // for communication (encrypted at rest)
	Verified    bool   `json:"verified"`
	VerifiedAt  int64  `json:"verified_at,omitempty"` // Unix timestamp
}

// IdentityStore manages normalized identities for uniqueness checks.
type IdentityStore struct {
	mu        sync.RWMutex
	identities map[string]*StoredIdentity // normalized → identity
}

// NewIdentityStore creates a new identity store.
func NewIdentityStore() *IdentityStore {
	return &IdentityStore{
		identities: make(map[string]*StoredIdentity),
	}
}

// Store records a normalized identity.
func (is *IdentityStore) Store(normalized string, original string) {
	is.mu.Lock()
	defer is.mu.Unlock()
	is.identities[normalized] = &StoredIdentity{
		Normalized: normalized,
		Original:   original,
	}
}

// MarkVerified marks an identity as verified.
func (is *IdentityStore) MarkVerified(normalized string) {
	is.mu.Lock()
	defer is.mu.Unlock()
	if id, ok := is.identities[normalized]; ok {
		id.Verified = true
		id.VerifiedAt = unixNow()
	}
}

// Exists checks if a normalized identity already exists.
func (is *IdentityStore) Exists(normalized string) bool {
	is.mu.RLock()
	defer is.mu.RUnlock()
	_, ok := is.identities[normalized]
	return ok
}

// IsVerified checks if an identity has been verified.
func (is *IdentityStore) IsVerified(normalized string) bool {
	is.mu.RLock()
	defer is.mu.RUnlock()
	id, ok := is.identities[normalized]
	return ok && id.Verified
}

// Remove deletes an identity (account deletion).
func (is *IdentityStore) Remove(normalized string) {
	is.mu.Lock()
	defer is.mu.Unlock()
	delete(is.identities, normalized)
}

// Count returns the number of stored identities.
func (is *IdentityStore) Count() int {
	is.mu.RLock()
	defer is.mu.RUnlock()
	return len(is.identities)
}

// unixNow returns the current Unix timestamp.
// This is overridden in tests to control time.
var unixNow = func() int64 {
	return time.Now().Unix()
}
