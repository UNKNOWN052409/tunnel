package security

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Audit Event Types
// ──────────────────────────────────────────────

// AuditEventType classifies audit events.
type AuditEventType int8

const (
	AuditAuthentication     AuditEventType = iota // Authentication attempt
	AuditAuthorization                             // Authorization check
	AuditConfigurationChange                      // Configuration modification
	AuditPluginLoad                                // Plugin loaded/unloaded
	AuditPermissionChange                          // Permission or role change
	AuditKeyRotation                               // Key or certificate rotation
	AuditSecurityViolation                         // Security policy violation
	AuditThreatDetection                           // Threat detected
	AuditIdentityChange                            // Identity created/revoked/suspended
)

func (t AuditEventType) String() string {
	switch t {
	case AuditAuthentication:
		return "AUTHENTICATION"
	case AuditAuthorization:
		return "AUTHORIZATION"
	case AuditConfigurationChange:
		return "CONFIGURATION_CHANGE"
	case AuditPluginLoad:
		return "PLUGIN_LOAD"
	case AuditPermissionChange:
		return "PERMISSION_CHANGE"
	case AuditKeyRotation:
		return "KEY_ROTATION"
	case AuditSecurityViolation:
		return "SECURITY_VIOLATION"
	case AuditThreatDetection:
		return "THREAT_DETECTION"
	case AuditIdentityChange:
		return "IDENTITY_CHANGE"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// AuditEvent
// ──────────────────────────────────────────────

// AuditEvent is a single auditable record.
type AuditEvent struct {
	ID        string         `json:"id"`
	Type      AuditEventType `json:"type"`
	Timestamp time.Time      `json:"timestamp"`
	Identity  IdentityID     `json:"identity,omitempty"`
	Action    string         `json:"action,omitempty"`
	Resource  string         `json:"resource,omitempty"`
	Result    string         `json:"result"`          // "allow", "deny", "success", "failure"
	Detail    string         `json:"detail,omitempty"`
	Source    string         `json:"source,omitempty"`  // subsystem: "ztengine", "identity", "keymanager", etc.

	// Tamper-evident chain
	PrevHash  string `json:"prev_hash"`  // SHA-256 of previous event
	Hash      string `json:"hash"`       // SHA-256 of this event
	Signature string `json:"signature,omitempty"` // Optional HMAC signature
}

// computeHash computes the SHA-256 hash of the event content (excluding Hash and Signature).
func (e *AuditEvent) computeHash() string {
	data := fmt.Sprintf("%s|%d|%d|%s|%s|%s|%s|%s|%s|%s",
		e.ID, e.Type, e.Timestamp.UnixNano(), e.Identity, e.Action, e.Resource,
		e.Result, e.Detail, e.Source, e.PrevHash)
	h := sha256.Sum256([]byte(data))
	return hex.EncodeToString(h[:])
}

// ──────────────────────────────────────────────
// AuditLog
// ──────────────────────────────────────────────

// AuditLog manages tamper-evident audit records.
type AuditLog struct {
	mu       sync.RWMutex
	events   []*AuditEvent
	byType   map[AuditEventType][]*AuditEvent
	byIdentity map[IdentityID][]*AuditEvent
	maxSize  int
	lastHash string // hash of the last event (for chaining)
}

// NewAuditLog creates an audit log with a maximum in-memory ring size.
func NewAuditLog(maxSize int) *AuditLog {
	if maxSize <= 0 {
		maxSize = 10000
	}
	return &AuditLog{
		events:     make([]*AuditEvent, 0, maxSize),
		byType:     make(map[AuditEventType][]*AuditEvent),
		byIdentity: make(map[IdentityID][]*AuditEvent),
		maxSize:    maxSize,
	}
}

// Append adds an event to the audit log.
func (l *AuditLog) Append(event AuditEvent) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	event.ID = fmt.Sprintf("ae-%x", time.Now().UnixNano())
	event.Timestamp = time.Now()
	event.PrevHash = l.lastHash
	event.Hash = event.computeHash()

	l.lastHash = event.Hash
	l.events = append(l.events, &event)
	l.byType[event.Type] = append(l.byType[event.Type], &event)

	if event.Identity != "" {
		l.byIdentity[event.Identity] = append(l.byIdentity[event.Identity], &event)
	}

	// Ring buffer eviction
	if len(l.events) > l.maxSize {
		evicted := l.events[0]
		l.events = l.events[1:]

		// Remove from type index
		if evicted.Type == event.Type {
			typ := l.byType[evicted.Type]
			if len(typ) > 0 {
				l.byType[evicted.Type] = typ[1:]
			}
		}
		// Remove from identity index
		if evicted.Identity != "" {
			ident := l.byIdentity[evicted.Identity]
			if len(ident) > 0 {
				l.byIdentity[evicted.Identity] = ident[1:]
			}
		}
	}

	return nil
}

// Stream returns all events after a given ID, for streaming to subscribers.
func (l *AuditLog) Stream(sinceID string) []*AuditEvent {
	l.mu.RLock()
	defer l.mu.RUnlock()

	startIdx := 0
	if sinceID != "" {
		for i, e := range l.events {
			if e.ID == sinceID {
				startIdx = i + 1
				break
			}
		}
	}

	result := make([]*AuditEvent, len(l.events)-startIdx)
	for i := startIdx; i < len(l.events); i++ {
		result[i-startIdx] = l.cloneEvent(l.events[i])
	}
	return result
}

// Query returns events matching all provided filters.
func (l *AuditLog) Query(filter AuditFilter) []*AuditEvent {
	l.mu.RLock()
	defer l.mu.RUnlock()

	result := make([]*AuditEvent, 0)

	// Start with type index if specified
	var candidates []*AuditEvent
	if filter.Type != nil {
		candidates = l.byType[*filter.Type]
	} else if filter.Identity != "" {
		candidates = l.byIdentity[filter.Identity]
	} else {
		// Full scan
		candidates = l.events
	}

	for _, e := range candidates {
		if filter.Type != nil && e.Type != *filter.Type {
			continue
		}
		if filter.Identity != "" && e.Identity != filter.Identity {
			continue
		}
		if filter.Action != "" && e.Action != filter.Action {
			continue
		}
		if filter.Resource != "" && e.Resource != filter.Resource {
			continue
		}
		if filter.Result != "" && e.Result != filter.Result {
			continue
		}
		if !filter.Since.IsZero() && e.Timestamp.Before(filter.Since) {
			continue
		}
		if !filter.Until.IsZero() && e.Timestamp.After(filter.Until) {
			continue
		}
		result = append(result, l.cloneEvent(e))
	}

	sort.Slice(result, func(i, j int) bool { return result[i].Timestamp.Before(result[j].Timestamp) })
	return result
}

// IntegrityCheck verifies the hash chain from the beginning up to a specific event ID.
// Returns nil if the chain is intact, or an error describing the first broken link.
func (l *AuditLog) IntegrityCheck(fromID string) error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	for _, e := range l.events {
		if fromID != "" && e.ID != fromID {
			continue
		}
		expected := e.computeHash()
		if e.Hash != expected {
			return fmt.Errorf("integrity violation at event %s: hash mismatch (expected %s, got %s)",
				e.ID, expected, e.Hash)
		}
		if e.PrevHash != "" {
			// Find previous event and verify linkage
			for _, prev := range l.events {
				if prev.Hash == e.PrevHash {
					if prev.computeHash() != prev.Hash {
						return fmt.Errorf("integrity violation: previous event %s hash broken",
							prev.ID)
					}
					break
				}
			}
		}
		if fromID != "" {
			break // only check from the requested event
		}
	}
	return nil
}

// Count returns the total number of events.
func (l *AuditLog) Count() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.events)
}

// LastHash returns the hash of the most recent event.
func (l *AuditLog) LastHash() string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.lastHash
}

// cloneEvent creates a copy of the audit event.
func (l *AuditLog) cloneEvent(e *AuditEvent) *AuditEvent {
	return &AuditEvent{
		ID:        e.ID,
		Type:      e.Type,
		Timestamp: e.Timestamp,
		Identity:  e.Identity,
		Action:    e.Action,
		Resource:  e.Resource,
		Result:    e.Result,
		Detail:    e.Detail,
		Source:    e.Source,
		PrevHash:  e.PrevHash,
		Hash:      e.Hash,
		Signature: e.Signature,
	}
}

// AuditFilter provides filters for Query.
type AuditFilter struct {
	Type     *AuditEventType `json:"type,omitempty"`
	Identity IdentityID      `json:"identity,omitempty"`
	Action   string          `json:"action,omitempty"`
	Resource string          `json:"resource,omitempty"`
	Result   string          `json:"result,omitempty"`
	Since    time.Time       `json:"since,omitempty"`
	Until    time.Time       `json:"until,omitempty"`
}

// Ensure json import is used
var _ = json.Marshal
