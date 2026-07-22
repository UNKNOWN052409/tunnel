package security

import (
	"testing"
	"time"
)

func TestAuditLogAppend(t *testing.T) {
	l := NewAuditLog(100)
	err := l.Append(AuditEvent{
		Type:   AuditAuthentication,
		Result: "success",
	})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if l.Count() != 1 {
		t.Errorf("expected 1 event, got %d", l.Count())
	}
	if l.LastHash() == "" {
		t.Error("expected non-empty last hash")
	}
}

func TestAuditLogChain(t *testing.T) {
	l := NewAuditLog(100)

	l.Append(AuditEvent{Type: AuditAuthentication, Result: "success"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "allow"})
	l.Append(AuditEvent{Type: AuditKeyRotation, Result: "success"})

	if l.Count() != 3 {
		t.Errorf("expected 3 events, got %d", l.Count())
	}

	// Integrity check should pass
	err := l.IntegrityCheck("")
	if err != nil {
		t.Errorf("integrity check failed: %v", err)
	}
}

func TestAuditLogIntegrityViolation(t *testing.T) {
	l := NewAuditLog(100)
	l.Append(AuditEvent{Type: AuditAuthentication, Result: "success"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "allow"})

	// Manually corrupt the last event's hash
	l.mu.Lock()
	if len(l.events) > 0 {
		l.events[len(l.events)-1].Hash = "corrupted"
	}
	l.mu.Unlock()

	err := l.IntegrityCheck("")
	if err == nil {
		t.Error("expected integrity violation, got nil")
	}
}

func TestAuditLogStream(t *testing.T) {
	l := NewAuditLog(100)
	l.Append(AuditEvent{Type: AuditAuthentication, Result: "success"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "allow"})

	events := l.Stream("")
	if len(events) != 2 {
		t.Errorf("expected 2 events, got %d", len(events))
	}

	// Stream from first event ID
	events2 := l.Stream(events[0].ID)
	if len(events2) != 1 {
		t.Errorf("expected 1 event after first, got %d", len(events2))
	}
}

func TestAuditLogQuery(t *testing.T) {
	l := NewAuditLog(100)
	l.Append(AuditEvent{Type: AuditAuthentication, Result: "success", Action: "login"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "allow", Action: "read"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "deny", Action: "delete"})

	authType := AuditAuthentication
	filter := AuditFilter{
		Type: &authType,
	}
	results := l.Query(filter)
	if len(results) != 1 {
		t.Errorf("expected 1 auth event, got %d", len(results))
	}

	// Filter by result
	resultFilter := AuditFilter{
		Result: "deny",
	}
	results2 := l.Query(resultFilter)
	if len(results2) != 1 {
		t.Errorf("expected 1 deny, got %d", len(results2))
	}
}

func TestAuditLogRingBuffer(t *testing.T) {
	l := NewAuditLog(5) // max 5 events
	for i := 0; i < 10; i++ {
		l.Append(AuditEvent{
			Type:   AuditAuthentication,
			Result: "success",
			Action: "login",
		})
	}

	if l.Count() != 5 {
		t.Errorf("expected 5 events (ring size), got %d", l.Count())
	}
}

func TestAuditEventHash(t *testing.T) {
	e1 := AuditEvent{
		ID:     "e1",
		Type:   AuditAuthentication,
		Result: "success",
	}
	e1.Hash = e1.computeHash()

	e2 := AuditEvent{
		ID:     "e1",
		Type:   AuditAuthentication,
		Result: "success",
	}
	e2.Hash = e2.computeHash()

	if e1.Hash != e2.Hash {
		t.Error("expected identical hashes for identical events")
	}
}

func TestAuditLogIdentityIndex(t *testing.T) {
	l := NewAuditLog(100)
	l.Append(AuditEvent{Type: AuditAuthentication, Result: "success", Identity: "user-1"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "deny", Identity: "user-1"})
	l.Append(AuditEvent{Type: AuditAuthorization, Result: "allow", Identity: "user-2"})

	filter := AuditFilter{Identity: "user-1"}
	results := l.Query(filter)
	if len(results) != 2 {
		t.Errorf("expected 2 events for user-1, got %d", len(results))
	}
}

// Ensure time import is used
var _ = time.Second
