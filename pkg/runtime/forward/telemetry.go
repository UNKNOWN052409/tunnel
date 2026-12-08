package forward

import (
	"sync"
	"time"
)

// Snapshot reports application forwarding work; no link rate or latency is inferred.
type Snapshot struct {
	SchemaVersion         int       `json:"schema_version"`
	Timestamp             time.Time `json:"timestamp"`
	StartedAt             time.Time `json:"started_at"`
	Provenance            string    `json:"provenance"`
	Role                  string    `json:"role"`
	Listen                string    `json:"listen"`
	Target                string    `json:"target"`
	AcceptedStreams       uint64    `json:"accepted_streams"`
	RejectedStreams       uint64    `json:"rejected_streams"`
	ActiveStreams         uint64    `json:"active_streams"`
	CompletedStreams      uint64    `json:"completed_streams"`
	FailedStreams         uint64    `json:"failed_streams"`
	ActiveSessions        uint64    `json:"active_sessions"`
	RejectedSessions      uint64    `json:"rejected_sessions"`
	DialAttempts          uint64    `json:"dial_attempts"`
	DialFailures          uint64    `json:"dial_failures"`
	AuthenticatedSessions uint64    `json:"authenticated_sessions"`
	SessionReconnects     uint64    `json:"session_reconnects"`
	BytesToUpstream       uint64    `json:"bytes_to_upstream"`
	BytesFromUpstream     uint64    `json:"bytes_from_upstream"`
}

type counters struct {
	mu       sync.Mutex
	snapshot Snapshot
}

func newCounters(role, listen, target string) *counters {
	return &counters{snapshot: Snapshot{SchemaVersion: 1, StartedAt: time.Now().UTC(), Provenance: "fabric.forward/actual-writes-and-lifecycle", Role: role, Listen: listen, Target: target}}
}
func (c *counters) get() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.snapshot
	s.Timestamp = time.Now().UTC()
	return s
}
func (c *counters) bind(address string) { c.mu.Lock(); c.snapshot.Listen = address; c.mu.Unlock() }
func (c *counters) startStream() {
	c.mu.Lock()
	c.snapshot.AcceptedStreams++
	c.snapshot.ActiveStreams++
	c.mu.Unlock()
}
func (c *counters) finishStream(err error) {
	c.mu.Lock()
	c.snapshot.ActiveStreams--
	if err != nil {
		c.snapshot.FailedStreams++
	} else {
		c.snapshot.CompletedStreams++
	}
	c.mu.Unlock()
}
func (c *counters) addBytes(direction int, n uint64) {
	c.mu.Lock()
	if direction == 0 {
		c.snapshot.BytesToUpstream += n
	} else {
		c.snapshot.BytesFromUpstream += n
	}
	c.mu.Unlock()
}
func (c *counters) dialAttempt() { c.mu.Lock(); c.snapshot.DialAttempts++; c.mu.Unlock() }
func (c *counters) dialResult(err error) {
	if err != nil {
		c.mu.Lock()
		c.snapshot.DialFailures++
		c.mu.Unlock()
	}
}
func (c *counters) session(open, client bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if open {
		if client && c.snapshot.AuthenticatedSessions > 0 {
			c.snapshot.SessionReconnects++
		}
		c.snapshot.AuthenticatedSessions++
		c.snapshot.ActiveSessions++
	} else {
		c.snapshot.ActiveSessions--
	}
}
func (c *counters) rejectSession() { c.mu.Lock(); c.snapshot.RejectedSessions++; c.mu.Unlock() }

func (c *counters) rejectStream() { c.mu.Lock(); c.snapshot.RejectedStreams++; c.mu.Unlock() }
