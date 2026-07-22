package icee

import (
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// ContextEngine — runtime context evaluator
// ──────────────────────────────────────────────

// ContextEngine continuously evaluates runtime context from available inputs.
// Each input dimension is optional. Missing inputs produce zero-valued fields
// with reduced confidence. Must not inspect private user content.
type ContextEngine struct {
	snapshotsCaptured atomic.Int64
}

// NewContextEngine creates a new ContextEngine.
func NewContextEngine() *ContextEngine {
	return &ContextEngine{}
}

// Capture creates a ContextSnapshot from the given inputs.
// Each input is optional — pass nil for unavailable data.
func (ce *ContextEngine) Capture(network *NetworkQualitySnapshot, system *SystemResourceSnapshot,
	runtime *RuntimeStateSnapshot, policy *PolicyStateSnapshot) *ContextSnapshot {

	snapshot := ContextSnapshot{
		ID:        ContextID(newContextID()),
		Timestamp: time.Now(),
	}

	// Network quality — compute overall confidence
	if network != nil {
		snapshot.Network = *network
		if network.Confidence <= 0 {
			snapshot.Network.Confidence = 0.5 // default when not specified
		}
	} else {
		snapshot.Network.Confidence = 0
	}

	// System resources
	if system != nil {
		snapshot.System = *system
		if system.Confidence <= 0 {
			snapshot.System.Confidence = 0.5
		}
	} else {
		snapshot.System.Confidence = 0
	}

	// Runtime state
	if runtime != nil {
		snapshot.Runtime = *runtime
		if runtime.Confidence <= 0 {
			snapshot.Runtime.Confidence = 0.5
		}
	} else {
		snapshot.Runtime.Confidence = 0
	}

	// Policy state
	if policy != nil {
		snapshot.Policy = *policy
		if policy.Confidence <= 0 {
			snapshot.Policy.Confidence = 0.5
		}
	} else {
		snapshot.Policy.Confidence = 0
	}

	ce.snapshotsCaptured.Add(1)
	return &snapshot
}

// Stats returns the number of snapshots captured.
func (ce *ContextEngine) Stats() int64 {
	return ce.snapshotsCaptured.Load()
}

// ──────────────────────────────────────────────
// ContextID generator
// ──────────────────────────────────────────────

var ctxIDCounter atomic.Int64

func newContextID() string {
	n := ctxIDCounter.Add(1)
	return "ctx-" + itoa64(n)
}

// Simple int64 to ASCII conversion (no strconv dependency for stdlib)
func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	negative := false
	if n < 0 {
		negative = true
		n = -n
	}
	var buf [20]byte
	pos := len(buf)
	for n > 0 {
		pos--
		buf[pos] = byte('0' + n%10)
		n /= 10
	}
	if negative {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
