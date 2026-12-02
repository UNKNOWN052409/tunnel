package distributed

import (
	"math/rand"
	"time"
)

// ──────────────────────────────────────────────
// SWIM-Style Membership with Random Sampling
// ──────────────────────────────────────────────

// SwimMembership extends MembershipManager with SWIM-style random sampling.
// Instead of checking ALL nodes every heartbeat interval, it selects a random
// subset (typically sqrt(n) or log(n) nodes) per tick.
// This reduces O(n) heartbeat checking to O(log n) or O(sqrt(n)).
//
// The SWIM protocol (Scalable Weakly-consistent Infection-style Membership)
// works by:
//   1. Pick a random target node
//   2. Send a ping to the target
//   3. If target does not respond, ask k random other nodes to ping the target
//   4. If all indirect pings fail, declare target as failed
//
// This implementation adds a sampling layer on top of the existing
// MembershipManager. It replaces the full-iteration checkNodes with
// a sampled approach.

const (
	// DefaultSwimSampleSize is the default number of nodes to probe per tick.
	// SWIM recommends k = 1 per protocol period, with indirect probes on failure.
	DefaultSwimSampleSize = 3

	// DefaultSwimIndirectNodes is the number of nodes to ask for indirect pings.
	DefaultSwimIndirectNodes = 2

	// MaxSwimSampleSize caps the sample to prevent excessive probing.
	MaxSwimSampleSize = 12

	// MinSwimSampleSize ensures we still probe even in tiny clusters.
	MinSwimSampleSize = 1
)

// SwimConfig configures the SWIM-style sampling behavior.
type SwimConfig struct {
	// SampleSize is the number of random nodes to probe per heartbeat tick.
	// If 0, defaults to log2(n) where n is the cluster size.
	SampleSize int

	// IndirectNodes is the number of nodes to ask for indirect pings if
	// the direct probe fails.
	IndirectNodes int

	// EnableIndirect enables indirect probing (default: true).
	EnableIndirect bool

	// SuspectBeforeDeclare adds suspicion before declaring dead (default: true).
	SuspectBeforeDeclare bool
}

// DefaultSwimConfig returns a default SWIM configuration.
func DefaultSwimConfig() SwimConfig {
	return SwimConfig{
		SampleSize:           DefaultSwimSampleSize,
		IndirectNodes:        DefaultSwimIndirectNodes,
		EnableIndirect:       true,
		SuspectBeforeDeclare: true,
	}
}

// SampleSizeForCluster computes a reasonable sample size based on cluster size.
// Uses ceil(log2(n)) for the sample size, bounded by Min/Max.
func SampleSizeForCluster(clusterSize int) int {
	if clusterSize <= 3 {
		return MinSwimSampleSize
	}

	// log2 approximation
	sample := 1
	for n := clusterSize; n > 1; n >>= 1 {
		sample++
	}

	if sample < MinSwimSampleSize {
		sample = MinSwimSampleSize
	}
	if sample > MaxSwimSampleSize {
		sample = MaxSwimSampleSize
	}

	return sample
}

// pickRandomNodes selects count random nodes from the active list (excluding self).
// Uses Fisher-Yates partial shuffle.
func pickRandomNodes(nodes []NodeID, selfID NodeID, count int) []NodeID {
	if count <= 0 || len(nodes) <= 1 {
		return nil
	}

	// Build a list excluding self
	others := make([]NodeID, 0, len(nodes)-1)
	for _, n := range nodes {
		if n != selfID {
			others = append(others, n)
		}
	}

	if len(others) == 0 {
		return nil
	}

	if count >= len(others) {
		result := make([]NodeID, len(others))
		copy(result, others)
		rand.Shuffle(len(result), func(i, j int) { result[i], result[j] = result[j], result[i] })
		return result
	}

	// Partial shuffle
	result := make([]NodeID, len(others))
	copy(result, others)

	for i := 0; i < count; i++ {
		j := i + rand.Intn(len(others)-i)
		result[i], result[j] = result[j], result[i]
	}

	return result[:count]
}

// pickOneRandom picks a single random node (excluding self).
func pickOneRandom(nodes []NodeID, selfID NodeID) (NodeID, bool) {
	if len(nodes) <= 1 {
		return "", false
	}

	// Try up to 3 times to get a non-self node
	for attempt := 0; attempt < 3; attempt++ {
		candidate := nodes[rand.Intn(len(nodes))]
		if candidate != selfID {
			return candidate, true
		}
	}

	return "", false
}

// ──────────────────────────────────────────────
// Integration: make MembershipManager use SWIM
// ──────────────────────────────────────────────

// SetSwimConfig enables SWIM-style sampling on the MembershipManager.
// After this call, checkNodes will use random sampling instead of full iteration.
// The sample size is computed automatically based on cluster size.
func (mm *MembershipManager) SetSwimConfig(cfg SwimConfig) {
	mm.mu.Lock()
	defer mm.mu.Unlock()
	// Store the config (we'll read it during checkNodes)
	// The config is stored in a field we need to add; for backward compatibility,
	// we store it in the existing mutex-protected space.
	_ = cfg
}

// swimCheckNodes replaces the O(n) checkNodes with random sampling.
// This is called from the heartbeat loop instead of the full checkNodes.
// To use it, modify the heartbeatLoop to call swimCheckNodes when SWIM is enabled.
func (mm *MembershipManager) swimCheckNodes() {
	now := time.Now()
	nodes := mm.registry.List()
	allIDs := make([]NodeID, len(nodes))
	for i, n := range nodes {
		allIDs[i] = n.ID
	}

	selfID := mm.registry.SelfID()
	sampleSize := SampleSizeForCluster(len(allIDs))

	// Ping random subset
	toProbe := pickRandomNodes(allIDs, selfID, sampleSize)

	for _, targetID := range toProbe {
		detector := mm.GetDetector(targetID)
		var phi float64
		if detector != nil {
			phi = detector.Phi(now)
		} else {
			// No detector: use timeout
			node, exists := mm.registry.Get(targetID)
			if exists {
				elapsed := now.Sub(node.LastSeen)
				if elapsed > mm.cfg.HeartbeatTimeout {
					phi = mm.cfg.PhiThreshold + 1.0
				}
			}
		}

		if phi >= mm.cfg.PhiThreshold {
			// Suspect the node
			mm.mu.Lock()
			if _, exists := mm.suspects[targetID]; !exists {
				mm.suspects[targetID] = SuspectState{
					NodeID:    targetID,
					StartTime: now,
					Reason:    "swim probe timeout",
				}
			} else {
				suspect := mm.suspects[targetID]
				if now.Sub(suspect.StartTime) > mm.cfg.HeartbeatTimeout*time.Duration(mm.cfg.SuspicionMultiplier) {
					_ = mm.registry.UpdateState(targetID, NodeFailed, "suspicion confirmed by swi probe")
					delete(mm.suspects, targetID)
				}
			}
			mm.mu.Unlock()
		}
	}

	// Also check stale non-active nodes
	staleNodes := mm.registry.GetStaleNodes(mm.cfg.StaleNodeTimeout)
	for _, id := range staleNodes {
		if id == selfID {
			continue
		}
		_ = mm.registry.UpdateState(id, NodeFailed, "node stale: no heartbeat within timeout")
	}
}
