package distributed

import (
	"math"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Failure Detector Interface
// ──────────────────────────────────────────────

// FailureDetector detects node failures based on heartbeat intervals.
type FailureDetector interface {
	// RecordHeartbeat records a heartbeat observation.
	RecordHeartbeat(now time.Time)
	// Healthy returns true if the node is considered healthy.
	Healthy(now time.Time) bool
	// Phi returns the current phi (suspicion level).
	Phi(now time.Time) float64
	// Reset resets the detector state.
	Reset()
}

// ──────────────────────────────────────────────
// Phi-Accrual Failure Detector
// ──────────────────────────────────────────────

// PhiAccrualFailureDetector implements the phi-accrual failure detection algorithm.
// It maintains a sliding window of heartbeat intervals and computes a suspicion level (phi)
// based on the Gaussian approximation of the heartbeat distribution.
type PhiAccrualFailureDetector struct {
	mu            sync.RWMutex
	history       []time.Duration // sliding window of heartbeat intervals
	windowSize    int
	threshold     float64
	minStdDev     time.Duration
	lastHeartbeat time.Time
	mean          float64
	stddev        float64
}

// NewPhiAccrualFailureDetector creates a new phi-accrual failure detector.
func NewPhiAccrualFailureDetector(windowSize int, threshold float64) *PhiAccrualFailureDetector {
	return &PhiAccrualFailureDetector{
		history:    make([]time.Duration, 0, windowSize),
		windowSize: windowSize,
		threshold:  threshold,
		minStdDev:  50 * time.Millisecond, // minimum standard deviation to avoid division by zero
	}
}

// RecordHeartbeat records a heartbeat observation.
func (p *PhiAccrualFailureDetector) RecordHeartbeat(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.lastHeartbeat.IsZero() {
		interval := now.Sub(p.lastHeartbeat)
		if len(p.history) >= p.windowSize {
			p.history = p.history[1:]
		}
		p.history = append(p.history, interval)
		p.computeStats()
	}
	p.lastHeartbeat = now
}

// Healthy returns true if phi is below the threshold.
func (p *PhiAccrualFailureDetector) Healthy(now time.Time) bool {
	return p.Phi(now) < p.threshold
}

// Phi returns the current phi (suspicion level). Higher values indicate higher suspicion.
// Phi = -log10(P(now - lastHeartbeat)) where P is the tail probability
// of the Gaussian distribution of observed intervals.
func (p *PhiAccrualFailureDetector) Phi(now time.Time) float64 {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.lastHeartbeat.IsZero() {
		return 0.0
	}

	elapsed := now.Sub(p.lastHeartbeat)

	if len(p.history) < 2 {
		// Not enough data: use a simple threshold check
		if elapsed > 5*time.Second {
			return p.threshold + 1.0
		}
		return 0.0
	}

	mean := p.mean
	stddev := p.stddev

	if stddev < float64(p.minStdDev) {
		stddev = float64(p.minStdDev)
	}

	// Compute phi = -log10(cdf_of_normal(elapsed, mean, stddev))
	// where cdf is the Gaussian cumulative distribution function.
	// We use the complementary CDF (tail probability) for the upper tail.
	x := float64(elapsed) - mean
	phi := computePhi(x, stddev)

	return phi
}

// Reset resets the detector state.
func (p *PhiAccrualFailureDetector) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.history = p.history[:0]
	p.lastHeartbeat = time.Time{}
	p.mean = 0
	p.stddev = 0
}

// computeStats re-computes mean and standard deviation from the history.
func (p *PhiAccrualFailureDetector) computeStats() {
	n := len(p.history)
	if n == 0 {
		p.mean = 0
		p.stddev = 0
		return
	}

	// Compute mean
	var sum float64
	for _, interval := range p.history {
		sum += float64(interval)
	}
	p.mean = sum / float64(n)

	// Compute standard deviation
	var varianceSum float64
	for _, interval := range p.history {
		diff := float64(interval) - p.mean
		varianceSum += diff * diff
	}
	variance := varianceSum / float64(n)
	p.stddev = math.Sqrt(variance)
}

// computePhi computes -log10(P(X > x)) for normal distribution with given stddev.
// Uses the complementary error function approximation.
func computePhi(x float64, stddev float64) float64 {
	if stddev <= 0 {
		if x > 0 {
			return math.MaxFloat64
		}
		return 0.0
	}

	// Normalize: z = x / stddev
	z := x / stddev

	// If z is negative, the node is responding faster than average → low suspicion
	if z <= 0 {
		return 0.0
	}

	// Approximation of the tail probability using the complementary error function
	// P(X > x) = 0.5 * erfc(z / sqrt(2))
	tail := 0.5 * math.Erfc(z/math.Sqrt2)

	// Protect against log10(0)
	if tail <= 0 {
		return math.MaxFloat64
	}

	// phi = -log10(tail)
	return -math.Log10(tail)
}

// ──────────────────────────────────────────────
// Simple Timeout Failure Detector
// ──────────────────────────────────────────────

// TimeoutFailureDetector uses a simple timeout-based approach.
type TimeoutFailureDetector struct {
	mu            sync.Mutex
	timeout       time.Duration
	lastHeartbeat time.Time
}

// NewTimeoutFailureDetector creates a new timeout-based failure detector.
func NewTimeoutFailureDetector(timeout time.Duration) *TimeoutFailureDetector {
	return &TimeoutFailureDetector{timeout: timeout}
}

// RecordHeartbeat records a heartbeat observation.
func (t *TimeoutFailureDetector) RecordHeartbeat(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastHeartbeat = now
}

// Healthy returns true if the last heartbeat was within the timeout.
func (t *TimeoutFailureDetector) Healthy(now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastHeartbeat.IsZero() || now.Sub(t.lastHeartbeat) <= t.timeout
}

// Phi returns 0 if healthy, threshold+1 if unhealthy.
func (t *TimeoutFailureDetector) Phi(now time.Time) float64 {
	if t.Healthy(now) {
		return 0.0
	}
	return 9.0 // above typical threshold of 8
}

// Reset resets the detector.
func (t *TimeoutFailureDetector) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastHeartbeat = time.Time{}
}

// ──────────────────────────────────────────────
// Membership Manager
// ──────────────────────────────────────────────

// SuspectState tracks suspicion for a node.
type SuspectState struct {
	NodeID    NodeID
	StartTime time.Time
	Reason    string
}

// MembershipManager manages cluster membership with failure detection.
type MembershipManager struct {
	registry   *NodeRegistry
	detectors  map[NodeID]FailureDetector
	suspects   map[NodeID]SuspectState
	cfg        Config
	mu         sync.RWMutex
	stopCh     chan struct{}
}

// NewMembershipManager creates a new membership manager.
func NewMembershipManager(registry *NodeRegistry, cfg Config) *MembershipManager {
	return &MembershipManager{
		registry:  registry,
		detectors: make(map[NodeID]FailureDetector),
		suspects:  make(map[NodeID]SuspectState),
		cfg:       cfg,
		stopCh:    make(chan struct{}),
	}
}

// Start begins periodic heartbeat monitoring.
func (mm *MembershipManager) Start() {
	go mm.heartbeatLoop()
}

// Stop stops the heartbeat monitoring.
func (mm *MembershipManager) Stop() {
	close(mm.stopCh)
}

// RecordHeartbeat records a heartbeat from a remote node.
func (mm *MembershipManager) RecordHeartbeat(nodeID NodeID, seq uint64, now time.Time) {
	mm.mu.Lock()
	detector, exists := mm.detectors[nodeID]
	if !exists {
		detector = NewPhiAccrualFailureDetector(mm.cfg.PhiHistorySize, mm.cfg.PhiThreshold)
		mm.detectors[nodeID] = detector
	}
	mm.mu.Unlock()

	detector.RecordHeartbeat(now)
	_ = mm.registry.UpdateHeartbeat(nodeID, seq)

	// Clear suspicion if present
	mm.mu.Lock()
	delete(mm.suspects, nodeID)
	mm.mu.Unlock()
}

// Suspects returns the list of currently suspected nodes.
func (mm *MembershipManager) Suspects() []SuspectState {
	mm.mu.RLock()
	defer mm.mu.RUnlock()
	result := make([]SuspectState, 0, len(mm.suspects))
	for _, s := range mm.suspects {
		result = append(result, s)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].NodeID < result[j].NodeID })
	return result
}

// IsSuspect returns true if the given node is suspected.
func (mm *MembershipManager) IsSuspect(nodeID NodeID) bool {
	mm.mu.RLock()
	defer mm.mu.RUnlock()
	_, exists := mm.suspects[nodeID]
	return exists
}

// GetDetector returns the failure detector for a node.
func (mm *MembershipManager) GetDetector(nodeID NodeID) FailureDetector {
	mm.mu.RLock()
	defer mm.mu.RUnlock()
	return mm.detectors[nodeID]
}

// heartbeatLoop periodically checks all nodes for failure.
func (mm *MembershipManager) heartbeatLoop() {
	ticker := time.NewTicker(mm.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			mm.checkNodes()
		case <-mm.stopCh:
			return
		}
	}
}

// checkNodes evaluates all active nodes for failure suspicion.
func (mm *MembershipManager) checkNodes() {
	now := time.Now()
	nodes := mm.registry.GetActiveNodes()

	for _, node := range nodes {
		if node.ID == mm.registry.SelfID() {
			continue
		}

		detector := mm.GetDetector(node.ID)
		var phi float64
		if detector != nil {
			phi = detector.Phi(now)
		} else {
			// No detector yet: use elapsed since last seen
			elapsed := now.Sub(node.LastSeen)
			if elapsed > mm.cfg.HeartbeatTimeout {
				phi = mm.cfg.PhiThreshold + 1.0
			}
		}

		if phi >= mm.cfg.PhiThreshold {
			// Node is suspected
			mm.mu.Lock()
			if _, exists := mm.suspects[node.ID]; !exists {
				mm.suspects[node.ID] = SuspectState{
					NodeID:    node.ID,
					StartTime: now,
					Reason:    "heartbeat timeout (phi={phi})",
				}
			} else {
				// Already suspected: check if it should be declared failed
				suspect := mm.suspects[node.ID]
				if now.Sub(suspect.StartTime) > mm.cfg.HeartbeatTimeout*time.Duration(mm.cfg.SuspicionMultiplier) {
					// Declare failed
					_ = mm.registry.UpdateState(node.ID, NodeFailed, "suspicion confirmed after heartbeat timeout")
					delete(mm.suspects, node.ID)
				}
			}
			mm.mu.Unlock()
		}
	}

	// Check stale non-active nodes
	staleNodes := mm.registry.GetStaleNodes(mm.cfg.StaleNodeTimeout)
	for _, id := range staleNodes {
		if id == mm.registry.SelfID() {
			continue
		}
		_ = mm.registry.UpdateState(id, NodeFailed, "node stale: no heartbeat within timeout")
	}
}
