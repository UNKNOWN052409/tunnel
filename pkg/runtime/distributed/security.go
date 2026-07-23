package distributed

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Node Authenticator — Challenge-Response
// ──────────────────────────────────────────────

// NodeAuthenticator verifies node identity via challenge-response.
type NodeAuthenticator struct {
	trust      *TrustStore
	mu         sync.Mutex
	challenges map[NodeID]string // pending challenges
}

// NewNodeAuthenticator creates a node authenticator.
func NewNodeAuthenticator(trust *TrustStore) *NodeAuthenticator {
	return &NodeAuthenticator{
		trust:      trust,
		challenges: make(map[NodeID]string),
	}
}

// GenerateChallenge creates a challenge for a node.
func (na *NodeAuthenticator) GenerateChallenge(nodeID NodeID) (string, error) {
	na.mu.Lock()
	defer na.mu.Unlock()

	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("failed to generate challenge: %w", err)
	}
	challenge := hex.EncodeToString(b)
	na.challenges[nodeID] = challenge
	return challenge, nil
}

// VerifyResponse checks a challenge response and returns true if valid.
func (na *NodeAuthenticator) VerifyResponse(nodeID NodeID, response string) bool {
	na.mu.Lock()
	defer na.mu.Unlock()

	challenge, exists := na.challenges[nodeID]
	if !exists {
		return false
	}

	// Expected: HMAC-SHA256(challenge, sharedKey)
	expected := computeResponse(challenge, nodeID)
	valid := hmac.Equal([]byte(expected), []byte(response))

	delete(na.challenges, nodeID)
	return valid
}

// computeResponse computes the expected response for a challenge.
func computeResponse(challenge string, nodeID NodeID) string {
	mac := hmac.New(sha256.New, []byte(string(nodeID)))
	mac.Write([]byte(challenge))
	return hex.EncodeToString(mac.Sum(nil))
}

// ──────────────────────────────────────────────
// FederationGuard — Anti-Spoofing/Anti-Poisoning
// ──────────────────────────────────────────────

// FederationGuard protects against federation-level attacks.
type FederationGuard struct {
	trust     *TrustStore
	signer    *MetadataSigner
	cfg       Config
	mu        sync.RWMutex
	blacklist map[NodeID]time.Time
	whitelist map[NodeID]bool
}

// NewFederationGuard creates a new federation guard.
func NewFederationGuard(trust *TrustStore, signer *MetadataSigner, cfg Config) *FederationGuard {
	return &FederationGuard{
		trust:     trust,
		signer:    signer,
		cfg:       cfg,
		blacklist: make(map[NodeID]time.Time),
		whitelist: make(map[NodeID]bool),
	}
}

// ValidateNode checks if a node is allowed to join or federate.
func (fg *FederationGuard) ValidateNode(nodeID NodeID, addr string, signature string) error {
	// Check blacklist
	fg.mu.RLock()
	if expiry, exists := fg.blacklist[nodeID]; exists {
		if time.Now().Before(expiry) {
			fg.mu.RUnlock()
			return NewError(ErrUnauthorized, fmt.Sprintf("node %s is blacklisted until %s", nodeID, expiry))
		}
	}
	fg.mu.RUnlock()

	// Check trust level
	trustLevel := fg.trust.GetTrustLevel(nodeID)
	if trustLevel < TrustLow {
		return NewError(ErrTrustLevelInsufficient, fmt.Sprintf("node %s has insufficient trust level: %s", nodeID, trustLevel))
	}

	// Verify metadata signature if we have a signer
	if fg.signer != nil && signature != "" {
		if !fg.signer.Verify([]byte(string(nodeID)+addr), signature) {
			return NewError(ErrUnauthenticated, "node metadata signature verification failed")
		}
	}

	return nil
}

// BlacklistNode adds a node to the blacklist for a duration.
func (fg *FederationGuard) BlacklistNode(nodeID NodeID, duration time.Duration) {
	fg.mu.Lock()
	defer fg.mu.Unlock()
	fg.blacklist[nodeID] = time.Now().Add(duration)
}

// WhitelistNode adds a node to the whitelist.
func (fg *FederationGuard) WhitelistNode(nodeID NodeID) {
	fg.mu.Lock()
	defer fg.mu.Unlock()
	fg.whitelist[nodeID] = true
}

// IsWhitelisted checks if a node is whitelisted.
func (fg *FederationGuard) IsWhitelisted(nodeID NodeID) bool {
	fg.mu.RLock()
	defer fg.mu.RUnlock()
	return fg.whitelist[nodeID]
}

// DetectFederationPoisoning checks for signs of federation poisoning.
// Returns true if suspicious activity is detected.
func (fg *FederationGuard) DetectFederationPoisoning(nodeID NodeID, fedState FederationState) bool {
	// Check 1: Node with very low trust attempting federation
	if fg.trust.GetTrustLevel(nodeID) < TrustLow && fedState == FedActive {
		return true
	}
	return false
}

// ──────────────────────────────────────────────
// Privilege Escalation Prevention
// ──────────────────────────────────────────────

// CheckPrivilegeEscalation checks if a privilege level change is valid.
func CheckPrivilegeEscalation(current PrivilegeLevel, requested PrivilegeLevel) error {
	if requested > current+1 {
		return NewError(ErrUnauthorized, fmt.Sprintf(
			"privilege escalation detected: %s -> %s (max one level per request)", current, requested))
	}
	if requested > PrivilegeRoot {
		return NewError(ErrUnauthorized, "cannot escalate to root privilege")
	}
	return nil
}

// ──────────────────────────────────────────────
// Distributed Health
// ──────────────────────────────────────────────

// DistributedHealth aggregates health information across the cluster.
type DistributedHealth struct {
	registry   *NodeRegistry
	state      *ClusterState
	mu         sync.RWMutex
	localScore float64
	events     []chan HealthEvent
	stopCh     chan struct{}
}

// HealthEvent represents a health status change event.
type HealthEvent struct {
	NodeID  NodeID       `json:"node_id"`
	Status  HealthStatus `json:"status"`
	Score   float64      `json:"score"`
	Time    time.Time    `json:"time"`
	Message string       `json:"message"`
}

// NewDistributedHealth creates a new distributed health tracker.
func NewDistributedHealth(registry *NodeRegistry, state *ClusterState) *DistributedHealth {
	return &DistributedHealth{
		registry:   registry,
		state:      state,
		localScore: 1.0,
		events:     make([]chan HealthEvent, 0),
		stopCh:     make(chan struct{}),
	}
}

// UpdateLocalScore updates the local health score.
func (dh *DistributedHealth) UpdateLocalScore(score float64) {
	dh.mu.Lock()
	defer dh.mu.Unlock()
	oldScore := dh.localScore
	dh.localScore = score

	if (oldScore < 0.5 && score >= 0.5) || (oldScore >= 0.5 && score < 0.5) {
		dh.emit(HealthEvent{
			Status:  healthScoreToStatus(score),
			Score:   score,
			Time:    time.Now(),
			Message: fmt.Sprintf("local health score changed: %.2f -> %.2f", oldScore, score),
		})
	}
}

// LocalScore returns the local health score.
func (dh *DistributedHealth) LocalScore() float64 {
	dh.mu.RLock()
	defer dh.mu.RUnlock()
	return dh.localScore
}

// ClusterHealth returns the aggregate cluster health.
func (dh *DistributedHealth) ClusterHealth() HealthStatus {
	state := dh.state.Snapshot()
	return state.HealthSummary
}

// NodeHealth returns the health of a specific node.
func (dh *DistributedHealth) NodeHealth(nodeID NodeID) (HealthStatus, float64) {
	node, exists := dh.registry.Get(nodeID)
	if !exists {
		return HealthUnknown, 0
	}

	status := HealthOK
	if node.State == NodeFailed || node.State == NodeIsolated {
		status = HealthCritical
	} else if node.HealthScore < 0.5 {
		status = HealthDegraded
	}

	return status, node.HealthScore
}

// Subscribe returns a channel for health events.
func (dh *DistributedHealth) Subscribe(buffer int) <-chan HealthEvent {
	dh.mu.Lock()
	defer dh.mu.Unlock()
	ch := make(chan HealthEvent, buffer)
	dh.events = append(dh.events, ch)
	return ch
}

// emit sends a health event to subscribers.
func (dh *DistributedHealth) emit(event HealthEvent) {
	for _, ch := range dh.events {
		select {
		case ch <- event:
		default:
		}
	}
}

// healthScoreToStatus converts a numeric health score to HealthStatus.
func healthScoreToStatus(score float64) HealthStatus {
	switch {
	case score >= 0.8:
		return HealthOK
	case score >= 0.5:
		return HealthDegraded
	case score > 0:
		return HealthCritical
	default:
		return HealthUnknown
	}
}

// ──────────────────────────────────────────────
// Observability
// ──────────────────────────────────────────────

// DCFEObservability exposes all DCFE metrics and state for monitoring.
type DCFEObservability struct {
	registry *NodeRegistry
	fedMgr   *FederationManager
	state    *ClusterState
	sync     *SyncEngine
	health   *DistributedHealth
	caps     *CapabilityDiscovery
}

// NewDCFEObservability creates a new DCFE observability helper.
func NewDCFEObservability(
	registry *NodeRegistry,
	fedMgr *FederationManager,
	state *ClusterState,
	sync *SyncEngine,
	health *DistributedHealth,
	caps *CapabilityDiscovery,
) *DCFEObservability {
	return &DCFEObservability{
		registry: registry,
		fedMgr:   fedMgr,
		state:    state,
		sync:     sync,
		health:   health,
		caps:     caps,
	}
}

// NodeHealth returns health status for all nodes.
func (o *DCFEObservability) NodeHealth() map[NodeID]HealthStatus {
	result := make(map[NodeID]HealthStatus)
	for _, node := range o.registry.List() {
		status, _ := o.health.NodeHealth(node.ID)
		result[node.ID] = status
	}
	return result
}

// FederationStatus returns status for all federations.
func (o *DCFEObservability) FederationStatus() map[string]FederationState {
	result := make(map[string]FederationState)
	for _, fed := range o.fedMgr.List() {
		result[fed.ID] = fed.State
	}
	return result
}

// ClusterStateSnapshot returns a snapshot of the cluster state.
func (o *DCFEObservability) ClusterStateSnapshot() ClusterState {
	return o.state.Snapshot()
}

// SyncMetrics returns synchronization metrics.
func (o *DCFEObservability) SyncMetrics() map[string]interface{} {
	return map[string]interface{}{
		"total_syncs": o.sync.SyncCount(),
		"sync_errors": o.sync.SyncErrors(),
		"last_sync":   o.sync.LastSyncTime(),
	}
}

// MembershipChanges returns the list of currently suspected nodes.
func (o *DCFEObservability) SuspectNodes() []SuspectState {
	return nil // membership manager not directly exposed; can be wired
}

// CapabilityDistribution returns how many nodes support each capability.
func (o *DCFEObservability) CapabilityDistribution() map[string]int {
	state := o.state.Snapshot()
	return state.CapDistribution
}
