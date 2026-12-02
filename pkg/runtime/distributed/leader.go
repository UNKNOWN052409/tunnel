package distributed

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Lightweight Bully Leader Election
// ──────────────────────────────────────────────

// LeaderState tracks the current leader election state.
type LeaderState int32

const (
	LeaderUnknown LeaderState = iota
	LeaderCampaigning
	LeaderElected
	LeaderSteppingDown
)

func (ls LeaderState) String() string {
	switch ls {
	case LeaderUnknown:
		return "UNKNOWN"
	case LeaderCampaigning:
		return "CAMPAIGNING"
	case LeaderElected:
		return "ELECTED"
	case LeaderSteppingDown:
		return "STEPPING_DOWN"
	default:
		return "UNKNOWN"
	}
}

// LeaderEvent represents a leader election event.
type LeaderEvent struct {
	Type      string    `json:"type"` // "elected", "stepping_down", "campaigning"
	LeaderID  NodeID    `json:"leader_id"`
	Epoch     uint64    `json:"epoch"`
	Timestamp time.Time `json:"timestamp"`
}

// LeaderElection implements the Bully algorithm for leader election.
// Each node has a priority (default: NodeID lexical order, higher wins).
// When the current leader is suspected failed, any node can start a campaign.
type LeaderElection struct {
	mu          sync.RWMutex
	state       LeaderState
	leaderID    NodeID
	leaderEpoch atomic.Uint64
	selfID      NodeID
	priority    uint64 // higher = more likely to be leader

	// Leadership tracking
	lastCampaign time.Time
	campaigns    int

	// Cluster view (injected)
	registry   *NodeRegistry
	membership *MembershipManager
	sync       *SyncEngine

	// Transport for real network communication; nil = simulate mode for tests
	transport SyncTransport

	// Configurable check interval (for testing)
	checkLoopInterval time.Duration

	// Events
	events []chan LeaderEvent
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewLeaderElection creates a new Bully leader election instance.
// Priority defaults to lexical comparison of NodeID strings if 0.
func NewLeaderElection(selfID NodeID, registry *NodeRegistry, membership *MembershipManager, sync *SyncEngine, priority uint64) *LeaderElection {
	if priority == 0 {
		// Default priority: reverse lexical (shorter IDs have slight edge for efficiency)
		priority = uint64(len(selfID)) * 1000
		for _, c := range string(selfID) {
			priority += uint64(c)
		}
	}

	return &LeaderElection{
		state:             LeaderUnknown,
		selfID:            selfID,
		priority:          priority,
		registry:          registry,
		membership:        membership,
		sync:              sync,
		checkLoopInterval: 2 * time.Second,
		events:            make([]chan LeaderEvent, 0),
		stopCh:            make(chan struct{}),
	}
}

// Start begins periodic leader re-checking.
func (le *LeaderElection) Start() {
	le.wg.Add(1)
	go le.checkLoop()
}

// Stop stops the election loop.
func (le *LeaderElection) Stop() {
	close(le.stopCh)
	le.wg.Wait()
}

// Leader returns the current leader NodeID, or empty if no leader.
func (le *LeaderElection) Leader() NodeID {
	le.mu.RLock()
	defer le.mu.RUnlock()
	return le.leaderID
}

// IsLeader returns true if this node is the current leader.
func (le *LeaderElection) IsLeader() bool {
	le.mu.RLock()
	defer le.mu.RUnlock()
	return le.leaderID == le.selfID && le.state == LeaderElected
}

// State returns the current election state.
func (le *LeaderElection) State() LeaderState {
	le.mu.RLock()
	defer le.mu.RUnlock()
	return le.state
}

// Priority returns this node's election priority.
func (le *LeaderElection) Priority() uint64 { return le.priority }

// SetTransport sets the SyncTransport for real network leader announcements.
// When nil, the election falls back to local-priority only.
func (le *LeaderElection) SetTransport(t SyncTransport) {
	le.mu.Lock()
	defer le.mu.Unlock()
	le.transport = t
}

// Epoch returns the current leader epoch.
func (le *LeaderElection) Epoch() uint64 {
	return le.leaderEpoch.Load()
}

// Subscribe returns a channel for leader events.
func (le *LeaderElection) Subscribe(buf int) <-chan LeaderEvent {
	le.mu.Lock()
	defer le.mu.Unlock()
	ch := make(chan LeaderEvent, buf)
	le.events = append(le.events, ch)
	return ch
}

// checkLoop periodically checks if leader election is needed.
func (le *LeaderElection) checkLoop() {
	defer le.wg.Done()
	ticker := time.NewTicker(le.checkLoopInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			le.checkLeader()
		case <-le.stopCh:
			return
		}
	}
}

// checkLeader evaluates whether the current leader is healthy or a new
// election is needed.
func (le *LeaderElection) checkLeader() {
	le.mu.Lock()

	// If we already have a leader and it's healthy, do nothing
	if le.leaderID != "" && le.leaderID != le.selfID {
		node, exists := le.registry.Get(le.leaderID)
		if exists && (node.State == NodeActive || node.State == NodeJoining) {
			le.mu.Unlock()
			return
		}
		// Leader is gone — step down and start campaign
		le.leaderID = ""
		le.state = LeaderUnknown
	}

	// If we're already campaigning, don't start another
	if le.state == LeaderCampaigning {
		le.mu.Unlock()
		return
	}

	// If no leader, check if we should start a campaign
	if le.leaderID == "" || le.leaderID == le.selfID {
		le.mu.Unlock()
		le.campaign()
		return
	}

	le.mu.Unlock()
}

// campaign initiates a Bully leader election campaign.
func (le *LeaderElection) campaign() {
	le.mu.Lock()
	if le.state == LeaderCampaigning {
		le.mu.Unlock()
		return
	}
	le.state = LeaderCampaigning
	le.lastCampaign = time.Now()
	le.campaigns++
	transport := le.transport
	le.mu.Unlock()

	// Notify subscribers
	le.emit(LeaderEvent{
		Type:      "campaigning",
		LeaderID:  le.selfID,
		Epoch:     le.leaderEpoch.Load() + 1,
		Timestamp: time.Now(),
	})

	// Bully algorithm:
	// 1. Collect all active peers with higher priority
	// 2. Send campaign messages to them via transport (if available)
	// 3. If no higher-priority peer responds, we win
	// 4. If a higher-priority peer responds, it becomes leader

	nodes := le.registry.GetActiveNodes()
	var higherPrio []NodeID
	for _, n := range nodes {
		nprio := uint64(len(n.ID)) * 1000
		for _, c := range string(n.ID) {
			nprio += uint64(c)
		}
		if n.ID != le.selfID && nprio > le.priority {
			higherPrio = append(higherPrio, n.ID)
		}
	}

	if len(higherPrio) == 0 {
		// We're the highest priority — we win
		le.declareVictory()
		return
	}

	// When transport is available, send campaign announcements to higher-priority
	// peers and wait for responses with a timeout.
	if transport != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		responded := make(chan NodeID, len(higherPrio))
		for _, peer := range higherPrio {
			peer := peer
			go func() {
				batch := &SyncBatch{
					Scope:   SyncCapabilities,
					BatchID: fmt.Sprintf("leader-campaign-%s", le.selfID),
					NodeID:  le.selfID,
				}
				// If send succeeds, the peer acknowledged our campaign
				if err := transport.SendSyncBatch(peer, batch); err == nil {
					responded <- peer
				}
			}()
		}

		// Wait up to 2 seconds for responses
		var winners []NodeID
		timeout := time.After(2 * time.Second)
	loop:
		for {
			select {
			case peer := <-responded:
				winners = append(winners, peer)
			case <-timeout:
				break loop
			case <-ctx.Done():
				break loop
			}
		}

		if len(winners) > 0 {
			// Higher-priority nodes responded; they win (elect the highest among responders)
			highestNode := winners[0]
			highestPrio := PriorityForID(winners[0])
			for _, w := range winners[1:] {
				if p := PriorityForID(w); p > highestPrio {
					highestPrio = p
					highestNode = w
				}
			}

			le.mu.Lock()
			le.leaderID = highestNode
			le.state = LeaderUnknown
			le.mu.Unlock()
			return
		}

		// No higher-priority peer responded — we win
		le.declareVictory()
		return
	}

	// Fallback: local-priority simulation for in-process tests.
	// Find the highest priority node among all active
	var highestNode NodeID
	var highestPrio uint64
	for _, n := range nodes {
		nprio := uint64(len(n.ID)) * 1000
		for _, c := range string(n.ID) {
			nprio += uint64(c)
		}
		if nprio > highestPrio {
			highestPrio = nprio
			highestNode = n.ID
		}
	}

	if highestNode == "" {
		highestNode = le.selfID
	}

	le.mu.Lock()
	if highestNode == le.selfID {
		le.state = LeaderElected
		le.leaderID = le.selfID
		le.leaderEpoch.Add(1)
		le.mu.Unlock()

		le.emit(LeaderEvent{
			Type:      "elected",
			LeaderID:  le.selfID,
			Epoch:     le.leaderEpoch.Load(),
			Timestamp: time.Now(),
		})

		// Update registry
		le.registry.UpdateState(le.selfID, NodeActive, "elected leader")
		le.registry.mu.Lock()
		if n, ok := le.registry.nodes[le.selfID]; ok {
			n.Role = RoleLeader
		}
		le.registry.mu.Unlock()
	} else {
		le.leaderID = highestNode
		le.state = LeaderUnknown
		le.mu.Unlock()
	}
}

// declareVictory sets this node as the leader.
func (le *LeaderElection) declareVictory() {
	le.mu.Lock()
	defer le.mu.Unlock()

	le.state = LeaderElected
	le.leaderID = le.selfID
	le.leaderEpoch.Add(1)

	le.emit(LeaderEvent{
		Type:      "elected",
		LeaderID:  le.selfID,
		Epoch:     le.leaderEpoch.Load(),
		Timestamp: time.Now(),
	})

	// Update registry
	_ = le.registry.UpdateState(le.selfID, NodeActive, "elected leader")
	le.registry.mu.Lock()
	if n, ok := le.registry.nodes[le.selfID]; ok {
		n.Role = RoleLeader
	}
	le.registry.mu.Unlock()
}

// StepDown voluntarily surrenders leadership.
func (le *LeaderElection) StepDown() {
	le.mu.Lock()
	defer le.mu.Unlock()

	if le.state != LeaderElected {
		return
	}

	le.state = LeaderSteppingDown
	le.leaderID = ""

	le.emit(LeaderEvent{
		Type:      "stepping_down",
		LeaderID:  le.selfID,
		Epoch:     le.leaderEpoch.Load(),
		Timestamp: time.Now(),
	})

	// Reset role
	le.registry.mu.Lock()
	if n, ok := le.registry.nodes[le.selfID]; ok {
		n.Role = RolePeer
	}
	le.registry.mu.Unlock()

	le.state = LeaderUnknown
}

// emit sends leader events to subscribers.
func (le *LeaderElection) emit(event LeaderEvent) {
	for _, ch := range le.events {
		select {
		case ch <- event:
		default:
		}
	}
}

// PriorityForID computes a priority value for any NodeID (consistent with internal computation).
func PriorityForID(id NodeID) uint64 {
	prio := uint64(len(id)) * 1000
	for _, c := range string(id) {
		prio += uint64(c)
	}
	return prio
}

// AllPriorities returns all active nodes sorted by leader priority (highest first).
func (le *LeaderElection) AllPriorities() []NodeID {
	nodes := le.registry.List()
	sort.Slice(nodes, func(i, j int) bool {
		return PriorityForID(nodes[i].ID) > PriorityForID(nodes[j].ID)
	})
	result := make([]NodeID, len(nodes))
	for i, n := range nodes {
		result[i] = n.ID
	}
	return result
}

// Ensure imports used.
