package distributed

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// NodeLifecycle manages the join/leave/rejoin lifecycle for a node.
type NodeLifecycle struct {
	registry *NodeRegistry
	cfg      Config
	selfID   NodeID

	mu        sync.Mutex
	state     NodeState
	joinCount int
	stopCh    chan struct{}
	stopped   atomic.Bool

	// Transport for real network communication; nil = operations fail
	transport SyncTransport
}

// NewNodeLifecycle creates a new node lifecycle manager.
func NewNodeLifecycle(registry *NodeRegistry, cfg Config, selfID NodeID) *NodeLifecycle {
	return &NodeLifecycle{
		registry: registry,
		cfg:      cfg,
		selfID:   selfID,
		state:    NodeUnknown,
		stopCh:   make(chan struct{}),
	}
}

// SetTransport sets the SyncTransport for real network join announcements.
// When nil, join operations will fail with an error.
func (nl *NodeLifecycle) SetTransport(t SyncTransport) {
	nl.mu.Lock()
	defer nl.mu.Unlock()
	nl.transport = t
}

// Join initiates the join process. Returns an error if the cluster is full
// or max join attempts exceeded.
func (nl *NodeLifecycle) Join() error {
	nl.mu.Lock()
	defer nl.mu.Unlock()

	if nl.state == NodeActive || nl.state == NodeJoining {
		return NewError(ErrInvalidState, fmt.Sprintf("node already in state %s", nl.state))
	}

	self, exists := nl.registry.Get(nl.selfID)
	if !exists {
		return NewError(ErrNodeNotFound, "self node not registered in registry")
	}
	_ = self

	if nl.joinCount >= nl.cfg.MaxJoinAttempts {
		return NewError(ErrRejoinFailed, fmt.Sprintf("max join attempts (%d) exceeded", nl.cfg.MaxJoinAttempts))
	}

	if err := nl.registry.UpdateState(nl.selfID, NodeJoining, "join initiated"); err != nil {
		return err
	}
	nl.state = NodeJoining
	nl.joinCount++

	// Announce join via transport (real) or simulate (test)
	go func() {
		nl.mu.Lock()
		transport := nl.transport
		nl.mu.Unlock()

		if transport != nil {
			// Send join announcement via transport to all known active peers
			nodes := nl.registry.GetActiveNodes()
			announced := false
			for _, n := range nodes {
				if n.ID == nl.selfID {
					continue
				}
				batch := &SyncBatch{
					Scope:   SyncCapabilities,
					BatchID: fmt.Sprintf("join-%s", nl.selfID),
					NodeID:  nl.selfID,
				}
				if err := transport.SendSyncBatch(n.ID, batch); err == nil {
					announced = true
				}
			}

			if announced || len(nodes) <= 1 {
				// Successfully announced or no peers — mark active
				nl.mu.Lock()
				defer nl.mu.Unlock()
				if nl.state == NodeJoining {
					_ = nl.registry.UpdateState(nl.selfID, NodeActive, "join complete (transport)")
					nl.state = NodeActive
					nl.joinCount = 0
				}
			} else {
				// No peers acknowledged join announcement — cannot join cluster
				nl.mu.Lock()
				if nl.state == NodeJoining {
					_ = nl.registry.UpdateState(nl.selfID, NodeFailed, "join failed: no peers acknowledged")
					nl.state = NodeFailed
				}
				nl.mu.Unlock()
				return
			}
		} else {
			// No transport configured — cannot join cluster
			nl.mu.Lock()
			if nl.state == NodeJoining {
				_ = nl.registry.UpdateState(nl.selfID, NodeFailed, "join failed: no transport configured")
				nl.state = NodeFailed
			}
			nl.mu.Unlock()
		}
	}()

	return nil
}

// Leave initiates graceful departure from the cluster.
func (nl *NodeLifecycle) Leave() error {
	nl.mu.Lock()
	defer nl.mu.Unlock()

	if nl.state != NodeActive && nl.state != NodeJoining {
		return NewError(ErrInvalidState, fmt.Sprintf("node not in active/joining state: %s", nl.state))
	}

	if err := nl.registry.UpdateState(nl.selfID, NodeLeaving, "graceful leave initiated"); err != nil {
		return err
	}
	nl.state = NodeLeaving

	go func() {
		select {
		case <-time.After(nl.cfg.LeaveTimeout):
			nl.mu.Lock()
			defer nl.mu.Unlock()
			if nl.state == NodeLeaving {
				_ = nl.registry.UpdateState(nl.selfID, NodeGone, "graceful leave complete")
				nl.state = NodeGone
				_ = nl.registry.Unregister(nl.selfID)
			}
		case <-nl.stopCh:
		}
	}()

	return nil
}

// Rejoin attempts to rejoin the cluster after failure or isolation.
func (nl *NodeLifecycle) Rejoin() error {
	nl.mu.Lock()
	defer nl.mu.Unlock()

	if nl.state != NodeFailed && nl.state != NodeIsolated && nl.state != NodeGone {
		return NewError(ErrInvalidState, fmt.Sprintf("cannot rejoin from state %s", nl.state))
	}

	// Exponential backoff for rejoin attempts
	backoff := nl.cfg.RejoinBackoff
	for attempt := 1; attempt <= nl.cfg.MaxJoinAttempts; attempt++ {
		if attempt > 1 {
			select {
			case <-time.After(backoff):
			case <-nl.stopCh:
				return NewError(ErrRejoinFailed, "rejoin cancelled during backoff")
			}
			backoff *= 2
			if backoff > nl.cfg.RejoinMaxBackoff {
				backoff = nl.cfg.RejoinMaxBackoff
			}
		}

		// Try to re-register
		self, exists := nl.registry.Get(nl.selfID)
		_ = self
		if !exists {
			// Self was removed; need to re-register. This is handled externally.
			return NewError(ErrNodeNotFound, "self node removed, re-registration required")
		}

		if err := nl.registry.UpdateState(nl.selfID, NodeJoining,
			fmt.Sprintf("rejoin attempt %d/%d", attempt, nl.cfg.MaxJoinAttempts)); err != nil {
			continue
		}
		nl.state = NodeJoining

		// Short wait for join to propagate
		select {
		case <-time.After(100 * time.Millisecond):
		case <-nl.stopCh:
			return NewError(ErrRejoinFailed, "rejoin cancelled after join")
		}

		if err := nl.registry.UpdateState(nl.selfID, NodeActive, "rejoin successful"); err != nil {
			continue
		}
		nl.state = NodeActive
		return nil
	}

	return NewError(ErrRejoinFailed, "all rejoin attempts failed")
}

// State returns the current lifecycle state.
func (nl *NodeLifecycle) State() NodeState {
	nl.mu.Lock()
	defer nl.mu.Unlock()
	return nl.state
}

// Stop stops the lifecycle manager.
func (nl *NodeLifecycle) Stop() {
	nl.stopped.Store(true)
	close(nl.stopCh)
}
