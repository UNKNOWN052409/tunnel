package distributed

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// NodeRegistry manages cluster node membership and lifecycle.
type NodeRegistry struct {
	mu        sync.RWMutex
	nodes     map[NodeID]*NodeInfo
	events    []chan NodeEvent
	clock     *sync.RWMutex // for version vector
	version   *VersionVector
	cfg       Config
	selfID    NodeID
}

// NewNodeRegistry creates a new node registry.
func NewNodeRegistry(cfg Config, selfID NodeID) *NodeRegistry {
	return &NodeRegistry{
		nodes:   make(map[NodeID]*NodeInfo),
		events:  make([]chan NodeEvent, 0),
		clock:   &sync.RWMutex{},
		version: NewVersionVector(),
		cfg:     cfg,
		selfID:  selfID,
	}
}

// Register adds a new node to the registry.
func (nr *NodeRegistry) Register(node *NodeInfo) error {
	if node == nil {
		return NewError(ErrInvalidState, "cannot register nil node")
	}

	nr.mu.Lock()
	defer nr.mu.Unlock()

	if _, exists := nr.nodes[node.ID]; exists {
		return NewError(ErrNodeAlreadyExists, fmt.Sprintf("node %s already registered", node.ID))
	}

	if len(nr.nodes) >= nr.cfg.MaxNodes {
		return NewError(ErrClusterFull, fmt.Sprintf("cluster full (%d nodes)", nr.cfg.MaxNodes))
	}

	now := time.Now()
	node.LastSeen = now
	node.LastHeartbeat = now
	node.JoinedAt = now
	if node.State == NodeUnknown {
		node.State = NodeJoining
	}
	node.Epoch = 1

	nr.nodes[node.ID] = node
	nr.version.Increment(nr.selfID)

	nr.emit(NodeEvent{
		Type:   NodeJoined,
		NodeID: node.ID,
		State:  node.State,
		Time:   now,
		Message: fmt.Sprintf("node %s registered in state %s", node.Name, node.State),
	})

	return nil
}

// Unregister removes a node from the registry.
func (nr *NodeRegistry) Unregister(id NodeID) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	oldState := node.State
	delete(nr.nodes, id)
	nr.version.Increment(nr.selfID)

	nr.emit(NodeEvent{
		Type:     NodeLeft,
		NodeID:   id,
		State:    NodeGone,
		OldState: oldState,
		Time:     time.Now(),
		Message:  fmt.Sprintf("node %s removed", id),
	})

	return nil
}

// Get retrieves a node by ID.
func (nr *NodeRegistry) Get(id NodeID) (*NodeInfo, bool) {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	node, ok := nr.nodes[id]
	if !ok {
		return nil, false
	}
	return node.Clone(), true
}

// List returns all registered nodes grouped by state.
func (nr *NodeRegistry) List() []*NodeInfo {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	result := make([]*NodeInfo, 0, len(nr.nodes))
	for _, node := range nr.nodes {
		result = append(result, node.Clone())
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// ListByState returns nodes matching the given state.
func (nr *NodeRegistry) ListByState(state NodeState) []*NodeInfo {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	var result []*NodeInfo
	for _, node := range nr.nodes {
		if node.State == state {
			result = append(result, node.Clone())
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Count returns the total number of registered nodes.
func (nr *NodeRegistry) Count() int {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	return len(nr.nodes)
}

// UpdateHeartbeat updates heartbeat tracking for a node.
func (nr *NodeRegistry) UpdateHeartbeat(id NodeID, seq uint64) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	now := time.Now()
	node.LastHeartbeat = now
	node.LastSeen = now
	if seq > node.HeartbeatSeq {
		node.HeartbeatSeq = seq
	}

	return nil
}

// UpdateState transitions a node to a new state.
func (nr *NodeRegistry) UpdateState(id NodeID, newState NodeState, message string) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	oldState := node.State
	if oldState == newState {
		return nil // no-op
	}

	if !oldState.CanTransitionTo(newState) {
		return NewError(ErrInvalidState,
			fmt.Sprintf("invalid state transition %s -> %s for node %s", oldState, newState, id))
	}

	node.State = newState
	if message != "" {
		node.StatusMsg = message
	}
	if newState == NodeFailed {
		node.HealthScore = 0
	}
	nr.version.Increment(nr.selfID)

	eventType := NodeStateChanged
	if newState == NodeFailed {
		eventType = NodeFailed_
	} else if oldState == NodeFailed && newState == NodeActive {
		eventType = NodeRecovered
	}

	nr.emit(NodeEvent{
		Type:     eventType,
		NodeID:   id,
		State:    newState,
		OldState: oldState,
		Time:     time.Now(),
		Message:  message,
	})

	return nil
}

// UpdateHealthScore updates a node's health score.
func (nr *NodeRegistry) UpdateHealthScore(id NodeID, score float64) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	oldScore := node.HealthScore
	node.HealthScore = score

	if (oldScore < 0.5 && score >= 0.5) || (oldScore >= 0.5 && score < 0.5) {
		nr.emit(NodeEvent{
			Type:    NodeHealthChanged,
			NodeID:  id,
			State:   node.State,
			Time:    time.Now(),
			Message: fmt.Sprintf("health score changed from %.2f to %.2f", oldScore, score),
		})
	}

	return nil
}

// UpdateMetadata merges new metadata for a node.
func (nr *NodeRegistry) UpdateMetadata(id NodeID, metadata NodeMetadata) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	node.Metadata.Merge(metadata)
	nr.version.Increment(nr.selfID)
	return nil
}

// UpdateCapability adds or updates a capability for a node.
func (nr *NodeRegistry) UpdateCapability(id NodeID, cap Capability) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	if node.Capabilities == nil {
		node.Capabilities = NewCapabilitySet()
	}
	node.Capabilities.Add(cap)
	nr.version.Increment(nr.selfID)
	return nil
}

// RemoveCapability removes a capability from a node.
func (nr *NodeRegistry) RemoveCapability(id NodeID, name string) error {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	node, exists := nr.nodes[id]
	if !exists {
		return NewError(ErrNodeNotFound, fmt.Sprintf("node %s not found", id))
	}

	if node.Capabilities != nil {
		node.Capabilities.Remove(name)
	}
	nr.version.Increment(nr.selfID)
	return nil
}

// GetActiveNodes returns only nodes in Active state.
func (nr *NodeRegistry) GetActiveNodes() []*NodeInfo {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	var result []*NodeInfo
	for _, node := range nr.nodes {
		if node.State == NodeActive {
			result = append(result, node.Clone())
		}
	}
	return result
}

// GetNodeCountByState returns the count of nodes in each state.
func (nr *NodeRegistry) GetNodeCountByState() map[NodeState]int {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	counts := make(map[NodeState]int)
	for _, node := range nr.nodes {
		counts[node.State]++
	}
	return counts
}

// Version returns the current version vector snapshot.
func (nr *NodeRegistry) Version() *VersionVector {
	return nr.version.Clone()
}

// Subscribe returns a channel that receives node events.
func (nr *NodeRegistry) Subscribe(buffer int) <-chan NodeEvent {
	nr.mu.Lock()
	defer nr.mu.Unlock()
	ch := make(chan NodeEvent, buffer)
	nr.events = append(nr.events, ch)
	return ch
}

// SelfID returns the registry's self node ID.
func (nr *NodeRegistry) SelfID() NodeID {
	return nr.selfID
}

// emit sends a node event to all subscribers (non-blocking).
func (nr *NodeRegistry) emit(event NodeEvent) {
	for _, ch := range nr.events {
		select {
		case ch <- event:
		default:
			// drop event if subscriber is slow
		}
	}
}

// ApplyMemberList merges a remote member list into the local registry.
// Uses version vectors to detect conflicts (last-write-wins).
func (nr *NodeRegistry) ApplyMemberList(remote []*NodeInfo, remoteVersion *VersionVector) (int, error) {
	nr.mu.Lock()
	defer nr.mu.Unlock()

	added := 0
	for _, remoteNode := range remote {
		localNode, exists := nr.nodes[remoteNode.ID]
		if !exists {
			// New node: register it
			clone := remoteNode.Clone()
			if clone.Capabilities == nil {
				clone.Capabilities = NewCapabilitySet()
			}
			clone.LastSeen = time.Now()
			if clone.State == NodeUnknown {
				clone.State = NodeJoining
			}
			nr.nodes[remoteNode.ID] = clone
			added++
		} else {
			// Existing node: merge metadata and version comparison
			// Use epoch-based comparison: higher epoch wins
			if remoteNode.Epoch > localNode.Epoch {
				localNode.Epoch = remoteNode.Epoch
			}
			localNode.Metadata.Merge(remoteNode.Metadata)
			if remoteNode.HealthScore != 0 {
				localNode.HealthScore = remoteNode.HealthScore
			}
			localNode.LastSeen = time.Now()
		}
	}

	if added > 0 {
		nr.version.Increment(nr.selfID)
	}

	return added, nil
}

// GetStaleNodes returns nodes that haven't been seen within the timeout.
func (nr *NodeRegistry) GetStaleNodes(timeout time.Duration) []NodeID {
	nr.mu.RLock()
	defer nr.mu.RUnlock()

	cutoff := time.Now().Add(-timeout)
	var stale []NodeID
	for id, node := range nr.nodes {
		if node.LastSeen.Before(cutoff) {
			stale = append(stale, id)
		}
	}
	return stale
}

// Snapshot returns a point-in-time copy of all node information.
func (nr *NodeRegistry) Snapshot() map[NodeID]*NodeInfo {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	result := make(map[NodeID]*NodeInfo, len(nr.nodes))
	for id, node := range nr.nodes {
		result[id] = node.Clone()
	}
	return result
}
