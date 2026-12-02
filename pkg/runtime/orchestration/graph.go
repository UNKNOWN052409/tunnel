package orchestration

import (
	"fmt"
	"sort"
	"sync"
)

// ExecutionGraph represents a directed acyclic graph of execution nodes.
// It supports concurrent read access via RWMutex.
type ExecutionGraph struct {
	mu     sync.RWMutex
	nodes  map[NodeID]*Node
	edges  []Edge
	adj    map[NodeID][]Edge // adjacency list: from -> edges
	revAdj map[NodeID][]Edge // reverse adjacency: to -> edges
}

// NewExecutionGraph creates an empty execution graph.
func NewExecutionGraph() *ExecutionGraph {
	return &ExecutionGraph{
		nodes:  make(map[NodeID]*Node),
		edges:  make([]Edge, 0),
		adj:    make(map[NodeID][]Edge),
		revAdj: make(map[NodeID][]Edge),
	}
}

// AddNode adds a node to the graph. Returns ErrNodeAlreadyExists if the node ID is duplicate.
func (g *ExecutionGraph) AddNode(node *Node) error {
	if node == nil {
		return fmt.Errorf("orchestration: nil node")
	}
	if node.ID == "" {
		return fmt.Errorf("orchestration: node ID must not be empty")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if _, exists := g.nodes[node.ID]; exists {
		return ErrNodeAlreadyExists
	}

	// Copy to avoid holding external pointer
	cp := *node
	cp.State = NodePending
	g.nodes[node.ID] = &cp
	return nil
}

// RemoveNode removes a node and all its incident edges.
func (g *ExecutionGraph) RemoveNode(id NodeID) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, exists := g.nodes[id]; !exists {
		return ErrNodeNotFound
	}

	delete(g.nodes, id)
	delete(g.adj, id)
	delete(g.revAdj, id)

	// Remove all edges referencing this node
	kept := make([]Edge, 0, len(g.edges))
	for _, e := range g.edges {
		if e.From != id && e.To != id {
			kept = append(kept, e)
		}
	}
	g.edges = kept

	return nil
}

// Node returns a copy of a node. Returns ErrNodeNotFound if missing.
func (g *ExecutionGraph) Node(id NodeID) (*Node, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	n, ok := g.nodes[id]
	if !ok {
		return nil, ErrNodeNotFound
	}
	cp := *n
	return &cp, nil
}

// UpdateNodeState updates the state of a node in-place.
func (g *ExecutionGraph) UpdateNodeState(id NodeID, state NodeState) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	n, ok := g.nodes[id]
	if !ok {
		return ErrNodeNotFound
	}
	n.State = state
	return nil
}

// NodeExists returns whether a node exists in the graph.
func (g *ExecutionGraph) NodeExists(id NodeID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, ok := g.nodes[id]
	return ok
}

// AddEdge adds a directed edge between two nodes. Both nodes must exist.
func (g *ExecutionGraph) AddEdge(edge Edge) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, exists := g.nodes[edge.From]; !exists {
		return fmt.Errorf("%w: from=%s", ErrDanglingEdge, edge.From)
	}
	if _, exists := g.nodes[edge.To]; !exists {
		return fmt.Errorf("%w: to=%s", ErrDanglingEdge, edge.To)
	}

	// Check for duplicate
	for _, e := range g.edges {
		if e.From == edge.From && e.To == edge.To && e.Type == edge.Type {
			return ErrEdgeAlreadyExists
		}
	}

	if edge.ID == "" {
		edge.ID = EdgeID(fmt.Sprintf("e-%s-%s", edge.From, edge.To))
	}

	g.edges = append(g.edges, edge)
	g.adj[edge.From] = append(g.adj[edge.From], edge)
	g.revAdj[edge.To] = append(g.revAdj[edge.To], edge)
	return nil
}

// RemoveEdge removes a specific edge.
func (g *ExecutionGraph) RemoveEdge(id EdgeID) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	for i, e := range g.edges {
		if e.ID == id {
			g.edges = append(g.edges[:i], g.edges[i+1:]...)

			// Remove from adjacency lists
			adj := g.adj[e.From]
			for j, ae := range adj {
				if ae.ID == id {
					g.adj[e.From] = append(adj[:j], adj[j+1:]...)
					break
				}
			}
			revAdj := g.revAdj[e.To]
			for j, ae := range revAdj {
				if ae.ID == id {
					g.revAdj[e.To] = append(revAdj[:j], revAdj[j+1:]...)
					break
				}
			}
			return nil
		}
	}
	return ErrEdgeNotFound
}

// Edges returns a copy of all edges in the graph.
func (g *ExecutionGraph) Edges() []Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	cp := make([]Edge, len(g.edges))
	copy(cp, g.edges)
	return cp
}

// Nodes returns a copy of all nodes in the graph.
func (g *ExecutionGraph) Nodes() []*Node {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make([]*Node, 0, len(g.nodes))
	for _, n := range g.nodes {
		cp := *n
		result = append(result, &cp)
	}
	// Sort by ID for deterministic output
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result
}

// NodeCount returns the number of nodes in the graph.
func (g *ExecutionGraph) NodeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.nodes)
}

// EdgeCount returns the number of edges in the graph.
func (g *ExecutionGraph) EdgeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.edges)
}

// OutgoingEdges returns all edges originating from a node.
func (g *ExecutionGraph) OutgoingEdges(id NodeID) []Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	edges, ok := g.adj[id]
	if !ok {
		return nil
	}
	cp := make([]Edge, len(edges))
	copy(cp, edges)
	return cp
}

// IncomingEdges returns all edges pointing to a node.
func (g *ExecutionGraph) IncomingEdges(id NodeID) []Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	edges, ok := g.revAdj[id]
	if !ok {
		return nil
	}
	cp := make([]Edge, len(edges))
	copy(cp, edges)
	return cp
}

// Predecessors returns all nodes that have edges to the given node.
func (g *ExecutionGraph) Predecessors(id NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	incoming := g.revAdj[id]
	seen := make(map[NodeID]bool)
	result := make([]NodeID, 0, len(incoming))
	for _, e := range incoming {
		if !seen[e.From] {
			seen[e.From] = true
			result = append(result, e.From)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

// Successors returns all nodes that receive edges from the given node.
func (g *ExecutionGraph) Successors(id NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	outgoing := g.adj[id]
	seen := make(map[NodeID]bool)
	result := make([]NodeID, 0, len(outgoing))
	for _, e := range outgoing {
		if !seen[e.To] {
			seen[e.To] = true
			result = append(result, e.To)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

// ──────────────────────────────────────────────
// Graph Algorithms
// ──────────────────────────────────────────────

// TopologicalSort returns nodes in topological order using Kahn's algorithm.
// Returns an error if the graph contains cycles.
func (g *ExecutionGraph) TopologicalSort() ([]NodeID, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	inDegree := make(map[NodeID]int)
	for id := range g.nodes {
		inDegree[id] = 0
	}
	for _, e := range g.edges {
		if e.Type == EdgeDependency || e.Type == EdgeOrdering {
			inDegree[e.To]++
		}
	}

	queue := make([]NodeID, 0)
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}
	sort.Slice(queue, func(i, j int) bool { return queue[i] < queue[j] })

	result := make([]NodeID, 0, len(g.nodes))
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		result = append(result, node)

		for _, e := range g.adj[node] {
			if e.Type == EdgeDependency || e.Type == EdgeOrdering {
				inDegree[e.To]--
				if inDegree[e.To] == 0 {
					queue = append(queue, e.To)
					sort.Slice(queue, func(i, j int) bool { return queue[i] < queue[j] })
				}
			}
		}
	}

	if len(result) != len(g.nodes) {
		return nil, ErrCircularDependency
	}

	return result, nil
}

// ParallelSets computes maximal sets of nodes that can execute in parallel.
// Each set contains nodes that have all their dependencies satisfied once
// all nodes in previous sets have completed.
func (g *ExecutionGraph) ParallelSets() ([][]NodeID, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	inDegree := make(map[NodeID]int)
	for id := range g.nodes {
		inDegree[id] = 0
	}
	for _, e := range g.edges {
		if e.Type == EdgeDependency || e.Type == EdgeOrdering {
			inDegree[e.To]++
		}
	}

	type nodeEntry struct {
		id  NodeID
		deg int
	}

	remaining := make([]nodeEntry, 0, len(g.nodes))
	for id, deg := range inDegree {
		remaining = append(remaining, nodeEntry{id, deg})
	}

	var sets [][]NodeID

	for len(remaining) > 0 {
		// Nodes with zero in-degree form the current parallel set
		var current []NodeID
		next := make([]nodeEntry, 0, len(remaining))

		for _, entry := range remaining {
			if entry.deg == 0 {
				current = append(current, entry.id)
			} else {
				next = append(next, entry)
			}
		}

		if len(current) == 0 {
			return nil, ErrCircularDependency
		}

		sort.Slice(current, func(i, j int) bool { return current[i] < current[j] })
		sets = append(sets, current)

		// Decrement in-degree for successors of current nodes
		decremented := make(map[NodeID]int)
		for _, id := range current {
			for _, e := range g.adj[id] {
				if e.Type == EdgeDependency || e.Type == EdgeOrdering {
					decremented[e.To]++
				}
			}
		}

		for i, entry := range next {
			if d, ok := decremented[entry.id]; ok {
				next[i].deg -= d
			}
		}

		remaining = next
	}

	return sets, nil
}

// CycleDetection returns true if the graph contains any cycles.
func (g *ExecutionGraph) CycleDetection() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()

	const (
		white = 0 // unvisited
		gray  = 1 // in current path
		black = 2 // fully processed
	)

	color := make(map[NodeID]int)
	for id := range g.nodes {
		color[id] = white
	}

	var dfs func(id NodeID) bool
	dfs = func(id NodeID) bool {
		color[id] = gray
		for _, e := range g.adj[id] {
			if e.Type != EdgeDependency && e.Type != EdgeOrdering {
				continue
			}
			switch color[e.To] {
			case gray:
				return true // back edge → cycle
			case white:
				if dfs(e.To) {
					return true
				}
			}
		}
		color[id] = black
		return false
	}

	for id := range g.nodes {
		if color[id] == white {
			if dfs(id) {
				return true
			}
		}
	}
	return false
}

// Validate checks the graph for structural validity:
// - No duplicate node IDs
// - All edge endpoints exist
// - No cycles
// - At least one node
func (g *ExecutionGraph) Validate() error {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if len(g.nodes) == 0 {
		return fmt.Errorf("%w: graph is empty", ErrGraphNotValid)
	}

	// All edge endpoints exist
	for _, e := range g.edges {
		if _, ok := g.nodes[e.From]; !ok {
			return fmt.Errorf("%w: edge %s references non-existent source %s", ErrDanglingEdge, e.ID, e.From)
		}
		if _, ok := g.nodes[e.To]; !ok {
			return fmt.Errorf("%w: edge %s references non-existent target %s", ErrDanglingEdge, e.ID, e.To)
		}
	}

	// Cycle detection (DFS with back-edge tracking)
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[NodeID]int)
	for id := range g.nodes {
		color[id] = white
	}

	var dfs func(id NodeID) bool
	dfs = func(id NodeID) bool {
		color[id] = gray
		for _, e := range g.adj[id] {
			if e.Type != EdgeDependency && e.Type != EdgeOrdering {
				continue
			}
			switch color[e.To] {
			case gray:
				return true
			case white:
				if dfs(e.To) {
					return true
				}
			}
		}
		color[id] = black
		return false
	}

	for id := range g.nodes {
		if color[id] == white {
			if dfs(id) {
				return ErrCircularDependency
			}
		}
	}

	return nil
}

// SubGraph creates a new graph containing only the specified nodes and
// any edges between them. Returns error if any node is not in the graph.
func (g *ExecutionGraph) SubGraph(ids []NodeID) (*ExecutionGraph, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	idSet := make(map[NodeID]bool)
	for _, id := range ids {
		if _, ok := g.nodes[id]; !ok {
			return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, id)
		}
		idSet[id] = true
	}

	sub := NewExecutionGraph()
	for _, id := range ids {
		cp := *g.nodes[id]
		sub.nodes[id] = &cp
	}

	for _, e := range g.edges {
		if idSet[e.From] && idSet[e.To] {
			sub.edges = append(sub.edges, e)
			sub.adj[e.From] = append(sub.adj[e.From], e)
			sub.revAdj[e.To] = append(sub.revAdj[e.To], e)
		}
	}

	return sub, nil
}

// Clone returns a deep copy of the graph.
func (g *ExecutionGraph) Clone() *ExecutionGraph {
	g.mu.RLock()
	defer g.mu.RUnlock()

	clone := NewExecutionGraph()
	for id, n := range g.nodes {
		cp := *n
		clone.nodes[id] = &cp
	}
	for _, e := range g.edges {
		clone.edges = append(clone.edges, e)
		clone.adj[e.From] = append(clone.adj[e.From], e)
		clone.revAdj[e.To] = append(clone.revAdj[e.To], e)
	}
	return clone
}

// RootNodes returns nodes that have no incoming dependency edges.
func (g *ExecutionGraph) RootNodes() []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()

	hasIncomingDep := make(map[NodeID]bool)
	for _, e := range g.edges {
		if e.Type == EdgeDependency || e.Type == EdgeOrdering {
			hasIncomingDep[e.To] = true
		}
	}

	result := make([]NodeID, 0)
	for id := range g.nodes {
		if !hasIncomingDep[id] {
			result = append(result, id)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

// LeafNodes returns nodes that have no outgoing dependency edges.
func (g *ExecutionGraph) LeafNodes() []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()

	hasOutgoingDep := make(map[NodeID]bool)
	for _, e := range g.edges {
		if e.Type == EdgeDependency || e.Type == EdgeOrdering {
			hasOutgoingDep[e.From] = true
		}
	}

	result := make([]NodeID, 0)
	for id := range g.nodes {
		if !hasOutgoingDep[id] {
			result = append(result, id)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}
