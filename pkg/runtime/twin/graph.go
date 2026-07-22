package twin

import (
	"fmt"
	"sort"
	"sync"
)

// ──────────────────────────────────────────────
// Edge — a directed connection between two nodes
// ──────────────────────────────────────────────

// Edge represents a directed relationship between two graph nodes.
type Edge struct {
	ID         LinkID            `json:"id"`
	Source     NodeID            `json:"source"`
	Target     NodeID            `json:"target"`
	Label      string            `json:"label"`
	Properties map[string]string `json:"properties,omitempty"`
	Weight     float64           `json:"weight,omitempty"` // 0.0-1.0 relationship strength
}

// EdgeType classifies the kind of edge relationship.
type EdgeType string

const (
	EdgeConnectsTo         EdgeType = "connects_to"
	EdgeDependsOn           EdgeType = "depends_on"
	EdgeCarries             EdgeType = "carries"
	EdgeRoutesTo            EdgeType = "routes_to"
	EdgeTrusts              EdgeType = "trusts"
	EdgeHasCapability       EdgeType = "has_capability"
	EdgeMemberOf            EdgeType = "member_of"
	EdgePolicyApplies       EdgeType = "policy_applies"
	EdgeObserves            EdgeType = "observes"
	EdgeBackupOf            EdgeType = "backup_of"
	EdgeMigratedFrom        EdgeType = "migrated_from"
	EdgeRecoveredFrom       EdgeType = "recovered_from"
)

// ──────────────────────────────────────────────
// NetworkGraph — directed graph of network entities
// ──────────────────────────────────────────────

// NetworkGraph is a runtime-directed graph representing the Fabric network topology.
// Nodes represent network entities (interfaces, overlays, sessions, routes, policies,
// capabilities), and edges represent relationships (connections, dependencies,
// trust relationships, routing paths).
type NetworkGraph struct {
	mu sync.RWMutex

	// Nodes by ID
	nodes map[NodeID]*GraphNode

	// Edges by ID
	edges map[LinkID]*Edge

	// Outgoing adjacency list
	outEdges map[NodeID]map[LinkID]bool

	// Incoming adjacency list
	inEdges map[NodeID]map[LinkID]bool

	// Next link ID counter
	nextLinkID int64
}

// GraphNode represents a single vertex in the network graph.
type GraphNode struct {
	ID         NodeID            `json:"id"`
	EntityType EntityType        `json:"entity_type"`
	Label      string            `json:"label"`
	Properties map[string]string `json:"properties,omitempty"`
}

// NewNetworkGraph creates an empty network graph.
func NewNetworkGraph() *NetworkGraph {
	return &NetworkGraph{
		nodes:   make(map[NodeID]*GraphNode),
		edges:   make(map[LinkID]*Edge),
		outEdges: make(map[NodeID]map[LinkID]bool),
		inEdges:  make(map[NodeID]map[LinkID]bool),
	}
}

// AddNode adds or updates a graph node.
func (g *NetworkGraph) AddNode(id NodeID, entityType EntityType, label string, props map[string]string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if existing, ok := g.nodes[id]; ok {
		existing.Label = label
		if props != nil {
			for k, v := range props {
				existing.Properties[k] = v
			}
		}
		return
	}

	g.nodes[id] = &GraphNode{
		ID:         id,
		EntityType: entityType,
		Label:      label,
		Properties: props,
	}
	if g.nodes[id].Properties == nil {
		g.nodes[id].Properties = make(map[string]string)
	}
}

// RemoveNode removes a node and all its edges.
func (g *NetworkGraph) RemoveNode(id NodeID) {
	g.mu.Lock()
	defer g.mu.Unlock()

	// Remove outgoing edges
	if out, ok := g.outEdges[id]; ok {
		for linkID := range out {
			delete(g.edges, linkID)
		}
		delete(g.outEdges, id)
	}

	// Remove incoming edges
	if in, ok := g.inEdges[id]; ok {
		for linkID := range in {
			if edge, exists := g.edges[linkID]; exists {
				// Also clean from source's outEdges
				if srcOut, srcOk := g.outEdges[edge.Source]; srcOk {
					delete(srcOut, linkID)
				}
			}
			delete(g.edges, linkID)
		}
		delete(g.inEdges, id)
	}

	delete(g.nodes, id)
}

// AddEdge adds a directed edge between two nodes.
func (g *NetworkGraph) AddEdge(source, target NodeID, edgeType EdgeType, weight float64) LinkID {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.nextLinkID++
	id := LinkID(fmt.Sprintf("%s->%s-%d", source, target, g.nextLinkID))

	edge := &Edge{
		ID:         id,
		Source:     source,
		Target:     target,
		Label:      string(edgeType),
		Properties: map[string]string{"type": string(edgeType)},
		Weight:     weight,
	}

	g.edges[id] = edge

	// Add to adjacency lists
	if g.outEdges[source] == nil {
		g.outEdges[source] = make(map[LinkID]bool)
	}
	g.outEdges[source][id] = true

	if g.inEdges[target] == nil {
		g.inEdges[target] = make(map[LinkID]bool)
	}
	g.inEdges[target][id] = true

	return id
}

// RemoveEdge removes an edge by ID.
func (g *NetworkGraph) RemoveEdge(id LinkID) {
	g.mu.Lock()
	defer g.mu.Unlock()

	edge, exists := g.edges[id]
	if !exists {
		return
	}

	// Clean adjacency lists
	if out, ok := g.outEdges[edge.Source]; ok {
		delete(out, id)
	}
	if in, ok := g.inEdges[edge.Target]; ok {
		delete(in, id)
	}

	delete(g.edges, id)
}

// Node returns a node by ID.
func (g *NetworkGraph) Node(id NodeID) (*GraphNode, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	n, ok := g.nodes[id]
	return n, ok
}

// Edge returns an edge by ID.
func (g *NetworkGraph) Edge(id LinkID) (*Edge, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	e, ok := g.edges[id]
	return e, ok
}

// OutEdges returns all edges from a source node.
func (g *NetworkGraph) OutEdges(source NodeID) []*Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()

	var result []*Edge
	if out, ok := g.outEdges[source]; ok {
		for linkID := range out {
			if edge, exists := g.edges[linkID]; exists {
				result = append(result, edge)
			}
		}
	}
	return result
}

// InEdges returns all edges to a target node.
func (g *NetworkGraph) InEdges(target NodeID) []*Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()

	var result []*Edge
	if in, ok := g.inEdges[target]; ok {
		for linkID := range in {
			if edge, exists := g.edges[linkID]; exists {
				result = append(result, edge)
			}
		}
	}
	return result
}

// Neighbors returns all nodes reachable from a node via outgoing edges.
func (g *NetworkGraph) Neighbors(node NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()

	seen := make(map[NodeID]bool)
	if out, ok := g.outEdges[node]; ok {
		for linkID := range out {
			if edge, exists := g.edges[linkID]; exists {
				seen[edge.Target] = true
			}
		}
	}

	result := make([]NodeID, 0, len(seen))
	for id := range seen {
		result = append(result, id)
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

// FindPath performs BFS to find a path between two nodes.
// Returns the ordered list of node IDs if a path exists.
func (g *NetworkGraph) FindPath(from, to NodeID) []NodeID {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if _, ok := g.nodes[from]; !ok {
		return nil
	}
	if _, ok := g.nodes[to]; !ok {
		return nil
	}

	// BFS
	visited := make(map[NodeID]bool)
	parent := make(map[NodeID]NodeID)
	queue := []NodeID{from}
	visited[from] = true

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]

		if current == to {
			// Reconstruct path
			var path []NodeID
			for n := to; n != from; n = parent[n] {
				path = append(path, n)
			}
			path = append(path, from)
			// Reverse
			for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
				path[i], path[j] = path[j], path[i]
			}
			return path
		}

		if out, ok := g.outEdges[current]; ok {
			for linkID := range out {
				if edge, exists := g.edges[linkID]; exists {
					if !visited[edge.Target] {
						visited[edge.Target] = true
						parent[edge.Target] = current
						queue = append(queue, edge.Target)
					}
				}
			}
		}
	}

	return nil // no path
}

// NodeCount returns the number of nodes in the graph.
func (g *NetworkGraph) NodeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.nodes)
}

// EdgeCount returns the number of edges in the graph.
func (g *NetworkGraph) EdgeCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.edges)
}

// ListNodes returns all nodes sorted by ID.
func (g *NetworkGraph) ListNodes() []*GraphNode {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make([]*GraphNode, 0, len(g.nodes))
	for _, n := range g.nodes {
		result = append(result, n)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// ListEdges returns all edges sorted by ID.
func (g *NetworkGraph) ListEdges() []*Edge {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make([]*Edge, 0, len(g.edges))
	for _, e := range g.edges {
		result = append(result, e)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Clear removes all nodes and edges.
func (g *NetworkGraph) Clear() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nodes = make(map[NodeID]*GraphNode)
	g.edges = make(map[LinkID]*Edge)
	g.outEdges = make(map[NodeID]map[LinkID]bool)
	g.inEdges = make(map[NodeID]map[LinkID]bool)
}

// Ensure fmt is used.
var _ = fmt.Sprintf
