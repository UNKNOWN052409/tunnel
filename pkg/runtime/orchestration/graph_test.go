package orchestration

import (
	"testing"
)

func TestGraphAddNode(t *testing.T) {
	g := NewExecutionGraph()
	node := &Node{ID: "n1", Name: "test", Type: NodeTask}
	if err := g.AddNode(node); err != nil {
		t.Fatal(err)
	}
	if !g.NodeExists("n1") {
		t.Error("expected n1 to exist")
	}
	// Duplicate should fail
	if err := g.AddNode(node); err != ErrNodeAlreadyExists {
		t.Errorf("expected ErrNodeAlreadyExists, got %v", err)
	}
}

func TestGraphAddEdge(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a", Name: "A"})
	_ = g.AddNode(&Node{ID: "b", Name: "B"})

	if err := g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency}); err != nil {
		t.Fatal(err)
	}
	if g.EdgeCount() != 1 {
		t.Errorf("expected 1 edge, got %d", g.EdgeCount())
	}
}

func TestGraphDanglingEdge(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a", Name: "A"})
	if err := g.AddEdge(Edge{From: "a", To: "nonexistent", Type: EdgeDependency}); err == nil {
		t.Error("expected error for dangling edge")
	}
}

func TestGraphRemoveNode(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "n1"})
	_ = g.AddNode(&Node{ID: "n2"})
	_ = g.AddEdge(Edge{From: "n1", To: "n2", Type: EdgeDependency})

	if err := g.RemoveNode("n1"); err != nil {
		t.Fatal(err)
	}
	if g.NodeCount() != 1 {
		t.Errorf("expected 1 node, got %d", g.NodeCount())
	}
	if g.EdgeCount() != 0 {
		t.Errorf("expected 0 edges, got %d", g.EdgeCount())
	}
}

func TestGraphTopologicalSort(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddNode(&Node{ID: "c"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "b", To: "c", Type: EdgeDependency})

	order, err := g.TopologicalSort()
	if err != nil {
		t.Fatal(err)
	}
	if len(order) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(order))
	}
	if order[0] != "a" || order[2] != "c" {
		t.Errorf("expected a→b→c, got %v", order)
	}
}

func TestGraphCycleDetection(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddNode(&Node{ID: "c"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "b", To: "c", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "c", To: "a", Type: EdgeDependency})

	if !g.CycleDetection() {
		t.Error("expected cycle detection to return true")
	}
	if _, err := g.TopologicalSort(); err != ErrCircularDependency {
		t.Errorf("expected ErrCircularDependency, got %v", err)
	}
}

func TestGraphValidate(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})

	if err := g.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestGraphValidateEmpty(t *testing.T) {
	g := NewExecutionGraph()
	if err := g.Validate(); err == nil {
		t.Error("expected error for empty graph")
	}
}

func TestGraphSubGraph(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddNode(&Node{ID: "c"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "b", To: "c", Type: EdgeDependency})

	sub, err := g.SubGraph([]NodeID{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if sub.NodeCount() != 2 {
		t.Errorf("expected 2 nodes, got %d", sub.NodeCount())
	}
	if sub.EdgeCount() != 1 {
		t.Errorf("expected 1 edge, got %d", sub.EdgeCount())
	}
}

func TestGraphParallelSets(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddNode(&Node{ID: "c"})
	_ = g.AddEdge(Edge{From: "a", To: "c", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "b", To: "c", Type: EdgeDependency})

	sets, err := g.ParallelSets()
	if err != nil {
		t.Fatal(err)
	}
	// a and b should be in set 0, c in set 1
	if len(sets) != 2 {
		t.Fatalf("expected 2 sets, got %d", len(sets))
	}
	if len(sets[0]) != 2 {
		t.Errorf("expected 2 nodes in first set, got %d", len(sets[0]))
	}
	if len(sets[1]) != 1 || sets[1][0] != "c" {
		t.Errorf("expected [c] in second set, got %v", sets[1])
	}
}

func TestGraphRootAndLeafNodes(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddNode(&Node{ID: "c"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})
	_ = g.AddEdge(Edge{From: "b", To: "c", Type: EdgeDependency})

	roots := g.RootNodes()
	if len(roots) != 1 || roots[0] != "a" {
		t.Errorf("expected root [a], got %v", roots)
	}
	leaves := g.LeafNodes()
	if len(leaves) != 1 || leaves[0] != "c" {
		t.Errorf("expected leaf [c], got %v", leaves)
	}
}

func TestGraphClone(t *testing.T) {
	g := NewExecutionGraph()
	_ = g.AddNode(&Node{ID: "a"})
	_ = g.AddNode(&Node{ID: "b"})
	_ = g.AddEdge(Edge{From: "a", To: "b", Type: EdgeDependency})

	clone := g.Clone()
	if clone.NodeCount() != 2 || clone.EdgeCount() != 1 {
		t.Error("clone should have same structure")
	}

	// Modify clone, original should be unaffected
	_ = clone.AddNode(&Node{ID: "c"})
	if g.NodeCount() != 2 {
		t.Error("original should not be affected by clone modification")
	}
}
