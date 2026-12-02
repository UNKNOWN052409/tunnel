package orchestrator

import (
	"fmt"
	"sort"
)

// DependencyGraph builds start/shutdown ordering from registered components.
type DependencyGraph struct {
	components map[ComponentID]*graphNode
}

type graphNode struct {
	Component
	deps map[ComponentID]bool // set of dependencies
}

// NewDependencyGraph builds a graph from registry components.
func NewDependencyGraph(comps []Component) (*DependencyGraph, error) {
	dg := &DependencyGraph{
		components: make(map[ComponentID]*graphNode),
	}

	// Build node index.
	for _, c := range comps {
		id := c.ID()
		dg.components[id] = &graphNode{
			Component: c,
			deps:      make(map[ComponentID]bool),
		}
	}

	// Resolve dependency edges.
	for _, c := range comps {
		id := c.ID()
		node := dg.components[id]
		for _, depID := range c.Dependencies() {
			if _, exists := dg.components[depID]; !exists {
				return nil, fmt.Errorf("orchestrator: component %q depends on %q which is not registered", id, depID)
			}
			node.deps[depID] = true
		}
	}

	// Detect cycles via DFS.
	visited := make(map[ComponentID]bool)
	stack := make(map[ComponentID]bool)

	var visit func(id ComponentID) error
	visit = func(id ComponentID) error {
		visited[id] = true
		stack[id] = true

		node, exists := dg.components[id]
		if !exists {
			return fmt.Errorf("orchestrator: component %q not found in graph", id)
		}

		for depID := range node.deps {
			if stack[depID] {
				return fmt.Errorf("orchestrator: circular dependency detected: %q -> %q", id, depID)
			}
			if !visited[depID] {
				if err := visit(depID); err != nil {
					return err
				}
			}
		}

		delete(stack, id)
		return nil
	}

	for _, c := range comps {
		if !visited[c.ID()] {
			if err := visit(c.ID()); err != nil {
				return nil, err
			}
		}
	}

	return dg, nil
}

// TopologicalOrder returns start order (dependencies first).
func (dg *DependencyGraph) TopologicalOrder() []ComponentID {
	// Kahn's algorithm.
	inDegree := make(map[ComponentID]int)
	for id, node := range dg.components {
		if _, ok := inDegree[id]; !ok {
			inDegree[id] = 0
		}
		for range node.deps {
			inDegree[id]++
		}
	}

	queue := make([]ComponentID, 0)
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	// Among zero-degree nodes, prefer lower priority (earlier start).
	sort.Slice(queue, func(i, j int) bool {
		ni := dg.components[queue[i]]
		nj := dg.components[queue[j]]
		if ni.Priority() != nj.Priority() {
			return ni.Priority() < nj.Priority()
		}
		return ni.ID() < nj.ID()
	})

	out := make([]ComponentID, 0, len(dg.components))
	for len(queue) > 0 {
		// Pop front.
		id := queue[0]
		queue = queue[1:]
		out = append(out, id)

		// Decrease in-degree of components that depend on id.
		for candidateID, cn := range dg.components {
			if cn.deps[id] {
				inDegree[candidateID]--
				if inDegree[candidateID] == 0 {
					queue = append(queue, candidateID)
				}
			}
		}

		sort.Slice(queue, func(i, j int) bool {
			ni := dg.components[queue[i]]
			nj := dg.components[queue[j]]
			if ni.Priority() != nj.Priority() {
				return ni.Priority() < nj.Priority()
			}
			return ni.ID() < nj.ID()
		})
	}

	if len(out) != len(dg.components) {
		// Should not happen because we validated no cycles in constructor,
		// but guard for safety.
		return out
	}
	return out
}

// ReverseOrder returns shutdown order (reverse of topological start order).
func (dg *DependencyGraph) ReverseOrder() []ComponentID {
	order := dg.TopologicalOrder()
	reversed := make([]ComponentID, len(order))
	for i, id := range order {
		reversed[len(order)-1-i] = id
	}
	return reversed
}

// MissingDependencies returns dependencies that are not registered.
func (dg *DependencyGraph) MissingDependencies(id ComponentID) []ComponentID {
	node, exists := dg.components[id]
	if !exists {
		return nil
	}
	var missing []ComponentID
	for depID := range node.deps {
		if _, ok := dg.components[depID]; !ok {
			missing = append(missing, depID)
		}
	}
	return missing
}

// Validate checks for missing dependencies and returns error on any.
func (dg *DependencyGraph) Validate() error {
	for id, node := range dg.components {
		for depID := range node.deps {
			if _, exists := dg.components[depID]; !exists {
				return fmt.Errorf("orchestrator: component %q depends on %q which is not registered", id, depID)
			}
		}
	}
	return nil
}
