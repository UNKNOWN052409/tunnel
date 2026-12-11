package orchestration

import (
	"fmt"
	"testing"
)

// FCTR-065: route, buffer, and queue limits must participate in resource
// admission and remain conserved across rejection, release, and reuse.
func TestHistoricalResourceBudgetClassConservation(t *testing.T) {
	classes := []struct {
		name      string
		setLimit  func(*ResourceLimits, int)
		usage     func(ResourceSnapshot) int
		request   func(int) historicalResourceVector
	}{
		{
			name: "routes",
			setLimit: func(limits *ResourceLimits, value int) { limits.MaxRoutes = value },
			usage:    func(usage ResourceSnapshot) int { return usage.Routes },
			request:  func(value int) historicalResourceVector { return historicalResourceVector{routes: value} },
		},
		{
			name: "buffers",
			setLimit: func(limits *ResourceLimits, value int) { limits.MaxBuffers = value },
			usage:    func(usage ResourceSnapshot) int { return usage.Buffers },
			request:  func(value int) historicalResourceVector { return historicalResourceVector{buffers: value} },
		},
		{
			name: "queues",
			setLimit: func(limits *ResourceLimits, value int) { limits.MaxQueues = value },
			usage:    func(usage ResourceSnapshot) int { return usage.Queues },
			request:  func(value int) historicalResourceVector { return historicalResourceVector{queues: value} },
		},
	}

	for _, class := range classes {
		class := class
		t.Run(class.name, func(t *testing.T) {
			for _, capacity := range []int{0, 1, 2, 4} {
				capacity := capacity
				t.Run(fmt.Sprintf("capacity=%d", capacity), func(t *testing.T) {
					limits := ResourceLimits{
						MaxMemory: 64, MaxConnections: 16, MaxWorkers: 16,
						MaxRoutes: 16, MaxBuffers: 16, MaxQueues: 16,
					}
					class.setLimit(&limits, capacity)
					budget := NewResourceBudget(limits)
					ledger := make(map[string]historicalResourceVector)
					var acceptedIDs []string

					assertUsage := func(step string) {
						t.Helper()
						want := historicalResourceUsage(ledger)
						if got := budget.Usage(); got != want {
							t.Fatalf("%s: Usage()=%+v, independent ledger=%+v", step, got, want)
						}
					}

					allocate := func(id string, request historicalResourceVector) bool {
						t.Helper()
						if _, exists := ledger[id]; exists {
							t.Fatalf("duplicate allocation ID %q", id)
						}
						used := historicalResourceUsage(ledger)
						wantAllowed := historicalResourceFits(limits, used, request)
						if got := budget.CanAllocate(request.memory, request.connections, request.workers, request.routes, request.buffers, request.queues); got != wantAllowed {
							t.Fatalf("%s CanAllocate=%v, independent ledger expects %v (used=%+v request=%+v)", id, got, wantAllowed, used, request)
						}
						before := budget.Usage()
						got := budget.Allocate(request.memory, request.connections, request.workers, request.routes, request.buffers, request.queues)
						if got != wantAllowed {
							t.Fatalf("%s Allocate=%v, independent ledger expects %v (used=%+v request=%+v)", id, got, wantAllowed, used, request)
						}
						if got {
							ledger[id] = request
							acceptedIDs = append(acceptedIDs, id)
						} else if after := budget.Usage(); after != before {
							t.Fatalf("%s rejected allocation partially changed usage: before=%+v after=%+v", id, before, after)
						}
						assertUsage(id)
						return got
					}

					release := func(id string) {
					t.Helper()
						request, exists := ledger[id]
						if !exists {
							t.Fatalf("cannot release unaccepted allocation %q", id)
						}
						budget.Release(request.memory, request.connections, request.workers, request.routes, request.buffers, request.queues)
						delete(ledger, id)
						assertUsage("release " + id)
					}

					// Keep every non-target dimension in use so an over-limit mixed
					// request reaches the selected class as its sole failing constraint.
					base := historicalResourceVector{memory: 1, connections: 1, workers: 1, routes: 1, buffers: 1, queues: 1}
					classUnit := class.request(1)
					base = base.without(classUnit)
					if !allocate("base", base) {
						t.Fatal("base allocation unexpectedly rejected")
					}

					for unit := 0; unit < capacity; unit++ {
						if !allocate(fmt.Sprintf("class-unit-%d", unit), classUnit) {
							t.Fatalf("class unit %d rejected below configured capacity %d", unit+1, capacity)
						}
					}
					if got := class.usage(historicalResourceUsage(ledger)); got != capacity {
						t.Fatalf("selected class usage=%d at boundary, want capacity %d", got, capacity)
					}

					allDimensions := historicalResourceVector{memory: 1, connections: 1, workers: 1, routes: 1, buffers: 1, queues: 1}
					if historicalResourceFits(limits, historicalResourceUsage(ledger), allDimensions) {
						t.Fatal("mixed request did not exceed the selected class limit")
					}
					beforeDenied := budget.Usage()
					if allocate("over-limit-mixed", allDimensions) {
						t.Fatal("over-limit mixed allocation was accepted")
					}
					if got := budget.Usage(); got != beforeDenied {
						t.Fatalf("rejected mixed allocation changed usage: before=%+v after=%+v", beforeDenied, got)
					}

					for i := len(acceptedIDs) - 1; i >= 0; i-- {
						release(acceptedIDs[i])
					}
					acceptedIDs = nil
					assertUsage("all matched releases")

					if capacity == 0 {
						if allocate("zero-capacity-reuse", classUnit) {
							t.Fatal("positive allocation was accepted at zero capacity")
						}
						return
					}

					if !allocate("reused-capacity", class.request(capacity)) {
						t.Fatalf("released %s capacity %d was not reusable", class.name, capacity)
					}
					release("reused-capacity")
					assertUsage("final matched release")
				})
			}
		})
	}
}

type historicalResourceVector struct {
	memory      uint64
	connections int
	workers     int
	routes      int
	buffers     int
	queues      int
}

func (vector historicalResourceVector) without(other historicalResourceVector) historicalResourceVector {
	return historicalResourceVector{
		memory:      vector.memory - other.memory,
		connections: vector.connections - other.connections,
		workers:     vector.workers - other.workers,
		routes:      vector.routes - other.routes,
		buffers:     vector.buffers - other.buffers,
		queues:      vector.queues - other.queues,
	}
}

func historicalResourceUsage(ledger map[string]historicalResourceVector) ResourceSnapshot {
	var usage ResourceSnapshot
	for _, allocation := range ledger {
		usage.Memory += allocation.memory
		usage.Connections += allocation.connections
		usage.Workers += allocation.workers
		usage.Routes += allocation.routes
		usage.Buffers += allocation.buffers
		usage.Queues += allocation.queues
	}
	return usage
}

func historicalResourceFits(limits ResourceLimits, used ResourceSnapshot, request historicalResourceVector) bool {
	return used.Memory+request.memory <= limits.MaxMemory &&
		used.Connections+request.connections <= limits.MaxConnections &&
		used.Workers+request.workers <= limits.MaxWorkers &&
		used.Routes+request.routes <= limits.MaxRoutes &&
		used.Buffers+request.buffers <= limits.MaxBuffers &&
		used.Queues+request.queues <= limits.MaxQueues
}
