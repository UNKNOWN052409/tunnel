package cognitive

import (
	"sync"
)

// ──────────────────────────────────────────────
// Subsystem Connector — defines which subsystem
// connects to which bus and configures wiring.
// ──────────────────────────────────────────────

// SubsystemConnector maps subsystems to their bus connections.
type SubsystemConnector struct {
	mu         sync.RWMutex
	subsystems map[SubsystemID]*SubsystemWiring
}

// SubsystemWiring defines the bus connections for a single subsystem.
type SubsystemWiring struct {
	SubsystemID   SubsystemID `json:"subsystem_id"`
	Subscribes    []string    `json:"subscribes"`     // bus names this subsystem subscribes to
	Publishes     []string    `json:"publishes"`      // bus names this subsystem publishes to
	Coordination  []string    `json:"coordination"`   // coordination channels
	Enabled       bool        `json:"enabled"`
}

// NewSubsystemConnector creates an empty subsystem connector.
func NewSubsystemConnector() *SubsystemConnector {
	return &SubsystemConnector{
		subsystems: make(map[SubsystemID]*SubsystemWiring),
	}
}

// Register defines the bus wiring for a subsystem.
func (sc *SubsystemConnector) Register(id SubsystemID, wiring *SubsystemWiring) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.subsystems[id] = wiring
}

// Get returns the wiring for a subsystem.
func (sc *SubsystemConnector) Get(id SubsystemID) (*SubsystemWiring, bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	w, ok := sc.subsystems[id]
	return w, ok
}

// List returns all registered subsystem IDs.
func (sc *SubsystemConnector) List() []SubsystemID {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	ids := make([]SubsystemID, 0, len(sc.subsystems))
	for id := range sc.subsystems {
		ids = append(ids, id)
	}
	return ids
}

// Subscribers returns all subsystem IDs that subscribe to a given bus.
func (sc *SubsystemConnector) Subscribers(busName string) []SubsystemID {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	var ids []SubsystemID
	for id, w := range sc.subsystems {
		for _, b := range w.Subscribes {
			if b == busName {
				ids = append(ids, id)
				break
			}
		}
	}
	return ids
}

// Publishers returns all subsystem IDs that publish to a given bus.
func (sc *SubsystemConnector) Publishers(busName string) []SubsystemID {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	var ids []SubsystemID
	for id, w := range sc.subsystems {
		for _, b := range w.Publishes {
			if b == busName {
				ids = append(ids, id)
				break
			}
		}
	}
	return ids
}

// ──────────────────────────────────────────────
// Default subsystem wiring
// ──────────────────────────────────────────────

// DefaultWiring returns the default bus connections for all 16 subsystems.
func DefaultWiring() map[SubsystemID]*SubsystemWiring {
	return map[SubsystemID]*SubsystemWiring{
		SubRuntimeKernel: {
			SubsystemID:  SubRuntimeKernel,
			Subscribes:   []string{"coordination", "event", "decision"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"lifecycle", "health"},
			Enabled:      true,
		},
		SubTransportLayer: {
			SubsystemID:  SubTransportLayer,
			Subscribes:   []string{"decision", "policy", "optimization"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"transport"},
			Enabled:      true,
		},
		SubTunnelLayer: {
			SubsystemID:  SubTunnelLayer,
			Subscribes:   []string{"decision", "coordination"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"tunnel"},
			Enabled:      true,
		},
		SubRoutingEngine: {
			SubsystemID:  SubRoutingEngine,
			Subscribes:   []string{"decision", "optimization", "policy"},
			Publishes:    []string{"event", "telemetry", "experience"},
			Coordination: []string{"route"},
			Enabled:      true,
		},
		SubPerformanceEngine: {
			SubsystemID:  SubPerformanceEngine,
			Subscribes:   []string{"optimization", "intent"},
			Publishes:    []string{"telemetry", "event", "optimization"},
			Coordination: []string{"performance"},
			Enabled:      true,
		},
		SubKnowledgeEngine: {
			SubsystemID:  SubKnowledgeEngine,
			Subscribes:   []string{"event", "decision"},
			Publishes:    []string{"knowledge", "experience", "policy"},
			Coordination: []string{"knowledge"},
			Enabled:      true,
		},
		SubLearningEngine: {
			SubsystemID:  SubLearningEngine,
			Subscribes:   []string{"knowledge", "experience"},
			Publishes:    []string{"knowledge", "prediction"},
			Coordination: []string{"learning"},
			Enabled:      false, // foundation only
		},
		SubSecurityEngine: {
			SubsystemID:  SubSecurityEngine,
			Subscribes:   []string{"event", "coordination"},
			Publishes:    []string{"decision", "policy", "event"},
			Coordination: []string{"security"},
			Enabled:      true,
		},
		SubSelfHealingEngine: {
			SubsystemID:  SubSelfHealingEngine,
			Subscribes:   []string{"event", "coordination", "decision"},
			Publishes:    []string{"event", "telemetry", "experience"},
			Coordination: []string{"recovery"},
			Enabled:      true,
		},
		SubExecutionEngine: {
			SubsystemID:  SubExecutionEngine,
			Subscribes:   []string{"decision", "coordination", "policy"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"execution"},
			Enabled:      true,
		},
		SubDistributedEngine: {
			SubsystemID:  SubDistributedEngine,
			Subscribes:   []string{"coordination", "decision"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"consensus", "membership"},
			Enabled:      true,
		},
		SubPluginEngine: {
			SubsystemID:  SubPluginEngine,
			Subscribes:   []string{"event", "decision", "coordination"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"plugin"},
			Enabled:      true,
		},
		SubObservability: {
			SubsystemID:  SubObservability,
			Subscribes:   []string{"event", "telemetry"},
			Publishes:    []string{"telemetry", "event", "prediction"},
			Coordination: []string{"monitoring"},
			Enabled:      true,
		},
		SubControlPlane: {
			SubsystemID:  SubControlPlane,
			Subscribes:   []string{"event", "decision", "coordination"},
			Publishes:    []string{"decision", "intent", "event"},
			Coordination: []string{"control"},
			Enabled:      true,
		},
		SubDeployment: {
			SubsystemID:  SubDeployment,
			Subscribes:   []string{"coordination", "decision"},
			Publishes:    []string{"event", "telemetry"},
			Coordination: []string{"deployment"},
			Enabled:      true,
		},
		SubCrossPlatform: {
			SubsystemID:  SubCrossPlatform,
			Subscribes:   []string{"coordination", "event"},
			Publishes:    []string{"telemetry", "event"},
			Coordination: []string{"platform"},
			Enabled:      true,
		},
		SubHotspotOverlay: {
			SubsystemID:  SubHotspotOverlay,
			Subscribes:   []string{"coordination", "decision", "policy", "intent"},
			Publishes:    []string{"event", "telemetry", "experience"},
			Coordination: []string{"overlay", "migration"},
			Enabled:      true,
		},
		SubDigitalTwin: {
			SubsystemID:  SubDigitalTwin,
			Subscribes:   []string{"coordination", "decision", "event", "telemetry"},
			Publishes:    []string{"event", "prediction", "telemetry", "knowledge"},
			Coordination: []string{"twin", "simulation"},
			Enabled:      true,
		},
		SubICEE: {
			SubsystemID:  SubICEE,
			Subscribes:   []string{"event", "telemetry", "coordination", "knowledge", "intent", "prediction", "experience"},
			Publishes:    []string{"decision", "intent", "experience", "knowledge", "recommendation"},
			Coordination: []string{"icee", "recommendation"},
			Enabled:      true,
		},
		SubFGTGE: {
			SubsystemID:  SubFGTGE,
			Subscribes:   []string{"event", "telemetry", "knowledge", "intent", "prediction", "experience", "decision"},
			Publishes:    []string{"knowledge", "recommendation", "decision", "genome"},
			Coordination: []string{"genome", "evolution", "selection"},
			Enabled:      true,
		},
	}
}
