package twin

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Core identifiers
// ──────────────────────────────────────────────

// NodeID uniquely identifies an entity in the network graph.
type NodeID string

// LinkID uniquely identifies a directed edge in the network graph.
type LinkID string

// FlowID uniquely identifies a data flow.
type FlowID string

// EntityType classifies the kind of network entity.
type EntityType int8

const (
	EntityInterface  EntityType = iota // Network interface
	EntityHotspot                      // Hotspot overlay entity
	EntityOverlay                      // Overlay connection
	EntityRoute                        // Route entry
	EntityPolicy                       // Policy
	EntitySession                      // Transport/tunnel session
	EntityTransport                    // Transport protocol
	EntityFlow                         // Data flow
	EntityNode                         // Topology node (peer/runtime instance)
	EntityCapability                   // Interface capability
	EntityDependency                   // Dependency relationship
	EntitySystem                       // System-level entity (scheduler, runtime, etc.)
	EntityResource                     // Resource (CPU, memory, etc.)
	EntityThermal                      // Thermal state
	EntityPower                        // Power state
)

func (t EntityType) String() string {
	switch t {
	case EntityInterface:
		return "interface"
	case EntityHotspot:
		return "hotspot"
	case EntityOverlay:
		return "overlay"
	case EntityRoute:
		return "route"
	case EntityPolicy:
		return "policy"
	case EntitySession:
		return "session"
	case EntityTransport:
		return "transport"
	case EntityFlow:
		return "flow"
	case EntityNode:
		return "node"
	case EntityCapability:
		return "capability"
	case EntityDependency:
		return "dependency"
	case EntityResource:
		return "resource"
	case EntityThermal:
		return "thermal"
	case EntityPower:
		return "power"
	default:
		return "unknown"
	}
}

// ──────────────────────────────────────────────
// TwinID — implements cognitive compatibility
// ──────────────────────────────────────────────

// TwinID uniquely identifies a digital twin instance.
type TwinID string

// ──────────────────────────────────────────────
// Model observability
// ──────────────────────────────────────────────

// ModelKind identifies a specific model within the twin.
type ModelKind string

const (
	ModelLink       ModelKind = "link"
	ModelFlow       ModelKind = "flow"
	ModelSession    ModelKind = "session"
	ModelTransport  ModelKind = "transport"
	ModelOverlay    ModelKind = "overlay"
	ModelResource   ModelKind = "resource"
	ModelCapability ModelKind = "capability"
)

// ──────────────────────────────────────────────
// Confidence — every prediction/model exposes this
// ──────────────────────────────────────────────

// Confidence represents the reliability of a model value or prediction.
type Confidence struct {
	Score       float64 `json:"score"`       // 0.0 (guessing) to 1.0 (certain)
	Samples     int     `json:"samples"`     // number of observations supporting this
	Variance    float64 `json:"variance"`    // statistical variance among samples
	Age         int64   `json:"age"`         // UnixNano of last update
	Degradation float64 `json:"degradation"` // rate of confidence decay (0.0=none, 1.0=rapid)
}

// NewConfidence creates a Confidence with default values.
func NewConfidence(score float64, samples int) Confidence {
	if score < 0 {
		score = 0
	}
	if score > 1.0 {
		score = 1.0
	}
	if samples < 1 {
		samples = 1
	}
	return Confidence{
		Score:       score,
		Samples:     samples,
		Age:         time.Now().UnixNano(),
		Degradation: 0.1, // default: moderate decay
	}
}

// Decay reduces confidence based on elapsed time since Age.
// Score is clamped to [0, 1] to prevent negative or >1 values after long
// periods of inactivity.
func (c *Confidence) Decay() {
	if c == nil {
		return
	}
	elapsed := time.Duration(time.Now().UnixNano() - c.Age)
	// Decay by degradation rate per minute
	decay := c.Degradation * elapsed.Minutes()
	if decay > 0 {
		c.Score -= decay
	}
	if c.Score < 0 {
		c.Score = 0
	}
	if c.Score > 1 {
		c.Score = 1
	}
}

// ──────────────────────────────────────────────
// ModelSnapshot — a point-in-time copy of model state
// ──────────────────────────────────────────────

// ModelSnapshot captures the full state of a model at a point in time.
type ModelSnapshot struct {
	EntityID   NodeID             `json:"entity_id"`
	EntityType EntityType         `json:"entity_type"`
	Kind       ModelKind          `json:"kind"`
	State      map[string]float64 `json:"state"`
	Labels     map[string]string  `json:"labels,omitempty"`
	Confidence Confidence         `json:"confidence"`
	Timestamp  int64              `json:"timestamp"` // UnixNano
}

// ──────────────────────────────────────────────
// ModelState — current, historical, predicted state envelope
// ──────────────────────────────────────────────

// ModelState wraps the current, historical, and predicted state for an entity.
type ModelState struct {
	EntityID    NodeID             `json:"entity_id"`
	EntityType  EntityType         `json:"entity_type"`
	Kind        ModelKind          `json:"kind"`
	Current     map[string]float64 `json:"current"`
	Confidence  Confidence         `json:"confidence"`
	LastUpdated int64              `json:"last_updated"`
}

// ──────────────────────────────────────────────
// Observation — a single data point fed to the twin
// ──────────────────────────────────────────────

// Observation is a raw measurement or event fed into the digital twin.
type Observation struct {
	EntityID   NodeID             `json:"entity_id"`
	EntityType EntityType         `json:"entity_type"`
	Kind       ModelKind          `json:"kind"`
	Metrics    map[string]float64 `json:"metrics"`
	Labels     map[string]string  `json:"labels,omitempty"`
	Timestamp  int64              `json:"timestamp"`
}

// ──────────────────────────────────────────────
// Observer interface — sources of live data
// ──────────────────────────────────────────────

// Observer produces observations for the digital twin.
type Observer interface {
	// Observe returns the latest observations.
	Observe() ([]Observation, error)
	// Name returns the observer name.
	Name() string
}

// ──────────────────────────────────────────────
// Event types for twin state changes
// ──────────────────────────────────────────────

// EventType classifies twin events.
type EventType string

const (
	EventEntityAdded      EventType = "entity.added"
	EventEntityRemoved    EventType = "entity.removed"
	EventEntityUpdated    EventType = "entity.updated"
	EventObservation      EventType = "observation"
	EventPrediction       EventType = "prediction"
	EventSimulation       EventType = "simulation"
	EventConfidenceChange EventType = "confidence.change"
)

// Event represents a twin event.
type Event struct {
	Type      EventType         `json:"type"`
	EntityID  NodeID            `json:"entity_id,omitempty"`
	Kind      ModelKind         `json:"kind,omitempty"`
	Details   map[string]string `json:"details,omitempty"`
	Timestamp int64             `json:"timestamp"`
}

// EventHandler is a callback for twin events.
type EventHandler func(Event)

// ──────────────────────────────────────────────
// DigitalTwinEngine — the central twin orchestrator
// ──────────────────────────────────────────────

// DigitalTwinEngine is the core orchestrator for the Network Digital Twin.
// It manages model state, coordinates observers, and provides snapshot/
// query APIs for downstream consumers.
type DigitalTwinEngine struct {
	mu sync.RWMutex

	// Identity
	id TwinID

	// Lifecycle state
	phase atomic.Int32

	// Models by entity ID
	states map[string]*ModelState

	// Graph representation
	graph *NetworkGraph

	// History storage
	history *HistoryStore

	// Observers
	observers []Observer

	// Event handlers
	handlers []EventHandler

	// Prediction engine
	predictor *PredictionEngine

	// Simulation engine
	simulator *SimulationEngine

	// Observation loop
	observeInterval time.Duration
	stopCh          chan struct{}
	doneCh          chan struct{}

	// Stats
	observations atomic.Int64
	predictions  atomic.Int64
	simulations  atomic.Int64

	logger func(format string, args ...interface{})
}

// Phase constants for twin lifecycle.
const (
	TwinPhaseCreated  int32 = 0
	TwinPhaseInit     int32 = 1
	TwinPhaseRunning  int32 = 2
	TwinPhaseStopping int32 = 3
	TwinPhaseStopped  int32 = 4
)

// DigitalTwinConfig configures the DigitalTwinEngine.
type DigitalTwinConfig struct {
	ID               TwinID
	ObserveInterval  time.Duration // interval between observation collection cycles
	HistoryRetention time.Duration // how long to retain historical data
	MaxHistoryPoints int           // max data points per entity
	EnablePrediction bool
	EnableSimulation bool
}

// DefaultDigitalTwinConfig returns sensible defaults.
func DefaultDigitalTwinConfig() DigitalTwinConfig {
	return DigitalTwinConfig{
		ID:               "network.digital.twin",
		ObserveInterval:  5 * time.Second,
		HistoryRetention: 30 * time.Minute,
		MaxHistoryPoints: 360, // 30 min at 5s intervals
		EnablePrediction: true,
		EnableSimulation: true,
	}
}

// NewDigitalTwinEngine creates a new DigitalTwinEngine.
func NewDigitalTwinEngine(cfg DigitalTwinConfig) *DigitalTwinEngine {
	if cfg.ObserveInterval <= 0 {
		cfg.ObserveInterval = 5 * time.Second
	}
	if cfg.HistoryRetention <= 0 {
		cfg.HistoryRetention = 30 * time.Minute
	}
	if cfg.MaxHistoryPoints <= 0 {
		cfg.MaxHistoryPoints = 360
	}

	engine := &DigitalTwinEngine{
		id:              cfg.ID,
		states:          make(map[string]*ModelState),
		graph:           NewNetworkGraph(),
		history:         NewHistoryStore(cfg.HistoryRetention, cfg.MaxHistoryPoints),
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
		observeInterval: cfg.ObserveInterval,
		logger:          func(format string, args ...interface{}) {},
	}

	if cfg.EnablePrediction {
		engine.predictor = NewPredictionEngine(engine)
	}
	if cfg.EnableSimulation {
		engine.simulator = NewSimulationEngine(engine)
	}

	return engine
}

// SetLogger sets the engine logger.
func (dte *DigitalTwinEngine) SetLogger(logger func(string, ...interface{})) {
	if logger != nil {
		dte.logger = logger
	}
}

// ID returns the twin engine's identifier.
func (dte *DigitalTwinEngine) ID() TwinID { return dte.id }

// Phase returns the current lifecycle phase.
func (dte *DigitalTwinEngine) Phase() int32 { return dte.phase.Load() }

// Name returns the twin engine name (implements cognitive.DigitalTwin).
func (dte *DigitalTwinEngine) Name() string { return string(dte.id) }

// Init initializes the twin engine.
func (dte *DigitalTwinEngine) Init() error {
	if !dte.phase.CompareAndSwap(TwinPhaseCreated, TwinPhaseInit) {
		return fmt.Errorf("twin: engine already initialized (phase=%d)", dte.phase.Load())
	}
	dte.logger("twin: initializing digital twin engine (%s)", dte.id)
	return nil
}

// AddObserver registers an observation source.
func (dte *DigitalTwinEngine) AddObserver(o Observer) {
	dte.mu.Lock()
	defer dte.mu.Unlock()
	dte.observers = append(dte.observers, o)
}

// AddEventHandler registers an event handler.
func (dte *DigitalTwinEngine) AddEventHandler(h EventHandler) {
	dte.mu.Lock()
	defer dte.mu.Unlock()
	dte.handlers = append(dte.handlers, h)
}

// RegisterModel registers or updates a model state for an entity.
func (dte *DigitalTwinEngine) RegisterModel(entityID NodeID, entityType EntityType, kind ModelKind, initial map[string]float64) {
	dte.mu.Lock()
	defer dte.mu.Unlock()

	key := string(entityID)
	if _, exists := dte.states[key]; !exists {
		dte.states[key] = &ModelState{
			EntityID:   entityID,
			EntityType: entityType,
			Kind:       kind,
			Current:    make(map[string]float64),
			Confidence: NewConfidence(1.0, 1),
		}
	}

	// Merge initial values
	state := dte.states[key]
	for k, v := range initial {
		state.Current[k] = v
	}
	state.LastUpdated = time.Now().UnixNano()

	dte.fireEvent(Event{
		Type:      EventEntityAdded,
		EntityID:  entityID,
		Kind:      kind,
		Timestamp: time.Now().UnixNano(),
	})
}

// UpdateModel updates the model state for an entity with new measurements.
func (dte *DigitalTwinEngine) UpdateModel(entityID NodeID, metrics map[string]float64, labels map[string]string) {
	dte.mu.Lock()
	defer dte.mu.Unlock()

	key := string(entityID)
	state, exists := dte.states[key]
	if !exists {
		return
	}

	// Record historical data point
	point := HistoryPoint{
		Timestamp: time.Now(),
		Values:    make(map[string]float64),
	}

	// Update current state
	for k, v := range metrics {
		oldVal, hadBefore := state.Current[k]
		state.Current[k] = v
		point.Values[k] = v

		// Track change magnitude
		if hadBefore && oldVal != 0 {
			change := (v - oldVal) / oldVal
			if change < 0 {
				change = -change
			}
			// Record variance in confidence
			variance := state.Confidence.Variance*0.9 + change*0.1
			state.Confidence.Variance = variance
		}
	}

	state.LastUpdated = time.Now().UnixNano()
	state.Confidence.Age = state.LastUpdated

	// Increase sample count
	state.Confidence.Samples++

	// Store history
	dte.history.Append(key, point)

	dte.fireEvent(Event{
		Type:      EventEntityUpdated,
		EntityID:  entityID,
		Kind:      state.Kind,
		Details:   labels,
		Timestamp: time.Now().UnixNano(),
	})
}

// GetModel returns the current model state for an entity.
func (dte *DigitalTwinEngine) GetModel(entityID NodeID) (*ModelState, bool) {
	dte.mu.RLock()
	defer dte.mu.RUnlock()
	state, ok := dte.states[string(entityID)]
	if !ok {
		return nil, false
	}
	return state, true
}

// ListModels returns all registered model states.
func (dte *DigitalTwinEngine) ListModels() []*ModelState {
	dte.mu.RLock()
	defer dte.mu.RUnlock()
	result := make([]*ModelState, 0, len(dte.states))
	for _, state := range dte.states {
		result = append(result, state)
	}
	// Sort for deterministic output
	sort.Slice(result, func(i, j int) bool {
		return result[i].EntityID < result[j].EntityID
	})
	return result
}

// Snapshot captures the full model state at a point in time.
func (dte *DigitalTwinEngine) Snapshot() []ModelSnapshot {
	dte.mu.RLock()
	defer dte.mu.RUnlock()

	snapshots := make([]ModelSnapshot, 0, len(dte.states))
	for _, state := range dte.states {
		snapshot := ModelSnapshot{
			EntityID:   state.EntityID,
			EntityType: state.EntityType,
			Kind:       state.Kind,
			State:      make(map[string]float64),
			Confidence: state.Confidence,
			Timestamp:  state.LastUpdated,
		}
		for k, v := range state.Current {
			snapshot.State[k] = v
		}
		snapshots = append(snapshots, snapshot)
	}
	return snapshots
}

// Start begins the observation loop.
func (dte *DigitalTwinEngine) Start() error {
	if !dte.phase.CompareAndSwap(TwinPhaseInit, TwinPhaseRunning) {
		return fmt.Errorf("twin: engine cannot start (phase=%d)", dte.phase.Load())
	}

	dte.logger("twin: starting observation loop (interval=%v, observers=%d)",
		dte.observeInterval, len(dte.observers))

	go dte.observationLoop()
	return nil
}

// Stop gracefully stops the observation loop.
func (dte *DigitalTwinEngine) Stop() error {
	dte.phase.Store(TwinPhaseStopping)
	close(dte.stopCh)
	<-dte.doneCh
	dte.phase.Store(TwinPhaseStopped)
	dte.logger("twin: engine stopped (observations=%d, predictions=%d, simulations=%d)",
		dte.observations.Load(), dte.predictions.Load(), dte.simulations.Load())
	return nil
}

// observationLoop runs the periodic observation collection cycle.
func (dte *DigitalTwinEngine) observationLoop() {
	defer close(dte.doneCh)

	ticker := time.NewTicker(dte.observeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-dte.stopCh:
			return
		case <-ticker.C:
			dte.collectObservations()
		}
	}
}

// collectObservations polls all registered observers.
func (dte *DigitalTwinEngine) collectObservations() {
	dte.mu.RLock()
	observers := make([]Observer, len(dte.observers))
	copy(observers, dte.observers)
	dte.mu.RUnlock()

	for _, obs := range observers {
		observations, err := obs.Observe()
		if err != nil {
			dte.logger("twin: observer %s error: %v", obs.Name(), err)
			continue
		}
		for _, o := range observations {
			dte.ingestObservation(o)
		}
	}
}

// ingestObservation processes a single observation into the model.
func (dte *DigitalTwinEngine) ingestObservation(o Observation) {
	dte.observations.Add(1)

	// Ensure the model is registered
	dte.mu.RLock()
	_, exists := dte.states[string(o.EntityID)]
	dte.mu.RUnlock()

	if !exists {
		dte.RegisterModel(o.EntityID, o.EntityType, o.Kind, o.Metrics)
	} else {
		dte.UpdateModel(o.EntityID, o.Metrics, o.Labels)
	}

	dte.fireEvent(Event{
		Type:      EventObservation,
		EntityID:  o.EntityID,
		Kind:      o.Kind,
		Timestamp: o.Timestamp,
	})

	// Trigger prediction if enabled
	if dte.predictor != nil {
		dte.predictor.Ingest(o)
	}
}

// GetTwin returns the current twin state (implements cognitive.DigitalTwin).
func (dte *DigitalTwinEngine) GetTwin(entity string) (*cognitiveTwinState, error) {
	state, ok := dte.GetModel(NodeID(entity))
	if !ok {
		return nil, fmt.Errorf("twin: entity not found: %s", entity)
	}

	return &cognitiveTwinState{
		ID:          string(dte.id),
		Entity:      entity,
		State:       copyFloat64Map(state.Current),
		LastUpdated: state.LastUpdated,
		Confidence:  state.Confidence.Score,
	}, nil
}

// Simulate runs a simulation (implements cognitive.DigitalTwin).
func (dte *DigitalTwinEngine) Simulate(entity string, actions []string, duration int64) (*cognitiveTwinState, error) {
	if dte.simulator == nil {
		return nil, fmt.Errorf("twin: simulation not enabled")
	}

	result, err := dte.simulator.Simulate(NodeID(entity), SimPolicy, actions, time.Duration(duration))
	if err != nil {
		return nil, err
	}

	return &cognitiveTwinState{
		ID:          string(dte.id),
		Entity:      entity,
		State:       result.FinalState,
		LastUpdated: result.Timestamp.UnixNano(),
		Confidence:  result.Confidence.Score,
	}, nil
}

// Stats returns operational statistics.
func (dte *DigitalTwinEngine) Stats() (obs, pred, sim int64) {
	return dte.observations.Load(), dte.predictions.Load(), dte.simulations.Load()
}

// Graph returns the network graph.
func (dte *DigitalTwinEngine) Graph() *NetworkGraph {
	return dte.graph
}

// History returns the history store.
func (dte *DigitalTwinEngine) History() *HistoryStore {
	return dte.history
}

// Predictor returns the prediction engine.
func (dte *DigitalTwinEngine) Predictor() *PredictionEngine {
	return dte.predictor
}

// Simulator returns the simulation engine.
func (dte *DigitalTwinEngine) Simulator() *SimulationEngine {
	return dte.simulator
}

// ──────────────────────────────────────────────
// Helper: fire event
// ──────────────────────────────────────────────

func (dte *DigitalTwinEngine) fireEvent(event Event) {
	for _, h := range dte.handlers {
		h(event)
	}
}

// ──────────────────────────────────────────────
// Helper: copy map
// ──────────────────────────────────────────────

func copyFloat64Map(m map[string]float64) map[string]float64 {
	if m == nil {
		return nil
	}
	c := make(map[string]float64, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// ──────────────────────────────────────────────
// cognitiveTwinState — local copy of the cognitive.TwinState shape
// to avoid an import cycle (twin -> cognitive -> ...)
// ──────────────────────────────────────────────

// cognitiveTwinState mirrors cognitive.TwinState for implementing DigitalTwin.
type cognitiveTwinState struct {
	ID          string             `json:"id"`
	Entity      string             `json:"entity"`
	State       map[string]float64 `json:"state"`
	LastUpdated int64              `json:"last_updated"`
	Confidence  float64            `json:"confidence"`
}

// Ensure imports are used.
