package twin

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// SimulationEngine — safe what-if analysis
// ──────────────────────────────────────────────

// SimulationEngine performs simulations based on the current model state.
// Simulations copy state, apply actions, and predict outcomes without
// affecting live traffic.
type SimulationEngine struct {
	mu sync.RWMutex

	// Reference to parent engine
	engine *DigitalTwinEngine

	// Simulation counter
	simCount atomic.Int64
}

// SimulationKind categorizes the type of simulation.
type SimulationKind string

const (
	SimPolicy    SimulationKind = "policy"
	SimRoute     SimulationKind = "route"
	SimRecovery  SimulationKind = "recovery"
	SimResource  SimulationKind = "resource"
)

// SimulationResult captures the outcome of a simulation.
type SimulationResult struct {
	Kind        SimulationKind         `json:"kind"`
	EntityID    NodeID                 `json:"entity_id"`
	Actions     []string               `json:"actions"`
	InitialState map[string]float64    `json:"initial_state"`
	FinalState   map[string]float64    `json:"final_state"`
	Confidence  Confidence             `json:"confidence"`
	Duration    time.Duration          `json:"duration"` // simulated duration
	Timestamp   time.Time              `json:"timestamp"`
	Changes     map[string]float64     `json:"changes"` // metric → delta
	Warnings    []string               `json:"warnings,omitempty"`
}

// NewSimulationEngine creates a new SimulationEngine.
func NewSimulationEngine(engine *DigitalTwinEngine) *SimulationEngine {
	return &SimulationEngine{
		engine: engine,
	}
}

// Name returns the engine name.
func (se *SimulationEngine) Name() string { return "simulation.engine" }

// Simulate runs what-if analysis on model state.
// It copies the current model state, applies actions, and predicts outcomes.
// Does NOT affect live traffic or model state.
func (se *SimulationEngine) Simulate(entityID NodeID, kind SimulationKind, actions []string, duration time.Duration) (*SimulationResult, error) {
	state, ok := se.engine.GetModel(entityID)
	if !ok {
		return nil, fmt.Errorf("twin: entity %s not found for simulation", entityID)
	}

	// Deep copy current state
	initialState := make(map[string]float64)
	for k, v := range state.Current {
		initialState[k] = v
	}

	// Apply actions on the copy
	finalState := make(map[string]float64)
	for k, v := range initialState {
		finalState[k] = v
	}

	var warnings []string

	for _, action := range actions {
		switch {
		case action == "apply_backup":
			// Simulate falling back to backup interface
			finalState["congestion"] = math.Max(0, finalState["congestion"]-0.2)
			finalState["stability"] = math.Min(1.0, finalState["stability"]+0.1)
			finalState["latency_ms"] = math.Max(0, finalState["latency_ms"]*1.3) // backup may be slower

		case action == "switch_to_wifi":
			finalState["power_consumption"] = math.Min(1.0, finalState["power_consumption"]+0.15)
			finalState["bandwidth_mbps"] = finalState["bandwidth_mbps"] * 2.0 // assume faster
			finalState["cost"] = 0

		case action == "switch_to_mobile":
			finalState["power_consumption"] = math.Min(1.0, finalState["power_consumption"]+0.3)
			finalState["bandwidth_mbps"] = finalState["bandwidth_mbps"] * 0.7 // may be slower
			finalState["cost"] = math.Min(1.0, finalState["cost"]+0.4)

		case action == "reduce_qos":
			finalState["congestion"] = math.Max(0, finalState["congestion"]-0.15)
			finalState["latency_ms"] = finalState["latency_ms"] * 1.5 // higher latency at lower QoS
			finalState["bandwidth_mbps"] = finalState["bandwidth_mbps"] * 0.5

		case action == "increase_power":
			finalState["power_consumption"] = math.Min(1.0, finalState["power_consumption"]+0.2)
			finalState["signal_quality"] = math.Min(1.0, finalState["signal_quality"]+0.1)
			finalState["bandwidth_mbps"] = finalState["bandwidth_mbps"] * 1.2

		case action == "throttle":
			finalState["bandwidth_mbps"] = finalState["bandwidth_mbps"] * 0.5
			finalState["congestion"] = math.Max(0, finalState["congestion"]-0.3)
			finalState["temperature"] = math.Max(0, finalState["temperature"]-10)

		case action == "retry":
			finalState["retry_count"] = 0
			finalState["packet_loss"] = math.Max(0, finalState["packet_loss"]-0.1)
			finalState["stability"] = math.Min(1.0, finalState["stability"]+0.2)

		default:
			warnings = append(warnings, fmt.Sprintf("unknown action: %s (applied no-op)", action))
		}
	}

	// Calculate changes
	changes := make(map[string]float64)
	for k := range finalState {
		oldVal := initialState[k]
		newVal := finalState[k]
		changes[k] = newVal - oldVal
	}

	// Confidence decreases with simulation complexity
	samples := state.Confidence.Samples
	confidence := NewConfidence(0.6, samples)
	if len(actions) > 2 {
		confidence.Score *= (1.0 - float64(len(actions))*0.1)
	}
	if confidence.Score < 0.1 {
		confidence.Score = 0.1
	}

	// Check for unrealistic predictions
	for k, v := range finalState {
		if v < 0 || v > 1.0 {
			if k != "latency_ms" && k != "bandwidth_mbps" && k != "temperature" && k != "retry_count" {
				warnings = append(warnings, fmt.Sprintf("metric %s out of expected range [0,1]: %f", k, v))
			}
		}
	}

	se.simCount.Add(1)
	se.engine.simulations.Add(1)

	return &SimulationResult{
		Kind:         kind,
		EntityID:     entityID,
		Actions:      actions,
		InitialState: initialState,
		FinalState:   finalState,
		Confidence:   confidence,
		Duration:     duration,
		Timestamp:    time.Now(),
		Changes:      changes,
		Warnings:     warnings,
	}, nil
}

// SimulatePolicy simulates the effect of a policy change.
func (se *SimulationEngine) SimulatePolicy(entityID NodeID, policyActions []string) (*SimulationResult, error) {
	return se.Simulate(entityID, SimPolicy, policyActions, 30*time.Second)
}

// SimulateRoute simulates a route change.
func (se *SimulationEngine) SimulateRoute(entityID NodeID, routeActions []string) (*SimulationResult, error) {
	return se.Simulate(entityID, SimRoute, routeActions, 15*time.Second)
}

// SimulateRecovery simulates a recovery action.
func (se *SimulationEngine) SimulateRecovery(entityID NodeID, recoveryActions []string) (*SimulationResult, error) {
	return se.Simulate(entityID, SimRecovery, recoveryActions, 10*time.Second)
}

// SimulateResource simulates a resource allocation change.
func (se *SimulationEngine) SimulateResource(entityID NodeID, resourceActions []string) (*SimulationResult, error) {
	return se.Simulate(entityID, SimResource, resourceActions, 60*time.Second)
}

// Count returns the number of simulations run.
func (se *SimulationEngine) Count() int64 {
	return se.simCount.Load()
}

// Ensure fmt and math are used.
var _ = fmt.Sprintf
var _ = math.Pi
var _ sync.Cond
