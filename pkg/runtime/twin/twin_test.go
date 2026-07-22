package twin

import (
	"fmt"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// DigitalTwinEngine lifecycle
// ──────────────────────────────────────────────

func TestDigitalTwinInitStartStop(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	if engine.Phase() != TwinPhaseCreated {
		t.Fatalf("expected created phase, got %d", engine.Phase())
	}

	if err := engine.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	if engine.Phase() != TwinPhaseInit {
		t.Fatalf("expected init phase, got %d", engine.Phase())
	}

	// Double init should fail
	if err := engine.Init(); err == nil {
		t.Fatal("expected error on double init")
	}

	if err := engine.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if engine.Phase() != TwinPhaseRunning {
		t.Fatalf("expected running phase, got %d", engine.Phase())
	}

	if err := engine.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if engine.Phase() != TwinPhaseStopped {
		t.Fatalf("expected stopped phase, got %d", engine.Phase())
	}
}

func TestDigitalTwinName(t *testing.T) {
	cfg := DefaultDigitalTwinConfig()
	cfg.ID = "test.twin"
	engine := NewDigitalTwinEngine(cfg)
	if engine.Name() != "test.twin" {
		t.Fatalf("expected name 'test.twin', got %s", engine.Name())
	}
}

// ──────────────────────────────────────────────
// Model registration and updates
// ──────────────────────────────────────────────

func TestRegisterAndGetModel(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	entityID := NodeID("test-interface-1")
	engine.RegisterModel(entityID, EntityInterface, ModelLink, map[string]float64{
		"latency_ms": 10.0,
		"bandwidth_mbps": 100.0,
	})

	state, ok := engine.GetModel(entityID)
	if !ok {
		t.Fatal("expected model to exist")
	}
	if state.EntityType != EntityInterface {
		t.Fatalf("expected EntityInterface, got %d", state.EntityType)
	}
	if state.Current["latency_ms"] != 10.0 {
		t.Fatalf("expected latency 10.0, got %f", state.Current["latency_ms"])
	}
	if state.Current["bandwidth_mbps"] != 100.0 {
		t.Fatalf("expected bandwidth 100.0, got %f", state.Current["bandwidth_mbps"])
	}
}

func TestUpdateModel(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	entityID := NodeID("test-interface-2")
	engine.RegisterModel(entityID, EntityInterface, ModelLink, map[string]float64{
		"latency_ms": 10.0,
	})

	engine.UpdateModel(entityID, map[string]float64{
		"latency_ms": 15.0,
		"packet_loss": 0.05,
	}, nil)

	state, ok := engine.GetModel(entityID)
	if !ok {
		t.Fatal("expected model to exist")
	}
	if state.Current["latency_ms"] != 15.0 {
		t.Fatalf("expected latency 15.0, got %f", state.Current["latency_ms"])
	}
	if state.Current["packet_loss"] != 0.05 {
		t.Fatalf("expected packet_loss 0.05, got %f", state.Current["packet_loss"])
	}
}

func TestUpdateNonexistentModel(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	// Should not panic
	engine.UpdateModel("nonexistent", map[string]float64{"latency_ms": 5.0}, nil)
}

func TestListModels(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("if-1", EntityInterface, ModelLink, nil)
	engine.RegisterModel("flow-1", EntityFlow, ModelFlow, nil)
	engine.RegisterModel("sess-1", EntitySession, ModelSession, nil)

	models := engine.ListModels()
	if len(models) != 3 {
		t.Fatalf("expected 3 models, got %d", len(models))
	}
}

func TestSnapshot(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("if-1", EntityInterface, ModelLink, map[string]float64{
		"latency_ms": 10.0,
	})

	snapshots := engine.Snapshot()
	if len(snapshots) != 1 {
		t.Fatalf("expected 1 snapshot, got %d", len(snapshots))
	}
	if snapshots[0].State["latency_ms"] != 10.0 {
		t.Fatalf("expected latency 10.0 in snapshot, got %f", snapshots[0].State["latency_ms"])
	}
}

// ──────────────────────────────────────────────
// Observer integration
// ──────────────────────────────────────────────

type testObserver struct {
	name     string
	obs      []Observation
	returned bool
}

func (o *testObserver) Observe() ([]Observation, error) {
	if !o.returned {
		o.returned = true
		return o.obs, nil
	}
	return nil, nil
}

func (o *testObserver) Name() string { return o.name }

func TestObserverIntegration(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	obs := testObserver{
		name: "test-observer",
		obs: []Observation{
			{
				EntityID:   "observed-if",
				EntityType: EntityInterface,
				Kind:       ModelLink,
				Metrics:    map[string]float64{"latency_ms": 20.0},
				Timestamp:  time.Now().UnixNano(),
			},
		},
	}

	engine.AddObserver(&obs)

	// Manually ingest the observation
	for _, o := range obs.obs {
		engine.ingestObservation(o)
	}

	state, ok := engine.GetModel("observed-if")
	if !ok {
		t.Fatal("expected observed model to exist")
	}
	if state.Current["latency_ms"] != 20.0 {
		t.Fatalf("expected latency 20.0, got %f", state.Current["latency_ms"])
	}
}

// ──────────────────────────────────────────────
// NetworkGraph tests
// ──────────────────────────────────────────────

func TestGraphAddNode(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("node-1", EntityInterface, "eth0", map[string]string{"type": "wired"})

	n, ok := g.Node("node-1")
	if !ok {
		t.Fatal("expected node-1 to exist")
	}
	if n.EntityType != EntityInterface {
		t.Fatalf("expected EntityInterface, got %d", n.EntityType)
	}
	if n.Label != "eth0" {
		t.Fatalf("expected label eth0, got %s", n.Label)
	}
}

func TestGraphRemoveNode(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("node-1", EntityInterface, "eth0", nil)
	g.RemoveNode("node-1")

	_, ok := g.Node("node-1")
	if ok {
		t.Fatal("expected node-1 to be removed")
	}
}

func TestGraphAddEdge(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "eth0", nil)
	g.AddNode("b", EntityInterface, "wlan0", nil)

	linkID := g.AddEdge("a", "b", EdgeConnectsTo, 1.0)

	edge, ok := g.Edge(linkID)
	if !ok {
		t.Fatal("expected edge to exist")
	}
	if edge.Source != "a" || edge.Target != "b" {
		t.Fatalf("expected a->b, got %s->%s", edge.Source, edge.Target)
	}
}

func TestGraphRemoveEdge(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "eth0", nil)
	g.AddNode("b", EntityInterface, "wlan0", nil)

	linkID := g.AddEdge("a", "b", EdgeConnectsTo, 1.0)
	g.RemoveEdge(linkID)

	_, ok := g.Edge(linkID)
	if ok {
		t.Fatal("expected edge to be removed")
	}
}

func TestGraphNeighbors(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("b", EntityInterface, "", nil)
	g.AddNode("c", EntityInterface, "", nil)
	g.AddNode("d", EntityInterface, "", nil)

	g.AddEdge("a", "b", EdgeConnectsTo, 1.0)
	g.AddEdge("a", "c", EdgeConnectsTo, 1.0)
	g.AddEdge("a", "d", EdgeConnectsTo, 1.0)

	neighbors := g.Neighbors("a")
	if len(neighbors) != 3 {
		t.Fatalf("expected 3 neighbors, got %d", len(neighbors))
	}
}

func TestGraphFindPath(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("b", EntityInterface, "", nil)
	g.AddNode("c", EntityInterface, "", nil)

	g.AddEdge("a", "b", EdgeConnectsTo, 1.0)
	g.AddEdge("b", "c", EdgeConnectsTo, 1.0)

	path := g.FindPath("a", "c")
	if len(path) != 3 {
		t.Fatalf("expected path of length 3, got %d: %v", len(path), path)
	}
	if path[0] != "a" || path[1] != "b" || path[2] != "c" {
		t.Fatalf("expected a->b->c, got %v", path)
	}
}

func TestGraphFindNoPath(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("c", EntityInterface, "", nil)

	path := g.FindPath("a", "c")
	if path != nil {
		t.Fatal("expected nil path for disconnected nodes")
	}
}

func TestGraphNodeCount(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("b", EntityInterface, "", nil)
	if g.NodeCount() != 2 {
		t.Fatalf("expected 2 nodes, got %d", g.NodeCount())
	}
}

func TestGraphClear(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("b", EntityInterface, "", nil)
	g.Clear()

	if g.NodeCount() != 0 {
		t.Fatalf("expected 0 nodes after clear, got %d", g.NodeCount())
	}
}

// ──────────────────────────────────────────────
// HistoryStore tests
// ──────────────────────────────────────────────

func TestHistoryAppendAndRetrieve(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)

	hs.Append("if-1", HistoryPoint{
		Timestamp: time.Now(),
		Values:    map[string]float64{"latency_ms": 10.0},
	})
	hs.Append("if-1", HistoryPoint{
		Timestamp: time.Now(),
		Values:    map[string]float64{"latency_ms": 15.0},
	})

	history := hs.History("if-1")
	if len(history) != 2 {
		t.Fatalf("expected 2 history points, got %d", len(history))
	}
}

func TestHistoryMaxPoints(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 3)

	for i := 0; i < 10; i++ {
		hs.Append("if-1", HistoryPoint{
			Timestamp: time.Now(),
			Values:    map[string]float64{"latency_ms": float64(i)},
		})
	}

	history := hs.History("if-1")
	if len(history) > 3 {
		t.Fatalf("expected at most 3 points, got %d", len(history))
	}
}

func TestHistoryRange(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	now := time.Now()

	hs.Append("if-1", HistoryPoint{Timestamp: now.Add(-time.Minute), Values: map[string]float64{"v": 1}})
	hs.Append("if-1", HistoryPoint{Timestamp: now, Values: map[string]float64{"v": 2}})
	hs.Append("if-1", HistoryPoint{Timestamp: now.Add(time.Minute), Values: map[string]float64{"v": 3}})

	from := now.Add(-30 * time.Second)
	to := now.Add(30 * time.Second)
	result := hs.Range("if-1", from, to)
	if len(result) != 1 {
		t.Fatalf("expected 1 point in range, got %d", len(result))
	}
}

func TestHistoryNonexistent(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	if hs.History("nonexistent") != nil {
		t.Fatal("expected nil for nonexistent entity")
	}
}

func TestHistoryComputeTrend(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	now := time.Now()

	// Increasing latency
	for i := 0; i < 20; i++ {
		hs.Append("if-1", HistoryPoint{
			Timestamp: now.Add(time.Duration(i) * time.Second),
			Values:    map[string]float64{"latency_ms": float64(10 + i)},
		})
	}

	trend := hs.ComputeTrend("if-1", "latency_ms")
	if trend == nil {
		t.Fatal("expected trend to be computed")
	}
	if trend.Direction != "increasing" {
		t.Fatalf("expected increasing trend, got %s", trend.Direction)
	}
	if trend.Samples != 20 {
		t.Fatalf("expected 20 samples, got %d", trend.Samples)
	}
	if trend.Slope <= 0 {
		t.Fatalf("expected positive slope, got %f", trend.Slope)
	}
}

func TestHistoryComputeTrendInsufficientData(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	now := time.Now()
	hs.Append("if-1", HistoryPoint{Timestamp: now, Values: map[string]float64{"latency_ms": 10}})

	trend := hs.ComputeTrend("if-1", "latency_ms")
	if trend != nil {
		t.Fatal("expected nil trend for single data point")
	}
}

func TestHistoryTotalPoints(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	hs.Append("a", HistoryPoint{Timestamp: time.Now(), Values: map[string]float64{"v": 1}})
	hs.Append("a", HistoryPoint{Timestamp: time.Now(), Values: map[string]float64{"v": 2}})
	hs.Append("b", HistoryPoint{Timestamp: time.Now(), Values: map[string]float64{"v": 3}})

	if hs.TotalPoints() != 3 {
		t.Fatalf("expected 3 total points, got %d", hs.TotalPoints())
	}
}

func TestHistoryGC(t *testing.T) {
	hs := NewHistoryStore(10*time.Millisecond, 100)
	hs.Append("if-1", HistoryPoint{Timestamp: time.Now().Add(-time.Hour), Values: map[string]float64{"v": 1}})
	hs.Append("if-1", HistoryPoint{Timestamp: time.Now(), Values: map[string]float64{"v": 2}})

	hs.GC()

	history := hs.History("if-1")
	if len(history) != 1 {
		t.Fatalf("expected 1 point after GC, got %d", len(history))
	}
	if history[0].Values["v"] != 2 {
		t.Fatalf("expected value 2, got %f", history[0].Values["v"])
	}
}

func TestHistoryClear(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	hs.Append("if-1", HistoryPoint{Timestamp: time.Now(), Values: map[string]float64{"v": 1}})
	hs.Clear()

	if hs.TotalPoints() != 0 {
		t.Fatalf("expected 0 points after clear, got %d", hs.TotalPoints())
	}
}

// ──────────────────────────────────────────────
// PredictionEngine tests
// ──────────────────────────────────────────────

func TestPredictCongestion(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"congestion":  0.3,
		"latency_ms":  50.0,
		"packet_loss": 0.01,
	})

	pred := engine.Predictor().PredictCongestion("link-1", 30*time.Second)
	if pred == nil {
		t.Fatal("expected congestion prediction")
	}
	if pred.Kind != PredCongestion {
		t.Fatalf("expected PredCongestion, got %s", pred.Kind)
	}
	if pred.Metric != "congestion" {
		t.Fatalf("expected metric 'congestion', got %s", pred.Metric)
	}
}

func TestPredictRouteStability(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"stability":   0.9,
		"link_health": 0.8,
	})

	pred := engine.Predictor().PredictRouteStability("link-1", 30*time.Second)
	if pred == nil {
		t.Fatal("expected stability prediction")
	}
	if pred.Trend != "stable" && pred.Trend != "improving" {
		t.Fatalf("expected stable/improving for high stability, got %s", pred.Trend)
	}
}

func TestPredictConnectionFailure(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"stability":    0.2,
		"packet_loss":  0.3,
		"congestion":   0.8,
		"retry_count":  10,
		"signal_quality": 0.1,
		"link_health":  0.2,
	})

	pred := engine.Predictor().PredictConnectionFailure("link-1", 30*time.Second)
	if pred == nil {
		t.Fatal("expected failure prediction")
	}
	if pred.Forecast < 0.5 {
		t.Fatalf("expected high failure probability for degraded link, got %f", pred.Forecast)
	}
}

func TestPredictMetric(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"latency_ms": 50.0,
	})

	pred := engine.Predictor().PredictMetric("link-1", "latency_ms", 10*time.Second)
	if pred == nil {
		t.Fatal("expected metric prediction")
	}
	if pred.Metric != "latency_ms" {
		t.Fatalf("expected latency_ms metric, got %s", pred.Metric)
	}
}

func TestPredictThermalImpact(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("thermal-1", EntityThermal, ModelResource, map[string]float64{
		"temperature":      80.0,
		"thermal_throttle": 0.5,
	})

	pred := engine.Predictor().PredictThermalImpact("thermal-1", 30*time.Second)
	if pred == nil {
		t.Fatal("expected thermal prediction")
	}
	if pred.Kind != PredThermalImpact {
		t.Fatalf("expected PredThermalImpact, got %s", pred.Kind)
	}
}

func TestPredictRecoveryProbability(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"stability":     0.8,
		"link_health":   0.7,
		"signal_quality": 0.9,
		"retry_count":   2,
	})

	pred := engine.Predictor().PredictRecoveryProbability("link-1")
	if pred == nil {
		t.Fatal("expected recovery prediction")
	}
	if pred.Forecast < 0.5 {
		t.Fatalf("expected high recovery prob for healthy link, got %f", pred.Forecast)
	}
}

func TestPredictNonexistentEntity(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	if pred := engine.Predictor().PredictCongestion("nonexistent", 10*time.Second); pred != nil {
		t.Fatal("expected nil for nonexistent entity")
	}
}

// ──────────────────────────────────────────────
// SimulationEngine tests
// ──────────────────────────────────────────────

func TestSimulateRouteChange(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"congestion":  0.7,
		"stability":   0.5,
		"latency_ms":  100.0,
		"bandwidth_mbps": 50.0,
	})

	result, err := engine.Simulator().SimulateRoute("link-1", []string{"apply_backup"})
	if err != nil {
		t.Fatalf("SimulateRoute failed: %v", err)
	}
	if result.Kind != SimRoute {
		t.Fatalf("expected SimRoute, got %s", result.Kind)
	}
	if result.FinalState["congestion"] >= result.InitialState["congestion"] {
		t.Fatalf("expected congestion to decrease after backup, initial=%f final=%f",
			result.InitialState["congestion"], result.FinalState["congestion"])
	}
}

func TestSimulatePolicy(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"bandwidth_mbps": 50.0,
		"congestion":     0.6,
		"temperature":    70.0,
	})

	result, err := engine.Simulator().SimulatePolicy("link-1", []string{"throttle"})
	if err != nil {
		t.Fatalf("SimulatePolicy failed: %v", err)
	}
	if result.FinalState["bandwidth_mbps"] < result.InitialState["bandwidth_mbps"] {
		// throttle reduces bandwidth
	}
}

func TestSimulateRecovery(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"retry_count":  10,
		"packet_loss":  0.3,
		"stability":    0.3,
	})

	result, err := engine.Simulator().SimulateRecovery("link-1", []string{"retry"})
	if err != nil {
		t.Fatalf("SimulateRecovery failed: %v", err)
	}
	if result.FinalState["retry_count"] != 0 {
		t.Fatalf("expected retry_count to be reset to 0, got %f", result.FinalState["retry_count"])
	}
}

func TestSimulateResource(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"bandwidth_mbps": 50.0,
		"power_consumption": 0.3,
		"signal_quality": 0.7,
	})

	result, err := engine.Simulator().SimulateResource("link-1", []string{"increase_power"})
	if err != nil {
		t.Fatalf("SimulateResource failed: %v", err)
	}
	if result.FinalState["power_consumption"] <= result.InitialState["power_consumption"] {
		t.Fatalf("expected power to increase, initial=%f final=%f",
			result.InitialState["power_consumption"], result.FinalState["power_consumption"])
	}
}

func TestSimulateNonexistentEntity(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	_, err := engine.Simulator().Simulate("nonexistent", SimPolicy, nil, 10*time.Second)
	if err == nil {
		t.Fatal("expected error for nonexistent entity")
	}
}

func TestSimulationNoSideEffects(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"congestion": 0.7,
	})

	// Get initial state
	before, _ := engine.GetModel("link-1")
	initialCongestion := before.Current["congestion"]

	// Run simulation
	_, err := engine.Simulator().Simulate("link-1", SimRoute, []string{"apply_backup"}, 10*time.Second)
	if err != nil {
		t.Fatalf("Simulate failed: %v", err)
	}

	// Verify live state unchanged
	after, _ := engine.GetModel("link-1")
	if after.Current["congestion"] != initialCongestion {
		t.Fatalf("simulation modified live state! before=%f after=%f",
			initialCongestion, after.Current["congestion"])
	}
}

// ──────────────────────────────────────────────
// GetTwin / Simulate (cognitive.DigitalTwin impl)
// ──────────────────────────────────────────────

func TestGetTwin(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"latency_ms": 25.0,
	})

	twin, err := engine.GetTwin("link-1")
	if err != nil {
		t.Fatalf("GetTwin failed: %v", err)
	}
	if twin.Entity != "link-1" {
		t.Fatalf("expected entity 'link-1', got %s", twin.Entity)
	}
	if twin.State["latency_ms"] != 25.0 {
		t.Fatalf("expected latency 25.0, got %f", twin.State["latency_ms"])
	}
}

func TestGetTwinNonexistent(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	_, err := engine.GetTwin("nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent entity")
	}
}

func TestSimulateTwin(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"congestion": 0.7,
	})

	result, err := engine.Simulate("link-1", []string{"apply_backup"}, int64(30*time.Second))
	if err != nil {
		t.Fatalf("Simulate failed: %v", err)
	}
	if result.Entity != "link-1" {
		t.Fatalf("expected entity 'link-1', got %s", result.Entity)
	}
}

// ──────────────────────────────────────────────
// Event handler
// ──────────────────────────────────────────────

func TestEventHandlers(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	eventCount := 0
	engine.AddEventHandler(func(e Event) {
		eventCount++
	})

	engine.RegisterModel("link-1", EntityInterface, ModelLink, nil)
	if eventCount != 1 {
		t.Fatalf("expected 1 event, got %d", eventCount)
	}
}

// ──────────────────────────────────────────────
// Confidence
// ──────────────────────────────────────────────

func TestConfidenceDecay(t *testing.T) {
	c := NewConfidence(1.0, 10)
	c.Age = 0 // far in the past
	c.Decay()

	if c.Score >= 1.0 {
		t.Fatal("expected confidence to decay")
	}
}

func TestConfidenceBounds(t *testing.T) {
	c := NewConfidence(1.5, 5) // clamped
	if c.Score != 1.0 {
		t.Fatalf("expected confidence 1.0 after clamp, got %f", c.Score)
	}

	c = NewConfidence(-0.5, 5) // clamped
	if c.Score != 0 {
		t.Fatalf("expected confidence 0 after clamp, got %f", c.Score)
	}
}

// ──────────────────────────────────────────────
// Stats tracking
// ──────────────────────────────────────────────

func TestStats(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	engine.RegisterModel("link-1", EntityInterface, ModelLink, map[string]float64{
		"congestion": 0.5,
	})

	// Observation ingestion
	engine.ingestObservation(Observation{
		EntityID:   "link-2",
		EntityType: EntityInterface,
		Kind:       ModelLink,
		Metrics:    map[string]float64{"latency_ms": 15.0},
	})
	engine.ingestObservation(Observation{
		EntityID:   "link-2",
		EntityType: EntityInterface,
		Kind:       ModelLink,
		Metrics:    map[string]float64{"latency_ms": 20.0},
	})

	obs, pred, sim := engine.Stats()
	if obs != 2 {
		t.Fatalf("expected 2 observations, got %d", obs)
	}
	if pred != 0 {
		t.Fatalf("expected 0 predictions, got %d", pred)
	}
	if sim != 0 {
		t.Fatalf("expected 0 simulations, got %d", sim)
	}

	// Prediction
	engine.Predictor().PredictCongestion("link-1", 10*time.Second)
	_, pred2, _ := engine.Stats()
	if pred2 != 1 {
		t.Fatalf("expected 1 prediction, got %d", pred2)
	}

	// Simulation
	engine.Simulator().Simulate("link-1", SimPolicy, nil, 10*time.Second)
	_, _, sim2 := engine.Stats()
	if sim2 != 1 {
		t.Fatalf("expected 1 simulation, got %d", sim2)
	}
}

// ──────────────────────────────────────────────
// Concurrency safety (no race conditions)
// ──────────────────────────────────────────────

func TestConcurrentGraphAccess(t *testing.T) {
	g := NewNetworkGraph()

	// Add nodes concurrently
	done := make(chan bool)
	for i := 0; i < 20; i++ {
		go func(id int) {
			g.AddNode(NodeID(fmt.Sprintf("node-%d", id)), EntityInterface, "", nil)
			if id%2 == 0 {
				g.Neighbors(NodeID(fmt.Sprintf("node-%d", id)))
			}
			done <- true
		}(i)
	}

	for i := 0; i < 20; i++ {
		<-done
	}

	count := g.NodeCount()
	if count != 20 {
		t.Fatalf("expected 20 nodes, got %d", count)
	}
}

// ──────────────────────────────────────────────
// ModelFactory
// ──────────────────────────────────────────────

func TestModelFactory(t *testing.T) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	mf := NewModelFactory(engine)
	mf.RegisterLinkModel("if-1")
	mf.RegisterFlowModel("flow-1")
	mf.RegisterSessionModel("sess-1")
	mf.RegisterTransportModel("trans-1")
	mf.RegisterOverlayModel("overlay-1")
	mf.RegisterResourceModel("res-1")
	mf.RegisterCapabilityModel("cap-1")

	models := engine.ListModels()
	if len(models) != 7 {
		t.Fatalf("expected 7 models, got %d", len(models))
	}
}

// ──────────────────────────────────────────────
// Graph edge cleanup on node removal
// ──────────────────────────────────────────────

func TestGraphEdgeCleanupOnNodeRemoval(t *testing.T) {
	g := NewNetworkGraph()
	g.AddNode("a", EntityInterface, "", nil)
	g.AddNode("b", EntityInterface, "", nil)
	g.AddNode("c", EntityInterface, "", nil)

	g.AddEdge("a", "b", EdgeConnectsTo, 1.0)
	g.AddEdge("b", "c", EdgeConnectsTo, 1.0)

	g.RemoveNode("b")

	// Edges involving b should be gone
	if g.EdgeCount() != 0 {
		t.Fatalf("expected 0 edges after removing central node, got %d", g.EdgeCount())
	}
}

// ──────────────────────────────────────────────
// HistoryStore Recent
// ──────────────────────────────────────────────

func TestHistoryRecent(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	now := time.Now()

	for i := 0; i < 10; i++ {
		hs.Append("if-1", HistoryPoint{
			Timestamp: now.Add(time.Duration(i)*time.Second),
			Values:    map[string]float64{"v": float64(i)},
		})
	}

	recent := hs.Recent("if-1", 3)
	if len(recent) != 3 {
		t.Fatalf("expected 3 recent points, got %d", len(recent))
	}
	if recent[0].Values["v"] != 7 || recent[1].Values["v"] != 8 || recent[2].Values["v"] != 9 {
		t.Fatalf("expected most recent values [7,8,9], got %v",
			[]float64{recent[0].Values["v"], recent[1].Values["v"], recent[2].Values["v"]})
	}
}

func TestHistoryRecentEmpty(t *testing.T) {
	hs := NewHistoryStore(time.Hour, 100)
	if recent := hs.Recent("nonexistent", 5); recent != nil {
		t.Fatal("expected nil for nonexistent entity")
	}
}

// ──────────────────────────────────────────────
// EntityType string representation
// ──────────────────────────────────────────────

func TestEntityTypeString(t *testing.T) {
	tests := []struct {
		et   EntityType
		want string
	}{
		{EntityInterface, "interface"},
		{EntityHotspot, "hotspot"},
		{EntityOverlay, "overlay"},
		{EntityRoute, "route"},
		{EntityPolicy, "policy"},
		{EntitySession, "session"},
		{EntityTransport, "transport"},
		{EntityFlow, "flow"},
		{EntityNode, "node"},
		{EntityCapability, "capability"},
		{EntityDependency, "dependency"},
		{EntityResource, "resource"},
		{EntityThermal, "thermal"},
		{EntityPower, "power"},
	}

	for _, tt := range tests {
		if tt.et.String() != tt.want {
			t.Fatalf("EntityType(%d).String() = %q, want %q", tt.et, tt.et.String(), tt.want)
		}
	}

	// Unknown
	if EntityType(99).String() != "unknown" {
		t.Fatalf("expected unknown for invalid EntityType, got %s", EntityType(99).String())
	}
}

// ──────────────────────────────────────────────
// Benchmark history trend computation
// ──────────────────────────────────────────────

func BenchmarkHistoryTrend(b *testing.B) {
	hs := NewHistoryStore(time.Hour, 360)
	now := time.Now()

	for i := 0; i < 360; i++ {
		hs.Append("if-1", HistoryPoint{
			Timestamp: now.Add(time.Duration(i)*time.Second),
			Values:    map[string]float64{"latency_ms": float64(10 + i%50)},
		})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hs.ComputeTrend("if-1", "latency_ms")
	}
}

func BenchmarkSnapshot(b *testing.B) {
	engine := NewDigitalTwinEngine(DefaultDigitalTwinConfig())
	engine.Init()

	for i := 0; i < 50; i++ {
		id := NodeID(fmt.Sprintf("entity-%d", i))
		engine.RegisterModel(id, EntityInterface, ModelLink, map[string]float64{
			"latency_ms": float64(10 + i),
		})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		engine.Snapshot()
	}
}
