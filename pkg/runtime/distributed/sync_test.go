package distributed

import (
	"testing"
	"time"
)

func TestSyncEngineFullSync(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	ms := NewMetadataStore()
	cs := NewClusterState("test")
	cs.Update(reg)

	transport := NewInProcessSyncTransport()
	se := NewSyncEngine(reg, ms, cs, transport, cfg)

	// Register self in transport
	transport.Register(selfID, se)

	batch, err := se.GenerateFullSync(SyncCapabilities | SyncNodeMetadata | SyncClusterState)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if batch == nil {
		t.Fatal("expected non-nil batch")
	}
	if batch.NodeID != selfID {
		t.Fatalf("expected self ID, got %s", batch.NodeID)
	}
	if batch.Scope != SyncCapabilities|SyncNodeMetadata|SyncClusterState {
		t.Fatalf("expected all scopes, got %d", batch.Scope)
	}
}

func TestSyncEngineDeltaSync(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	ms := NewMetadataStore()
	cs := NewClusterState("test")
	cs.Update(reg)

	transport := NewInProcessSyncTransport()
	se := NewSyncEngine(reg, ms, cs, transport, cfg)
	transport.Register(selfID, se)

	remoteVersions := NewVersionVector()
	batch, err := se.GenerateDeltaSync(SyncCapabilities|SyncNodeMetadata, remoteVersions)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if batch == nil {
		t.Fatal("expected non-nil batch")
	}
}

func TestSyncEngineReceiveBatch(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	ms := NewMetadataStore()
	cs := NewClusterState("test")
	transport := NewInProcessSyncTransport()
	se := NewSyncEngine(reg, ms, cs, transport, cfg)

	batch := &SyncBatch{
		Entries: []SyncEntry{
			{
				Key:     "capability:test-node:test.cap",
				Value:   Capability{Name: "test.cap", Version: "1.0"},
				NodeID:  "test-node",
				Version: 1,
			},
			{
				Key:     "metadata:test-node",
				Value:   NodeMetadata{Version: "2.0", Region: "eu-west"},
				NodeID:  "test-node",
				Version: 2,
			},
		},
		Scope:   SyncCapabilities | SyncNodeMetadata,
		NodeID:  GenerateNodeID("sender"),
		Complete: true,
	}

	if err := se.ReceiveSyncBatch(batch); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
}

func TestSyncEngineInProcessTransport(t *testing.T) {
	cfg := DefaultConfig()
	id1 := GenerateNodeID("node1")
	reg1 := NewNodeRegistry(cfg, id1)
	_ = reg1.Register(NewNodeInfo(id1, "node1", "addr1", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg1.UpdateState(id1, NodeActive, "")

	id2 := GenerateNodeID("node2")
	reg2 := NewNodeRegistry(cfg, id2)
	_ = reg2.Register(NewNodeInfo(id2, "node2", "addr2", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg2.UpdateState(id2, NodeActive, "")

	ms1 := NewMetadataStore()
	ms2 := NewMetadataStore()
	cs1 := NewClusterState("test")
	cs2 := NewClusterState("test")

	transport := NewInProcessSyncTransport()

	se1 := NewSyncEngine(reg1, ms1, cs1, transport, cfg)
	se2 := NewSyncEngine(reg2, ms2, cs2, transport, cfg)

	transport.Register(id1, se1)
	transport.Register(id2, se2)

	// Sync from node1 to node2 via transport
	batch, err := se1.GenerateFullSync(SyncCapabilities | SyncNodeMetadata)
	if err != nil {
		t.Fatalf("generate full sync error: %v", err)
	}

	if err := transport.SendSyncBatch(id2, batch); err != nil {
		t.Fatalf("send sync batch error: %v", err)
	}

	// se2 should have 1 sync after receiving
	if se2.SyncCount() != 1 {
		t.Fatalf("expected 1 sync on se2, got %d", se2.SyncCount())
	}
}

func TestSyncEngineSyncWithPeer(t *testing.T) {
	cfg := DefaultConfig()
	id1 := GenerateNodeID("node1")
	reg1 := NewNodeRegistry(cfg, id1)
	_ = reg1.Register(NewNodeInfo(id1, "node1", "addr1", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg1.UpdateState(id1, NodeActive, "")

	id2 := GenerateNodeID("node2")
	reg2 := NewNodeRegistry(cfg, id2)
	_ = reg2.Register(NewNodeInfo(id2, "node2", "addr2", NewCapabilitySet(), NodeMetadata{Version: "1.0"}))
	_ = reg2.UpdateState(id2, NodeActive, "")

	ms1 := NewMetadataStore()
	ms2 := NewMetadataStore()
	cs1 := NewClusterState("test")
	cs2 := NewClusterState("test")

	transport := NewInProcessSyncTransport()
	se1 := NewSyncEngine(reg1, ms1, cs1, transport, cfg)
	se2 := NewSyncEngine(reg2, ms2, cs2, transport, cfg)

	transport.Register(id1, se1)
	transport.Register(id2, se2)

	// Sync from node1 to node2 (full sync)
	err := se1.SyncWithPeer(id2, SyncCapabilities|SyncNodeMetadata, false)
	if err != nil {
		t.Fatalf("sync with peer error: %v", err)
	}
}

func TestSyncEngineMetrics(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	ms := NewMetadataStore()
	cs := NewClusterState("test")
	transport := NewInProcessSyncTransport()
	se := NewSyncEngine(reg, ms, cs, transport, cfg)

	if se.SyncCount() != 0 {
		t.Fatal("expected initial sync count 0")
	}
	if se.SyncErrors() != 0 {
		t.Fatal("expected initial sync errors 0")
	}
}

func TestDCFEEngine(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.NodeID == "" {
		cfg.NodeID = "test-dcfe"
	}
	cfg.NodeName = "test-dcfe"
	cfg.MaxNodes = 10

	transport := NewInProcessSyncTransport()
	dcfe, err := NewDCFE(cfg, transport)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if dcfe.State() != DCFECreated {
		t.Fatalf("expected CREATED, got %s", dcfe.State())
	}
}

func TestDCFEInitStartStop(t *testing.T) {
	cfg := DefaultConfig()
	cfg.NodeID = "test-dcfe-full"
	cfg.NodeName = "test-dcfe-full"

	transport := NewInProcessSyncTransport()
	dcfe, err := NewDCFE(cfg, transport)
	if err != nil {
		t.Fatalf("new dcfe error: %v", err)
	}

	if err := dcfe.Init(nil); err != nil {
		t.Fatalf("init error: %v", err)
	}

	if dcfe.State() != DCFERunning {
		t.Fatalf("expected RUNNING, got %s", dcfe.State())
	}

	dcfe.Start()
	dcfe.Join()

	time.Sleep(200 * time.Millisecond)

	// Registry should have self node
	node, ok := dcfe.Registry().Get(NodeID(cfg.NodeID))
	if !ok {
		t.Fatal("expected self node in registry")
	}
	if node.State != NodeActive {
		t.Fatalf("expected ACTIVE, got %s", node.State)
	}

	dcfe.Stop()
	if dcfe.State() != DCFEStopped {
		t.Fatalf("expected STOPPED, got %s", dcfe.State())
	}
}

func TestDCFEObservability(t *testing.T) {
	cfg := DefaultConfig()
	cfg.NodeID = "test-obs"
	cfg.NodeName = "test-obs"

	transport := NewInProcessSyncTransport()
	dcfe, err := NewDCFE(cfg, transport)
	if err != nil {
		t.Fatalf("new dcfe error: %v", err)
	}
	_ = dcfe.Init(nil)
	dcfe.Start()
	dcfe.Join()
	defer dcfe.Stop()

	time.Sleep(200 * time.Millisecond)

	obs := dcfe.Observability()

	// Node health
	health := obs.NodeHealth()
	if len(health) == 0 {
		t.Fatal("expected non-empty node health")
	}

	// Federation status (no federations yet)
	fedStatus := obs.FederationStatus()
	if len(fedStatus) != 0 {
		t.Fatalf("expected 0 federations, got %d", len(fedStatus))
	}

	// Cluster state — update it first
	dcfe.ClusterState().Update(dcfe.Registry())
	cs := obs.ClusterStateSnapshot()
	if cs.NodeCount == 0 {
		t.Fatal("expected non-zero node count")
	}

	// Sync metrics
	metrics := obs.SyncMetrics()
	if _, ok := metrics["total_syncs"]; !ok {
		t.Fatal("expected total_syncs metric")
	}

	// Capability distribution
	capDist := obs.CapabilityDistribution()
	t.Logf("capability distribution: %v", capDist)
}

func TestInProcessSyncTransportMultiNode(t *testing.T) {
	// Create 3 nodes in a single cluster for in-process testing
	cfg := DefaultConfig()
	cfg.MaxNodes = 10

	transport := NewInProcessSyncTransport()

	// Create DCFE for 3 nodes
	var dcfes []*DCFE
	for i := 1; i <= 3; i++ {
		c := cfg
		c.NodeID = "multi-node"
		c.NodeName = "multi-node"
		nodeCfg := DefaultConfig()
		nodeCfg.NodeName = "node"
		nodeCfg.NodeID = "node"

		dcfe, err := NewDCFE(c, transport)
		if err != nil {
			t.Fatalf("failed to create DCFE %d: %v", i, err)
		}
		_ = dcfe.Init(nil)
		dcfe.Start()
		dcfe.Join()
		dcfes = append(dcfes, dcfe)
	}

	time.Sleep(200 * time.Millisecond)

	// Stop all
	for _, d := range dcfes {
		d.Leave()
		d.Stop()
	}
	t.Logf("multi-node test completed with %d nodes", len(dcfes))
}

func TestDCFEConcurrentAccess(t *testing.T) {
	cfg := DefaultConfig()
	cfg.NodeID = "concurrent-test"
	cfg.NodeName = "concurrent-test"
	cfg.MaxNodes = 50

	transport := NewInProcessSyncTransport()
	dcfe, err := NewDCFE(cfg, transport)
	if err != nil {
		t.Fatalf("new dcfe error: %v", err)
	}
	_ = dcfe.Init(nil)
	dcfe.Start()
	defer dcfe.Stop()

	done := make(chan struct{}, 20)
	for i := 0; i < 20; i++ {
		go func(i int) {
			defer func() { done <- struct{}{} }()
			id := GenerateNodeID("conc")
			node := NewNodeInfo(id, "node", "addr", NewCapabilitySet(), NodeMetadata{})
			_ = dcfe.Registry().Register(node)
			_ = dcfe.Registry().UpdateState(id, NodeActive, "")
			_, _ = dcfe.Registry().Get(id)
		}(i)
	}
	for i := 0; i < 20; i++ {
		<-done
	}

	count := dcfe.Registry().Count()
	if count < 20 {
		t.Fatalf("expected at least 20 nodes, got %d", count)
	}
}
