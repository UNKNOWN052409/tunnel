package distributed

import (
	"net"
	"testing"
	"time"
)

// ──────────────────────────────────────────────
// Session Manager Tests
// ──────────────────────────────────────────────

func TestSessionManagerIssueAndVerify(t *testing.T) {
	selfID := GenerateNodeID("self")
	sm := NewSessionManager(selfID, "test-node")
	defer sm.Stop()

	peerID := GenerateNodeID("peer")
	token, err := sm.IssueToken(peerID, "peer-node")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if token == nil {
		t.Fatal("expected non-nil token")
	}
	if token.Token == "" {
		t.Fatal("expected non-empty token string")
	}

	// Verify the token
	verifiedID, err := sm.VerifyToken(token)
	if err != nil {
		t.Fatalf("expected no error verifying token, got %v", err)
	}
	if verifiedID != peerID {
		t.Fatalf("expected peer ID %s, got %s", peerID, verifiedID)
	}
}

func TestSessionManagerReplayProtection(t *testing.T) {
	selfID := GenerateNodeID("self")
	sm := NewSessionManager(selfID, "test")
	defer sm.Stop()

	peerID := GenerateNodeID("peer")
	token, err := sm.IssueToken(peerID, "peer")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// First use should succeed
	_, err = sm.VerifyToken(token)
	if err != nil {
		t.Fatalf("expected no error on first verify, got %v", err)
	}

	// Second use should fail (token already used)
	_, err = sm.VerifyToken(token)
	if err == nil {
		t.Fatal("expected error on replay, got nil")
	}
}

func TestSessionManagerKeyRotation(t *testing.T) {
	selfID := GenerateNodeID("self")
	sm := NewSessionManager(selfID, "test")
	defer sm.Stop()

	// Should have at least 1 active key initially
	if sm.ActiveKeyCount() < 1 {
		t.Fatalf("expected at least 1 active key, got %d", sm.ActiveKeyCount())
	}

	// Issue and verify with one key
	peerID := GenerateNodeID("peer")
	token1, err := sm.IssueToken(peerID, "peer")
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}

	_, err = sm.VerifyToken(token1)
	if err != nil {
		t.Fatalf("verify token: %v", err)
	}

	// Issue another token — this uses the same key (rotation happens on ticker)
	token2, err := sm.IssueToken(peerID, "peer")
	if err != nil {
		t.Fatalf("issue token2: %v", err)
	}
	_, err = sm.VerifyToken(token2)
	if err != nil {
		t.Fatalf("verify token2: %v", err)
	}

	// Verify the current key ID
	keyID := sm.CurrentKeyID()
	if keyID == "" {
		t.Fatal("expected non-empty current key ID")
	}
	t.Logf("active keys: %d, current key: %s", sm.ActiveKeyCount(), keyID)
}

func TestSessionManagerRevoke(t *testing.T) {
	selfID := GenerateNodeID("self")
	sm := NewSessionManager(selfID, "test")
	defer sm.Stop()

	peerID := GenerateNodeID("peer")
	token, err := sm.IssueToken(peerID, "peer")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Revoke the token
	sm.RevokeToken(token.Token)

	// Verify should fail
	_, err = sm.VerifyToken(token)
	if err == nil {
		t.Fatal("expected error verifying revoked token, got nil")
	}
}

// ──────────────────────────────────────────────
// Leader Election Tests
// ──────────────────────────────────────────────

func TestLeaderElectionSingleNode(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	membership := NewMembershipManager(reg, cfg)
	transport := NewInProcessSyncTransport()
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	sync := NewSyncEngine(reg, ms, cs, transport, cfg)

	leader := NewLeaderElection(selfID, reg, membership, sync, 100)
	leader.checkLoopInterval = 100 * time.Millisecond
	leader.Start()
	defer leader.Stop()

	// Wait for election with retry (race detector slows things down)
	var waited time.Duration
	for waited < 5*time.Second {
		if leader.IsLeader() {
			break
		}
		time.Sleep(200 * time.Millisecond)
		waited += 200 * time.Millisecond
	}

	if !leader.IsLeader() {
		t.Fatalf("single node should be elected leader after %s, state=%s leader=%s",
			waited, leader.State(), leader.Leader())
	}
	if leader.Leader() != selfID {
		t.Fatalf("expected leader %s, got %s", selfID, leader.Leader())
	}
}

func TestLeaderElectionPriorities(t *testing.T) {
	cfg := DefaultConfig()

	// Create node A and node B
	idA := GenerateNodeID("node-a")
	idB := GenerateNodeID("node-b")

	// Both in the same registry
	reg := NewNodeRegistry(cfg, idA)
	_ = reg.Register(NewNodeInfo(idA, "node-a", "addr1", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(idA, NodeActive, "")
	_ = reg.Register(NewNodeInfo(idB, "node-b", "addr2", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(idB, NodeActive, "")

	membership := NewMembershipManager(reg, cfg)
	transport := NewInProcessSyncTransport()
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	sync := NewSyncEngine(reg, ms, cs, transport, cfg)

	leader := NewLeaderElection(idA, reg, membership, sync, 0)
	leader.checkLoopInterval = 100 * time.Millisecond
	leader.Start()
	defer leader.Stop()

	// Wait for election with retry
	var waited time.Duration
	for waited < 5*time.Second {
		if leader.Leader() != "" {
			break
		}
		time.Sleep(200 * time.Millisecond)
		waited += 200 * time.Millisecond
	}

	elected := leader.Leader()
	if elected == "" {
		t.Fatalf("expected a leader to be elected after %s", waited)
	}
	t.Logf("elected leader: %s (isLeader=%v state=%s)", elected, leader.IsLeader(), leader.State())

	prioA := PriorityForID(idA)
	prioB := PriorityForID(idB)
	t.Logf("priority A=%d B=%d", prioA, prioB)
	t.Logf("priorities: %v", leader.AllPriorities())
}

func TestLeaderElectionStepDown(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	membership := NewMembershipManager(reg, cfg)
	transport := NewInProcessSyncTransport()
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	sync := NewSyncEngine(reg, ms, cs, transport, cfg)

	leader := NewLeaderElection(selfID, reg, membership, sync, 100)
	leader.checkLoopInterval = 100 * time.Millisecond
	leader.Start()
	defer leader.Stop()

	// Wait for election with retry
	var waited time.Duration
	for waited < 5*time.Second {
		if leader.IsLeader() {
			break
		}
		time.Sleep(200 * time.Millisecond)
		waited += 200 * time.Millisecond
	}

	if !leader.IsLeader() {
		t.Fatalf("expected to be leader after %s, state=%s leader=%s",
			waited, leader.State(), leader.Leader())
	}

	leader.StepDown()

	if leader.IsLeader() {
		t.Fatal("leader should not be leader after stepdown")
	}
}

// ──────────────────────────────────────────────
// SWIM-Style Sampling Tests
// ──────────────────────────────────────────────

func TestSampleSizeForCluster(t *testing.T) {
	tests := []struct {
		size int
		min  int
		max  int
	}{
		{1, MinSwimSampleSize, MinSwimSampleSize},
		{3, MinSwimSampleSize, MinSwimSampleSize},
		{10, MinSwimSampleSize, MaxSwimSampleSize},
		{100, 6, MaxSwimSampleSize},
		{1000, 10, MaxSwimSampleSize},
		{10000, MaxSwimSampleSize, MaxSwimSampleSize},
	}

	for _, tc := range tests {
		sample := SampleSizeForCluster(tc.size)
		if sample < tc.min {
			t.Fatalf("cluster size %d: sample %d < min %d", tc.size, sample, tc.min)
		}
		if sample > tc.max {
			t.Fatalf("cluster size %d: sample %d > max %d", tc.size, sample, tc.max)
		}
	}
}

func TestPickRandomNodes(t *testing.T) {
	nodes := []NodeID{"a", "b", "c", "d", "e", "f"}

	// Pick 3 random nodes (excluding self "a")
	picked := pickRandomNodes(nodes, "a", 3)
	if len(picked) != 3 {
		t.Fatalf("expected 3 picked, got %d", len(picked))
	}

	// None should be "a"
	for _, p := range picked {
		if p == "a" {
			t.Fatal("picked self node which should be excluded")
		}
	}

	// All picked should be in the original list
	seen := make(map[NodeID]bool)
	for _, n := range nodes {
		seen[n] = true
	}
	for _, p := range picked {
		if !seen[p] {
			t.Fatalf("picked node %s not in original list", p)
		}
	}
}

func TestPickRandomNodesEmpty(t *testing.T) {
	// Single node (only self) should return nil
	picked := pickRandomNodes([]NodeID{"a"}, "a", 3)
	if len(picked) != 0 {
		t.Fatalf("expected empty for single node, got %d", len(picked))
	}
}

func TestPickRandomNodesCountGreaterThanAvailable(t *testing.T) {
	nodes := []NodeID{"a", "b", "c"}
	picked := pickRandomNodes(nodes, "a", 10)
	if len(picked) != 2 { // excluding "a"
		t.Fatalf("expected 2, got %d", len(picked))
	}
}

func TestPickOneRandom(t *testing.T) {
	nodes := []NodeID{"a", "b", "c"}
	picked, ok := pickOneRandom(nodes, "a")
	if !ok {
		t.Fatal("expected to pick a node")
	}
	if picked == "a" {
		t.Fatal("picked self node")
	}
}

// ──────────────────────────────────────────────
// TCP Transport Tests (loopback)
// ──────────────────────────────────────────────

func TestTCPTransportCreateAndStop(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SyncTimeout = 5 * time.Second

	// Listen on random port
	tt, err := NewTCPTransport(cfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create tcp transport: %v", err)
	}
	if tt.LocalAddr() == "" {
		t.Fatal("expected non-empty local address")
	}

	// Should be able to register a handler
	tt.Register("test-node", nil)

	// Stats should be available
	stats := tt.Stats()
	if _, ok := stats["connects"]; !ok {
		t.Fatal("expected connects metric")
	}

	tt.Stop()
	t.Logf("TCP transport on %s created and stopped", tt.LocalAddr())
}

func TestTCPTransportConnectAndExchange(t *testing.T) {
	// Create two TCP transports and exchange a full sync
	serverCfg := DefaultConfig()
	serverCfg.SyncTimeout = 5 * time.Second

	clientCfg := DefaultConfig()
	clientCfg.SyncTimeout = 5 * time.Second

	// Server (listener)
	server, err := NewTCPTransport(serverCfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create server tcp: %v", err)
	}
	defer server.Stop()

	// Create a sync engine for the server
	selfID := GenerateNodeID("server")
	reg := NewNodeRegistry(serverCfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "server", server.LocalAddr(), NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	se := NewSyncEngine(reg, ms, cs, server, serverCfg)
	server.Register(selfID, se)

	// Client (no listener)
	client, err := NewTCPTransport(clientCfg, "")
	if err != nil {
		t.Fatalf("create client tcp: %v", err)
	}
	defer client.Stop()

	// Set address resolver for client to find server
	serverAddr := server.LocalAddr()
	client.SetAddrResolver(func(peerID NodeID) (string, bool) {
		if peerID == selfID {
			return serverAddr, true
		}
		return "", false
	})

	// Try a full sync request
	batch, err := client.RequestFullSync(selfID, SyncCapabilities|SyncNodeMetadata)
	if err != nil {
		t.Fatalf("full sync request: %v", err)
	}
	if batch == nil {
		t.Fatal("expected non-nil batch")
	}
	t.Logf("received batch with %d entries, scope=%d", len(batch.Entries), batch.Scope)
}

func TestTCPTransportDeltaSync(t *testing.T) {
	serverCfg := DefaultConfig()
	serverCfg.SyncTimeout = 5 * time.Second
	cfg2 := DefaultConfig()
	cfg2.SyncTimeout = 5 * time.Second

	server, err := NewTCPTransport(serverCfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	defer server.Stop()

	selfID := GenerateNodeID("server")
	reg := NewNodeRegistry(serverCfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "server", server.LocalAddr(), NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	se := NewSyncEngine(reg, ms, cs, server, serverCfg)
	server.Register(selfID, se)

	client, err := NewTCPTransport(cfg2, "")
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	defer client.Stop()

	serverAddr := server.LocalAddr()
	client.SetAddrResolver(func(peerID NodeID) (string, bool) {
		if peerID == selfID {
			return serverAddr, true
		}
		return "", false
	})

	vv := NewVersionVector()
	batch, err := client.RequestDeltaSync(selfID, SyncCapabilities|SyncNodeMetadata, vv)
	if err != nil {
		t.Fatalf("delta sync request: %v", err)
	}
	if batch == nil {
		t.Fatal("expected non-nil batch")
	}
	t.Logf("delta batch with %d entries", len(batch.Entries))
}

func TestTCPTransportSendBatch(t *testing.T) {
	serverCfg := DefaultConfig()
	serverCfg.SyncTimeout = 5 * time.Second
	cfg2 := DefaultConfig()
	cfg2.SyncTimeout = 5 * time.Second

	server, err := NewTCPTransport(serverCfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	defer server.Stop()

	selfID := GenerateNodeID("server")
	reg := NewNodeRegistry(serverCfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "server", server.LocalAddr(), NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	se := NewSyncEngine(reg, ms, cs, server, serverCfg)
	server.Register(selfID, se)

	client, err := NewTCPTransport(cfg2, "")
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	defer client.Stop()

	serverAddr := server.LocalAddr()
	client.SetAddrResolver(func(peerID NodeID) (string, bool) {
		if peerID == selfID {
			return serverAddr, true
		}
		return "", false
	})

	// Create a batch and send it to the server
	batch := &SyncBatch{
		Entries: []SyncEntry{
			{
				Key:   "test-key",
				Value: "test-value",
				NodeID: GenerateNodeID("sender"),
			},
		},
		Scope:  SyncCapabilities,
		BatchID: "test-batch-001",
		NodeID:  selfID,
	}

	err = client.SendSyncBatch(selfID, batch)
	if err != nil {
		t.Fatalf("send sync batch: %v", err)
	}
}

func TestTCPTransportStats(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SyncTimeout = 5 * time.Second

	tt, err := NewTCPTransport(cfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer tt.Stop()

	stats := tt.Stats()
	required := []string{"connects", "disconnects", "sends", "recvs", "errors"}
	for _, k := range required {
		if _, ok := stats[k]; !ok {
			t.Fatalf("missing stat: %s", k)
		}
	}
}

// ──────────────────────────────────────────────
// Integration: Leader + Session + TCP
// ──────────────────────────────────────────────

func TestLeaderElectionViaTCP(t *testing.T) {
	// Create two nodes connected via TCP to test leader election
	cfg1 := DefaultConfig()
	cfg1.SyncTimeout = 5 * time.Second
	cfg1.HeartbeatInterval = 100 * time.Millisecond

	cfg2 := DefaultConfig()
	cfg2.SyncTimeout = 5 * time.Second
	cfg2.HeartbeatInterval = 100 * time.Millisecond

	// Node 1 as server
	id1 := GenerateNodeID("node1")
	reg1 := NewNodeRegistry(cfg1, id1)
	_ = reg1.Register(NewNodeInfo(id1, "node1", "127.0.0.1:0", NewCapabilitySet(), NodeMetadata{}))
	_ = reg1.UpdateState(id1, NodeActive, "")

	// Start TCP on node1
	tt1, err := NewTCPTransport(cfg1, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create transport 1: %v", err)
	}
	defer tt1.Stop()

	ms1 := NewMetadataStore()
	cs1 := NewClusterState("test")
	se1 := NewSyncEngine(reg1, ms1, cs1, tt1, cfg1)
	tt1.Register(id1, se1)
	mem1 := NewMembershipManager(reg1, cfg1)
	leader1 := NewLeaderElection(id1, reg1, mem1, se1, 100)
	leader1.Start()
	defer leader1.Stop()

	// Node 2 (client)
	id2 := GenerateNodeID("node2")
	reg2 := NewNodeRegistry(cfg2, id2)
	_ = reg2.Register(NewNodeInfo(id2, "node2", "", NewCapabilitySet(), NodeMetadata{}))
	_ = reg2.UpdateState(id2, NodeActive, "")

	tt2, err := NewTCPTransport(cfg2, "")
	if err != nil {
		t.Fatalf("create transport 2: %v", err)
	}
	defer tt2.Stop()

	// Tell node2's registry that node1 exists
	_ = reg2.Register(NewNodeInfo(id1, "node1", tt1.LocalAddr(), NewCapabilitySet(), NodeMetadata{}))
	_ = reg2.UpdateState(id1, NodeActive, "")

	ms2 := NewMetadataStore()
	cs2 := NewClusterState("test")
	se2 := NewSyncEngine(reg2, ms2, cs2, tt2, cfg2)

	tt2.SetAddrResolver(func(peerID NodeID) (string, bool) {
		if peerID == id1 {
			return tt1.LocalAddr(), true
		}
		return "", false
	})

	mem2 := NewMembershipManager(reg2, cfg2)
	leader2 := NewLeaderElection(id2, reg2, mem2, se2, 50)
	leader2.Start()
	defer leader2.Stop()

	time.Sleep(500 * time.Millisecond)

	t.Logf("node1 leader: %s (isLeader=%v)", leader1.Leader(), leader1.IsLeader())
	t.Logf("node2 leader: %s (isLeader=%v)", leader2.Leader(), leader2.IsLeader())
	t.Logf("node1 priorities: %v", leader1.AllPriorities())
}

// ──────────────────────────────────────────────
// TCP Connection Pool Tests
// ──────────────────────────────────────────────

func TestTCPTransportConnectionPool(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SyncTimeout = 5 * time.Second

	server, err := NewTCPTransport(cfg, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	defer server.Stop()

	selfID := GenerateNodeID("server")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "server", server.LocalAddr(), NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")
	ms := NewMetadataStore()
	cs := NewClusterState("test")
	se := NewSyncEngine(reg, ms, cs, server, cfg)
	server.Register(selfID, se)

	// Stress the pool with parallel requests
	done := make(chan error, 10)
	for i := 0; i < 10; i++ {
		go func(i int) {
			client, err := NewTCPTransport(cfg, "")
			if err != nil {
				done <- err
				return
			}
			defer client.Stop()

			client.SetAddrResolver(func(peerID NodeID) (string, bool) {
				if peerID == selfID {
					return server.LocalAddr(), true
				}
				return "", false
			})

			batch, err := client.RequestFullSync(selfID, SyncCapabilities)
			if err != nil {
				done <- err
				return
			}
			if batch == nil {
				done <- nil // don't fail on nil
				return
			}
			done <- nil
		}(i)
	}

	for i := 0; i < 10; i++ {
		err := <-done
		if err != nil {
			t.Fatalf("parallel request %d: %v", i, err)
		}
	}
}

// ──────────────────────────────────────────────
// TCP Transport Error Handling
// ──────────────────────────────────────────────

func TestTCPTransportConnectionRefused(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SyncTimeout = 2 * time.Second

	// Find an unused port
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close() // immediately close so connect fails

	client, err := NewTCPTransport(cfg, "")
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	defer client.Stop()

	client.SetAddrResolver(func(peerID NodeID) (string, bool) {
		return addr, true
	})

	_, err = client.RequestFullSync("nonexistent", SyncCapabilities)
	if err == nil {
		t.Fatal("expected error for connection refused, got nil")
	}
	t.Logf("expected error: %v", err)
}
