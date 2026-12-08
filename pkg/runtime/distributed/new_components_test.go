package distributed

import (
	"errors"
	"fmt"
	"sync/atomic"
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
// Unsupported TCP Federation and In-Process Transport Tests
// ──────────────────────────────────────────────

func TestTCPTransportConstructionUnsupported(t *testing.T) {
	for _, test := range []struct {
		name    string
		address string
		mtls    bool
	}{
		{"listener", "127.0.0.1:0", false},
		{"dial_only", "", false},
		{"configured_tls_is_not_implemented", "127.0.0.1:0", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.EnableMutualTLS = test.mtls
			transport, err := NewTCPTransport(cfg, test.address)
			if transport != nil {
				transport.Stop()
				t.Fatal("unsupported constructor returned a transport")
			}
			if !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("want ErrUnsupported before any listener or dial setup, got %v", err)
			}
		})
	}
}

func requireUnsupportedTCPStats(t *testing.T, transport *TCPTransport) {
	t.Helper()
	stats := transport.Stats()
	for _, name := range []string{"connects", "disconnects", "sends", "recvs", "errors"} {
		value, exists := stats[name]
		if !exists || value != 0 {
			t.Fatalf("unsupported transport metric %s=%d present=%t", name, value, exists)
		}
	}
	if transport.LocalAddr() != "" {
		t.Fatalf("unsupported transport exposes a listener: %q", transport.LocalAddr())
	}
}

func TestTCPTransportOperationsUnsupported(t *testing.T) {
	transport := &TCPTransport{}
	var resolutions atomic.Int64
	transport.SetAddrResolver(func(NodeID) (string, bool) {
		resolutions.Add(1)
		return "not-an-endpoint", true
	})
	for _, test := range []struct {
		name    string
		request func() (*SyncBatch, error)
	}{
		{"full", func() (*SyncBatch, error) { return transport.RequestFullSync("peer", SyncCapabilities) }},
		{"delta", func() (*SyncBatch, error) {
			return transport.RequestDeltaSync("peer", SyncCapabilities, NewVersionVector())
		}},
		{"delta_nil_versions", func() (*SyncBatch, error) { return transport.RequestDeltaSync("peer", SyncCapabilities, nil) }},
		{"push", func() (*SyncBatch, error) { return nil, transport.SendSyncBatch("peer", &SyncBatch{Complete: true}) }},
		{"push_nil", func() (*SyncBatch, error) { return nil, transport.SendSyncBatch("peer", nil) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			batch, err := test.request()
			if batch != nil || !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("unsupported operation returned batch=%v err=%v", batch, err)
			}
		})
	}
	if resolutions.Load() != 0 {
		t.Fatalf("unsupported operations performed %d address resolutions", resolutions.Load())
	}
	requireUnsupportedTCPStats(t, transport)
}

func TestTCPTransportConcurrentUnsupported(t *testing.T) {
	transport := &TCPTransport{}
	var resolutions atomic.Int64
	transport.SetAddrResolver(func(NodeID) (string, bool) {
		resolutions.Add(1)
		return "not-an-endpoint", true
	})
	const workers = 12
	start := make(chan struct{})
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func(index int) {
			<-start
			var batch *SyncBatch
			var err error
			switch index % 3 {
			case 0:
				batch, err = transport.RequestFullSync("peer", SyncCapabilities)
			case 1:
				batch, err = transport.RequestDeltaSync("peer", SyncCapabilities, NewVersionVector())
			case 2:
				err = transport.SendSyncBatch("peer", &SyncBatch{Complete: true})
			}
			if batch != nil || !errors.Is(err, errors.ErrUnsupported) {
				results <- fmt.Errorf("operation %d: batch=%v err=%v", index, batch, err)
				return
			}
			results <- nil
		}(i)
	}
	close(start)
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for i := 0; i < workers; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-timeout.C:
			t.Fatal("concurrent unsupported operations did not return")
		}
	}
	if resolutions.Load() != 0 {
		t.Fatalf("unsupported operations resolved peers %d times", resolutions.Load())
	}
	requireUnsupportedTCPStats(t, transport)
}

func TestInProcessTransportConcurrentCompleteSync(t *testing.T) {
	transport := NewInProcessSyncTransport()
	source := newContainmentSyncFixture(t, "source", 8, 2, transport)
	receiver := newContainmentSyncFixture(t, "receiver", 8, 0, transport)
	addContainmentSyncNode(t, receiver.registry, "source", 0)
	transport.Register("source", source)
	const requests = 12
	start := make(chan struct{})
	results := make(chan error, requests)
	for i := 0; i < requests; i++ {
		go func(index int) {
			<-start
			results <- receiver.SyncWithPeer("source", SyncCapabilities, index%2 == 1)
		}(i)
	}
	close(start)
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for i := 0; i < requests; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-timeout.C:
			t.Fatal("concurrent in-process sync did not return")
		}
	}
	node, exists := receiver.registry.Get("source")
	if !exists || node.Capabilities == nil || node.Capabilities.Count() != 2 {
		t.Fatalf("in-process transport lost source capabilities: %+v", node)
	}
	for i := 0; i < 2; i++ {
		name := fmt.Sprintf("cap-%02d", i)
		capability, exists := node.Capabilities.Get(name)
		if !exists || capability.Version != "1.0.0" {
			t.Fatalf("missing or changed capability %s: %+v", name, capability)
		}
	}
	if receiver.SyncCount() != requests || receiver.SyncErrors() != 0 || receiver.LastSyncTime().IsZero() {
		t.Fatalf("incorrect actual sync counters: completed=%d errors=%d last=%s", receiver.SyncCount(), receiver.SyncErrors(), receiver.LastSyncTime())
	}
}

func TestInProcessTransportUnknownPeer(t *testing.T) {
	transport := NewInProcessSyncTransport()
	source := newContainmentSyncFixture(t, "source", 8, 0, transport)
	transport.Register("source", source)
	transport.Unregister("source")
	before := snapshotContainmentSync(t, source)
	full, fullErr := transport.RequestFullSync("source", SyncCapabilities)
	delta, deltaErr := transport.RequestDeltaSync("source", SyncCapabilities, NewVersionVector())
	pushErr := transport.SendSyncBatch("source", &SyncBatch{Complete: true})
	if full != nil || delta != nil {
		t.Fatal("unknown peer returned sync data")
	}
	for _, err := range []error{fullErr, deltaErr, pushErr} {
		var missing *DCFError
		if !errors.As(err, &missing) || missing.Code != ErrNodeNotFound {
			t.Fatalf("want missing-peer error, got %v", err)
		}
	}
	requireContainmentSyncUnchanged(t, source, before)
}

func TestInProcessTransportControlEnvelopesUnsupported(t *testing.T) {
	transport := NewInProcessSyncTransport()
	receiver := newContainmentSyncFixture(t, "receiver", 8, 0, transport)
	transport.Register("receiver", receiver)
	before := snapshotContainmentSync(t, receiver)
	// These envelopes contain no state or implemented control-message handler.
	// Delivery to the sync receiver must not become a successful control ack.
	for _, test := range []struct {
		name  string
		batch SyncBatch
	}{
		{"join", SyncBatch{Scope: SyncCapabilities, BatchID: "join-source", NodeID: "source"}},
		{"campaign", SyncBatch{Scope: SyncCapabilities, BatchID: "leader-campaign-source", NodeID: "source"}},
		{"federation", SyncBatch{Scope: SyncCapabilities, BatchID: "federation-id", NodeID: "source", Epoch: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := transport.SendSyncBatch("receiver", &test.batch); !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("unsupported control envelope acknowledged as sync: %v", err)
			}
			requireContainmentSyncUnchanged(t, receiver, before)
		})
	}
	// An empty capability snapshot generated for an empty source is complete.
	// This is a real state sync, not a flag added to a control announcement.
	source := newContainmentSyncFixture(t, "source", 8, 0, transport)
	batch, err := source.GenerateFullSync(SyncCapabilities)
	if err != nil || batch == nil || !batch.Complete || len(batch.Entries) != 0 {
		t.Fatalf("empty complete capability snapshot: batch=%v err=%v", batch, err)
	}
	if err := transport.SendSyncBatch("receiver", batch); err != nil {
		t.Fatal(err)
	}
	if receiver.SyncCount() != before.Count+1 || receiver.LastSyncTime().IsZero() {
		t.Fatal("valid empty capability snapshot did not complete")
	}
}
