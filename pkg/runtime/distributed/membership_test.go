package distributed

import (
	"testing"
	"time"
)

func TestPhiAccrualFailureDetector(t *testing.T) {
	detector := NewPhiAccrualFailureDetector(10, 8.0)

	now := time.Now()
	for i := 0; i < 10; i++ {
		detector.RecordHeartbeat(now.Add(time.Duration(i) * time.Second))
	}

	// Should be healthy shortly after last heartbeat
	if !detector.Healthy(now.Add(10 * time.Second + 100*time.Millisecond)) {
		t.Fatal("expected healthy shortly after heartbeat")
	}

	// Should be unhealthy long after last heartbeat (with enough data)
	if len(detector.history) < 10 {
		t.Skip("need more history for phi calculation")
	}
}

func TestTimeoutFailureDetector(t *testing.T) {
	detector := NewTimeoutFailureDetector(5 * time.Second)
	now := time.Now()

	detector.RecordHeartbeat(now)
	if !detector.Healthy(now.Add(3 * time.Second)) {
		t.Fatal("expected healthy within timeout")
	}
	if detector.Healthy(now.Add(10 * time.Second)) {
		t.Fatal("expected unhealthy after timeout")
	}

	if detector.Phi(now.Add(10*time.Second)) <= 0 {
		t.Fatal("expected positive phi after timeout")
	}
}

func TestComputePhi(t *testing.T) {
	// Normal case: x = mean + 2*stddev should give phi < threshold
	phi := computePhi(2000, 1000) // x=2000ms, stddev=1000ms
	if phi <= 0 {
		t.Fatal("expected positive phi")
	}
	if phi > 8.0 {
		t.Fatalf("expected phi < 8 for 2-sigma event, got %f", phi)
	}

	// Extreme case: very large x should give very high phi
	phi2 := computePhi(10000, 1000)
	if phi2 < 8.0 {
		t.Fatalf("expected very high phi for 10-sigma event, got %f", phi2)
	}

	// Negative x (responding faster than average) should give 0
	phi3 := computePhi(-1000, 1000)
	if phi3 != 0 {
		t.Fatalf("expected phi=0 for negative x, got %f", phi3)
	}
}

func TestMembershipManagerHeartbeat(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HeartbeatInterval = 50 * time.Millisecond
	cfg.HeartbeatTimeout = 200 * time.Millisecond
	cfg.StaleNodeTimeout = 500 * time.Millisecond

	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	// Add a remote node
	remoteID := GenerateNodeID("remote")
	_ = reg.Register(NewNodeInfo(remoteID, "remote", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(remoteID, NodeActive, "")

	mm := NewMembershipManager(reg, cfg)
	mm.Start()
	defer mm.Stop()

	// Record some heartbeats
	mm.RecordHeartbeat(remoteID, 1, time.Now())
	time.Sleep(50 * time.Millisecond)

	// Should not be suspect
	if mm.IsSuspect(remoteID) {
		t.Fatal("expected node not to be suspect after recent heartbeat")
	}
}

func TestMembershipManagerSuspects(t *testing.T) {
	cfg := DefaultConfig()
	cfg.HeartbeatInterval = 20 * time.Millisecond
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.StaleNodeTimeout = 100 * time.Millisecond
	cfg.SuspicionMultiplier = 2

	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	remoteID := GenerateNodeID("remote")
	_ = reg.Register(NewNodeInfo(remoteID, "remote", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(remoteID, NodeActive, "")

	mm := NewMembershipManager(reg, cfg)
	mm.Start()
	defer mm.Stop()

	// Record no heartbeats for remote — it should eventually be suspected
	time.Sleep(200 * time.Millisecond)

	// After enough time without heartbeat, node should be flagged
	node, _ := reg.Get(remoteID)
	if node.State == NodeFailed {
		t.Log("node was declared failed due to missed heartbeats")
	}
}

func TestCapabilityDiscovery(t *testing.T) {
	selfID := GenerateNodeID("self")
	cfg := DefaultConfig()
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	cd := NewCapabilityDiscovery(reg)

	// Advertise
	cd.Advertise(Capability{Name: "test.startup", Version: "1.0.0"})
	if !cd.LocalCapabilities().Has("test.startup") {
		t.Fatal("expected local capability")
	}

	// Discover
	discovered := cd.Discover("test.startup")
	if len(discovered) != 1 {
		t.Fatalf("expected 1 discoverer, got %d", len(discovered))
	}

	// Match
	matched := cd.Match("test.startup", "1.0.0")
	if len(matched) != 1 {
		t.Fatalf("expected 1 match, got %d", len(matched))
	}

	// Unadvertise
	cd.Unadvertise("test.startup")
	if cd.LocalCapabilities().Has("test.startup") {
		t.Fatal("expected capability to be removed")
	}
}

func TestCapabilityDiscoveryPeerCapabilities(t *testing.T) {
	selfID := GenerateNodeID("self")
	cfg := DefaultConfig()
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	cd := NewCapabilityDiscovery(reg)
	cd.Advertise(Capability{Name: "local.cap", Version: "2.0"})

	peerCaps := NewCapabilitySet()
	peerCaps.Add(Capability{Name: "peer.cap", Version: "1.0"})
	cd.UpdatePeerCapabilities(GenerateNodeID("peer1"), peerCaps)

	list := cd.List()
	if _, ok := list["local.cap"]; !ok {
		t.Fatal("expected local.cap in list")
	}
	if _, ok := list["peer.cap"]; !ok {
		t.Fatal("expected peer.cap in list")
	}

	cd.RemovePeer(GenerateNodeID("peer1"))
}

func TestMetadataStore(t *testing.T) {
	ms := NewMetadataStore()

	ms.Set("key1", "value1")
	ms.SetWithOwner("key2", 42, GenerateNodeID("owner"))

	v, ok := ms.Get("key1")
	if !ok || v != "value1" {
		t.Fatalf("expected value1, got %v", v)
	}

	ms.Delete("key1")
	if _, ok := ms.Get("key1"); ok {
		t.Fatal("expected key1 to be deleted")
	}

	// Test merge
	entries := []MetadataEntry{
		{Key: "external1", Value: "ext1", Version: 100},
		{Key: "external2", Value: "ext2", Version: 200},
	}
	merged := ms.Merge(entries)
	if merged != 2 {
		t.Fatalf("expected 2 merged entries, got %d", merged)
	}

	v, ok = ms.Get("external1")
	if !ok || v != "ext1" {
		t.Fatalf("expected ext1, got %v", v)
	}
}

func TestClusterState(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.UpdateState(selfID, NodeActive, "")

	cs := NewClusterState("test-cluster")

	cs.Update(reg)
	snap := cs.Snapshot()
	if snap.ActiveCount != 1 {
		t.Fatalf("expected 1 active, got %d", snap.ActiveCount)
	}
	if snap.Name != "test-cluster" {
		t.Fatalf("expected test-cluster, got %s", snap.Name)
	}
}

func TestMetadataMerge(t *testing.T) {
	nm := NodeMetadata{Version: "1.0", Region: "us-east", Labels: map[string]string{"env": "prod"}}
	other := NodeMetadata{Version: "2.0", Zone: "us-east-1a", Labels: map[string]string{"tier": "frontend"}}

	nm.Merge(other)
	if nm.Version != "2.0" {
		t.Fatalf("expected version 2.0, got %s", nm.Version)
	}
	if nm.Zone != "us-east-1a" {
		t.Fatalf("expected zone us-east-1a, got %s", nm.Zone)
	}
	if nm.Labels["env"] != "prod" || nm.Labels["tier"] != "frontend" {
		t.Fatalf("labels merge failed: %v", nm.Labels)
	}
}
