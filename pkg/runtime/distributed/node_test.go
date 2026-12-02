package distributed

import (
	"testing"
	"time"
)

func TestNodeRegistryRegister(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxNodes = 10
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	node := NewNodeInfo(GenerateNodeID("node1"), "node1", "127.0.0.1:9000", NewCapabilitySet(), NodeMetadata{})
	if err := reg.Register(node); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if reg.Count() != 1 {
		t.Fatalf("expected 1 node, got %d", reg.Count())
	}

	// Duplicate registration
	if err := reg.Register(node); err == nil {
		t.Fatal("expected error for duplicate registration")
	}
}

func TestNodeRegistryUnregister(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	if err := reg.Unregister(id); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if _, ok := reg.Get(id); ok {
		t.Fatal("expected node to be removed")
	}

	// Double unregister
	if err := reg.Unregister(id); err == nil {
		t.Fatal("expected error for double unregister")
	}
}

func TestNodeRegistryGet(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	node := NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{Version: "1.0"})
	_ = reg.Register(node)

	got, ok := reg.Get(id)
	if !ok {
		t.Fatal("expected node to be found")
	}
	if got.Name != "test" {
		t.Fatalf("expected name 'test', got '%s'", got.Name)
	}
}

func TestNodeRegistryStateTransitions(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	if err := reg.UpdateState(id, NodeActive, "activating"); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	node, _ := reg.Get(id)
	if node.State != NodeActive {
		t.Fatalf("expected ACTIVE, got %s", node.State)
	}

	// Invalid transition
	if err := reg.UpdateState(id, NodeJoining, ""); err == nil {
		t.Fatal("expected error for invalid transition Active -> Joining")
	}
}

func TestNodeRegistryHeartbeat(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	if err := reg.UpdateHeartbeat(id, 1); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	node, _ := reg.Get(id)
	if node.HeartbeatSeq != 1 {
		t.Fatalf("expected heartbeat seq 1, got %d", node.HeartbeatSeq)
	}
}

func TestNodeRegistryUpdateMetadata(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	meta := NodeMetadata{Version: "2.0.0", Region: "us-east"}
	if err := reg.UpdateMetadata(id, meta); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	node, _ := reg.Get(id)
	if node.Metadata.Version != "2.0.0" {
		t.Fatalf("expected version 2.0.0, got %s", node.Metadata.Version)
	}
	if node.Metadata.Region != "us-east" {
		t.Fatalf("expected region us-east, got %s", node.Metadata.Region)
	}
}

func TestNodeRegistryCapabilityUpdate(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	cap := Capability{Name: "test.cap", Version: "1.0"}
	if err := reg.UpdateCapability(id, cap); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if err := reg.RemoveCapability(id, "test.cap"); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	node, _ := reg.Get(id)
	if node.Capabilities != nil && node.Capabilities.Has("test.cap") {
		t.Fatal("expected capability to be removed")
	}
}

func TestNodeRegistryEvents(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	ch := reg.Subscribe(10)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	select {
	case evt := <-ch:
		if evt.Type != NodeJoined {
			t.Fatalf("expected JOINED event, got %s", evt.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("expected event within timeout")
	}
}

func TestNodeRegistryApplyMemberList(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	remote := []*NodeInfo{
		NewNodeInfo(GenerateNodeID("remote1"), "remote1", "10.0.0.1", NewCapabilitySet(), NodeMetadata{Version: "1.0"}),
		NewNodeInfo(GenerateNodeID("remote2"), "remote2", "10.0.0.2", NewCapabilitySet(), NodeMetadata{Version: "1.0"}),
	}

	added, err := reg.ApplyMemberList(remote, NewVersionVector())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if added != 2 {
		t.Fatalf("expected 2 added, got %d", added)
	}
}

func TestNodeRegistryStaleNodes(t *testing.T) {
	cfg := DefaultConfig()
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	id := GenerateNodeID("test")
	_ = reg.Register(NewNodeInfo(id, "test", "addr", NewCapabilitySet(), NodeMetadata{}))

	// All nodes are fresh, so none should be stale
	stale := reg.GetStaleNodes(cfg.StaleNodeTimeout)
	if len(stale) != 0 {
		t.Fatalf("expected no stale nodes, got %d", len(stale))
	}
}

func TestNodeRegistryMaxNodes(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxNodes = 2
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	_ = reg.Register(NewNodeInfo(GenerateNodeID("n1"), "n1", "addr", NewCapabilitySet(), NodeMetadata{}))
	_ = reg.Register(NewNodeInfo(GenerateNodeID("n2"), "n2", "addr", NewCapabilitySet(), NodeMetadata{}))

	err := reg.Register(NewNodeInfo(GenerateNodeID("n3"), "n3", "addr", NewCapabilitySet(), NodeMetadata{}))
	if err == nil {
		t.Fatal("expected error for exceeding max nodes")
	}
}

func TestNodeRegistryConcurrentAccess(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxNodes = 100
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)

	done := make(chan struct{})
	for i := 0; i < 20; i++ {
		go func(i int) {
			id := GenerateNodeID("node")
			node := NewNodeInfo(id, "node", "addr", NewCapabilitySet(), NodeMetadata{})
			_ = reg.Register(node)
			_ = reg.UpdateHeartbeat(id, uint64(i))
			_, _ = reg.Get(id)
			done <- struct{}{}
		}(i)
	}
	for i := 0; i < 20; i++ {
		<-done
	}
}

func TestNodeLifecycleJoin(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxJoinAttempts = 3
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	lc := NewNodeLifecycle(reg, cfg, selfID)
	transport := NewInProcessSyncTransport()
	lc.SetTransport(transport)

	if err := lc.Join(); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	time.Sleep(200 * time.Millisecond)
	if lc.State() != NodeActive {
		t.Fatalf("expected ACTIVE after join, got %s", lc.State())
	}
}

func TestNodeLifecycleLeaveRejoin(t *testing.T) {
	cfg := DefaultConfig()
	cfg.LeaveTimeout = 100 * time.Millisecond
	cfg.MaxJoinAttempts = 3
	selfID := GenerateNodeID("self")
	reg := NewNodeRegistry(cfg, selfID)
	_ = reg.Register(NewNodeInfo(selfID, "self", "addr", NewCapabilitySet(), NodeMetadata{}))

	lc := NewNodeLifecycle(reg, cfg, selfID)
	transport2 := NewInProcessSyncTransport()
	lc.SetTransport(transport2)
	_ = lc.Join()
	time.Sleep(200 * time.Millisecond)

	// Leave
	if err := lc.Leave(); err != nil {
		t.Fatalf("leave error: %v", err)
	}
	time.Sleep(200 * time.Millisecond)

	// State should be gone
	if lc.State() != NodeGone {
		t.Fatalf("expected GONE after leave, got %s", lc.State())
	}
}
