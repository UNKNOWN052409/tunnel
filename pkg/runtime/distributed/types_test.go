package distributed

import (
	"testing"
)

func TestConfigValidation(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}

	bad := DefaultConfig()
	bad.HeartbeatInterval = 0
	if err := bad.Validate(); err == nil {
		t.Fatal("expected error for zero heartbeat interval")
	}

	bad2 := DefaultConfig()
	bad2.HeartbeatTimeout = bad2.HeartbeatInterval - 1
	if err := bad2.Validate(); err == nil {
		t.Fatal("expected error for heartbeat timeout < interval")
	}

	bad3 := DefaultConfig()
	bad3.MaxNodes = 0
	if err := bad3.Validate(); err == nil {
		t.Fatal("expected error for zero max nodes")
	}
}

func TestNodeIDGeneration(t *testing.T) {
	id1 := GenerateNodeID("node1")
	id2 := GenerateNodeID("node2")
	if id1 == id2 {
		t.Fatal("generated IDs should be unique")
	}
	if string(id1) == "" || string(id2) == "" {
		t.Fatal("generated IDs should not be empty")
	}
}

func TestNodeStateTransitions(t *testing.T) {
	tests := []struct {
		from NodeState
		to   NodeState
		ok   bool
	}{
		{NodeUnknown, NodeJoining, true},
		{NodeUnknown, NodeGone, true},
		{NodeUnknown, NodeActive, false},
		{NodeJoining, NodeActive, true},
		{NodeJoining, NodeFailed, true},
		{NodeJoining, NodeGone, true},
		{NodeActive, NodeLeaving, true},
		{NodeActive, NodeFailed, true},
		{NodeActive, NodeIsolated, true},
		{NodeLeaving, NodeGone, true},
		{NodeLeaving, NodeActive, true},
		{NodeFailed, NodeActive, true},
		{NodeFailed, NodeGone, true},
		{NodeFailed, NodeJoining, false},
		{NodeGone, NodeActive, false},
		{NodeIsolated, NodeActive, true},
		{NodeIsolated, NodeFailed, true},
		{NodeIsolated, NodeGone, true},
	}

	for _, tt := range tests {
		got := tt.from.CanTransitionTo(tt.to)
		if got != tt.ok {
			t.Errorf("%s -> %s: expected %v, got %v", tt.from, tt.to, tt.ok, got)
		}
	}
}

func TestCapabilitySet(t *testing.T) {
	cs := NewCapabilitySet()
	cs.Add(Capability{Name: "test", Version: "1.0.0"})
	if !cs.Has("test") {
		t.Fatal("expected capability to exist")
	}
	c, ok := cs.Get("test")
	if !ok || c.Version != "1.0.0" {
		t.Fatal("expected version 1.0.0")
	}
	cs.Remove("test")
	if cs.Has("test") {
		t.Fatal("expected capability to be removed")
	}
	if cs.Count() != 0 {
		t.Fatal("expected count 0")
	}
}

func TestCapabilitySetUnionIntersect(t *testing.T) {
	a := NewCapabilitySet()
	a.Add(Capability{Name: "a", Version: "1.0"})
	a.Add(Capability{Name: "b", Version: "2.0"})

	b := NewCapabilitySet()
	b.Add(Capability{Name: "b", Version: "2.0"})
	b.Add(Capability{Name: "c", Version: "3.0"})

	u := a.Union(b)
	if u.Count() != 3 {
		t.Fatalf("union expected 3, got %d", u.Count())
	}

	i := a.Intersect(b)
	if i.Count() != 1 {
		t.Fatalf("intersect expected 1, got %d", i.Count())
	}
}

func TestSemverComparison(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0.0", "1.0.0", 0},
		{"1.0.0", "2.0.0", -1},
		{"2.0.0", "1.0.0", 1},
		{"1.0.0", "1.0.1", -1},
		{"1.0.1", "1.0.0", 1},
		{"1.0.0", "1.0.0-alpha", 0},
	}
	for _, tt := range tests {
		got := CompareSemver(tt.a, tt.b)
		if got != tt.want {
			t.Errorf("CompareSemver(%q, %q) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
	}
}

func TestVersionVector(t *testing.T) {
	vv := NewVersionVector()

	if vv.Get("node-a") != 0 {
		t.Fatal("expected initial version 0")
	}

	v := vv.Increment("node-a")
	if v != 1 {
		t.Fatalf("expected version 1, got %d", v)
	}

	vv.Increment("node-b")
	vv.Increment("node-a")

	if vv.Get("node-a") != 2 {
		t.Fatalf("expected version 2, got %d", vv.Get("node-a"))
	}

	// Test merge
	other := NewVersionVector()
	other.Set("node-a", 3)
	other.Set("node-c", 1)

	vv.Merge(other)
	if vv.Get("node-a") != 3 {
		t.Fatalf("after merge expected node-a=3, got %d", vv.Get("node-a"))
	}
	if vv.Get("node-c") != 1 {
		t.Fatalf("after merge expected node-c=1, got %d", vv.Get("node-c"))
	}
}

func TestHMACSignVerify(t *testing.T) {
	key := []byte("test-key")
	data := []byte("hello world")

	sig := SignData(data, key)
	if sig == "" {
		t.Fatal("expected non-empty signature")
	}

	if !VerifySignature(data, key, sig) {
		t.Fatal("signature verification failed")
	}

	if VerifySignature(data, []byte("wrong-key"), sig) {
		t.Fatal("verification should fail with wrong key")
	}
}
