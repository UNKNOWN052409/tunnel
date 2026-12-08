package distributed

import (
	"reflect"
	"testing"
)

func TestRandomMembershipNeverLosesEligiblePeer(t *testing.T) {
	for selfCount := 0; selfCount < 32; selfCount++ {
		for peerCount := 0; peerCount < 5; peerCount++ {
			nodes := make([]NodeID, 0, selfCount+peerCount)
			for j := 0; j < selfCount; j++ {
				nodes = append(nodes, "self")
			}
			for j := 0; j < peerCount; j++ {
				nodes = append(nodes, NodeID(string(rune('a'+j))))
			}
			before := append([]NodeID{}, nodes...)
			for attempt := 0; attempt < 64; attempt++ {
				selected, ok := pickOneRandom(nodes, "self")
				if ok != (peerCount > 0) {
					t.Fatalf("self=%d peers=%d selection=%q ok=%v", selfCount, peerCount, selected, ok)
				}
				if ok && (selected == "self" || selected < "a" || selected >= NodeID(string(rune('a'+peerCount)))) {
					t.Fatalf("non-member selected: %q", selected)
				}
				picked := pickRandomNodes(nodes, "self", peerCount+1)
				if len(picked) != peerCount {
					t.Fatalf("self=%d peers=%d sample length=%d", selfCount, peerCount, len(picked))
				}
				seen := map[NodeID]bool{}
				for _, p := range picked {
					if p == "self" || seen[p] {
						t.Fatalf("duplicate/self sampled: %v", picked)
					}
					seen[p] = true
				}
			}
			if !reflect.DeepEqual(nodes, before) {
				t.Fatal("membership sampling mutated caller list")
			}
		}
	}
}

func FuzzMembershipSelectionAlwaysReturnsAnEligibleNode(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1})
	f.Add([]byte{1})
	f.Add([]byte{0})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1024 {
			return
		}
		nodes := make([]NodeID, len(data))
		eligible := map[NodeID]bool{}
		for i, b := range data {
			nodes[i] = NodeID(string([]byte{b}))
			if b != 0 {
				eligible[nodes[i]] = true
			}
		}
		selected, ok := pickOneRandom(nodes, NodeID(string([]byte{0})))
		if ok != (len(eligible) > 0) || ok && !eligible[selected] {
			t.Fatalf("lost or invented peer: %q %v", selected, ok)
		}
	})
}
