package ingest

import (
	"fmt"
	"testing"

	"github.com/novirmor/obsd/internal/store"
)

func TestHashRingDistributionAndStability(t *testing.T) {
	peers := []store.Peer{
		{NodeID: "ing-a", URL: "http://10.0.0.1:9090"},
		{NodeID: "ing-b", URL: "http://10.0.0.2:9090"},
		{NodeID: "ing-c", URL: "http://10.0.0.3:9090"},
	}
	ring := newHashRing(peers)
	if len(ring.entries) != 3*ringVirtualNodes {
		t.Fatalf("ring entries = %d, want %d", len(ring.entries), 3*ringVirtualNodes)
	}

	const totalKeys = 3000
	counts := map[string]int{}
	ownersBefore := make([]string, totalKeys)
	for i := range totalKeys {
		k := shardKeyString("t1", fmt.Sprintf("trace-%04d", i))
		own := ring.owner(k)
		counts[own.NodeID]++
		ownersBefore[i] = own.NodeID
	}
	for _, p := range peers {
		// With 128 vnodes and 3 peers, each node should hold roughly 1/3 (~1000),
		// comfortably within [700, 1300].
		if counts[p.NodeID] < 700 || counts[p.NodeID] > 1300 {
			t.Fatalf("uneven distribution for %s: %d / %d (counts=%v)", p.NodeID, counts[p.NodeID], totalKeys, counts)
		}
	}

	// Removing ing-c should only move keys that were owned by ing-c.
	ring2 := newHashRing(peers[:2])
	var moved int
	for i := range totalKeys {
		k := shardKeyString("t1", fmt.Sprintf("trace-%04d", i))
		own2 := ring2.owner(k).NodeID
		if ownersBefore[i] != "ing-c" && own2 != ownersBefore[i] {
			moved++
		}
	}
	if moved != 0 {
		t.Fatalf("consistent hash moved %d keys not owned by removed peer, want 0", moved)
	}
}
