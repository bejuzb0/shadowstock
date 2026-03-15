package core_test

import (
	"testing"

	"shadowexchange/core"
	"shadowexchange/pb"
)

func TestRaftSnapshot(t *testing.T) {
	n := core.NewRaftNode("node1", []string{"node2"}, nil)

	// 1. Manually append some entries
	for i := 1; i <= 5; i++ {
		n.Log = append(n.Log, core.LogEntry{
			Term: 1,
			Command: &pb.OrderRequest{Symbol: "AAPL"},
		})
	}
	
	// Ensure log has 5 entries and index is 5
	idx, _ := n.LastLogIndexAndTerm()
	if idx != 5 {
		t.Fatalf("Expected log index 5, got %d", idx)
	}

	// 2. Take a snapshot at index 3
	n.TakeSnapshot(3, []byte("snapshot_data"))

	// 3. Verify state
	if n.LastIncludedIndex != 3 {
		t.Fatalf("Expected LastIncludedIndex 3, got %d", n.LastIncludedIndex)
	}
	if n.LastIncludedTerm != 1 {
		t.Fatalf("Expected LastIncludedTerm 1, got %d", n.LastIncludedTerm)
	}

	// The log should now only contain entries for index 4 and 5
	// So len(Log) should be 2
	if len(n.Log) != 2 {
		t.Fatalf("Expected log length 2 after compacting up to index 3. Got %d", len(n.Log))
	}

	// Total index should still be 5
	idx, _ = n.LastLogIndexAndTerm()
	if idx != 5 {
		t.Fatalf("Expected total logic index to remain 5, got %d", idx)
	}
}
