package core_test

import (
	"testing"
	"time"

	"shadowexchange/core"
)

func TestRaftElection(t *testing.T) {
	// 1. Create a cluster of 3 nodes
	peers1 := []string{"node2", "node3"}
	peers2 := []string{"node1", "node3"}
	peers3 := []string{"node1", "node2"}

	n1 := core.NewRaftNode("node1", peers1, nil)
	n2 := core.NewRaftNode("node2", peers2, nil)
	n3 := core.NewRaftNode("node3", peers3, nil)

	// Since we don't have networking yet, we test individual state machines
	
	// Test 1: Node starts as Follower
	if state := n1.GetState(); state != core.Follower {
		t.Fatalf("Expected n1 to start as Follower, got %v", state)
	}

	// Start n1's event loop
	n1.Start()
	defer n1.Stop()

	// Wait for election timeout (+ a small buffer)
	// Timeout is 150-300ms
	time.Sleep(350 * time.Millisecond)

	// Test 2: Node should transition to Candidate after timeout
	// (Note: in our current mock, it requests votes but peers "reject" them so it might just loop as Candidate)
	state := n1.GetState()
	if state != core.Candidate && state != core.Leader {
		t.Fatalf("Expected n1 to transition from Follower due to timeout, got %v", state)
	}
	term := n1.GetTerm()
	if term == 0 {
		t.Fatalf("Expected term to increment after timeout, got 0")
	}

	// Test 3: Simulating receiving a RequestVote for a HIGHER term
	// This should force the node back to Follower
	reply := &core.RequestVoteReply{}
	n1.RequestVote(core.RequestVoteArgs{
		Term:        10, // Much higher term
		CandidateID: "node2",
		LastLogIdx:  0,
		LastLogTerm: 0,
	}, reply)

	if !reply.VoteGranted {
		t.Fatalf("Expected vote to be granted for higher term. (voted for %s)", n1.GetVotedFor())
	}

	state = n1.GetState()
	if state != core.Follower {
		t.Fatalf("Expected n1 to step down to Follower after seeing higher term, got %v", state)
	}
	
	if n1.GetTerm() != 10 {
		t.Fatalf("Expected n1 to adopt term 10, got %d", n1.GetTerm())
	}

	// Test 4: Simulating AppendEntries heartbeat from leader
	aeReply := &core.AppendEntriesReply{}
	n1.AppendEntries(core.AppendEntriesArgs{
		Term:         10,
		LeaderID:     "node2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []core.LogEntry{},
		LeaderCommit: 0,
	}, aeReply)

	if !aeReply.Success {
		t.Fatalf("Expected to accept heartbeat from current leader")
	}

	// Cleanup others
	n2.Stop()
	n3.Stop()
}
