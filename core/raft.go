package core

import (
	"crypto/rand"
	"math/big"
	"sync"
	"time"

	"shadowexchange/pb"
)

// RaftState represents the finite state machine state of a Raft node
type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

func (s RaftState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry encapsulates a Raft log entry
type LogEntry struct {
	Term    uint64
	Command *pb.OrderRequest
}

// RaftNode represents a single consensus node in the cluster
type RaftNode struct {
	ID    string
	Peers []string // Addresses of other nodes

	// Persistent state on all servers:
	// (Updated on stable storage before responding to RPCs)
	CurrentTerm uint64
	VotedFor    string // ID of candidate that received vote in current term (or empty if none)
	Log         []LogEntry

	// Volatile state on all servers:
	CommitIndex uint64 // index of highest log entry known to be committed
	LastApplied uint64 // index of highest log entry applied to state machine

	// Volatile state on leaders:
	// (Reinitialized after election)
	NextIndex  map[string]uint64 // for each server, index of the next log entry to send to that server
	MatchIndex map[string]uint64 // for each server, index of highest log entry known to be replicated on server

	// Node status and scheduling
	State           RaftState
	ElectionTimeout time.Duration
	LastContact     time.Time // Last time heard from a leader
	mu              sync.RWMutex

	// Channels for managing state transitions
	stateChangeChan chan RaftState
	quitChan        chan struct{}
}

// NewRaftNode creates and initializes a new Raft node.
func NewRaftNode(id string, peers []string) *RaftNode {
	n := &RaftNode{
		ID:              id,
		Peers:           peers,
		State:           Follower,
		CurrentTerm:     0,
		VotedFor:        "",
		Log:             make([]LogEntry, 0),
		NextIndex:       make(map[string]uint64),
		MatchIndex:      make(map[string]uint64),
		stateChangeChan: make(chan RaftState, 1),
		quitChan:        make(chan struct{}),
	}

	n.resetElectionTimeout()
	
	// Pre-fill nextIndex
	for _, peer := range peers {
		n.NextIndex[peer] = 0 // Will be initialized to len(Log) when becoming leader
		n.MatchIndex[peer] = 0
	}

	return n
}

// resetElectionTimeout randomizes the election timeout based on Raft paper recommendations (e.g. 150-300ms)
func (n *RaftNode) resetElectionTimeout() {
	// Base timeout of 150ms + up to 150ms of jitter
	jitter, err := rand.Int(rand.Reader, big.NewInt(150))
	if err != nil {
		jitter = big.NewInt(0)
	}
	timeoutMs := 150 + jitter.Int64()
	n.ElectionTimeout = time.Duration(timeoutMs) * time.Millisecond
	n.LastContact = time.Now()
}

// BecomeFollower transitions the node to the Follower state.
// Requires lock to be held.
func (n *RaftNode) BecomeFollower(term uint64, leaderID string) {
	n.State = Follower
	n.CurrentTerm = term
	n.VotedFor = "" // Reset on term change
	n.resetElectionTimeout()
	
	// Push state change notification async
	select {
	case n.stateChangeChan <- Follower:
	default:
	}
}

// BecomeCandidate transitions the node to the Candidate state.
// Requires lock to be held.
func (n *RaftNode) BecomeCandidate() {
	n.State = Candidate
	n.CurrentTerm++
	n.VotedFor = n.ID
	n.resetElectionTimeout()

	// Push state change notification async
	select {
	case n.stateChangeChan <- Candidate:
	default:
	}
}

// BecomeLeader transitions the node to the Leader state.
// Requires lock to be held.
func (n *RaftNode) BecomeLeader() {
	n.State = Leader
	
	// Reinitialize volatile leader state
	lastLogIndex := uint64(len(n.Log))
	for _, peer := range n.Peers {
		n.NextIndex[peer] = lastLogIndex + 1
		n.MatchIndex[peer] = 0
	}

	// Push state change notification async
	select {
	case n.stateChangeChan <- Leader:
	default:
	}
}

// LastLogIndexAndTerm returns the index and term of the latest log entry.
// Requires lock to be held.
func (n *RaftNode) LastLogIndexAndTerm() (uint64, uint64) {
	length := len(n.Log)
	if length == 0 {
		return 0, 0
	}
	return uint64(length), n.Log[length-1].Term
}
