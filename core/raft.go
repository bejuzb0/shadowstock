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

// RequestVoteArgs represents the arguments for a RequestVote RPC.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIdx   uint64
	LastLogTerm  uint64
}

// RequestVoteReply represents the reply from a RequestVote RPC.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs represents the arguments for an AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply represents the reply from an AppendEntries RPC.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

// Start initiates the Raft consensus module's main loop.
func (n *RaftNode) Start() {
	go n.runLoop()
}

// Stop gracefully shuts down the Raft node.
func (n *RaftNode) Stop() {
	close(n.quitChan)
}

// runLoop is the main event loop for the Raft node.
func (n *RaftNode) runLoop() {
	for {
		select {
		case <-n.quitChan:
			return
		default:
		}

		n.mu.RLock()
		state := n.State
		n.mu.RUnlock()

		switch state {
		case Follower:
			n.runFollower()
		case Candidate:
			n.runCandidate()
		case Leader:
			n.runLeader()
		}
	}
}

func (n *RaftNode) runFollower() {
	n.mu.RLock()
	timeout := n.ElectionTimeout
	n.mu.RUnlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-n.quitChan:
			return
		case <-n.stateChangeChan:
			return // State changed (e.g. became candidate)
		case <-timer.C:
			// No hearbeat received within timeout. Become candidate.
			n.mu.Lock()
			if time.Since(n.LastContact) >= n.ElectionTimeout {
				n.BecomeCandidate()
				n.mu.Unlock()
				return
			}
			// Spurious wakeup or last contact was updated recently, reset timer
			timer.Reset(n.ElectionTimeout)
			n.mu.Unlock()
		}
	}
}

func (n *RaftNode) runCandidate() {
	// Start an election
	n.mu.Lock()
	term := n.CurrentTerm
	n.mu.Unlock()

	// Asynchronously ask for votes
	voteChan := make(chan bool, len(n.Peers))
	go n.startElection(term, voteChan)

	n.mu.RLock()
	timeout := n.ElectionTimeout
	n.mu.RUnlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	votesReceived := 1 // Vote for self

	for {
		select {
		case <-n.quitChan:
			return
		case <-n.stateChangeChan:
			// Stepped down to Follower (likely discovered a higher term leader)
			return
		case voteGranted := <-voteChan:
			if voteGranted {
				votesReceived++
				// If quorum reached (N/2 + 1)
				if votesReceived > len(n.Peers)/2 {
					n.mu.Lock()
					// Verify we are still in the same term
					if n.State == Candidate && n.CurrentTerm == term {
						n.BecomeLeader()
					}
					n.mu.Unlock()
					return
				}
			}
		case <-timer.C:
			// Election timeout elapses without resolving, restart candidate phase (which bumps term again)
			n.mu.Lock()
			n.BecomeCandidate()
			n.mu.Unlock()
			return
		}
	}
}

func (n *RaftNode) startElection(term uint64, voteChan chan<- bool) {
	n.mu.RLock()
	lastLogIdx, lastLogTerm := n.LastLogIndexAndTerm()
	_ = RequestVoteArgs{
		Term:        term,
		CandidateID: n.ID,
		LastLogIdx:  lastLogIdx,
		LastLogTerm: lastLogTerm,
	}
	n.mu.RUnlock()

	for _, peer := range n.Peers {
		go func(p string) {
			// TODO: Issue gRPC RequestVote here.
			// For now, we simulate network/rpc by always voting negatively 
			// until gRPC is implemented in Phase 3.
			reply := RequestVoteReply{Term: term, VoteGranted: false}
			
			n.mu.Lock()
			if reply.Term > n.CurrentTerm {
				n.BecomeFollower(reply.Term, "")
			}
			n.mu.Unlock()

			voteChan <- reply.VoteGranted
		}(peer)
	}
}

func (n *RaftNode) runLeader() {
	// Leader sends periodic heartbeats
	ticker := time.NewTicker(50 * time.Millisecond) // Heartbeat interval
	defer ticker.Stop()

	// Send initial heartbeat upon becoming leader
	n.sendHeartbeats()

	for {
		select {
		case <-n.quitChan:
			return
		case <-n.stateChangeChan:
			return // Stepped down
		case <-ticker.C:
			n.sendHeartbeats()
		}
	}
}

func (n *RaftNode) sendHeartbeats() {
	n.mu.RLock()
	term := n.CurrentTerm
	leaderCommit := n.CommitIndex
	n.mu.RUnlock()

	for _, peer := range n.Peers {
		go func(p string) {
			n.mu.RLock()
			nextIdx := n.NextIndex[p]
			prevLogIdx := nextIdx - 1
			var prevLogTerm uint64
			if prevLogIdx > 0 && prevLogIdx <= uint64(len(n.Log)) {
				prevLogTerm = n.Log[prevLogIdx-1].Term
			}
			
			// For standard heartbeats, Entries is empty
			entries := make([]LogEntry, 0)
			
			_ = AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.ID,
				PrevLogIndex: prevLogIdx,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: leaderCommit,
			}
			n.mu.RUnlock()

			// TODO: Issue gRPC AppendEntries here.
			// Simulated reply for now.
			reply := AppendEntriesReply{Term: term, Success: false}
			
			n.mu.Lock()
			if reply.Term > n.CurrentTerm {
				n.BecomeFollower(reply.Term, "")
			}
			n.mu.Unlock()
		}(peer)
	}
}

// RequestVote handles an incoming RequestVote RPC.
func (n *RaftNode) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// 1. Reply false if term < currentTerm
	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		reply.VoteGranted = false
		return
	}

	// 2. If RPC request or response contains term T > currentTerm:
	// set currentTerm = T, convert to follower
	if args.Term > n.CurrentTerm {
		n.BecomeFollower(args.Term, "")
	}

	reply.Term = n.CurrentTerm
	reply.VoteGranted = false

	// 3. If votedFor is null or candidateId, and candidate's log is at least
	// as up-to-date as receiver's log, grant vote
	if n.VotedFor == "" || n.VotedFor == args.CandidateID {
		lastLogIdx, lastLogTerm := n.LastLogIndexAndTerm()
		
		// Is candidate's log up-to-date?
		upToDate := false
		if args.LastLogTerm > lastLogTerm {
			upToDate = true
		} else if args.LastLogTerm == lastLogTerm && args.LastLogIdx >= lastLogIdx {
			upToDate = true
		}

		if upToDate {
			reply.VoteGranted = true
			n.VotedFor = args.CandidateID
			n.LastContact = time.Now() // Reset timer
		}
	}
}

// AppendEntries handles an incoming AppendEntries RPC (including heartbeats).
func (n *RaftNode) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// 1. Reply false if term < currentTerm
	if args.Term < n.CurrentTerm {
		reply.Term = n.CurrentTerm
		reply.Success = false
		return
	}

	// 2. Discover higher/equal term -> acknowledge leader, convert to follower
	if args.Term > n.CurrentTerm || n.State != Follower {
		n.BecomeFollower(args.Term, args.LeaderID)
	}

	n.LastContact = time.Now() // Valid heartbeat received, reset election timeout
	reply.Term = n.CurrentTerm
	reply.Success = true

	// For Task 2.2, we only care about the bare minimum heartbeat rejection/acceptance logic.
	// Log replication (Rules 2-5 of AppendEntries) is Task 2.3.
}

// GetState returns the current state of the node (for testing)
func (n *RaftNode) GetState() RaftState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.State
}

// GetTerm returns the current term of the node (for testing)
func (n *RaftNode) GetTerm() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.CurrentTerm
}

// GetVotedFor returns the candidate ID this node voted for in the current term (for testing)
func (n *RaftNode) GetVotedFor() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.VotedFor
}
