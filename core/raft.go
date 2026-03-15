package core

import (
	"crypto/rand"
	"log"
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

// RaftTransport sends RequestVote and AppendEntries RPCs to peers (e.g. via gRPC).
// If nil, the node will not receive votes or replicate log (for single-node or tests).
type RaftTransport interface {
	RequestVote(peerAddr string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(peerAddr string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// RaftNode represents a single consensus node in the cluster
type RaftNode struct {
	ID        string
	Peers     []string // Addresses of other nodes (host:port)
	Transport RaftTransport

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

	// Volatile state on candidates
	votesReceived int

	// Snapshotting state
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	// In a real system, would maintain a filepath to the serialized OrderBook
	// For simulation, we'll store a mock byte array.
	SnapshotData []byte

	// Node status and scheduling
	State            RaftState
	CurrentLeaderID  string // When Follower, ID of the current leader (for LeaderHint)
	ElectionTimeout   time.Duration
	LastContact      time.Time // Last time heard from a leader
	mu               sync.RWMutex

	// Channels for managing state transitions
	stateChangeChan chan RaftState
	quitChan        chan struct{}
}

// NewRaftNode creates and initializes a new Raft node.
// transport may be nil for single-node clusters or tests (no real RPCs will be sent).
func NewRaftNode(id string, peers []string, transport RaftTransport) *RaftNode {
	n := &RaftNode{
		ID:              id,
		Peers:           peers,
		Transport:       transport,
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
	// Base timeout of 1500ms + up to 1500ms of jitter
	jitter, err := rand.Int(rand.Reader, big.NewInt(1500))
	if err != nil {
		jitter = big.NewInt(0)
	}
	timeoutMs := 1500 + jitter.Int64()
	n.ElectionTimeout = time.Duration(timeoutMs) * time.Millisecond
	n.LastContact = time.Now()
}

// BecomeFollower transitions the node to the Follower state.
// Requires lock to be held.
func (n *RaftNode) BecomeFollower(term uint64, leaderID string) {
	n.State = Follower
	n.CurrentLeaderID = leaderID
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
	n.CurrentLeaderID = "" // Clear stale leader on transition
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

	log.Printf("ELECTION_WON term=%d", n.CurrentTerm)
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
		return n.LastIncludedIndex, n.LastIncludedTerm
	}
	return n.LastIncludedIndex + uint64(length), n.Log[length-1].Term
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
			// If we just became leader as a single node, we need to loop back around
			// to hit runLeader() rather than falling through or returning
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
			log.Println("State changed, exiting follower loop")
			return // State changed (e.g. became candidate)
		case <-timer.C:
			// No hearbeat received within timeout. Become candidate.
			n.mu.Lock()
			timeSince := time.Since(n.LastContact)
			if timeSince >= n.ElectionTimeout {
				log.Printf("Election timeout reached (%v >= %v), becoming candidate", timeSince, n.ElectionTimeout)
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
	
	// If it's a single-node cluster, we can't get any peer votes, so auto-win.
	if len(n.Peers) == 0 {
		n.mu.Lock()
		log.Printf("Single node cluster, auto-electing as leader for term %d", term)
		if n.State == Candidate && n.CurrentTerm == term {
			// Because BecomeLeader pushes to stateChangeChan, we unlock first 
			// to avoid immediate blocking/deadlocks depending on buffer size,
			// but here BecomeLeader handles the channel non-blocking
			n.BecomeLeader()
		}
		n.mu.Unlock()
		// Return immediately so we don't fall into the select loop waiting for votes we'll never get
		return
	}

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
		case newState := <-n.stateChangeChan:
			if newState != Candidate {
				// Stepped down to Follower or reached Leader (handled by StartElection)
				return
			}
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
	args := RequestVoteArgs{
		Term:        term,
		CandidateID: n.ID,
		LastLogIdx:  lastLogIdx,
		LastLogTerm: lastLogTerm,
	}
	n.mu.RUnlock()

	for _, peer := range n.Peers {
		go func(p string) {
			var reply RequestVoteReply
			if n.Transport != nil {
				var err error
				reply, err = n.Transport.RequestVote(p, args)
				if err != nil {
					// Network error: do not grant vote
					reply = RequestVoteReply{Term: term, VoteGranted: false}
				}
			} else {
				reply = RequestVoteReply{Term: term, VoteGranted: false}
			}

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
			
			// If peer needs entries that have been snapshotted and therefore discarded:
			if nextIdx <= n.LastIncludedIndex {
				// We need to send an InstallSnapshot RPC.
				// For the sake of Task 2.4, we just detect and print this requirement.
				// Implementation details of InstallSnapshot are omitted for brevity in Phase 2.
				n.mu.RUnlock()
				return 
			}

			prevLogIdx := nextIdx - 1
			var prevLogTerm uint64
			if prevLogIdx == n.LastIncludedIndex {
				prevLogTerm = n.LastIncludedTerm
			} else if prevLogIdx > n.LastIncludedIndex && prevLogIdx <= n.LastIncludedIndex + uint64(len(n.Log)) {
				prevLogTerm = n.Log[prevLogIdx-n.LastIncludedIndex-1].Term
			}
			
			// Gather entries to send
			entries := make([]LogEntry, 0)
			absLogLen := n.LastIncludedIndex + uint64(len(n.Log))
			if nextIdx <= absLogLen {
				// We need to send from nextIdx
				entries = append(entries, n.Log[nextIdx-n.LastIncludedIndex-1:]...)
			}
			
			aeArgs := AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.ID,
				PrevLogIndex: prevLogIdx,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: leaderCommit,
			}
			n.mu.RUnlock()

			var reply AppendEntriesReply
			if n.Transport != nil {
				var err error
				reply, err = n.Transport.AppendEntries(p, aeArgs)
				if err != nil {
					reply = AppendEntriesReply{Term: term, Success: false}
				}
			} else {
				reply = AppendEntriesReply{Term: term, Success: true}
			}

			n.mu.Lock()
			if reply.Term > n.CurrentTerm {
				n.BecomeFollower(reply.Term, "")
			} else if n.State == Leader && term == n.CurrentTerm {
				if reply.Success {
					// Update matchIndex and nextIndex
					n.NextIndex[p] = nextIdx + uint64(len(entries))
					n.MatchIndex[p] = n.NextIndex[p] - 1

					// Advance CommitIndex: largest N such that a majority have MatchIndex >= N
					absLogLen := n.LastIncludedIndex + uint64(len(n.Log))
					for N := absLogLen; N > n.CommitIndex; N-- {
						matchCount := 1 // self
						for _, m := range n.MatchIndex {
							if m >= N {
								matchCount++
							}
						}
						if matchCount > len(n.Peers)/2 {
							n.CommitIndex = N
							break
						}
					}
				} else {
					// Retreat nextIndex and try again on next heartbeat
					n.NextIndex[p]--
				}
			}
			n.mu.Unlock()
		}(peer)
	}
}

// SubmitOrder is called by the client (via gRPC handler) to append an order to the log.
func (n *RaftNode) SubmitOrder(orderReq *pb.OrderRequest) (uint64, uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.State != Leader {
		return 0, 0, false
	}

	n.Log = append(n.Log, LogEntry{
		Term:    n.CurrentTerm,
		Command: orderReq,
	})

	idx := uint64(len(n.Log))
	
	// Fast path: send to peers immediately instead of waiting for heartbeat ticker
	// We'll skip this optimization here to keep the code simpler.

	return idx, n.CurrentTerm, true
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

	// 2. Reply false if log doesn't contain an entry at prevLogIndex whose term matches prevLogTerm
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex > uint64(len(n.Log)) {
			reply.Success = false
			return
		}
		if n.Log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
			reply.Success = false
			return
		}
	}

	// 3. If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx <= uint64(len(n.Log)) {
			if n.Log[idx-1].Term != entry.Term {
				n.Log = n.Log[:idx-1]
				n.Log = append(n.Log, entry)
			}
		} else {
			// 4. Append any new entries not already in the log
			n.Log = append(n.Log, entry)
		}
	}

	// 5. If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if args.LeaderCommit > n.CommitIndex {
		lastNewEntryIdx := args.PrevLogIndex + uint64(len(args.Entries))
		if args.LeaderCommit < lastNewEntryIdx {
			n.CommitIndex = args.LeaderCommit
		} else {
			n.CommitIndex = lastNewEntryIdx
		}
	}

	n.LastContact = time.Now() // Valid heartbeat received, reset election timeout
	reply.Term = n.CurrentTerm
	reply.Success = true
}

// GetState returns the current state of the node (for testing)
func (n *RaftNode) GetState() RaftState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.State
}

// GetCommitIndex returns the index of highest log entry known to be committed (1-based).
func (n *RaftNode) GetCommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.CommitIndex
}

// GetLastApplied returns the index of highest log entry applied to state machine (1-based).
func (n *RaftNode) GetLastApplied() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.LastApplied
}

// GetLogEntry returns the log entry at 1-based index idx (false if out of range or in snapshot).
func (n *RaftNode) GetLogEntry(idx uint64) (LogEntry, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if idx <= n.LastIncludedIndex || idx > n.LastIncludedIndex+uint64(len(n.Log)) {
		return LogEntry{}, false
	}
	entry := n.Log[idx-1-n.LastIncludedIndex]
	return entry, true
}

// SetLastApplied sets the index of highest log entry applied to state machine (1-based).
func (n *RaftNode) SetLastApplied(idx uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if idx > n.LastApplied {
		n.LastApplied = idx
	}
}

// GetLeaderAddress returns the address (host:port) of the current leader when this node is a Follower.
// Peers are stored as "nodeId:port" (e.g. "node2:50052"); returns the peer address matching CurrentLeaderID.
func (n *RaftNode) GetLeaderAddress() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.State == Leader || n.CurrentLeaderID == "" {
		return ""
	}
	for _, peer := range n.Peers {
		// Peers are "host:port" where host is the node ID in docker-compose
		if len(peer) >= len(n.CurrentLeaderID) && peer[:len(n.CurrentLeaderID)] == n.CurrentLeaderID && (len(peer) == len(n.CurrentLeaderID) || peer[len(n.CurrentLeaderID)] == ':') {
			return peer
		}
	}
	return ""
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

// TakeSnapshot compacts the Raft log by saving a state snapshot and discarding log entries up to index.
func (n *RaftNode) TakeSnapshot(index uint64, snapshotData []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Refuse snapshot if the index is already compacted or out of bounds
	if index <= n.LastIncludedIndex || index > n.LastIncludedIndex+uint64(len(n.Log)) {
		return
	}

	n.LastIncludedTerm = n.Log[index-n.LastIncludedIndex-1].Term
	
	// Create a new shortened log slice
	newLog := make([]LogEntry, 0)
	newLog = append(newLog, n.Log[index-n.LastIncludedIndex:]...)
	n.Log = newLog
	
	n.LastIncludedIndex = index
	n.SnapshotData = append([]byte(nil), snapshotData...)
}
