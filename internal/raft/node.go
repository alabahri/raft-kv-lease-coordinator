package raft

import (
	"errors"
	"fmt"
	"sync"

	"github.com/alabahri/raft-kv-lease-coordinator/internal/wal"
)

var (
	ErrNotLeader = errors.New("raft: node is not leader")
	ErrNoQuorum  = errors.New("raft: failed to achieve majority quorum")
)

// Transport routes Raft RPCs between peers and supports partition fault injection.
type Transport interface {
	SendRequestVote(from, to string, args RequestVoteArgs) (RequestVoteReply, error)
	SendAppendEntries(from, to string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// SimulatedNetwork provides an in-process partitionable Raft transport for deterministic chaos tests.
type SimulatedNetwork struct {
	mu       sync.RWMutex
	nodes    map[string]*Node
	blocked  map[string]map[string]bool
	crashed  map[string]bool
}

// NewSimulatedNetwork creates an empty SimulatedNetwork.
func NewSimulatedNetwork() *SimulatedNetwork {
	return &SimulatedNetwork{
		nodes:   make(map[string]*Node),
		blocked: make(map[string]map[string]bool),
		crashed: make(map[string]bool),
	}
}

// Register attaches a node to the simulated network.
func (sn *SimulatedNetwork) Register(n *Node) {
	sn.mu.Lock()
	sn.nodes[n.id] = n
	sn.mu.Unlock()
}

// Isolate disconnects nodeID from all other peers in both directions.
func (sn *SimulatedNetwork) Isolate(nodeID string) {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	for id := range sn.nodes {
		if id == nodeID {
			continue
		}
		sn.blockPair(nodeID, id)
		sn.blockPair(id, nodeID)
	}
}

// Split partitions the cluster into two isolated halves.
func (sn *SimulatedNetwork) Split(groupA, groupB []string) {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	for _, a := range groupA {
		for _, b := range groupB {
			sn.blockPair(a, b)
			sn.blockPair(b, a)
		}
	}
}

// Heal removes all network partitions.
func (sn *SimulatedNetwork) Heal() {
	sn.mu.Lock()
	sn.blocked = make(map[string]map[string]bool)
	sn.mu.Unlock()
}

// SetCrashed simulates a hard process crash or recovery for nodeID.
func (sn *SimulatedNetwork) SetCrashed(nodeID string, crashed bool) {
	sn.mu.Lock()
	sn.crashed[nodeID] = crashed
	sn.mu.Unlock()
}

func (sn *SimulatedNetwork) blockPair(a, b string) {
	if sn.blocked[a] == nil {
		sn.blocked[a] = make(map[string]bool)
	}
	sn.blocked[a][b] = true
}

func (sn *SimulatedNetwork) peer(from, to string) (*Node, error) {
	sn.mu.RLock()
	defer sn.mu.RUnlock()
	if sn.crashed[from] || sn.crashed[to] {
		return nil, fmt.Errorf("node unreachable (crashed)")
	}
	if sn.blocked[from][to] {
		return nil, fmt.Errorf("network partition between %s and %s", from, to)
	}
	n, ok := sn.nodes[to]
	if !ok {
		return nil, fmt.Errorf("unknown peer %s", to)
	}
	return n, nil
}

// SendRequestVote delivers a RequestVote RPC if not partitioned.
func (sn *SimulatedNetwork) SendRequestVote(from, to string, args RequestVoteArgs) (RequestVoteReply, error) {
	n, err := sn.peer(from, to)
	if err != nil {
		return RequestVoteReply{}, err
	}
	return n.HandleRequestVote(args), nil
}

// SendAppendEntries delivers an AppendEntries RPC if not partitioned.
func (sn *SimulatedNetwork) SendAppendEntries(from, to string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	n, err := sn.peer(from, to)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	return n.HandleAppendEntries(args), nil
}

// Node implements a deterministic Raft consensus peer with optional WAL durability.
type Node struct {
	mu sync.Mutex

	id          string
	peers       []string
	transport   Transport
	wal         *wal.WAL
	applyFn     func(LogEntry)

	role        Role
	currentTerm uint64
	votedFor    string
	leaderID    string

	// log[0] is a sentinel entry {Index:0, Term:0}.
	log         []LogEntry
	commitIndex uint64
	lastApplied uint64
	nextIndex   map[string]uint64
	matchIndex  map[string]uint64
}

// NewNode constructs a Raft node and replays any existing WAL entries.
func NewNode(id string, peers []string, tr Transport, w *wal.WAL, applyFn func(LogEntry)) (*Node, error) {
	n := &Node{
		id:         id,
		peers:      append([]string(nil), peers...),
		transport:  tr,
		wal:        w,
		applyFn:    applyFn,
		role:       Follower,
		log:        []LogEntry{{Index: 0, Term: 0}},
		nextIndex:  make(map[string]uint64),
		matchIndex: make(map[string]uint64),
	}
	if w != nil {
		recs, err := w.Replay()
		if err != nil && !errors.Is(err, wal.ErrCorruptTail) {
			return nil, err
		}
		for _, r := range recs {
			n.log = append(n.log, LogEntry{Index: r.Index, Term: r.Term, Command: r.Data})
			if r.Term > n.currentTerm {
				n.currentTerm = r.Term
			}
		}
	}
	return n, nil
}

func (n *Node) lastLog() (uint64, uint64) {
	last := n.log[len(n.log)-1]
	return last.Index, last.Term
}

func (n *Node) quorumSize() int {
	return (len(n.peers)+1)/2 + 1
}

func (n *Node) stepDownLocked(newTerm uint64) {
	if newTerm > n.currentTerm {
		n.currentTerm = newTerm
		n.votedFor = ""
	}
	n.role = Follower
}

// StartElection transitions the node to Candidate, increments term, and requests votes from peers.
func (n *Node) StartElection() bool {
	n.mu.Lock()
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = ""
	term := n.currentTerm
	lastIdx, lastTerm := n.lastLog()
	peers := append([]string(nil), n.peers...)
	quorum := n.quorumSize()
	n.mu.Unlock()

	votes := 1
	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}

	for _, p := range peers {
		reply, err := n.transport.SendRequestVote(n.id, p, args)
		if err != nil {
			continue
		}
		n.mu.Lock()
		if reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term)
			n.mu.Unlock()
			return false
		}
		n.mu.Unlock()
		if reply.VoteGranted {
			votes++
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Candidate || n.currentTerm != term {
		return false
	}
	if votes >= quorum {
		n.role = Leader
		n.leaderID = n.id
		next := n.log[len(n.log)-1].Index + 1
		for _, p := range n.peers {
			n.nextIndex[p] = next
			n.matchIndex[p] = 0
		}
		return true
	}
	n.role = Follower
	return false
}

// HandleRequestVote enforces term monotonicity and Raft log up-to-date voting rules.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}
	lastIdx, lastTerm := n.lastLog()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries processes heartbeats and replicated entries enforcing log-matching safety.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.Term >= n.currentTerm {
		if args.Term > n.currentTerm || n.role != Follower {
			n.stepDownLocked(args.Term)
		}
		n.leaderID = args.LeaderID
	}

	if int(args.PrevLogIndex) >= len(n.log) {
		return AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: uint64(len(n.log)),
		}
	}
	if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := n.log[args.PrevLogIndex].Term
		ci := args.PrevLogIndex
		for ci > 1 && n.log[ci-1].Term == conflictTerm {
			ci--
		}
		return AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: ci,
		}
	}

	for _, entry := range args.Entries {
		if int(entry.Index) < len(n.log) {
			if n.log[entry.Index].Term != entry.Term {
				n.log = n.log[:entry.Index]
				if n.wal != nil {
					_ = n.wal.TruncateFrom(entry.Index)
				}
				n.log = append(n.log, entry)
				if n.wal != nil {
					_ = n.wal.Append(wal.Record{Index: entry.Index, Term: entry.Term, Data: entry.Command})
				}
			}
		} else {
			n.log = append(n.log, entry)
			if n.wal != nil {
				_ = n.wal.Append(wal.Record{Index: entry.Index, Term: entry.Term, Data: entry.Command})
			}
		}
	}

	if args.LeaderCommit > n.commitIndex {
		lastIdx := n.log[len(n.log)-1].Index
		if args.LeaderCommit < lastIdx {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastIdx
		}
		n.applyCommittedLocked()
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// Propose appends a command on the leader and replicates it synchronously until quorum commit.
func (n *Node) Propose(cmd []byte) (uint64, error) {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	entry := LogEntry{
		Index:   n.log[len(n.log)-1].Index + 1,
		Term:    n.currentTerm,
		Command: append([]byte(nil), cmd...),
	}
	n.log = append(n.log, entry)
	if n.wal != nil {
		if err := n.wal.Append(wal.Record{Index: entry.Index, Term: entry.Term, Data: entry.Command}); err != nil {
			n.mu.Unlock()
			return 0, err
		}
	}
	n.mu.Unlock()

	if err := n.ReplicateAll(); err != nil {
		return 0, err
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.commitIndex < entry.Index {
		return 0, ErrNoQuorum
	}
	return entry.Index, nil
}

// ReplicateAll sends AppendEntries (or heartbeats) from the leader to every peer
// and advances commitIndex if a majority holds entries from the current term.
func (n *Node) ReplicateAll() error {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	term := n.currentTerm
	peers := append([]string(nil), n.peers...)
	quorum := n.quorumSize()
	n.mu.Unlock()

	acks := 1
	for _, p := range peers {
		for attempts := 0; attempts < len(n.log)+2; attempts++ {
			n.mu.Lock()
			if n.role != Leader || n.currentTerm != term {
				n.mu.Unlock()
				return ErrNotLeader
			}
			ni := n.nextIndex[p]
			if ni == 0 {
				ni = 1
			}
			prevIdx := ni - 1
			prevTerm := n.log[prevIdx].Term
			var entries []LogEntry
			if int(ni) < len(n.log) {
				entries = append([]LogEntry(nil), n.log[ni:]...)
			}
			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.id,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				Entries:      entries,
				LeaderCommit: n.commitIndex,
			}
			n.mu.Unlock()

			reply, err := n.transport.SendAppendEntries(n.id, p, args)
			if err != nil {
				break
			}
			n.mu.Lock()
			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term)
				n.mu.Unlock()
				return ErrNotLeader
			}
			if reply.Success {
				if len(entries) > 0 {
					last := entries[len(entries)-1].Index
					n.matchIndex[p] = last
					n.nextIndex[p] = last + 1
				} else if prevIdx > n.matchIndex[p] {
					n.matchIndex[p] = prevIdx
				}
				acks++
				n.mu.Unlock()
				break
			}
			if reply.ConflictIndex > 0 {
				n.nextIndex[p] = reply.ConflictIndex
			} else if n.nextIndex[p] > 1 {
				n.nextIndex[p]--
			}
			n.mu.Unlock()
		}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.currentTerm != term {
		return ErrNotLeader
	}
	if acks >= quorum {
		lastIdx := n.log[len(n.log)-1].Index
		for idx := lastIdx; idx > n.commitIndex; idx-- {
			if n.log[idx].Term != n.currentTerm {
				continue
			}
			count := 1
			for _, p := range n.peers {
				if n.matchIndex[p] >= idx {
					count++
				}
			}
			if count >= quorum {
				n.commitIndex = idx
				n.applyCommittedLocked()
				break
			}
		}
		return nil
	}
	return ErrNoQuorum
}

func (n *Node) applyCommittedLocked() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		if n.applyFn != nil {
			n.applyFn(n.log[n.lastApplied])
		}
	}
}

// Status returns a thread-safe snapshot of node state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		NodeID:      n.id,
		Role:        n.role,
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LogLength:   uint64(len(n.log) - 1),
	}
}
