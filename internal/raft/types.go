package raft

// Role represents a Raft node's current consensus state.
type Role string

const (
	Follower  Role = "Follower"
	Candidate Role = "Candidate"
	Leader    Role = "Leader"
)

// LogEntry is a replicated command stored in the Raft log.
type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command"`
}

// RequestVoteArgs represents a Raft RequestVote RPC payload.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

// RequestVoteReply represents a Raft RequestVote RPC reply.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs represents a Raft AppendEntries RPC (heartbeat or log replication).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply represents a Raft AppendEntries RPC reply.
type AppendEntriesReply struct {
	Term          uint64
	Success       bool
	ConflictIndex uint64
}

// Status is a snapshot of a node's observable Raft state.
type Status struct {
	NodeID      string `json:"node_id"`
	Role        Role   `json:"role"`
	Term        uint64 `json:"term"`
	LeaderID    string `json:"leader_id"`
	CommitIndex uint64 `json:"commit_index"`
	LastApplied uint64 `json:"last_applied"`
	LogLength   uint64 `json:"log_length"`
}
