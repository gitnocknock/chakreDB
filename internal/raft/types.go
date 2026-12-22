// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout)
// with pre-vote, ReadIndex linearizable reads, check-quorum, log compaction
// via snapshots and InstallSnapshot for lagging followers.
//
// One Raft instance replicates one shard. Many instances share a node-level
// Transport, so every RPC carries the group ID it belongs to.
package raft

import (
	"errors"
	"fmt"
	"log"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"follower", "candidate", "leader"}[s]
}

type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte // empty for leader no-op entries
}

type RequestVoteRequest struct {
	Group        uint64
	Term         uint64
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type RequestVoteResponse struct {
	Term    uint64
	Granted bool
}

type AppendEntriesRequest struct {
	Group        uint64
	Term         uint64
	Leader       string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term          uint64
	Success       bool
	MatchIndex    uint64
	ConflictIndex uint64
	ConflictTerm  uint64
}

type InstallSnapshotRequest struct {
	Group     uint64
	Term      uint64
	Leader    string
	LastIndex uint64
	LastTerm  uint64
	Data      []byte
}

type InstallSnapshotResponse struct {
	Term uint64
}

// Transport delivers RPCs to peers identified by node ID.
type Transport interface {
	RequestVote(peer string, req *RequestVoteRequest) (*RequestVoteResponse, error)
	AppendEntries(peer string, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
	InstallSnapshot(peer string, req *InstallSnapshotRequest) (*InstallSnapshotResponse, error)
}

// FSM is the replicated state machine. Apply, Snapshot and Restore are only
// ever invoked from a single goroutine.
type FSM interface {
	Apply(index uint64, data []byte) any
	Snapshot() ([]byte, error)
	Restore(index uint64, data []byte) error
	// AppliedIndex returns the last index durably applied, so a restarted
	// node does not re-apply entries.
	AppliedIndex() uint64
}

type Config struct {
	ID                 string
	Group              uint64
	Peers              []string // all members, including ID
	Dir                string
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	SnapshotThreshold  uint64 // applied entries between snapshots
	MaxAppendEntries   int
	Sync               bool // fsync the raft log on append
	Logger             *log.Logger
}

func (c *Config) fill() {
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if c.ElectionTimeoutMax == 0 {
		c.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 8192
	}
	if c.MaxAppendEntries == 0 {
		c.MaxAppendEntries = 256
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
}

var (
	ErrStopped = errors.New("raft: stopped")
	// ErrLeadershipLost means the proposed entry was overwritten by a new
	// leader and will never be applied; the proposal may be safely retried.
	ErrLeadershipLost = errors.New("raft: leadership lost before entry committed")
	// ErrUnknownOutcome means the proposer lost track of the entry (e.g. it
	// was folded into a snapshot); it may or may not have been applied.
	ErrUnknownOutcome = errors.New("raft: proposal outcome unknown")
)

// NotLeaderError is returned when a leader-only operation reaches a
// follower. Leader is a hint and may be empty.
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("raft: not leader (leader hint %q)", e.Leader)
}

// Status is a point-in-time view of a Raft instance.
type Status struct {
	ID            string            `json:"id"`
	Group         uint64            `json:"group"`
	State         string            `json:"state"`
	Term          uint64            `json:"term"`
	Leader        string            `json:"leader"`
	CommitIndex   uint64            `json:"commit_index"`
	AppliedIndex  uint64            `json:"applied_index"`
	LastIndex     uint64            `json:"last_index"`
	SnapshotIndex uint64            `json:"snapshot_index"`
	MatchIndex    map[string]uint64 `json:"match_index,omitempty"`
	Elections     uint64            `json:"elections"`
}
