package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"chakredb/internal/hlc"
	"chakredb/internal/kv"
	"chakredb/internal/raft"
)

// Consistency selects how a read is served.
type Consistency int

const (
	// Strong reads go to the shard leader and are linearizable (ReadIndex).
	Strong Consistency = iota
	// Eventual reads are served by the nearest replica, possibly stale.
	Eventual
	// Causal reads are served by the nearest replica that has applied every
	// write the session has observed (read-your-writes, monotonic reads).
	Causal
)

func (c Consistency) String() string { return [...]string{"strong", "eventual", "causal"}[c] }

func ParseConsistency(s string) (Consistency, error) {
	switch s {
	case "", "strong", "linearizable":
		return Strong, nil
	case "eventual":
		return Eventual, nil
	case "causal":
		return Causal, nil
	}
	return Strong, fmt.Errorf("unknown consistency %q (want strong, eventual or causal)", s)
}

// RPC envelopes. Every message carries the sender's HLC timestamp so clocks
// converge causally across the cluster.

type RaftVoteArgs struct {
	HLC uint64
	Req raft.RequestVoteRequest
}
type RaftVoteReply struct {
	HLC  uint64
	Resp raft.RequestVoteResponse
}
type RaftAppendArgs struct {
	HLC uint64
	Req raft.AppendEntriesRequest
}
type RaftAppendReply struct {
	HLC  uint64
	Resp raft.AppendEntriesResponse
}
type RaftSnapArgs struct {
	HLC uint64
	Req raft.InstallSnapshotRequest
}
type RaftSnapReply struct {
	HLC  uint64
	Resp raft.InstallSnapshotResponse
}

// LeaderReply is embedded in replies to leader-routed requests.
type LeaderReply struct {
	HLC       uint64
	NotLeader bool
	Leader    string
	Err       string
}

type GetArgs struct {
	HLC      uint64
	Shard    uint32
	Key      []byte
	Mode     Consistency
	MinIndex uint64
}
type GetReply struct {
	LeaderReply
	Value kv.Value
	Index uint64
	Stale bool
}

type ScanArgs struct {
	HLC        uint64
	Shard      uint32
	Start, End []byte
	Limit      int
	Mode       Consistency
	MinIndex   uint64
}
type ScanReply struct {
	LeaderReply
	KVs    []kv.KV
	Locked bool
	Index  uint64
	Stale  bool
}

type ProposeArgs struct {
	HLC   uint64
	Shard uint32
	Cmd   kv.Command
}
type ProposeReply struct {
	LeaderReply
	Result  kv.Result
	Index   uint64
	Dropped bool // the command was definitely not applied; safe to retry
}

type PingArgs struct{ HLC uint64 }
type PingReply struct {
	HLC  uint64
	Node string
}

type StatusArgs struct{ HLC uint64 }
type StatusReply struct {
	HLC    uint64
	Node   string
	Region string
	Raft   []raft.Status
}

// Service is the net/rpc service exposed by every node.
type Service struct{ n *Node }

func (s *Service) observe(ts uint64) uint64 {
	if _, err := s.n.clock.Update(hlc.Timestamp(ts)); err != nil {
		s.n.log.Printf("clock: %v", err)
	}
	return uint64(s.n.clock.Now())
}

func (s *Service) replica(shard uint64) (*Replica, error) {
	r := s.n.replica(uint32(shard))
	if r == nil {
		return nil, fmt.Errorf("node %s has no replica of shard %d", s.n.ID, shard)
	}
	return r, nil
}

func (s *Service) RequestVote(a *RaftVoteArgs, r *RaftVoteReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(a.Req.Group)
	if err != nil {
		return err
	}
	resp, err := rep.Raft.HandleRequestVote(&a.Req)
	if err != nil {
		return err
	}
	r.Resp = *resp
	return nil
}

func (s *Service) AppendEntries(a *RaftAppendArgs, r *RaftAppendReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(a.Req.Group)
	if err != nil {
		return err
	}
	resp, err := rep.Raft.HandleAppendEntries(&a.Req)
	if err != nil {
		return err
	}
	r.Resp = *resp
	return nil
}

func (s *Service) InstallSnapshot(a *RaftSnapArgs, r *RaftSnapReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(a.Req.Group)
	if err != nil {
		return err
	}
	resp, err := rep.Raft.HandleInstallSnapshot(&a.Req)
	if err != nil {
		return err
	}
	r.Resp = *resp
	return nil
}

func (lr *LeaderReply) fromError(err error) {
	var nl *raft.NotLeaderError
	if errors.As(err, &nl) {
		lr.NotLeader, lr.Leader = true, nl.Leader
		return
	}
	lr.Err = err.Error()
}

// prepareRead waits until the replica may serve a read in the given mode.
func prepareRead(ctx context.Context, rep *Replica, mode Consistency, minIndex uint64) (stale bool, err error) {
	switch mode {
	case Strong:
		idx, err := rep.Raft.ReadIndex(ctx)
		if err != nil {
			return false, err
		}
		return false, rep.Raft.WaitApplied(ctx, idx)
	case Causal:
		if minIndex == 0 {
			return false, nil
		}
		wctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		if err := rep.Raft.WaitApplied(wctx, minIndex); err != nil {
			return true, nil
		}
	}
	return false, nil
}

func (s *Service) Get(a *GetArgs, r *GetReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(uint64(a.Shard))
	if err != nil {
		r.Err = err.Error()
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if r.Stale, err = prepareRead(ctx, rep, a.Mode, a.MinIndex); err != nil {
		r.fromError(err)
		return nil
	}
	if r.Stale {
		return nil
	}
	if r.Value, err = rep.FSM.Get(a.Key); err != nil {
		r.Err = err.Error()
	}
	r.Index = rep.FSM.AppliedIndex()
	return nil
}

func (s *Service) Scan(a *ScanArgs, r *ScanReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(uint64(a.Shard))
	if err != nil {
		r.Err = err.Error()
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if r.Stale, err = prepareRead(ctx, rep, a.Mode, a.MinIndex); err != nil {
		r.fromError(err)
		return nil
	}
	if r.Stale {
		return nil
	}
	if r.KVs, r.Locked, err = rep.FSM.Scan(a.Start, a.End, a.Limit); err != nil {
		r.Err = err.Error()
	}
	r.Index = rep.FSM.AppliedIndex()
	return nil
}

func (s *Service) Propose(a *ProposeArgs, r *ProposeReply) error {
	r.HLC = s.observe(a.HLC)
	rep, err := s.replica(uint64(a.Shard))
	if err != nil {
		r.Err = err.Error()
		return nil
	}
	data, err := json.Marshal(a.Cmd)
	if err != nil {
		r.Err = err.Error()
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res, idx, err := rep.Raft.Propose(ctx, data)
	if errors.Is(err, raft.ErrLeadershipLost) {
		r.Dropped = true
		return nil
	}
	if err != nil {
		r.fromError(err)
		return nil
	}
	r.Result, r.Index = res.(kv.Result), idx
	return nil
}

func (s *Service) Ping(a *PingArgs, r *PingReply) error {
	r.HLC = s.observe(a.HLC)
	r.Node = s.n.ID
	return nil
}

func (s *Service) Status(a *StatusArgs, r *StatusReply) error {
	r.HLC = s.observe(a.HLC)
	r.Node, r.Region = s.n.ID, s.n.self.Region
	for _, rep := range s.n.replicaList() {
		r.Raft = append(r.Raft, rep.Raft.Status())
	}
	return nil
}
