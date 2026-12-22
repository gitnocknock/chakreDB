package raft

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

type result struct {
	value any
	err   error
}

type waiter struct {
	term uint64
	ch   chan result
}

// Raft is a single consensus group member.
type Raft struct {
	cfg   Config
	id    string
	peers []string // excluding self
	trans Transport
	fsm   FSM

	mu                sync.Mutex
	applyCond         *sync.Cond
	store             *logStore
	state             State
	term              uint64
	votedFor          string
	leader            string
	commitIndex       uint64
	lastApplied       uint64
	nextIndex         map[string]uint64
	matchIndex        map[string]uint64
	ackSeq            map[string]uint64
	lastAck           map[string]time.Time
	hbSeq             uint64
	leaderSince       time.Time
	electionDeadline  time.Time
	lastLeaderContact time.Time
	waiters           map[uint64]waiter
	pendingSnap       bool
	leaderStop        chan struct{}
	triggers          map[string]chan struct{}
	notifyCh          chan struct{} // closed and replaced on any progress
	stopped           bool
	elections         uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New creates a Raft member, recovering persisted state from cfg.Dir.
func New(cfg Config, fsm FSM, trans Transport) (*Raft, error) {
	cfg.fill()
	store, hs, err := openLogStore(cfg.Dir, cfg.Sync)
	if err != nil {
		return nil, err
	}
	r := &Raft{
		cfg:        cfg,
		id:         cfg.ID,
		trans:      trans,
		fsm:        fsm,
		store:      store,
		term:       hs.Term,
		votedFor:   hs.VotedFor,
		nextIndex:  map[string]uint64{},
		matchIndex: map[string]uint64{},
		ackSeq:     map[string]uint64{},
		lastAck:    map[string]time.Time{},
		waiters:    map[uint64]waiter{},
		triggers:   map[string]chan struct{}{},
		notifyCh:   make(chan struct{}),
		stopCh:     make(chan struct{}),
	}
	r.applyCond = sync.NewCond(&r.mu)
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			r.peers = append(r.peers, p)
		}
	}
	r.lastApplied = fsm.AppliedIndex()
	if r.lastApplied < store.snapIndex {
		if err := fsm.Restore(store.snapIndex, store.snapData); err != nil {
			return nil, err
		}
		r.lastApplied = store.snapIndex
	}
	r.commitIndex = r.lastApplied
	r.resetElectionTimerLocked()

	r.wg.Add(2)
	go r.runTicker()
	go r.runApplier()
	return r, nil
}

func (r *Raft) quorum() int { return (len(r.peers)+1)/2 + 1 }

func (r *Raft) resetElectionTimerLocked() {
	lo, hi := r.cfg.ElectionTimeoutMin, r.cfg.ElectionTimeoutMax
	r.electionDeadline = time.Now().Add(lo + time.Duration(rand.Int64N(int64(hi-lo)+1)))
}

func (r *Raft) persistLocked() {
	if err := r.store.saveHardState(hardState{Term: r.term, VotedFor: r.votedFor}); err != nil {
		r.cfg.Logger.Printf("raft[%d/%s]: persist hard state: %v", r.cfg.Group, r.id, err)
	}
}

func (r *Raft) broadcastLocked() {
	close(r.notifyCh)
	r.notifyCh = make(chan struct{})
}

// waitFor blocks until pred (evaluated under the lock) is true.
func (r *Raft) waitFor(ctx context.Context, pred func() (bool, error)) error {
	for {
		r.mu.Lock()
		ok, err := pred()
		ch := r.notifyCh
		r.mu.Unlock()
		if err != nil || ok {
			return err
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.stopCh:
			return ErrStopped
		}
	}
}

func (r *Raft) stepDownLocked(term uint64) {
	if term > r.term {
		r.term = term
		r.votedFor = ""
		r.leader = ""
		r.persistLocked()
	}
	if r.state == Leader {
		close(r.leaderStop)
		r.leader = ""
	}
	r.state = Follower
	r.broadcastLocked()
}

func (r *Raft) becomeLeaderLocked() {
	r.state = Leader
	r.leader = r.id
	r.leaderSince = time.Now()
	r.leaderStop = make(chan struct{})
	r.cfg.Logger.Printf("raft[%d/%s]: became leader for term %d", r.cfg.Group, r.id, r.term)
	// A no-op from the new term lets the leader commit entries from earlier
	// terms and serve ReadIndex requests.
	noop := Entry{Index: r.store.lastIndex() + 1, Term: r.term}
	if err := r.store.append(noop); err != nil {
		r.cfg.Logger.Printf("raft[%d/%s]: append noop: %v", r.cfg.Group, r.id, err)
	}
	for _, p := range r.peers {
		r.nextIndex[p] = r.store.lastIndex()
		r.matchIndex[p] = 0
		r.ackSeq[p] = 0
		r.lastAck[p] = time.Now()
		trig := make(chan struct{}, 1)
		r.triggers[p] = trig
		r.wg.Add(1)
		go r.replicate(p, r.term, r.leaderStop, trig)
	}
	r.advanceCommitLocked()
	r.broadcastLocked()
}

func (r *Raft) triggerAllLocked() {
	for _, ch := range r.triggers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// ---------------------------------------------------------------------------
// Timers and elections

func (r *Raft) runTicker() {
	defer r.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-t.C:
		}
		r.mu.Lock()
		now := time.Now()
		if r.state == Leader {
			r.checkQuorumLocked(now)
		} else if now.After(r.electionDeadline) {
			r.resetElectionTimerLocked()
			r.wg.Add(1)
			go r.campaign()
		}
		r.mu.Unlock()
	}
}

// checkQuorumLocked steps down a leader that has not heard from a majority
// within an election timeout, so a partitioned leader stops serving.
func (r *Raft) checkQuorumLocked(now time.Time) {
	window := r.cfg.ElectionTimeoutMax
	if now.Sub(r.leaderSince) < window {
		return
	}
	alive := 1
	for _, p := range r.peers {
		if now.Sub(r.lastAck[p]) < window {
			alive++
		}
	}
	if alive < r.quorum() {
		r.cfg.Logger.Printf("raft[%d/%s]: lost quorum contact, stepping down", r.cfg.Group, r.id)
		r.stepDownLocked(r.term)
	}
}

func (r *Raft) lastLogLocked() (uint64, uint64) { return r.store.lastIndex(), r.store.lastTerm() }

func (r *Raft) campaign() {
	defer r.wg.Done()
	r.mu.Lock()
	if r.state == Leader || r.stopped {
		r.mu.Unlock()
		return
	}
	term := r.term
	li, lt := r.lastLogLocked()
	r.mu.Unlock()

	// Pre-vote: only disrupt the cluster if a majority would elect us.
	if !r.poll(&RequestVoteRequest{Group: r.cfg.Group, Term: term + 1, Candidate: r.id, LastLogIndex: li, LastLogTerm: lt, PreVote: true}) {
		return
	}

	r.mu.Lock()
	if r.term != term || r.state == Leader || r.stopped {
		r.mu.Unlock()
		return
	}
	r.state = Candidate
	r.term++
	r.votedFor = r.id
	r.leader = ""
	r.elections++
	r.persistLocked()
	r.resetElectionTimerLocked()
	term = r.term
	li, lt = r.lastLogLocked()
	if len(r.peers) == 0 {
		r.becomeLeaderLocked()
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	if r.poll(&RequestVoteRequest{Group: r.cfg.Group, Term: term, Candidate: r.id, LastLogIndex: li, LastLogTerm: lt}) {
		r.mu.Lock()
		if r.state == Candidate && r.term == term {
			r.becomeLeaderLocked()
		}
		r.mu.Unlock()
	}
}

func (r *Raft) poll(req *RequestVoteRequest) bool {
	votes := 1
	if votes >= r.quorum() {
		return true
	}
	ch := make(chan *RequestVoteResponse, len(r.peers))
	for _, p := range r.peers {
		go func(p string) {
			resp, err := r.trans.RequestVote(p, req)
			if err != nil {
				resp = nil
			}
			ch <- resp
		}(p)
	}
	timeout := time.NewTimer(r.cfg.ElectionTimeoutMax)
	defer timeout.Stop()
	for range r.peers {
		select {
		case resp := <-ch:
			if resp == nil {
				continue
			}
			if !resp.Granted {
				r.mu.Lock()
				if resp.Term > r.term {
					r.stepDownLocked(resp.Term)
				}
				r.mu.Unlock()
				continue
			}
			votes++
			if votes >= r.quorum() {
				return true
			}
		case <-timeout.C:
			return false
		case <-r.stopCh:
			return false
		}
	}
	return false
}

// HandleRequestVote processes a (pre-)vote request from a candidate.
func (r *Raft) HandleRequestVote(req *RequestVoteRequest) (*RequestVoteResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	resp := &RequestVoteResponse{Term: r.term}
	if req.Term < r.term {
		return resp, nil
	}
	li, lt := r.lastLogLocked()
	upToDate := req.LastLogTerm > lt || (req.LastLogTerm == lt && req.LastLogIndex >= li)

	if req.PreVote {
		leaderAlive := r.state == Leader ||
			(r.leader != "" && time.Since(r.lastLeaderContact) < r.cfg.ElectionTimeoutMin)
		resp.Granted = upToDate && !leaderAlive
		return resp, nil
	}
	if req.Term > r.term {
		r.stepDownLocked(req.Term)
		resp.Term = r.term
	}
	if (r.votedFor == "" || r.votedFor == req.Candidate) && upToDate {
		r.votedFor = req.Candidate
		r.persistLocked()
		r.resetElectionTimerLocked()
		resp.Granted = true
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// Replication (leader side)

func (r *Raft) replicate(peer string, term uint64, stop, trigger chan struct{}) {
	defer r.wg.Done()
	t := time.NewTicker(r.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		for r.sendAppend(peer, term) {
			select {
			case <-stop:
				return
			case <-r.stopCh:
				return
			default:
			}
		}
		select {
		case <-stop:
			return
		case <-r.stopCh:
			return
		case <-trigger:
		case <-t.C:
		}
	}
}

func (r *Raft) ackLocked(peer string, seq uint64) {
	r.lastAck[peer] = time.Now()
	if seq > r.ackSeq[peer] {
		r.ackSeq[peer] = seq
		r.broadcastLocked()
	}
}

// sendAppend sends one AppendEntries (or InstallSnapshot) to peer and
// reports whether more entries are immediately pending.
func (r *Raft) sendAppend(peer string, term uint64) bool {
	r.mu.Lock()
	if r.state != Leader || r.term != term {
		r.mu.Unlock()
		return false
	}
	seq := r.hbSeq
	next := r.nextIndex[peer]
	if next <= r.store.snapIndex {
		req := &InstallSnapshotRequest{
			Group: r.cfg.Group, Term: term, Leader: r.id,
			LastIndex: r.store.snapIndex, LastTerm: r.store.snapTerm, Data: r.store.snapData,
		}
		r.mu.Unlock()
		resp, err := r.trans.InstallSnapshot(peer, req)
		if err != nil {
			return false
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if resp.Term > r.term {
			r.stepDownLocked(resp.Term)
			return false
		}
		if r.state != Leader || r.term != term {
			return false
		}
		r.ackLocked(peer, seq)
		r.matchIndex[peer] = max(r.matchIndex[peer], req.LastIndex)
		r.nextIndex[peer] = r.matchIndex[peer] + 1
		r.advanceCommitLocked()
		return r.nextIndex[peer] <= r.store.lastIndex()
	}

	prev := next - 1
	prevTerm, _ := r.store.term(prev)
	hi := min(r.store.lastIndex()+1, next+uint64(r.cfg.MaxAppendEntries))
	req := &AppendEntriesRequest{
		Group: r.cfg.Group, Term: term, Leader: r.id,
		PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: r.store.slice(next, hi), LeaderCommit: r.commitIndex,
	}
	r.mu.Unlock()

	resp, err := r.trans.AppendEntries(peer, req)
	if err != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if resp.Term > r.term {
		r.stepDownLocked(resp.Term)
		return false
	}
	if r.state != Leader || r.term != term {
		return false
	}
	r.ackLocked(peer, seq)
	if resp.Success {
		r.matchIndex[peer] = max(r.matchIndex[peer], resp.MatchIndex)
		r.nextIndex[peer] = r.matchIndex[peer] + 1
		r.advanceCommitLocked()
		return r.nextIndex[peer] <= r.store.lastIndex()
	}
	// Fast backup using the follower's conflict hint.
	ni := resp.ConflictIndex
	if resp.ConflictTerm > 0 {
		for i := min(prev, r.store.lastIndex()); i > r.store.snapIndex; i-- {
			if t, _ := r.store.term(i); t == resp.ConflictTerm {
				ni = i + 1
				break
			} else if t < resp.ConflictTerm {
				break
			}
		}
	}
	r.nextIndex[peer] = max(1, min(ni, r.store.lastIndex()+1))
	return true
}

func (r *Raft) advanceCommitLocked() {
	if r.state != Leader {
		return
	}
	matches := []uint64{r.store.lastIndex()}
	for _, p := range r.peers {
		matches = append(matches, r.matchIndex[p])
	}
	slices.Sort(matches)
	slices.Reverse(matches)
	n := matches[r.quorum()-1]
	if n > r.commitIndex {
		// Only entries from the current term are committed by counting
		// replicas (Raft §5.4.2).
		if t, ok := r.store.term(n); ok && t == r.term {
			r.commitIndex = n
			r.applyCond.Signal()
			r.broadcastLocked()
		}
	}
}

// ---------------------------------------------------------------------------
// Follower-side RPC handlers

func (r *Raft) HandleAppendEntries(req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	resp := &AppendEntriesResponse{Term: r.term}
	if req.Term < r.term {
		return resp, nil
	}
	if req.Term > r.term || r.state != Follower {
		r.stepDownLocked(req.Term)
	}
	resp.Term = r.term
	r.leader = req.Leader
	r.lastLeaderContact = time.Now()
	r.resetElectionTimerLocked()

	prev, prevTerm, entries := req.PrevLogIndex, req.PrevLogTerm, req.Entries
	if prev < r.store.snapIndex {
		skip := r.store.snapIndex - prev
		if uint64(len(entries)) <= skip {
			resp.Success = true
			resp.MatchIndex = prev + uint64(len(entries))
			return resp, nil
		}
		entries = entries[skip:]
		prev, prevTerm = r.store.snapIndex, r.store.snapTerm
	}
	if prev > r.store.lastIndex() {
		resp.ConflictIndex = r.store.lastIndex() + 1
		return resp, nil
	}
	if t, _ := r.store.term(prev); t != prevTerm {
		resp.ConflictTerm = t
		idx := prev
		for idx > r.store.snapIndex+1 {
			if pt, _ := r.store.term(idx - 1); pt != t {
				break
			}
			idx--
		}
		resp.ConflictIndex = idx
		return resp, nil
	}
	for i, e := range entries {
		if e.Index > r.store.lastIndex() {
			if err := r.store.append(entries[i:]...); err != nil {
				return nil, err
			}
			break
		}
		if t, _ := r.store.term(e.Index); t != e.Term {
			if err := r.store.truncateFrom(e.Index); err != nil {
				return nil, err
			}
			if err := r.store.append(entries[i:]...); err != nil {
				return nil, err
			}
			break
		}
	}
	lastNew := prev + uint64(len(entries))
	if req.LeaderCommit > r.commitIndex {
		if c := min(req.LeaderCommit, lastNew); c > r.commitIndex {
			r.commitIndex = c
			r.applyCond.Signal()
			r.broadcastLocked()
		}
	}
	resp.Success = true
	resp.MatchIndex = lastNew
	return resp, nil
}

func (r *Raft) HandleInstallSnapshot(req *InstallSnapshotRequest) (*InstallSnapshotResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	resp := &InstallSnapshotResponse{Term: r.term}
	if req.Term < r.term {
		return resp, nil
	}
	if req.Term > r.term || r.state != Follower {
		r.stepDownLocked(req.Term)
	}
	resp.Term = r.term
	r.leader = req.Leader
	r.lastLeaderContact = time.Now()
	r.resetElectionTimerLocked()
	if req.LastIndex <= r.commitIndex {
		return resp, nil
	}
	if err := r.store.installSnapshot(req.LastIndex, req.LastTerm, req.Data); err != nil {
		return nil, err
	}
	r.commitIndex = req.LastIndex
	r.pendingSnap = true
	r.applyCond.Signal()
	return resp, nil
}

// ---------------------------------------------------------------------------
// Applying committed entries

func (r *Raft) runApplier() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		for !r.stopped && !r.pendingSnap && r.lastApplied >= r.commitIndex {
			r.applyCond.Wait()
		}
		if r.stopped {
			r.mu.Unlock()
			return
		}
		if r.pendingSnap || r.lastApplied < r.store.snapIndex {
			idx, data := r.store.snapIndex, r.store.snapData
			r.pendingSnap = false
			r.mu.Unlock()
			if err := r.fsm.Restore(idx, data); err != nil {
				panic("raft: snapshot restore failed: " + err.Error())
			}
			r.mu.Lock()
			r.lastApplied = idx
			r.commitIndex = max(r.commitIndex, idx)
			for i, w := range r.waiters {
				if i <= idx {
					w.ch <- result{err: ErrUnknownOutcome}
					delete(r.waiters, i)
				}
			}
			r.broadcastLocked()
			r.mu.Unlock()
			continue
		}
		lo := r.lastApplied + 1
		hi := min(r.commitIndex, lo+255)
		entries := r.store.slice(lo, hi+1)
		r.mu.Unlock()

		for _, e := range entries {
			res := r.fsm.Apply(e.Index, e.Data)
			r.mu.Lock()
			r.lastApplied = e.Index
			if w, ok := r.waiters[e.Index]; ok {
				delete(r.waiters, e.Index)
				if w.term == e.Term {
					w.ch <- result{value: res}
				} else {
					w.ch <- result{err: ErrLeadershipLost}
				}
			}
			r.mu.Unlock()
		}

		r.mu.Lock()
		r.broadcastLocked()
		if !r.pendingSnap && r.lastApplied-r.store.snapIndex >= r.cfg.SnapshotThreshold {
			idx := r.lastApplied
			t, _ := r.store.term(idx)
			r.mu.Unlock()
			data, err := r.fsm.Snapshot()
			r.mu.Lock()
			if err != nil {
				r.cfg.Logger.Printf("raft[%d/%s]: snapshot: %v", r.cfg.Group, r.id, err)
			} else if err := r.store.compact(idx, t, data); err != nil {
				r.cfg.Logger.Printf("raft[%d/%s]: compact: %v", r.cfg.Group, r.id, err)
			}
		}
		r.mu.Unlock()
	}
}

// ---------------------------------------------------------------------------
// Client API

// Propose replicates data and returns the FSM's result once it is applied.
func (r *Raft) Propose(ctx context.Context, data []byte) (any, uint64, error) {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return nil, 0, ErrStopped
	}
	if r.state != Leader {
		leader := r.leader
		r.mu.Unlock()
		return nil, 0, &NotLeaderError{Leader: leader}
	}
	e := Entry{Index: r.store.lastIndex() + 1, Term: r.term, Data: data}
	if err := r.store.append(e); err != nil {
		r.mu.Unlock()
		return nil, 0, err
	}
	ch := make(chan result, 1)
	r.waiters[e.Index] = waiter{term: e.Term, ch: ch}
	r.triggerAllLocked()
	r.advanceCommitLocked()
	r.mu.Unlock()

	select {
	case res := <-ch:
		return res.value, e.Index, res.err
	case <-ctx.Done():
		r.mu.Lock()
		delete(r.waiters, e.Index)
		r.mu.Unlock()
		return nil, e.Index, ctx.Err()
	case <-r.stopCh:
		return nil, e.Index, ErrStopped
	}
}

// ReadIndex implements linearizable reads (Raft §6.4): it returns a commit
// index after confirming via a heartbeat round that this node is still
// leader. Reading state once it has applied that index is linearizable.
func (r *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	var term, seq, idx uint64
	err := r.waitFor(ctx, func() (bool, error) {
		if r.state != Leader {
			return false, &NotLeaderError{Leader: r.leader}
		}
		t, _ := r.store.term(r.commitIndex)
		return t == r.term, nil
	})
	if err != nil {
		return 0, err
	}
	r.mu.Lock()
	term, idx = r.term, r.commitIndex
	if len(r.peers) == 0 {
		r.mu.Unlock()
		return idx, nil
	}
	r.hbSeq++
	seq = r.hbSeq
	r.triggerAllLocked()
	r.mu.Unlock()

	err = r.waitFor(ctx, func() (bool, error) {
		if r.state != Leader || r.term != term {
			return false, &NotLeaderError{Leader: r.leader}
		}
		acks := 1
		for _, p := range r.peers {
			if r.ackSeq[p] >= seq {
				acks++
			}
		}
		return acks >= r.quorum(), nil
	})
	return idx, err
}

// WaitApplied blocks until the state machine has applied index.
func (r *Raft) WaitApplied(ctx context.Context, index uint64) error {
	return r.waitFor(ctx, func() (bool, error) { return r.lastApplied >= index, nil })
}

func (r *Raft) IsLeader() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state == Leader
}

func (r *Raft) Leader() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leader
}

func (r *Raft) AppliedIndex() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastApplied
}

func (r *Raft) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Status{
		ID: r.id, Group: r.cfg.Group, State: r.state.String(), Term: r.term, Leader: r.leader,
		CommitIndex: r.commitIndex, AppliedIndex: r.lastApplied, LastIndex: r.store.lastIndex(),
		SnapshotIndex: r.store.snapIndex, Elections: r.elections,
	}
	if r.state == Leader {
		s.MatchIndex = map[string]uint64{}
		for _, p := range r.peers {
			s.MatchIndex[p] = r.matchIndex[p]
		}
	}
	return s
}

// Stop shuts the member down. Pending proposals fail with ErrStopped.
func (r *Raft) Stop() {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.stopped = true
	if r.state == Leader {
		close(r.leaderStop)
		r.state = Follower
	}
	r.applyCond.Broadcast()
	r.mu.Unlock()
	close(r.stopCh)
	r.wg.Wait()
	r.mu.Lock()
	r.store.close()
	r.mu.Unlock()
}
