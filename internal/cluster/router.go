package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"chakredb/internal/kv"
	"chakredb/internal/metrics"
)

var (
	// ErrLocked: the key is held by an in-flight transaction that did not
	// resolve before the request deadline.
	ErrLocked = errors.New("cluster: key locked by an in-flight transaction")
	// ErrAmbiguous: a write may or may not have been applied.
	ErrAmbiguous = errors.New("cluster: result is ambiguous (the write may or may not have been applied)")
)

// Session carries a client's consistency mode and causal tokens: for each
// shard, the highest Raft index the session has written or observed.
type Session struct {
	mu     sync.Mutex
	Mode   Consistency
	tokens map[uint32]uint64
}

func NewSession(mode Consistency) *Session { return &Session{Mode: mode, tokens: map[uint32]uint64{}} }

func (s *Session) token(shard uint32) uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokens[shard]
}

func (s *Session) observe(shard uint32, idx uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens[shard] = max(s.tokens[shard], idx)
}

func (s *Session) mode() Consistency {
	if s == nil {
		return Strong
	}
	return s.Mode
}

// EncodeTokens serializes causal tokens as "shard:index,..." for clients
// that carry the session across stateless requests.
func (s *Session) EncodeTokens() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var parts []string
	for sh, idx := range s.tokens {
		parts = append(parts, fmt.Sprintf("%d:%d", sh, idx))
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}

func (s *Session) DecodeTokens(enc string) {
	for _, p := range strings.Split(enc, ",") {
		sh, idx, ok := strings.Cut(p, ":")
		if !ok {
			continue
		}
		a, err1 := strconv.ParseUint(sh, 10, 32)
		b, err2 := strconv.ParseUint(idx, 10, 64)
		if err1 == nil && err2 == nil {
			s.observe(uint32(a), b)
		}
	}
}

// Router sends KV operations to the right shard replicas.
type Router struct {
	n       *Node
	leaders sync.Map // shard -> node ID

	mu      sync.Mutex
	latency map[string]*metrics.Histogram
	commits *metrics.Counter
	aborts  *metrics.Counter
	ambig   *metrics.Counter
}

func newRouter(n *Node) *Router {
	r := &Router{n: n, latency: map[string]*metrics.Histogram{}}
	r.commits = n.Metrics.Counter("chakredb_txn_commits_total", "Committed transactions.", nil)
	r.aborts = n.Metrics.Counter("chakredb_txn_aborts_total", "Transactions aborted by conflicts.", nil)
	r.ambig = n.Metrics.Counter("chakredb_txn_ambiguous_total", "Transactions with ambiguous outcomes.", nil)
	return r
}

func (r *Router) observeLatency(op string, mode Consistency, start time.Time) {
	key := op + "/" + mode.String()
	r.mu.Lock()
	h, ok := r.latency[key]
	if !ok {
		h = r.n.Metrics.Histogram("chakredb_kv_request_seconds", "KV request latency.", metrics.Labels{"op": op, "consistency": mode.String()}, nil)
		r.latency[key] = h
	}
	r.mu.Unlock()
	h.ObserveSince(start)
}

// LatencyQuantiles returns p50/p95/p99 per op for the status page.
func (r *Router) LatencyQuantiles() map[string][3]float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string][3]float64{}
	for k, h := range r.latency {
		out[k] = [3]float64{h.Quantile(.5), h.Quantile(.95), h.Quantile(.99)}
	}
	return out
}

// ShardFor reports which shard owns key.
func (r *Router) ShardFor(key []byte) uint32 { return r.n.topo.ShardFor(key) }

// NumShards is the number of shards in the cluster.
func (r *Router) NumShards() int { return len(r.n.topo.Shards()) }

// nearest orders a shard's replicas by measured RTT from this node.
func (r *Router) nearest(shard uint32) []string {
	reps := slices.Clone(r.n.topo.Replicas(shard))
	slices.SortStableFunc(reps, func(a, b string) int { return int(r.n.RTT(a) - r.n.RTT(b)) })
	return reps
}

type outcome int

const (
	done     outcome = iota
	redirect         // not leader; follow hint
	retry            // transient (e.g. locked); retry the same node
	failed           // node unusable; try another replica
)

// withLeader runs fn against the shard's leader, following leader hints and
// retrying with backoff until fn reports done or ctx expires.
func (r *Router) withLeader(ctx context.Context, shard uint32, fn func(node string) (outcome, string, error)) error {
	reps := r.n.topo.Replicas(shard)
	if len(reps) == 0 {
		return fmt.Errorf("unknown shard %d", shard)
	}
	target := r.nearest(shard)[0]
	if l, ok := r.leaders.Load(shard); ok {
		target = l.(string)
	}
	backoff := 5 * time.Millisecond
	hops := 0
	var lastErr error
	next := func(cur string) string {
		i := slices.Index(reps, cur)
		return reps[(i+1)%len(reps)]
	}
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("shard %d: %w (last error: %v)", shard, lastErr, err)
			}
			return fmt.Errorf("shard %d: %w", shard, err)
		}
		res, hint, err := fn(target)
		switch res {
		case done:
			r.leaders.Store(shard, target)
			return err
		case redirect:
			lastErr = fmt.Errorf("no leader available")
			hops++
			if hint != "" && hint != target && slices.Contains(reps, hint) && hops < 4 {
				target = hint
				continue
			}
			target = next(target)
			if hint != "" && slices.Contains(reps, hint) {
				target = hint
			}
		case retry:
			lastErr = err
		case failed:
			lastErr = err
			r.leaders.Delete(shard)
			target = next(target)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
		}
		backoff = min(backoff*2, 200*time.Millisecond)
	}
}

// Get reads a key at the session's consistency level.
func (r *Router) Get(ctx context.Context, sess *Session, key []byte) (kv.Value, error) {
	shard := r.n.topo.ShardFor(key)
	mode := sess.mode()
	defer r.observeLatency("get", mode, time.Now())
	t := r.n.trans
	if mode != Strong {
		for _, node := range r.nearest(shard) {
			var reply GetReply
			args := &GetArgs{HLC: t.now(), Shard: shard, Key: key, Mode: mode, MinIndex: sess.token(shard)}
			if err := t.call(node, "Get", args, &reply, kvRPCTimeout); err != nil || reply.Err != "" || reply.Stale {
				continue
			}
			t.observe(reply.HLC)
			sess.observe(shard, reply.Index)
			return reply.Value, nil
		}
		// No replica could serve the read; fall back to the leader.
	}
	var out kv.Value
	err := r.withLeader(ctx, shard, func(node string) (outcome, string, error) {
		var reply GetReply
		if err := t.call(node, "Get", &GetArgs{HLC: t.now(), Shard: shard, Key: key, Mode: Strong}, &reply, kvRPCTimeout); err != nil {
			return failed, "", err
		}
		t.observe(reply.HLC)
		switch {
		case reply.NotLeader:
			return redirect, reply.Leader, nil
		case reply.Err != "":
			return failed, "", errors.New(reply.Err)
		case reply.Value.Locked:
			return retry, "", ErrLocked
		}
		out = reply.Value
		sess.observe(shard, reply.Index)
		return done, "", nil
	})
	return out, err
}

// Scan reads [start, end) across all shards and merges the results in key
// order. Each shard is read at the session's consistency level.
func (r *Router) Scan(ctx context.Context, sess *Session, start, end []byte, limit int) ([]kv.KV, error) {
	mode := sess.mode()
	defer r.observeLatency("scan", mode, time.Now())
	shards := r.n.topo.Shards()
	results := make([][]kv.KV, len(shards))
	errs := make([]error, len(shards))
	var wg sync.WaitGroup
	for i, shard := range shards {
		wg.Add(1)
		go func(i int, shard uint32) {
			defer wg.Done()
			results[i], errs[i] = r.scanShard(ctx, sess, shard, start, end, limit)
		}(i, shard)
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	var all []kv.KV
	for _, res := range results {
		all = append(all, res...)
	}
	slices.SortFunc(all, func(a, b kv.KV) int { return bytes.Compare(a.Key, b.Key) })
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (r *Router) scanShard(ctx context.Context, sess *Session, shard uint32, start, end []byte, limit int) ([]kv.KV, error) {
	t := r.n.trans
	mode := sess.mode()
	if mode != Strong {
		for _, node := range r.nearest(shard) {
			var reply ScanReply
			args := &ScanArgs{HLC: t.now(), Shard: shard, Start: start, End: end, Limit: limit, Mode: mode, MinIndex: sess.token(shard)}
			if err := t.call(node, "Scan", args, &reply, kvRPCTimeout); err != nil || reply.Err != "" || reply.Stale {
				continue
			}
			t.observe(reply.HLC)
			sess.observe(shard, reply.Index)
			return reply.KVs, nil
		}
	}
	var out []kv.KV
	err := r.withLeader(ctx, shard, func(node string) (outcome, string, error) {
		var reply ScanReply
		args := &ScanArgs{HLC: t.now(), Shard: shard, Start: start, End: end, Limit: limit, Mode: Strong}
		if err := t.call(node, "Scan", args, &reply, kvRPCTimeout); err != nil {
			return failed, "", err
		}
		t.observe(reply.HLC)
		switch {
		case reply.NotLeader:
			return redirect, reply.Leader, nil
		case reply.Err != "":
			return failed, "", errors.New(reply.Err)
		case reply.Locked:
			return retry, "", ErrLocked
		}
		out = reply.KVs
		sess.observe(shard, reply.Index)
		return done, "", nil
	})
	return out, err
}

// Propose replicates a command on a shard's leader. Commands that are not
// idempotent are never resent once they may have been delivered; such
// failures surface as ErrAmbiguous.
func (r *Router) Propose(ctx context.Context, sess *Session, shard uint32, cmd kv.Command, idempotent bool) (kv.Result, error) {
	defer r.observeLatency("propose", Strong, time.Now())
	t := r.n.trans
	var out kv.Result
	err := r.withLeader(ctx, shard, func(node string) (outcome, string, error) {
		var reply ProposeReply
		err := t.call(node, "Propose", &ProposeArgs{HLC: t.now(), Shard: shard, Cmd: cmd}, &reply, kvRPCTimeout)
		if err != nil {
			if delivered(err) && !idempotent {
				return done, "", fmt.Errorf("%w: %v", ErrAmbiguous, err)
			}
			return failed, "", err
		}
		t.observe(reply.HLC)
		switch {
		case reply.NotLeader:
			return redirect, reply.Leader, nil
		case reply.Dropped:
			return retry, "", errors.New("proposal dropped by leader change")
		case reply.Err != "":
			if !idempotent {
				return done, "", fmt.Errorf("%w: %s", ErrAmbiguous, reply.Err)
			}
			return failed, "", errors.New(reply.Err)
		}
		out = reply.Result
		sess.observe(shard, reply.Index)
		return done, "", nil
	})
	return out, err
}

// Put writes a single key (a one-key, blind-write transaction).
func (r *Router) Put(ctx context.Context, sess *Session, key, value []byte) error {
	return r.write(ctx, sess, kv.Write{Key: key, Value: value})
}

func (r *Router) Delete(ctx context.Context, sess *Session, key []byte) error {
	return r.write(ctx, sess, kv.Write{Key: key, Delete: true})
}

func (r *Router) write(ctx context.Context, sess *Session, w kv.Write) error {
	for {
		// Blind writes are idempotent, so they are safe to resend.
		res, err := r.Propose(ctx, sess, r.n.topo.ShardFor(w.Key), kv.Command{Op: kv.OpCommit, Ts: uint64(r.n.clock.Now()), Writes: []kv.Write{w}}, true)
		if err != nil {
			return err
		}
		if res.OK {
			return nil
		}
		// Locked by a prepared transaction: wait for it to resolve.
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %s", ErrLocked, res.Conflict)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// recoverTxn resolves a prepare record left behind by a coordinator.
func (r *Router) recoverTxn(ctx context.Context, shard uint32, c kv.Command) error {
	dec, err := r.Propose(ctx, nil, c.Anchor, kv.Command{Op: kv.OpDecide, TxnID: c.TxnID, Status: kv.StatusAborted, Ts: c.Ts}, true)
	if err != nil {
		return err
	}
	commit := dec.Status == kv.StatusCommitted
	_, err = r.Propose(ctx, nil, shard, kv.Command{Op: kv.OpResolve, TxnID: c.TxnID, Ts: c.Ts, Commit: commit}, true)
	if err == nil {
		r.n.log.Printf("resolver: recovered txn %s on shard %d (committed=%v)", c.TxnID, shard, commit)
	}
	return err
}
