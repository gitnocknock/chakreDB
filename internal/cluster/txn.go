package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"sort"
	"sync"
	"time"

	"chakredb/internal/kv"
)

// ErrConflict: the transaction lost an optimistic-concurrency race and was
// aborted. It is safe to retry from the beginning.
var ErrConflict = errors.New("transaction conflict")

type scanRecord struct {
	start, end []byte
	limit      int
	result     []kv.KV
}

// Txn is a client-side transaction coordinator using optimistic concurrency
// control. Reads go to shard leaders and record the version they observed;
// writes are buffered locally. At commit:
//
//   - read-only: every read is repeated and must observe the same version
//     ("double collect"), which proves a single instant existed at which all
//     reads were simultaneously current. No locks are taken.
//   - single shard: one Raft command validates the read set and applies the
//     writes atomically (1PC).
//   - multiple shards: two-phase commit. Each shard validates and locks its
//     read/write set (prepare); the decision is made durable as a
//     transaction record on an anchor shard; then each shard is resolved.
//     Stale prepares are recovered by the shard leader's resolver.
type Txn struct {
	r      *Router
	ID     string
	reads  map[string]uint64
	scans  []scanRecord
	writes map[string]kv.Write
	done   bool
}

func (r *Router) Begin() *Txn {
	var b [8]byte
	rand.Read(b[:])
	return &Txn{r: r, ID: r.n.ID + "-" + hex.EncodeToString(b[:]), reads: map[string]uint64{}, writes: map[string]kv.Write{}}
}

func (t *Txn) recordRead(key []byte, version uint64) {
	if _, ok := t.reads[string(key)]; !ok {
		t.reads[string(key)] = version
	}
}

// Get reads key, observing the transaction's own buffered writes.
func (t *Txn) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if w, ok := t.writes[string(key)]; ok {
		return w.Value, !w.Delete, nil
	}
	v, err := t.r.Get(ctx, nil, key)
	if err != nil {
		return nil, false, err
	}
	t.recordRead(key, v.Version)
	if t.reads[string(key)] != v.Version { // re-read saw a newer version: abort early
		return nil, false, fmt.Errorf("%w: key %q changed during transaction", ErrConflict, key)
	}
	return v.Value, v.Found, nil
}

// Scan returns live keys in [start, end), merged with buffered writes.
func (t *Txn) Scan(ctx context.Context, start, end []byte, limit int) ([]kv.KV, error) {
	kvs, err := t.r.Scan(ctx, nil, start, end, limit)
	if err != nil {
		return nil, err
	}
	t.scans = append(t.scans, scanRecord{start: start, end: end, limit: limit, result: kvs})
	byKey := map[string]kv.KV{}
	for _, e := range kvs {
		t.recordRead(e.Key, e.Version)
		byKey[string(e.Key)] = e
	}
	for k, w := range t.writes {
		kb := []byte(k)
		if bytes.Compare(kb, start) < 0 || (end != nil && bytes.Compare(kb, end) >= 0) {
			continue
		}
		if w.Delete {
			delete(byKey, k)
		} else {
			byKey[k] = kv.KV{Key: kb, Value: w.Value}
		}
	}
	out := make([]kv.KV, 0, len(byKey))
	for _, e := range byKey {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *Txn) Put(key, value []byte) {
	t.writes[string(key)] = kv.Write{Key: bytes.Clone(key), Value: bytes.Clone(value)}
}

func (t *Txn) Delete(key []byte) {
	t.writes[string(key)] = kv.Write{Key: bytes.Clone(key), Delete: true}
}

func (t *Txn) Rollback() { t.done = true }

func (t *Txn) Commit(ctx context.Context) error {
	if t.done {
		return errors.New("transaction already finished")
	}
	t.done = true
	err := t.commit(ctx)
	switch {
	case err == nil:
		t.r.commits.Inc()
	case errors.Is(err, ErrConflict):
		t.r.aborts.Inc()
	case errors.Is(err, ErrAmbiguous):
		t.r.ambig.Inc()
	}
	return err
}

func (t *Txn) commit(ctx context.Context) error {
	if len(t.writes) == 0 {
		return t.validateReadOnly(ctx)
	}
	topo := t.r.n.topo
	type part struct {
		reads  []kv.Read
		writes []kv.Write
	}
	parts := map[uint32]*part{}
	get := func(key []byte) *part {
		s := topo.ShardFor(key)
		if parts[s] == nil {
			parts[s] = &part{}
		}
		return parts[s]
	}
	for k, v := range t.reads {
		p := get([]byte(k))
		p.reads = append(p.reads, kv.Read{Key: []byte(k), Version: v})
	}
	var writeKeys []string
	for k := range t.writes {
		writeKeys = append(writeKeys, k)
	}
	slices.Sort(writeKeys)
	for _, k := range writeKeys {
		p := get([]byte(k))
		p.writes = append(p.writes, t.writes[k])
	}
	ts := uint64(t.r.n.clock.Now())

	if len(parts) == 1 {
		for shard, p := range parts {
			res, err := t.r.Propose(ctx, nil, shard, kv.Command{Op: kv.OpCommit, TxnID: t.ID, Ts: ts, Reads: p.reads, Writes: p.writes}, false)
			if err != nil {
				return err
			}
			if !res.OK {
				return fmt.Errorf("%w: %s", ErrConflict, res.Conflict)
			}
		}
		return nil
	}

	// Two-phase commit. The anchor (holder of the transaction record) is the
	// shard of the smallest written key.
	anchor := topo.ShardFor([]byte(writeKeys[0]))
	shards := make([]uint32, 0, len(parts))
	for s := range parts {
		shards = append(shards, s)
	}
	slices.Sort(shards)

	conflicts := make([]string, len(shards))
	okAll := true
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i, s := range shards {
		wg.Add(1)
		go func(i int, s uint32) {
			defer wg.Done()
			p := parts[s]
			res, err := t.r.Propose(ctx, nil, s, kv.Command{Op: kv.OpPrepare, TxnID: t.ID, Ts: ts, Reads: p.reads, Writes: p.writes, Anchor: anchor}, false)
			mu.Lock()
			defer mu.Unlock()
			if err != nil || !res.OK {
				okAll = false
				if err != nil {
					conflicts[i] = err.Error()
				} else {
					conflicts[i] = res.Conflict
				}
			}
		}(i, s)
	}
	wg.Wait()

	want := kv.StatusAborted
	if okAll {
		want = kv.StatusCommitted
	}
	// The decision and resolution steps are idempotent and must finish even
	// if the caller's context is nearly expired.
	dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dec, err := t.r.Propose(dctx, nil, anchor, kv.Command{Op: kv.OpDecide, TxnID: t.ID, Status: want, Ts: ts}, true)
	if err != nil {
		// Prepares stay locked until the resolver decides the outcome.
		if okAll {
			return fmt.Errorf("%w: could not record decision: %v", ErrAmbiguous, err)
		}
		return fmt.Errorf("%w: %s", ErrConflict, joinConflicts(conflicts))
	}
	committed := dec.Status == kv.StatusCommitted

	resolved := true
	for _, s := range shards {
		wg.Add(1)
		go func(s uint32) {
			defer wg.Done()
			if _, err := t.r.Propose(dctx, nil, s, kv.Command{Op: kv.OpResolve, TxnID: t.ID, Ts: ts, Commit: committed}, true); err != nil {
				mu.Lock()
				resolved = false
				mu.Unlock()
			}
		}(s)
	}
	wg.Wait()
	if resolved {
		go t.r.Propose(context.Background(), nil, anchor, kv.Command{Op: kv.OpGC, TxnID: t.ID}, true)
	}
	if !committed {
		if okAll {
			return fmt.Errorf("%w: aborted by recovery", ErrConflict)
		}
		return fmt.Errorf("%w: %s", ErrConflict, joinConflicts(conflicts))
	}
	return nil
}

func joinConflicts(parts []string) string {
	var out []string
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return "prepare failed"
	}
	return fmt.Sprint(out)
}

func (t *Txn) validateReadOnly(ctx context.Context) error {
	for k, ver := range t.reads {
		v, err := t.r.Get(ctx, nil, []byte(k))
		if err != nil {
			return err
		}
		if v.Version != ver {
			return fmt.Errorf("%w: key %q changed during read-only transaction", ErrConflict, k)
		}
	}
	for _, s := range t.scans {
		kvs, err := t.r.Scan(ctx, nil, s.start, s.end, s.limit)
		if err != nil {
			return err
		}
		if len(kvs) != len(s.result) {
			return fmt.Errorf("%w: phantom rows detected", ErrConflict)
		}
		for i := range kvs {
			if !bytes.Equal(kvs[i].Key, s.result[i].Key) || kvs[i].Version != s.result[i].Version {
				return fmt.Errorf("%w: range changed during read-only transaction", ErrConflict)
			}
		}
	}
	return nil
}

// RunTxn executes fn in a transaction, retrying on conflicts with jittered
// exponential backoff until ctx expires.
func (r *Router) RunTxn(ctx context.Context, fn func(*Txn) error) error {
	backoff := 2 * time.Millisecond
	for {
		txn := r.Begin()
		err := fn(txn)
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			txn.Rollback()
		}
		if err == nil || !errors.Is(err, ErrConflict) {
			return err
		}
		jitter := time.Duration(randInt(int64(backoff)))
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff + jitter):
		}
		backoff = min(backoff*2, 100*time.Millisecond)
	}
}

func randInt(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return mrand.Int64N(n)
}
