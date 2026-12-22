package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"chakredb/internal/kv"
)

type testCluster struct {
	*LocalCluster
	t *testing.T
}

func newTestCluster(t *testing.T, n, shards int) *testCluster {
	t.Helper()
	lc, err := StartLocal(t.TempDir(), LocalOptions{Nodes: n, Shards: shards, Node: Options{
		SnapshotThreshold: 200,
		ResolveAge:        2 * time.Second,
		ResolveInterval:   300 * time.Millisecond,
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lc.Stop)
	return &testCluster{LocalCluster: lc, t: t}
}

func (c *testCluster) node(id string) *Node { return c.Node(id) }
func (c *testCluster) all() []*Node         { return c.Nodes() }
func (c *testCluster) heal()                { c.Heal() }
func (c *testCluster) partition(side []string) {
	c.Partition(side...)
}
func (c *testCluster) restart(id string) {
	if err := c.Restart(id); err != nil {
		c.t.Fatal(err)
	}
}
func (c *testCluster) waitLeaders() {
	if err := c.WaitLeaders(15 * time.Second); err != nil {
		c.t.Fatal(err)
	}
}

func ctxT(d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	time.AfterFunc(d, cancel)
	return ctx
}

func TestKVConsistencyModes(t *testing.T) {
	c := newTestCluster(t, 3, 4)
	r := c.node("n1").Router()
	strong := NewSession(Strong)
	for i := 0; i < 50; i++ {
		if err := r.Put(ctxT(5*time.Second), strong, []byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Strong reads from any node observe every acknowledged write.
	for _, id := range []string{"n1", "n2", "n3"} {
		v, err := c.node(id).Router().Get(ctxT(5*time.Second), strong, []byte("k7"))
		if err != nil || string(v.Value) != "v7" {
			t.Fatalf("%s strong read: %q %v", id, v.Value, err)
		}
	}
	// Causal sessions always read their own writes, even from followers.
	causal := NewSession(Causal)
	rr := c.node("n2").Router()
	for i := 0; i < 30; i++ {
		k := []byte(fmt.Sprintf("c%d", i))
		if err := rr.Put(ctxT(5*time.Second), causal, k, []byte("x")); err != nil {
			t.Fatal(err)
		}
		v, err := rr.Get(ctxT(5*time.Second), causal, k)
		if err != nil || !v.Found {
			t.Fatalf("causal session missed its own write %s: %v", k, err)
		}
	}
	// Scans merge all shards in key order.
	kvs, err := r.Scan(ctxT(5*time.Second), strong, []byte("k"), []byte("l"), 0)
	if err != nil || len(kvs) != 50 {
		t.Fatalf("scan returned %d rows: %v", len(kvs), err)
	}
	// Eventual reads converge.
	ev := NewSession(Eventual)
	deadline := time.Now().Add(3 * time.Second)
	for {
		v, err := c.node("n3").Router().Get(ctxT(time.Second), ev, []byte("k49"))
		if err == nil && v.Found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("eventual read never converged")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func i64(b []byte) int64 {
	if len(b) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

func b64(v int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(v))
	return b
}

func transfer(ctx context.Context, r *Router, from, to string, amt int64) error {
	return r.RunTxn(ctx, func(tx *Txn) error {
		a, _, err := tx.Get(ctx, []byte(from))
		if err != nil {
			return err
		}
		b, _, err := tx.Get(ctx, []byte(to))
		if err != nil {
			return err
		}
		if i64(a) < amt {
			return nil
		}
		tx.Put([]byte(from), b64(i64(a)-amt))
		tx.Put([]byte(to), b64(i64(b)+amt))
		return nil
	})
}

func readTotal(ctx context.Context, r *Router, accounts []string) (int64, error) {
	var total int64
	err := r.RunTxn(ctx, func(tx *Txn) error {
		total = 0
		for _, a := range accounts {
			v, _, err := tx.Get(ctx, []byte(a))
			if err != nil {
				return err
			}
			total += i64(v)
		}
		return nil
	})
	return total, err
}

func TestCrossShardTransfer(t *testing.T) {
	c := newTestCluster(t, 3, 4)
	r := c.node("n1").Router()
	topo := c.node("n1").Topology()
	// Find two accounts on different shards.
	a, b := "acct-0", ""
	for i := 1; b == ""; i++ {
		if k := fmt.Sprintf("acct-%d", i); topo.ShardFor([]byte(k)) != topo.ShardFor([]byte(a)) {
			b = k
		}
	}
	for _, k := range []string{a, b} {
		if err := r.Put(ctxT(5*time.Second), nil, []byte(k), b64(100)); err != nil {
			t.Fatal(err)
		}
	}
	if err := transfer(ctxT(5*time.Second), r, a, b, 30); err != nil {
		t.Fatal(err)
	}
	va, _ := r.Get(ctxT(5*time.Second), nil, []byte(a))
	vb, _ := r.Get(ctxT(5*time.Second), nil, []byte(b))
	if i64(va.Value) != 70 || i64(vb.Value) != 130 {
		t.Fatalf("after transfer: %d / %d", i64(va.Value), i64(vb.Value))
	}
}

func TestCoordinatorCrashRecovery(t *testing.T) {
	c := newTestCluster(t, 3, 4)
	n := c.node("n1")
	r := n.Router()
	topo := n.Topology()
	keys := []string{"x-0"}
	for i := 1; len(keys) < 2; i++ {
		if k := fmt.Sprintf("x-%d", i); topo.ShardFor([]byte(k)) != topo.ShardFor([]byte(keys[0])) {
			keys = append(keys, k)
		}
	}
	anchor := topo.ShardFor([]byte(keys[0]))
	// Coordinator "crashes" after preparing both shards and recording a
	// commit decision, before resolving: recovery must roll it forward.
	ts := uint64(n.clock.Now())
	for _, k := range keys {
		res, err := r.Propose(ctxT(5*time.Second), nil, topo.ShardFor([]byte(k)), kv.Command{Op: kv.OpPrepare, TxnID: "crashed-1", Ts: ts, Writes: []kv.Write{{Key: []byte(k), Value: []byte("committed")}}, Anchor: anchor}, true)
		if err != nil || !res.OK {
			t.Fatalf("prepare: %v %v", res, err)
		}
	}
	r.Propose(ctxT(5*time.Second), nil, anchor, kv.Command{Op: kv.OpDecide, TxnID: "crashed-1", Status: kv.StatusCommitted}, true)
	// Another coordinator crashes after prepare without any decision:
	// recovery must abort it and release its locks.
	for _, k := range []string{"y-1"} {
		r.Propose(ctxT(5*time.Second), nil, topo.ShardFor([]byte(k)), kv.Command{Op: kv.OpPrepare, TxnID: "crashed-2", Ts: ts, Writes: []kv.Write{{Key: []byte(k), Value: []byte("never")}}, Anchor: anchor}, true)
	}

	// Strong reads wait out the locks until the resolver recovers both.
	for _, k := range keys {
		v, err := r.Get(ctxT(10*time.Second), nil, []byte(k))
		if err != nil || string(v.Value) != "committed" {
			t.Fatalf("%s after recovery: %q %v", k, v.Value, err)
		}
	}
	v, err := r.Get(ctxT(10*time.Second), nil, []byte("y-1"))
	if err != nil || v.Found {
		t.Fatalf("aborted write visible: %q %v", v.Value, err)
	}
	if err := r.Put(ctxT(5*time.Second), nil, []byte("y-1"), []byte("free")); err != nil {
		t.Fatalf("lock not released: %v", err)
	}
}

// TestBankChaos is a Jepsen-style test. Clients run concurrent cross-shard
// transfers while a nemesis injects network partitions, clock skew and node
// crashes. Every successful read-only snapshot of all balances must sum to
// the initial total (atomicity + isolation), and once the cluster heals the
// total must be unchanged (no lost or duplicated committed writes).
func TestBankChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test")
	}
	c := newTestCluster(t, 5, 4)
	const accounts, initial = 8, 100
	var names []string
	r0 := c.node("n1").Router()
	for i := 0; i < accounts; i++ {
		names = append(names, fmt.Sprintf("acct-%d", i))
		if err := r0.Put(ctxT(5*time.Second), nil, []byte(names[i]), b64(initial)); err != nil {
			t.Fatal(err)
		}
	}
	want := int64(accounts * initial)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var ok, conflicts, ambiguous, other, reads atomic.Int64
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rnd := rand.New(rand.NewPCG(uint64(w), 7))
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := c.node(ids[rnd.IntN(len(ids))])
				if n.stopping() {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				from, to := names[rnd.IntN(accounts)], names[rnd.IntN(accounts)]
				if from == to {
					continue
				}
				err := transfer(ctxT(3*time.Second), n.Router(), from, to, int64(1+rnd.IntN(20)))
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, ErrConflict):
					conflicts.Add(1)
				case errors.Is(err, ErrAmbiguous):
					ambiguous.Add(1)
				default:
					other.Add(1)
				}
			}
		}(w)
	}
	// Invariant checker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			n := c.node(ids[rand.IntN(len(ids))])
			if n.stopping() {
				continue
			}
			total, err := readTotal(ctxT(3*time.Second), n.Router(), names)
			if err == nil {
				reads.Add(1)
				if total != want {
					t.Errorf("invariant violated: observed total %d, want %d", total, want)
				}
			}
		}
	}()

	// Nemesis.
	rnd := rand.New(rand.NewPCG(42, 42))
	for round := 0; round < 8; round++ {
		switch round % 4 {
		case 0: // isolate a random node
			victim := ids[rnd.IntN(len(ids))]
			t.Logf("nemesis: isolating %s", victim)
			c.partition([]string{victim})
		case 1: // majority/minority split
			t.Logf("nemesis: partition {n1,n2} | {n3,n4,n5}")
			c.partition([]string{"n1", "n2"})
		case 2: // clock skew
			for _, n := range c.all() {
				n.clock.SetSkew(time.Duration(rnd.IntN(400)-200) * time.Millisecond)
			}
			t.Logf("nemesis: clock skew applied")
		case 3: // crash-restart a node
			victim := ids[rnd.IntN(len(ids))]
			t.Logf("nemesis: restarting %s", victim)
			c.restart(victim)
		}
		time.Sleep(1200 * time.Millisecond)
		c.heal()
		time.Sleep(600 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	c.heal()
	c.waitLeaders()
	total, err := readTotal(ctxT(15*time.Second), c.node("n1").Router(), names)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("transfers ok=%d conflicts=%d ambiguous=%d other=%d; consistent snapshots=%d",
		ok.Load(), conflicts.Load(), ambiguous.Load(), other.Load(), reads.Load())
	if total != want {
		t.Fatalf("final total %d, want %d", total, want)
	}
	if ok.Load() == 0 || reads.Load() == 0 {
		t.Fatal("no progress under chaos")
	}
}
